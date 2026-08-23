"""
push_server.py — item 25, severe weather push alerts.

One always-on Render Web Service (Starter tier, ~$7/month), not a Cron
Job — see the note at the top of this project's chat thread for why.
Replaces severe_alert_watcher.py, which assumed a plain cron job and had
no real place to store device registrations.

Two jobs, one process:
  1. POST /register — the app calls this once it has a device token and
     a resolved weather zone. Stores (token, zone) in a local SQLite file
     on the service's persistent disk.
  2. A background loop, started at process boot, polling NWS every 3
     minutes for the 15 South Plains zones and pushing to every
     registered device in an affected zone.

Dedup without a second "seen alerts" table: only alerts whose `sent`
timestamp falls in the last 10 minutes count as new — comfortably wider
than the 3-minute poll interval, so one missed run doesn't cause a missed
alert. Any duplicate that slips through anyway is harmless: every push
carries apns-collapse-id set to the alert's own id, so APNs shows one
notification per alert on the device, not a stack of repeats.

Requires Python 3.11+ (datetime.fromisoformat parses NWS's timestamp
format directly as of 3.11).

pip install fastapi uvicorn httpx pyjwt

Render setup, once deployed:
  - Service type: Web Service, Python environment.
  - Start command: uvicorn push_server:app --host 0.0.0.0 --port $PORT
  - Add a Disk, mounted at /var/data (a fraction of a GB is plenty).
  - Environment variable APNS_AUTH_KEY: paste the full contents of the
    .p8 file, marked as a Secret in Render's dashboard. The file itself
    never goes in the repo or on the disk.
"""
from __future__ import annotations

import asyncio
import os
import sqlite3
import time
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
import jwt
from fastapi import FastAPI
from pydantic import BaseModel

# ---- Config ----------------------------------------------------------------

# PLACEHOLDER — pull the real 15 SPAG zone IDs from wherever the existing
# in-app text-alert feature already defines them. Don't hand-type a
# second copy that can drift from the first.
ZONE_IDS = [
    "TXZ035", "TXZ036", "TXZ037", "TXZ038", "TXZ039",
    "TXZ040", "TXZ041", "TXZ042", "TXZ043", "TXZ044",
    "TXZ045", "TXZ046", "TXZ047", "TXZ048", "TXZ049",
]

NWS_USER_AGENT = "LubbockLightsApp/1.2 (incoming@lubbocklights.com)"  # match WeatherService.swift's string
POLL_INTERVAL_SECONDS = 180       # 3 minutes
NEW_ALERT_WINDOW_MINUTES = 10     # wider than the poll interval, on purpose

DB_PATH = Path("/var/data/push_registrations.sqlite3")  # Render disk mount point

APNS_KEY_ID = "HJTM73J5VN"          # confirmed 2026-08-23 (replaces U33M9W2W87, revoked after accidental exposure)          # confirmed 2026-08-19
APNS_TEAM_ID = "23FKP355YN"
APNS_TOPIC = "org.lubbocklights.news"
APNS_HOST = "api.push.apple.com"    # production; api.sandbox.push.apple.com for dev builds
APNS_AUTH_KEY = os.environ["APNS_AUTH_KEY"]  # .p8 contents, set as a Render secret — never a file on disk

SEVERE_EVENT_TYPES = {
    "Tornado Warning",
    "Severe Thunderstorm Warning",
    "Flash Flood Warning",
    "Tornado Watch",
    "Severe Thunderstorm Watch",
}

# ---- Storage -----------------------------------------------------------------

def _db() -> sqlite3.Connection:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    conn.execute(
        """CREATE TABLE IF NOT EXISTS devices (
               device_token TEXT NOT NULL,
               zone TEXT NOT NULL,
               registered_at REAL NOT NULL,
               PRIMARY KEY (device_token, zone)
           )"""
    )
    return conn


def register_device(device_token: str, zone: str) -> None:
    conn = _db()
    conn.execute("INSERT OR REPLACE INTO devices VALUES (?, ?, ?)", (device_token, zone, time.time()))
    conn.commit()
    conn.close()


def devices_for_zone(zone: str) -> list[str]:
    conn = _db()
    rows = conn.execute("SELECT device_token FROM devices WHERE zone = ?", (zone,)).fetchall()
    conn.close()
    return [r[0] for r in rows]


# ---- NWS polling ---------------------------------------------------------------

async def fetch_active_alerts(client: httpx.AsyncClient) -> list[dict]:
    resp = await client.get(
        "https://api.weather.gov/alerts/active",
        params={"zone": ",".join(ZONE_IDS)},
        headers={"User-Agent": NWS_USER_AGENT},
        timeout=15,
    )
    resp.raise_for_status()
    return resp.json().get("features", [])


def is_recent(sent_iso: str) -> bool:
    sent = datetime.fromisoformat(sent_iso)
    return datetime.now(timezone.utc) - sent < timedelta(minutes=NEW_ALERT_WINDOW_MINUTES)


# ---- APNs push (provider-token / JWT auth) --------------------------------------

def _apns_jwt() -> str:
    return jwt.encode(
        {"iss": APNS_TEAM_ID, "iat": int(time.time())},
        APNS_AUTH_KEY,
        algorithm="ES256",
        headers={"kid": APNS_KEY_ID},
    )


async def push_alert(client: httpx.AsyncClient, device_token: str, alert_id: str, title: str, body: str) -> None:
    resp = await client.post(
        f"https://{APNS_HOST}/3/device/{device_token}",
        headers={
            "authorization": f"bearer {_apns_jwt()}",
            "apns-topic": APNS_TOPIC,
            "apns-priority": "10",
            "apns-push-type": "alert",
            "apns-collapse-id": alert_id,  # repeat pushes for the same alert replace, don't stack
        },
        json={"aps": {"alert": {"title": title, "body": body}, "sound": "default"}},
        timeout=10,
    )
    if resp.status_code != 200:
        print(f"APNs push failed for {device_token[:8]}...: {resp.status_code} {resp.text}")


async def poll_loop() -> None:
    async with httpx.AsyncClient(http2=True) as client:
        while True:
            try:
                for feature in await fetch_active_alerts(client):
                    props = feature["properties"]
                    event = props["event"]
                    if event not in SEVERE_EVENT_TYPES or not is_recent(props["sent"]):
                        continue
                    zones = [ref.split("/")[-1] for ref in props.get("affectedZones", [])]
                    for zone in zones:
                        if zone not in ZONE_IDS:
                            continue
                        for token in devices_for_zone(zone):
                            await push_alert(client, token, props["id"], event, props.get("headline", event))
            except Exception as exc:  # keep the loop alive across a transient failure
                print(f"poll_loop error: {exc}")
            await asyncio.sleep(POLL_INTERVAL_SECONDS)


# ---- HTTP app ---------------------------------------------------------------------

@asynccontextmanager
async def lifespan(app: FastAPI):
    task = asyncio.create_task(poll_loop())
    yield
    task.cancel()


app = FastAPI(lifespan=lifespan)


class RegisterRequest(BaseModel):
    deviceToken: str
    zone: str


@app.post("/register")
async def register(payload: RegisterRequest):
    if payload.zone not in ZONE_IDS:
        return {"ok": False, "error": "zone not in the 15-county South Plains coverage area"}
    register_device(payload.deviceToken, payload.zone)
    return {"ok": True}


@app.get("/health")
async def health():
    return {"ok": True}
