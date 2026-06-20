"""
main.py — FastAPI aggregator service

Endpoint:
  POST /publish        — terima single/batch event, push ke Redis
  GET  /events?topic=  — daftar event unik yang sudah diproses
  GET  /stats          — statistik sistem
  GET  /health         — health check (DB + broker)

Alur:
  Client → POST /publish → Redis RPUSH (list "events")
                                   ↓
                    worker.py (BLPOP) → Postgres INSERT ON CONFLICT DO NOTHING
"""

import os
import time
import logging
import json

import redis as redis_lib
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse
from typing import List, Union

from .models import Event
from . import db

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)

REDIS_URL  = os.getenv("REDIS_URL", "redis://localhost:6379")
REDIS_LIST = "events"

_start_time = time.time()
_redis: redis_lib.Redis | None = None


def get_redis() -> redis_lib.Redis:
    global _redis
    if _redis is None:
        _redis = redis_lib.from_url(REDIS_URL, decode_responses=True)
    return _redis


app = FastAPI(
    title="Distributed Log Aggregator",
    description="Pub-Sub Event Aggregator dengan idempotency dan deduplication",
    version="2.0.0",
)


@app.on_event("startup")
async def startup():
    logger.info("Starting aggregator service...")
    db.wait_for_db()
    db.init_pool()
    db.create_tables()
    logger.info("Aggregator ready.")


@app.on_event("shutdown")
async def shutdown():
    if _redis:
        _redis.close()


# ── Endpoints ──────────────────────────────────────────────────────────────

@app.get("/health")
async def health():
    """
    Health check: cek koneksi ke PostgreSQL dan Redis.
    Digunakan oleh Docker healthcheck dan Compose depends_on.
    """
    uptime = round(time.time() - _start_time, 2)
    db_status = "ok"
    broker_status = "ok"

    # Cek DB
    try:
        with db.get_conn() as conn:
            conn.cursor().execute("SELECT 1")
    except Exception as e:
        db_status = f"error: {e}"

    # Cek Redis
    try:
        get_redis().ping()
    except Exception as e:
        broker_status = f"error: {e}"

    status = "ok" if db_status == "ok" and broker_status == "ok" else "degraded"
    return {
        "status":  status,
        "db":      db_status,
        "broker":  broker_status,
        "uptime":  uptime,
    }


@app.post("/publish", status_code=200)
async def publish(events: Union[Event, List[Event]]):
    """
    Terima single event atau batch events.

    Event di-push ke Redis list "events" untuk diproses oleh worker.
    Menggunakan pipeline Redis untuk atomik multi-push.

    Returns: {"status": "accepted", "count": N}
    """
    if not isinstance(events, list):
        events = [events]

    if not events:
        return {"status": "accepted", "count": 0}

    r = get_redis()
    # Gunakan pipeline untuk batch push atomik ke Redis
    pipe = r.pipeline()
    for ev in events:
        payload = ev.model_dump(mode="json")
        # Konversi datetime ke string ISO agar JSON serializable
        payload["timestamp"] = ev.timestamp.isoformat()
        pipe.rpush(REDIS_LIST, json.dumps(payload))
    pipe.execute()

    logger.info("Accepted %d event(s) → Redis queue", len(events))
    return {"status": "accepted", "count": len(events)}


@app.get("/events")
async def get_events(
    topic: str = Query(..., description="Filter berdasarkan topic"),
    limit: int = Query(1000, ge=1, le=10000),
):
    """
    Kembalikan daftar event unik yang sudah diproses untuk topic tertentu.
    Data dibaca dari PostgreSQL (bukan in-memory).
    """
    events = db.get_events(topic, limit=limit)
    return events


@app.get("/stats")
async def get_stats():
    """
    Statistik sistem: received, unique_processed, duplicate_dropped, topics, uptime.
    Data dibaca langsung dari PostgreSQL untuk konsistensi.
    """
    stats = db.get_stats()
    stats["uptime"] = round(time.time() - _start_time, 2)
    return stats


@app.get("/audit")
async def get_audit(
    topic: str | None = Query(None),
    limit: int = Query(100, ge=1, le=1000),
):
    """Audit log endpoint: tampilkan history event processing."""
    return db.get_audit_log(topic=topic, limit=limit)
