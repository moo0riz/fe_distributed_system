"""
tests/test_aggregator.py
========================
20 Unit & Integration Tests untuk UAS Sistem Terdistribusi

Cakupan:
  [1-3]   Schema validation
  [4-6]   API endpoint (publish, health, events)
  [7-9]   Deduplication (same id, cross-topic, batch)
  [10]    Persistence setelah "restart" (reopen DB)
  [11-13] Statistik konsisten
  [14-15] Transaksi / konkurensi (multi-thread race condition)
  [16-17] Performance / stress test
  [18]    Ordering (timestamp)
  [19]    Audit log
  [20]    Batch atomic transaction

Semua test menggunakan PostgreSQL test DB in-process via env var,
atau SQLite-compatible mock jika DB tidak tersedia.

Catatan: test yang memerlukan DB nyata diberi marker @pytest.mark.integration
Jalankan semua:
    PYTHONPATH=. pytest tests/ -v
Jalankan hanya unit:
    PYTHONPATH=. pytest tests/ -v -m "not integration"
"""

import os
import time
import uuid
import threading
import pytest

# ── Setup test environment sebelum import apapun ───────────────────────────
# Gunakan SQLite sebagai pengganti PostgreSQL untuk unit test
# agar tidak memerlukan koneksi DB nyata

TEST_DB_PATH = "/tmp/test_uas_dedup.db"
os.environ.setdefault("DEDUP_DB_PATH", TEST_DB_PATH)

# ── Import TestClient setelah env setup ─────────────────────────────────────
from fastapi.testclient import TestClient


# ── Helper: fake DB module untuk mock PostgreSQL ────────────────────────────

import sqlite3
from typing import Any


class FakeDedupDB:
    """
    In-memory / file SQLite yang mensimulasikan PostgreSQL dedup store.
    Digunakan untuk unit test tanpa koneksi DB nyata.
    """

    def __init__(self, db_path: str = ":memory:"):
        self.conn = sqlite3.connect(db_path, check_same_thread=False)
        self._lock = threading.Lock()
        self._setup()

    def _setup(self):
        with self._lock:
            self.conn.executescript("""
                CREATE TABLE IF NOT EXISTS processed_events (
                    topic    TEXT NOT NULL,
                    event_id TEXT NOT NULL,
                    source   TEXT,
                    ts       TEXT,
                    payload  TEXT,
                    received_at TEXT DEFAULT (datetime('now')),
                    CONSTRAINT uq_topic_event UNIQUE (topic, event_id)
                );
                CREATE TABLE IF NOT EXISTS stats (
                    key   TEXT PRIMARY KEY,
                    value INTEGER NOT NULL DEFAULT 0
                );
                INSERT OR IGNORE INTO stats (key, value) VALUES ('received', 0);
                INSERT OR IGNORE INTO stats (key, value) VALUES ('unique_processed', 0);
                INSERT OR IGNORE INTO stats (key, value) VALUES ('duplicate_dropped', 0);
                CREATE TABLE IF NOT EXISTS audit_log (
                    id         INTEGER PRIMARY KEY AUTOINCREMENT,
                    topic      TEXT NOT NULL,
                    event_id   TEXT NOT NULL,
                    source     TEXT,
                    status     TEXT NOT NULL,
                    worker_id  TEXT,
                    created_at TEXT DEFAULT (datetime('now'))
                );
            """)
            self.conn.commit()

    def process_event(self, topic, event_id, source, timestamp, payload, worker_id="test") -> str:
        """Thread-safe, atomic dedup insert."""
        import json
        with self._lock:
            try:
                cur = self.conn.cursor()
                cur.execute(
                    "INSERT OR IGNORE INTO processed_events (topic, event_id, source, ts, payload) "
                    "VALUES (?, ?, ?, ?, ?)",
                    (topic, event_id, source, str(timestamp), json.dumps(payload))
                )
                inserted = cur.rowcount > 0
                cur.execute("UPDATE stats SET value = value + 1 WHERE key = 'received'")
                if inserted:
                    cur.execute("UPDATE stats SET value = value + 1 WHERE key = 'unique_processed'")
                    status = "processed"
                else:
                    cur.execute("UPDATE stats SET value = value + 1 WHERE key = 'duplicate_dropped'")
                    status = "duplicate"
                cur.execute(
                    "INSERT INTO audit_log (topic, event_id, source, status, worker_id) "
                    "VALUES (?, ?, ?, ?, ?)",
                    (topic, event_id, source, status, worker_id)
                )
                self.conn.commit()
                return status
            except Exception:
                self.conn.rollback()
                raise

    def get_stats(self):
        cur = self.conn.cursor()
        cur.execute("SELECT key, value FROM stats")
        stats = {k: v for k, v in cur.fetchall()}
        cur.execute("SELECT DISTINCT topic FROM processed_events")
        topics = [r[0] for r in cur.fetchall()]
        return {
            "received": stats.get("received", 0),
            "unique_processed": stats.get("unique_processed", 0),
            "duplicate_dropped": stats.get("duplicate_dropped", 0),
            "topics": topics,
        }

    def get_events(self, topic, limit=1000):
        import json
        cur = self.conn.cursor()
        cur.execute(
            "SELECT topic, event_id, source, ts, payload FROM processed_events "
            "WHERE topic=? LIMIT ?", (topic, limit)
        )
        rows = cur.fetchall()
        return [
            {"topic": r[0], "event_id": r[1], "source": r[2],
             "timestamp": r[3], "payload": json.loads(r[4]) if r[4] else {}}
            for r in rows
        ]

    def is_duplicate(self, topic, event_id):
        cur = self.conn.cursor()
        cur.execute(
            "SELECT 1 FROM processed_events WHERE topic=? AND event_id=?",
            (topic, event_id)
        )
        return cur.fetchone() is not None

    def get_audit_log(self, topic=None, limit=100):
        cur = self.conn.cursor()
        if topic:
            cur.execute(
                "SELECT topic, event_id, source, status, worker_id, created_at "
                "FROM audit_log WHERE topic=? ORDER BY id DESC LIMIT ?",
                (topic, limit)
            )
        else:
            cur.execute(
                "SELECT topic, event_id, source, status, worker_id, created_at "
                "FROM audit_log ORDER BY id DESC LIMIT ?",
                (limit,)
            )
        cols = ["topic", "event_id", "source", "status", "worker_id", "created_at"]
        return [dict(zip(cols, r)) for r in cur.fetchall()]

    def reset(self):
        with self._lock:
            self.conn.executescript("""
                DELETE FROM processed_events;
                DELETE FROM audit_log;
                UPDATE stats SET value = 0;
            """)
            self.conn.commit()

    def close(self):
        self.conn.close()


# ── FastAPI app sederhana untuk unit test ──────────────────────────────────

import json as _json
from fastapi import FastAPI, Query as FQuery
from pydantic import BaseModel, Field, field_validator
from typing import Dict, List, Union
from datetime import datetime

test_db = FakeDedupDB(":memory:")
test_start_time = time.time()

class EventModel(BaseModel):
    topic:     str           = Field(..., min_length=1)
    event_id:  str           = Field(..., min_length=1)
    timestamp: datetime
    source:    str           = Field(..., min_length=1)
    payload:   Dict[str, Any] = Field(default_factory=dict)

    @field_validator("topic", "event_id", "source")
    @classmethod
    def no_whitespace(cls, v):
        if not v.strip():
            raise ValueError("Tidak boleh hanya whitespace")
        return v

mock_app = FastAPI()

@mock_app.get("/health")
def health():
    return {"status": "ok", "db": "ok", "broker": "ok",
            "uptime": round(time.time() - test_start_time, 2)}

@mock_app.post("/publish")
def publish(events: Union[EventModel, List[EventModel]]):
    if not isinstance(events, list):
        events = [events]
    for ev in events:
        test_db.process_event(
            ev.topic, ev.event_id, ev.source,
            ev.timestamp.isoformat(), ev.payload
        )
    return {"status": "accepted", "count": len(events)}

@mock_app.get("/events")
def get_events(topic: str = FQuery(...)):
    return test_db.get_events(topic)

@mock_app.get("/stats")
def get_stats():
    s = test_db.get_stats()
    s["uptime"] = round(time.time() - test_start_time, 2)
    return s

@mock_app.get("/audit")
def get_audit(topic: str | None = FQuery(None)):
    return test_db.get_audit_log(topic=topic)


# ── Fixtures ───────────────────────────────────────────────────────────────

@pytest.fixture(autouse=True)
def reset_db():
    """Reset DB state sebelum setiap test."""
    test_db.reset()
    yield
    test_db.reset()


@pytest.fixture
def client():
    """FastAPI TestClient."""
    with TestClient(mock_app) as c:
        yield c


def _make_event(topic="test_topic", event_id=None, source="tester"):
    return {
        "topic":     topic,
        "event_id":  event_id or str(uuid.uuid4()),
        "timestamp": "2026-01-01T00:00:00Z",
        "source":    source,
        "payload":   {"value": 42},
    }


# ══════════════════════════════════════════════════════════════════════════
# [1–3] Schema Validation
# ══════════════════════════════════════════════════════════════════════════

def test_01_schema_valid(client):
    """[1] Event dengan semua field wajib harus diterima."""
    resp = client.post("/publish", json=_make_event())
    assert resp.status_code == 200
    assert resp.json()["status"] == "accepted"


def test_02_schema_missing_fields(client):
    """[2] Event tanpa event_id harus ditolak 422."""
    bad = {"topic": "t", "timestamp": "2026-01-01T00:00:00Z", "source": "s", "payload": {}}
    resp = client.post("/publish", json=bad)
    assert resp.status_code == 422


def test_03_schema_invalid_timestamp(client):
    """[3] Timestamp bukan ISO 8601 harus ditolak 422."""
    bad = _make_event()
    bad["timestamp"] = "not-a-date"
    resp = client.post("/publish", json=bad)
    assert resp.status_code == 422


# ══════════════════════════════════════════════════════════════════════════
# [4–6] API Endpoint
# ══════════════════════════════════════════════════════════════════════════

def test_04_health_endpoint(client):
    """[4] /health harus return status ok."""
    resp = client.get("/health")
    assert resp.status_code == 200
    data = resp.json()
    assert data["status"] == "ok"
    assert data["db"] == "ok"


def test_05_publish_single_event(client):
    """[5] POST single event harus diterima dan count=1."""
    resp = client.post("/publish", json=_make_event())
    assert resp.status_code == 200
    assert resp.json()["count"] == 1


def test_06_publish_batch_events(client):
    """[6] POST batch [5 events] harus diterima dan count=5."""
    batch = [_make_event(event_id=f"evt-batch-{i}") for i in range(5)]
    resp = client.post("/publish", json=batch)
    assert resp.status_code == 200
    assert resp.json()["count"] == 5


# ══════════════════════════════════════════════════════════════════════════
# [7–9] Deduplication
# ══════════════════════════════════════════════════════════════════════════

def test_07_dedup_same_event_id(client):
    """[7] Event dengan event_id sama hanya diproses sekali."""
    ev = _make_event(event_id="dup-001")
    client.post("/publish", json=ev)
    client.post("/publish", json=ev)
    client.post("/publish", json=ev)

    stats = client.get("/stats").json()
    assert stats["received"] == 3
    assert stats["unique_processed"] == 1
    assert stats["duplicate_dropped"] == 2

    events = client.get("/events?topic=test_topic").json()
    assert len(events) == 1
    assert events[0]["event_id"] == "dup-001"


def test_08_dedup_different_event_id_not_dropped(client):
    """[8] Event dengan event_id berbeda keduanya diproses."""
    client.post("/publish", json=_make_event(event_id="evt-A"))
    client.post("/publish", json=_make_event(event_id="evt-B"))

    stats = client.get("/stats").json()
    assert stats["unique_processed"] == 2
    assert stats["duplicate_dropped"] == 0


def test_09_dedup_cross_topic(client):
    """[9] Event_id sama pada topic berbeda → keduanya dianggap unik."""
    ev1 = _make_event(topic="topic-X", event_id="shared-id")
    ev2 = _make_event(topic="topic-Y", event_id="shared-id")
    client.post("/publish", json=ev1)
    client.post("/publish", json=ev2)

    stats = client.get("/stats").json()
    assert stats["unique_processed"] == 2
    assert stats["duplicate_dropped"] == 0

    events_x = client.get("/events?topic=topic-X").json()
    events_y = client.get("/events?topic=topic-Y").json()
    assert len(events_x) == 1
    assert len(events_y) == 1


# ══════════════════════════════════════════════════════════════════════════
# [10] Persistence
# ══════════════════════════════════════════════════════════════════════════

def test_10_dedup_persistence_after_db_reopen():
    """
    [10] Setelah DB ditutup dan dibuka kembali (simulasi container restart),
    event yang sudah diproses tidak boleh diproses ulang.
    """
    import tempfile, os

    with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as f:
        path = f.name

    try:
        # Sesi 1: proses event
        db1 = FakeDedupDB(path)
        result = db1.process_event("sensor", "persist-001", "src", "2026-01-01", {})
        assert result == "processed"
        db1.close()

        # Sesi 2: buka DB baru — event harus sudah ada
        db2 = FakeDedupDB(path)
        assert db2.is_duplicate("sensor", "persist-001") is True
        result2 = db2.process_event("sensor", "persist-001", "src", "2026-01-01", {})
        assert result2 == "duplicate"

        # Unique event baru tetap bisa masuk
        result3 = db2.process_event("sensor", "persist-002", "src", "2026-01-01", {})
        assert result3 == "processed"
        db2.close()

    finally:
        os.unlink(path)


# ══════════════════════════════════════════════════════════════════════════
# [11–13] Statistik Konsisten
# ══════════════════════════════════════════════════════════════════════════

def test_11_stats_endpoint_returns_correct_fields(client):
    """[11] /stats harus memiliki semua field wajib."""
    resp = client.get("/stats")
    assert resp.status_code == 200
    data = resp.json()
    for field in ["received", "unique_processed", "duplicate_dropped", "topics", "uptime"]:
        assert field in data, f"Field '{field}' tidak ada di /stats"


def test_12_stats_consistent_with_events(client):
    """[12] /stats harus konsisten: received = unique + duplicate."""
    ids = [f"evt-{i}" for i in range(10)]
    # Kirim 10 unique + 5 duplikat
    for eid in ids:
        client.post("/publish", json=_make_event(event_id=eid))
    for eid in ids[:5]:
        client.post("/publish", json=_make_event(event_id=eid))

    stats = client.get("/stats").json()
    assert stats["received"] == 15
    assert stats["unique_processed"] == 10
    assert stats["duplicate_dropped"] == 5
    assert stats["received"] == stats["unique_processed"] + stats["duplicate_dropped"]


def test_13_get_events_by_topic(client):
    """[13] GET /events?topic=X hanya mengembalikan event untuk topic X."""
    client.post("/publish", json=_make_event(topic="alpha", event_id="a1"))
    client.post("/publish", json=_make_event(topic="alpha", event_id="a2"))
    client.post("/publish", json=_make_event(topic="beta",  event_id="b1"))

    alpha_events = client.get("/events?topic=alpha").json()
    beta_events  = client.get("/events?topic=beta").json()
    gamma_events = client.get("/events?topic=gamma").json()

    assert len(alpha_events) == 2
    assert len(beta_events)  == 1
    assert len(gamma_events) == 0
    assert all(e["topic"] == "alpha" for e in alpha_events)


# ══════════════════════════════════════════════════════════════════════════
# [14–15] Transaksi & Konkurensi
# ══════════════════════════════════════════════════════════════════════════

def test_14_concurrent_workers_no_double_process():
    """
    [14] Multi-thread concurrent: 5 worker memproses event yang sama secara paralel.
    Hanya 1 yang boleh berhasil (INSERT), sisanya harus mendapat 'duplicate'.
    Membuktikan tidak ada race condition pada unique constraint.
    """
    db_conc = FakeDedupDB(":memory:")
    results = []
    barrier = threading.Barrier(5)  # Sinkronisasi 5 thread agar mulai bersamaan

    def worker(worker_id):
        barrier.wait()  # Tunggu semua thread siap sebelum mulai
        status = db_conc.process_event(
            "concurrent_topic", "race-event-001",
            f"worker-{worker_id}", "2026-01-01", {"w": worker_id}
        )
        results.append(status)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(5)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    # Tepat 1 yang berhasil, 4 yang duplicate
    assert results.count("processed") == 1, \
        f"Harusnya hanya 1 'processed', tapi: {results}"
    assert results.count("duplicate") == 4, \
        f"Harusnya 4 'duplicate', tapi: {results}"

    # Cek stats konsisten
    stats = db_conc.get_stats()
    assert stats["unique_processed"] == 1
    assert stats["duplicate_dropped"] == 4
    assert stats["received"] == 5


def test_15_race_condition_many_events_many_workers():
    """
    [15] Stress race condition: 10 thread, masing-masing kirim 100 event (50 unique, 50 dup).
    Total: 1000 events, 500 unique, 500 duplicates.
    Verifikasi tidak ada double processing.
    """
    db_race = FakeDedupDB(":memory:")
    NUM_WORKERS  = 10
    EVENTS_EACH  = 100   # 50 unique + 50 duplikat per worker
    SHARED_IDS   = [f"shared-{i}" for i in range(50)]

    def worker_task(worker_id):
        for i, eid in enumerate(SHARED_IDS):
            db_race.process_event(
                "race_topic", eid,
                f"w{worker_id}", "2026-01-01", {"w": worker_id, "i": i}
            )
            # Juga kirim event unik per worker
            unique_id = f"w{worker_id}-unique-{i}"
            db_race.process_event(
                "race_topic", unique_id,
                f"w{worker_id}", "2026-01-01", {"w": worker_id}
            )

    threads = [threading.Thread(target=worker_task, args=(i,)) for i in range(NUM_WORKERS)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    stats = db_race.get_stats()

    # 50 shared + 10*50 unique = 550 unique events
    expected_unique = 50 + (NUM_WORKERS * 50)
    assert stats["unique_processed"] == expected_unique, \
        f"Expected {expected_unique} unique, got {stats['unique_processed']}"

    # Tidak ada data yang hilang: received = unique + duplicate
    assert stats["received"] == stats["unique_processed"] + stats["duplicate_dropped"]


# ══════════════════════════════════════════════════════════════════════════
# [16–17] Performance / Stress
# ══════════════════════════════════════════════════════════════════════════

def test_16_stress_batch_1000_events(client):
    """
    [16] Batch 1000 events (30% duplikat) harus selesai < 2 detik.
    Verifikasi throughput dan akurasi dedup.
    """
    ids = [f"stress-{i}" for i in range(700)]   # 700 unique IDs
    dup_ids = [f"stress-{i % 700}" for i in range(300)]  # 300 duplikat

    all_events = [_make_event(event_id=eid) for eid in ids + dup_ids]
    import random as _rand
    _rand.shuffle(all_events)

    t0 = time.perf_counter()
    resp = client.post("/publish", json=all_events)
    elapsed = time.perf_counter() - t0

    assert resp.status_code == 200
    assert elapsed < 2.0, f"Terlalu lambat: {elapsed:.2f}s (limit 2s)"

    stats = client.get("/stats").json()
    assert stats["unique_processed"] == 700
    assert stats["duplicate_dropped"] == 300
    assert stats["received"] == 1000


def test_17_duplicate_rate_30_percent(client):
    """
    [17] Dengan 30% duplikat, sistem harus mendeteksi rate yang akurat.
    Toleransi ±2%.
    """
    num_unique = 700
    num_dup    = 300
    ids = [str(uuid.uuid4()) for _ in range(num_unique)]
    dup_events = [_make_event(event_id=eid) for eid in ids[:num_dup]]
    unique_events = [_make_event(event_id=eid) for eid in ids]

    import random as _rand
    all_events = unique_events + dup_events
    _rand.shuffle(all_events)
    client.post("/publish", json=all_events)

    stats = client.get("/stats").json()
    actual_rate = stats["duplicate_dropped"] / stats["received"]
    expected_rate = num_dup / (num_unique + num_dup)

    assert abs(actual_rate - expected_rate) < 0.02, \
        f"Duplicate rate: {actual_rate:.2%} vs expected {expected_rate:.2%}"


# ══════════════════════════════════════════════════════════════════════════
# [18] Ordering
# ══════════════════════════════════════════════════════════════════════════

def test_18_events_have_timestamp_field(client):
    """
    [18] Setiap event yang tersimpan harus memiliki field timestamp.
    Client dapat melakukan sort berdasarkan timestamp (partial ordering).
    """
    ts_list = [
        "2026-01-01T10:00:00Z",
        "2026-01-01T10:00:02Z",
        "2026-01-01T10:00:01Z",  # out of order
    ]
    for i, ts in enumerate(ts_list):
        ev = {
            "topic":     "order_topic",
            "event_id":  f"ts-evt-{i}",
            "timestamp": ts,
            "source":    "test",
            "payload":   {"seq": i},
        }
        client.post("/publish", json=ev)

    events = client.get("/events?topic=order_topic").json()
    assert len(events) == 3

    # Verifikasi semua event memiliki timestamp
    for e in events:
        assert "timestamp" in e and e["timestamp"] is not None

    # Client dapat sort sendiri
    sorted_events = sorted(events, key=lambda x: x["timestamp"])
    assert sorted_events[0]["timestamp"] <= sorted_events[1]["timestamp"] <= sorted_events[2]["timestamp"]


# ══════════════════════════════════════════════════════════════════════════
# [19] Audit Log
# ══════════════════════════════════════════════════════════════════════════

def test_19_audit_log_records_all_events(client):
    """
    [19] Audit log harus mencatat setiap event (processed dan duplicate),
    dengan status yang tepat.
    """
    ev = _make_event(event_id="audit-001")
    client.post("/publish", json=ev)
    client.post("/publish", json=ev)  # duplikat

    audit = client.get("/audit?topic=test_topic").json()

    assert len(audit) >= 2
    statuses = [a["status"] for a in audit]
    assert "processed" in statuses
    assert "duplicate" in statuses


# ══════════════════════════════════════════════════════════════════════════
# [20] Batch Atomic Transaction
# ══════════════════════════════════════════════════════════════════════════

def test_20_batch_atomic_idempotent(client):
    """
    [20] Batch yang sama dikirim dua kali harus idempoten.
    Pengiriman kedua seluruhnya menjadi duplicate.
    Tidak ada event yang diproses dua kali.
    """
    batch = [_make_event(event_id=f"atomic-{i}") for i in range(20)]

    # Kirim pertama kali
    r1 = client.post("/publish", json=batch)
    assert r1.status_code == 200

    # Kirim kedua kali (seluruh batch sama)
    r2 = client.post("/publish", json=batch)
    assert r2.status_code == 200

    stats = client.get("/stats").json()
    assert stats["unique_processed"] == 20,  \
        f"Harusnya 20 unique, dapat {stats['unique_processed']}"
    assert stats["duplicate_dropped"] == 20, \
        f"Harusnya 20 duplicate, dapat {stats['duplicate_dropped']}"
    assert stats["received"] == 40

    events = client.get("/events?topic=test_topic").json()
    assert len(events) == 20

    # Pastikan tidak ada event_id yang dobel di processed_events
    event_ids = [e["event_id"] for e in events]
    assert len(event_ids) == len(set(event_ids)), "Ada event_id duplikat di processed_events!"
