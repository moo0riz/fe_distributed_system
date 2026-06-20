"""
db.py — PostgreSQL database layer

Implementasi transaksi ACID dengan:
- Isolation Level: READ COMMITTED (default Postgres)
- Unique constraint (topic, event_id) untuk atomic dedup
- INSERT ... ON CONFLICT DO NOTHING (idempotent upsert)
- Transactional stat updates (UPDATE ... SET count = count + 1)
- Audit log untuk setiap event yang diterima

Desain berdasarkan Bab 8–9 buku Coulouris et al. (2012):
"Distributed Systems: Concepts and Design" (5th ed.).
"""

import os
import time
import logging
import psycopg2
import psycopg2.pool
import psycopg2.extras
from contextlib import contextmanager

logger = logging.getLogger(__name__)

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://user:pass@localhost:5432/db"
)

# Thread-safe connection pool
_pool: psycopg2.pool.ThreadedConnectionPool | None = None


def init_pool(minconn: int = 2, maxconn: int = 20) -> None:
    """Inisialisasi connection pool. Dipanggil saat startup."""
    global _pool
    _pool = psycopg2.pool.ThreadedConnectionPool(
        minconn, maxconn, DATABASE_URL
    )
    logger.info("PostgreSQL connection pool initialized (min=%d, max=%d)", minconn, maxconn)


def get_pool() -> psycopg2.pool.ThreadedConnectionPool:
    global _pool
    if _pool is None:
        init_pool()
    return _pool


@contextmanager
def get_conn():
    """Context manager: ambil koneksi dari pool, kembalikan setelah selesai."""
    pool = get_pool()
    conn = pool.getconn()
    try:
        yield conn
    except Exception:
        conn.rollback()
        raise
    finally:
        pool.putconn(conn)


def create_tables() -> None:
    """
    Buat semua tabel jika belum ada.
    Dipanggil saat startup aggregator dan worker.

    Skema:
    - processed_events: dedup store dengan unique constraint (topic, event_id)
    - stats: counter statistik sistem
    - audit_log: log setiap event yang masuk (untuk observability)
    """
    ddl = """
    -- Tabel dedup store: primary key komposit untuk atomic deduplication
    CREATE TABLE IF NOT EXISTS processed_events (
        id          BIGSERIAL PRIMARY KEY,
        topic       TEXT      NOT NULL,
        event_id    TEXT      NOT NULL,
        source      TEXT      NOT NULL,
        ts          TIMESTAMPTZ NOT NULL,
        payload     JSONB,
        received_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        CONSTRAINT uq_topic_event UNIQUE (topic, event_id)
    );

    -- Index untuk query GET /events?topic=...
    CREATE INDEX IF NOT EXISTS idx_pe_topic ON processed_events (topic);

    -- Tabel statistik sistem (counter transaksional)
    CREATE TABLE IF NOT EXISTS stats (
        key   TEXT PRIMARY KEY,
        value BIGINT NOT NULL DEFAULT 0
    );

    -- Seed initial stats
    INSERT INTO stats (key, value)
    VALUES
        ('received', 0),
        ('unique_processed', 0),
        ('duplicate_dropped', 0)
    ON CONFLICT (key) DO NOTHING;

    -- Audit log: setiap event yang masuk dicatat di sini
    CREATE TABLE IF NOT EXISTS audit_log (
        id          BIGSERIAL PRIMARY KEY,
        topic       TEXT NOT NULL,
        event_id    TEXT NOT NULL,
        source      TEXT,
        status      TEXT NOT NULL,  -- 'processed' | 'duplicate'
        worker_id   TEXT,
        created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );

    CREATE INDEX IF NOT EXISTS idx_audit_topic ON audit_log (topic, created_at DESC);
    """
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(ddl)
        conn.commit()
    logger.info("Database tables created/verified.")


# ── Deduplication & Processing ─────────────────────────────────────────────

def process_event(
    topic: str,
    event_id: str,
    source: str,
    timestamp,
    payload: dict,
    worker_id: str = "worker"
) -> str:
    """
    Proses satu event secara transaksional.

    Menggunakan INSERT ... ON CONFLICT DO NOTHING untuk atomic dedup.
    Seluruh operasi (insert event + update stats + audit log) dalam
    SATU transaksi READ COMMITTED untuk mencegah race condition.

    Returns:
        'processed'  — event baru, berhasil diproses
        'duplicate'  — event sudah pernah diproses, diabaikan
    """
    with get_conn() as conn:
        # Isolation level: READ COMMITTED (default PostgreSQL)
        # Cukup untuk mencegah dirty reads; unique constraint
        # memastikan tidak ada double-insert meski concurrent workers.
        conn.set_isolation_level(
            psycopg2.extensions.ISOLATION_LEVEL_READ_COMMITTED
        )
        try:
            with conn.cursor() as cur:
                # ── 1. Atomic upsert ke processed_events ──────────────────
                cur.execute(
                    """
                    INSERT INTO processed_events
                        (topic, event_id, source, ts, payload)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (topic, event_id) DO NOTHING
                    RETURNING id
                    """,
                    (topic, event_id, source, timestamp,
                     psycopg2.extras.Json(payload))
                )
                row = cur.fetchone()
                is_new = row is not None  # None → conflict (duplicate)

                # ── 2. Update stats secara transaksional ──────────────────
                # UPDATE ... SET value = value + 1 menghindari lost-update
                # karena dilakukan dalam transaksi yang sama
                cur.execute(
                    "UPDATE stats SET value = value + 1 WHERE key = 'received'"
                )
                if is_new:
                    cur.execute(
                        "UPDATE stats SET value = value + 1 "
                        "WHERE key = 'unique_processed'"
                    )
                    status = "processed"
                else:
                    cur.execute(
                        "UPDATE stats SET value = value + 1 "
                        "WHERE key = 'duplicate_dropped'"
                    )
                    status = "duplicate"

                # ── 3. Tulis audit log ─────────────────────────────────────
                cur.execute(
                    """
                    INSERT INTO audit_log (topic, event_id, source, status, worker_id)
                    VALUES (%s, %s, %s, %s, %s)
                    """,
                    (topic, event_id, source, status, worker_id)
                )

            # ── COMMIT seluruh transaksi ────────────────────────────────────
            conn.commit()
            return status

        except Exception as exc:
            conn.rollback()
            logger.error("Transaction failed for event %s/%s: %s", topic, event_id, exc)
            raise


def process_batch(events: list[dict], worker_id: str = "worker") -> dict:
    """
    Proses batch event secara transaksional (batch atomic).

    Seluruh batch commit dalam satu transaksi.
    Jika ada error, seluruh batch di-rollback.
    Event duplikat dalam batch diabaikan via ON CONFLICT DO NOTHING.

    Returns dict dengan counts: processed, duplicate, failed.
    """
    result = {"processed": 0, "duplicate": 0, "failed": 0}
    if not events:
        return result

    with get_conn() as conn:
        conn.set_isolation_level(
            psycopg2.extensions.ISOLATION_LEVEL_READ_COMMITTED
        )
        try:
            with conn.cursor() as cur:
                for ev in events:
                    cur.execute(
                        """
                        INSERT INTO processed_events
                            (topic, event_id, source, ts, payload)
                        VALUES (%s, %s, %s, %s, %s)
                        ON CONFLICT (topic, event_id) DO NOTHING
                        RETURNING id
                        """,
                        (ev["topic"], ev["event_id"], ev["source"],
                         ev["timestamp"], psycopg2.extras.Json(ev["payload"]))
                    )
                    row = cur.fetchone()
                    if row:
                        result["processed"] += 1
                        status = "processed"
                    else:
                        result["duplicate"] += 1
                        status = "duplicate"

                    # Audit log per event
                    cur.execute(
                        "INSERT INTO audit_log (topic, event_id, source, status, worker_id) "
                        "VALUES (%s, %s, %s, %s, %s)",
                        (ev["topic"], ev["event_id"], ev.get("source", ""), status, worker_id)
                    )

                # Update stats sekali setelah batch
                if result["processed"] > 0:
                    cur.execute(
                        "UPDATE stats SET value = value + %s WHERE key = 'unique_processed'",
                        (result["processed"],)
                    )
                if result["duplicate"] > 0:
                    cur.execute(
                        "UPDATE stats SET value = value + %s WHERE key = 'duplicate_dropped'",
                        (result["duplicate"],)
                    )
                total = result["processed"] + result["duplicate"]
                if total > 0:
                    cur.execute(
                        "UPDATE stats SET value = value + %s WHERE key = 'received'",
                        (total,)
                    )

            conn.commit()
        except Exception as exc:
            conn.rollback()
            logger.error("Batch transaction failed: %s", exc)
            result["failed"] = len(events)
            raise

    return result


# ── Query helpers ──────────────────────────────────────────────────────────

def get_events(topic: str, limit: int = 1000) -> list[dict]:
    """Ambil event unik yang sudah diproses untuk topic tertentu."""
    with get_conn() as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(
                """
                SELECT topic, event_id, source, ts AS "timestamp", payload
                FROM processed_events
                WHERE topic = %s
                ORDER BY received_at DESC
                LIMIT %s
                """,
                (topic, limit)
            )
            rows = cur.fetchall()
    return [dict(r) for r in rows]


def get_stats() -> dict:
    """Ambil statistik sistem dari Postgres."""
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT key, value FROM stats")
            rows = cur.fetchall()
            cur.execute("SELECT DISTINCT topic FROM processed_events")
            topics = [r[0] for r in cur.fetchall()]
    stats_dict = {k: v for k, v in rows}
    return {
        "received": stats_dict.get("received", 0),
        "unique_processed": stats_dict.get("unique_processed", 0),
        "duplicate_dropped": stats_dict.get("duplicate_dropped", 0),
        "topics": topics,
    }


def is_duplicate(topic: str, event_id: str) -> bool:
    """Cek apakah event sudah pernah diproses (untuk testing)."""
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT 1 FROM processed_events WHERE topic=%s AND event_id=%s",
                (topic, event_id)
            )
            return cur.fetchone() is not None


def get_audit_log(topic: str | None = None, limit: int = 100) -> list[dict]:
    """Ambil audit log (opsional filter per topic)."""
    with get_conn() as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            if topic:
                cur.execute(
                    "SELECT * FROM audit_log WHERE topic=%s ORDER BY created_at DESC LIMIT %s",
                    (topic, limit)
                )
            else:
                cur.execute(
                    "SELECT * FROM audit_log ORDER BY created_at DESC LIMIT %s",
                    (limit,)
                )
            return [dict(r) for r in cur.fetchall()]


def reset_stats() -> None:
    """Reset semua stats ke 0 (hanya untuk testing)."""
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("UPDATE stats SET value = 0")
            cur.execute("DELETE FROM processed_events")
            cur.execute("DELETE FROM audit_log")
        conn.commit()


def wait_for_db(retries: int = 30, delay: float = 2.0) -> None:
    """Tunggu sampai PostgreSQL siap menerima koneksi."""
    for attempt in range(retries):
        try:
            with get_conn() as conn:
                conn.cursor().execute("SELECT 1")
            logger.info("PostgreSQL is ready.")
            return
        except Exception as exc:
            logger.warning("DB not ready (attempt %d/%d): %s", attempt + 1, retries, exc)
            time.sleep(delay)
    raise RuntimeError("PostgreSQL tidak bisa dikoneksi setelah beberapa percobaan.")
