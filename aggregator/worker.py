"""
worker.py — Multi-worker consumer dari Redis

Setiap worker instance:
1. BLPOP dari Redis list "events" (blocking, timeout 1s)
2. Proses event dalam transaksi PostgreSQL:
   - INSERT ... ON CONFLICT DO NOTHING (atomic dedup)
   - UPDATE stats (transaksional, bebas lost-update)
   - INSERT audit_log
3. Log hasil: [PROCESSED] atau [DUPLICATE]

Konkurensi:
- Beberapa instance worker berjalan paralel (via Docker replicas atau threading)
- Keamanan dijamin oleh unique constraint PostgreSQL + transaksi READ COMMITTED
- Tidak ada double-processing meski concurrent workers menerima event yang sama

Bukti bebas race condition:
- Jika dua worker menerima event dengan event_id yang sama,
  salah satu akan mendapat INSERT berhasil, yang lain ON CONFLICT → DO NOTHING
- Semua terjadi dalam satu transaksi atomik per event

Jalankan:
    python -m worker
"""

import os
import sys
import time
import signal
import socket
import logging
import json
import redis

from . import db

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)

REDIS_URL       = os.getenv("REDIS_URL", "redis://localhost:6379")
REDIS_LIST      = "events"
WORKER_THREADS  = int(os.getenv("WORKER_THREADS", "1"))
POLL_TIMEOUT    = 1   # detik; BLPOP timeout


def run_worker(worker_id: str) -> None:
    """
    Loop utama satu worker instance.
    Menggunakan BLPOP agar tidak busy-wait saat queue kosong.
    """
    logger.info("Worker %s started. Connecting to Redis: %s", worker_id, REDIS_URL)
    r = redis.from_url(REDIS_URL, decode_responses=True)

    # Pastikan DB siap
    db.wait_for_db(retries=20, delay=2.0)
    db.init_pool()
    db.create_tables()

    running = True

    def _stop(sig, frame):
        nonlocal running
        logger.info("Worker %s received signal %s, shutting down...", worker_id, sig)
        running = False

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    logger.info("Worker %s ready, listening on Redis list '%s'", worker_id, REDIS_LIST)

    while running:
        try:
            # BLPOP: blok sampai ada item atau timeout
            item = r.blpop(REDIS_LIST, timeout=POLL_TIMEOUT)
            if item is None:
                # Timeout — cek ulang `running` flag
                continue

            _, raw = item
            ev = json.loads(raw)

            topic    = ev.get("topic", "")
            event_id = ev.get("event_id", "")
            source   = ev.get("source", "unknown")
            ts       = ev.get("timestamp")
            payload  = ev.get("payload", {})

            # Proses dalam transaksi PostgreSQL
            status = db.process_event(
                topic=topic,
                event_id=event_id,
                source=source,
                timestamp=ts,
                payload=payload,
                worker_id=worker_id,
            )

            if status == "processed":
                logger.info(
                    "[PROCESSED] worker=%s topic=%s event_id=%s",
                    worker_id, topic, event_id
                )
            else:
                logger.info(
                    "[DUPLICATE] worker=%s topic=%s event_id=%s (dropped)",
                    worker_id, topic, event_id
                )

        except json.JSONDecodeError as exc:
            logger.error("Worker %s: invalid JSON in queue: %s", worker_id, exc)
        except Exception as exc:
            logger.error("Worker %s: error processing event: %s", worker_id, exc, exc_info=True)
            time.sleep(1)  # backoff singkat sebelum retry

    logger.info("Worker %s stopped.", worker_id)


def main():
    """
    Entry point untuk satu worker container.
    Worker ID diambil dari hostname (unik per container di Compose).
    """
    worker_id = socket.gethostname()
    run_worker(worker_id)


if __name__ == "__main__":
    main()
