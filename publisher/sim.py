"""
sim.py — Publisher Simulator

Mengirimkan event (termasuk duplikat) ke aggregator secara concurrent.
Mendukung:
- Configurable total events, duplicate ratio, batch size, concurrency
- Retry dengan exponential backoff
- ≥ 20.000 event dengan ≥ 30% duplikasi
- Laporan throughput dan duplicate rate

Penggunaan:
    python -m publisher.sim

Environment:
    AGGREGATOR_URL   — URL aggregator (default: http://aggregator:8080)
    TOPIC            — Nama topic (default: sensor)
    SOURCE           — Nama sumber (default: python-publisher)
    TOTAL            — Total event yang dikirim (default: 500)
    DUPLICATE_RATIO  — Rasio duplikat 0.0–1.0 (default: 0.3)
    BATCH_SIZE       — Jumlah event per request batch (default: 100)
    CONCURRENCY      — Jumlah concurrent requests (default: 8)
    MAX_RETRIES      — Retry per batch (default: 3)
"""

import asyncio
import json
import logging
import os
import random
import time
import uuid
from datetime import datetime, timezone
from urllib.error import URLError
from urllib.request import Request, urlopen

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)

# ── Konfigurasi via environment variable ───────────────────────────────────
AGGREGATOR_URL  = os.getenv("AGGREGATOR_URL",  "http://aggregator:8080")
TOPIC           = os.getenv("TOPIC",           "sensor")
SOURCE          = os.getenv("SOURCE",          "python-publisher")
TOTAL           = int(os.getenv("TOTAL",       "500"))
DUPLICATE_RATIO = float(os.getenv("DUPLICATE_RATIO", "0.3"))
BATCH_SIZE      = int(os.getenv("BATCH_SIZE",  "100"))
CONCURRENCY     = int(os.getenv("CONCURRENCY", "8"))
MAX_RETRIES     = int(os.getenv("MAX_RETRIES", "3"))

PUBLISH_URL = f"{AGGREGATOR_URL}/publish"
STATS_URL   = f"{AGGREGATOR_URL}/stats"
HEALTH_URL  = f"{AGGREGATOR_URL}/health"

TOPICS = [TOPIC, f"{TOPIC}.alerts", f"{TOPIC}.metrics", f"{TOPIC}.errors"]


# ── Event generator ────────────────────────────────────────────────────────

def _make_event(event_id: str | None = None, topic: str | None = None) -> dict:
    """Buat satu event dict. Opsional reuse event_id untuk simulasi duplikat."""
    t = topic or random.choice(TOPICS)
    return {
        "topic":     t,
        "event_id":  event_id or str(uuid.uuid4()),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "source":    SOURCE,
        "payload": {
            "value":    round(random.uniform(0, 100), 4),
            "unit":     random.choice(["celsius", "percent", "rpm", "ms"]),
            "node":     f"node-{random.randint(1, 20):02d}",
            "severity": random.choice(["info", "warn", "error"]),
        },
    }


def _generate_events(total: int, dup_ratio: float) -> tuple[list[dict], int]:
    """
    Hasilkan `total` events dengan `dup_ratio` fraksi duplikat.
    Returns: (events_list, num_unique)
    """
    num_unique = max(1, int(total * (1.0 - dup_ratio)))
    num_dup    = total - num_unique

    unique_events = [_make_event(topic=random.choice(TOPICS)) for _ in range(num_unique)]
    dup_events = []
    for _ in range(num_dup):
        orig = random.choice(unique_events)
        dup_events.append(_make_event(event_id=orig["event_id"], topic=orig["topic"]))

    all_events = unique_events + dup_events
    random.shuffle(all_events)
    return all_events, num_unique


# ── HTTP helper ────────────────────────────────────────────────────────────

def _post_batch_sync(batch: list[dict], retries: int = MAX_RETRIES) -> tuple[bool, str]:
    """
    POST batch ke aggregator (sync, dijalankan di thread pool).
    Retry dengan exponential backoff jika gagal.
    """
    data = json.dumps(batch).encode()
    req  = Request(PUBLISH_URL, data=data, headers={"Content-Type": "application/json"})

    for attempt in range(retries):
        try:
            with urlopen(req, timeout=30) as resp:
                body = resp.read().decode()
                if resp.status == 200:
                    return True, body
                return False, f"HTTP {resp.status}: {body}"
        except URLError as exc:
            wait = (2 ** attempt) * 0.5  # exponential backoff: 0.5s, 1s, 2s
            if attempt < retries - 1:
                logger.warning("Batch failed (attempt %d/%d): %s. Retry in %.1fs...",
                               attempt + 1, retries, exc, wait)
                time.sleep(wait)
            else:
                return False, str(exc)
        except Exception as exc:
            return False, str(exc)

    return False, "Max retries exceeded"


async def _send_batch(
    batch: list[dict],
    results: dict,
    sem: asyncio.Semaphore,
) -> None:
    """Kirim satu batch secara asinkron (menggunakan thread pool untuk I/O blocking)."""
    async with sem:
        loop = asyncio.get_running_loop()
        ok, detail = await loop.run_in_executor(None, _post_batch_sync, batch)
        if ok:
            results["ok"] += 1
        else:
            results["fail"] += 1
            logger.warning("  [FAIL] %s", detail)


# ── Health check ───────────────────────────────────────────────────────────

def wait_for_aggregator(retries: int = 30, delay: float = 2.0) -> None:
    """Tunggu sampai aggregator bisa menjawab /health."""
    logger.info("Menunggu aggregator di %s ...", HEALTH_URL)
    for attempt in range(retries):
        try:
            with urlopen(HEALTH_URL, timeout=5) as resp:
                if resp.status == 200:
                    logger.info("Aggregator siap.")
                    return
        except Exception as exc:
            logger.warning("Aggregator belum siap (percobaan %d/%d): %s",
                           attempt + 1, retries, exc)
            time.sleep(delay)
    raise RuntimeError("Aggregator tidak bisa diakses setelah beberapa percobaan.")


# ── Main orchestrator ──────────────────────────────────────────────────────

async def main() -> None:
    print("=" * 60)
    print("  Publisher Simulator — Pub-Sub Log Aggregator")
    print("=" * 60)
    print(f"  AGGREGATOR_URL  = {AGGREGATOR_URL}")
    print(f"  TOPIC           = {TOPIC} (+ 3 variasi)")
    print(f"  TOTAL           = {TOTAL:,}")
    print(f"  DUPLICATE_RATIO = {DUPLICATE_RATIO:.0%}")
    print(f"  BATCH_SIZE      = {BATCH_SIZE}")
    print(f"  CONCURRENCY     = {CONCURRENCY}")
    print(f"  MAX_RETRIES     = {MAX_RETRIES}")
    print()

    # Tunggu aggregator
    wait_for_aggregator()

    # Generate events
    events, num_unique = _generate_events(TOTAL, DUPLICATE_RATIO)
    num_dup = TOTAL - num_unique
    print(f"  Generated {len(events):,} events:")
    print(f"    Unique:     {num_unique:,}")
    print(f"    Duplicates: {num_dup:,} ({DUPLICATE_RATIO:.0%})")
    print()

    # Bagi menjadi batches
    batches = [events[i:i + BATCH_SIZE] for i in range(0, len(events), BATCH_SIZE)]
    print(f"  Mengirim {len(batches)} batch (@{BATCH_SIZE} events, {CONCURRENCY} concurrent)...")

    sem     = asyncio.Semaphore(CONCURRENCY)
    results = {"ok": 0, "fail": 0}

    t0 = time.perf_counter()
    await asyncio.gather(*[_send_batch(b, results, sem) for b in batches])
    elapsed = time.perf_counter() - t0

    print()
    print("=" * 60)
    print(f"  Selesai dalam {elapsed:.3f}s")
    print(f"  Throughput: {len(events) / elapsed:,.0f} events/detik")
    print(f"  Batches OK   : {results['ok']}")
    print(f"  Batches FAIL : {results['fail']}")

    # Tunggu worker selesai memproses (polling /stats)
    print()
    print("  Menunggu worker memproses semua event...")
    await asyncio.sleep(5)  # Beri waktu worker

    try:
        with urlopen(STATS_URL, timeout=10) as resp:
            stats = json.loads(resp.read().decode())
        print()
        print("  === Aggregator /stats ===")
        for k, v in stats.items():
            print(f"    {k}: {v}")
        if stats.get("received", 0) > 0:
            actual_dup_rate = stats.get("duplicate_dropped", 0) / stats["received"]
            print(f"\n  Duplicate rate aktual: {actual_dup_rate:.1%}")
    except Exception as exc:
        print(f"  (Tidak bisa fetch /stats: {exc})")

    print("=" * 60)


if __name__ == "__main__":
    asyncio.run(main())
