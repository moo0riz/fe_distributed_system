
import asyncio
import os
import random
import time
import uuid
from datetime import datetime, timezone
from urllib.request import urlopen, Request
import json


# ── configuration ──────────────────────────────────────────────────────────

AGGREGATOR_URL = os.getenv("AGGREGATOR_URL", "http://aggregator:8080")
TOPIC = os.getenv("TOPIC", "sensor")
SOURCE = os.getenv("SOURCE", "python-publisher")
TOTAL = int(os.getenv("TOTAL", "200"))
DUPLICATE_RATIO = float(os.getenv("DUPLICATE_RATIO", "0.2"))
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "200"))
CONCURRENCY = int(os.getenv("CONCURRENCY", "4"))

PUBLISH_URL = f"{AGGREGATOR_URL}/publish"
STATS_URL = f"{AGGREGATOR_URL}/stats"


# ── helpers ────────────────────────────────────────────────────────────────

def _make_event(event_id: str | None = None) -> dict:
    """Return a single event dict, optionally reusing an existing event_id for duplication."""
    return {
        "topic": TOPIC,
        "event_id": event_id or str(uuid.uuid4()),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "source": SOURCE,
        "payload": {"value": round(random.uniform(0, 100), 2)},
    }


def _generate_events() -> list[dict]:
    """Generate TOTAL events with the configured DUPLICATE_RATIO."""
    num_unique = int(TOTAL * (1 - DUPLICATE_RATIO))
    num_dup = TOTAL - num_unique

    unique_events = [_make_event() for _ in range(num_unique)]
    dup_events = [
        _make_event(event_id=random.choice(unique_events)["event_id"])
        for _ in range(num_dup)
    ]

    all_events = unique_events + dup_events
    random.shuffle(all_events)
    return all_events


def _post_batch(batch: list[dict]) -> tuple[bool, str]:
    """Synchronously POST a batch of events. Returns (success, detail)."""
    data = json.dumps(batch).encode()
    req = Request(PUBLISH_URL, data=data, headers={"Content-Type": "application/json"})
    try:
        with urlopen(req, timeout=30) as resp:
            body = resp.read().decode()
            return resp.status == 200, body
    except Exception as exc:
        return False, str(exc)


# ── main async orchestrator ───────────────────────────────────────────────

async def _send_batch(batch: list[dict], results: dict):
    """Send one batch in a thread (urllib is blocking)."""
    loop = asyncio.get_event_loop()
    ok, detail = await loop.run_in_executor(None, _post_batch, batch)
    if ok:
        results["ok"] += 1
    else:
        results["fail"] += 1
        print(f"  [FAIL] {detail}")


async def main():
    print(f"=== Publisher Simulator ===")
    print(f"  AGGREGATOR_URL  = {AGGREGATOR_URL}")
    print(f"  TOPIC           = {TOPIC}")
    print(f"  TOTAL           = {TOTAL}")
    print(f"  DUPLICATE_RATIO = {DUPLICATE_RATIO}")
    print(f"  BATCH_SIZE      = {BATCH_SIZE}")
    print(f"  CONCURRENCY     = {CONCURRENCY}")
    print()

    events = _generate_events()
    batches = [events[i : i + BATCH_SIZE] for i in range(0, len(events), BATCH_SIZE)]
    print(f"  Generated {len(events)} events in {len(batches)} batch(es)")

    results: dict = {"ok": 0, "fail": 0}
    sem = asyncio.Semaphore(CONCURRENCY)

    async def _guarded(batch):
        async with sem:
            await _send_batch(batch, results)

    t0 = time.perf_counter()
    await asyncio.gather(*[_guarded(b) for b in batches])
    elapsed = time.perf_counter() - t0

    print()
    print(f"  Done in {elapsed:.3f}s")
    print(f"  Requests OK   : {results['ok']}")
    print(f"  Requests FAIL : {results['fail']}")

    # Fetch and display aggregator stats
    try:
        with urlopen(STATS_URL, timeout=10) as resp:
            stats = json.loads(resp.read().decode())
        print()
        print("  Aggregator /stats snapshot:")
        for k, v in stats.items():
            print(f"    {k}: {v}")
    except Exception as exc:
        print(f"  (could not fetch /stats: {exc})")


if __name__ == "__main__":
    asyncio.run(main())
