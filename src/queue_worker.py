import asyncio

from .dedup_store import DedupStore
from .stats import stats

# In-memory queue (internal)
queue: asyncio.Queue = asyncio.Queue()

# Persistent dedup store (SQLite)
dedup = DedupStore()

# Store processed unique events in memory (for GET /events)
processed_events = []


async def consumer():
    while True:
        event = await queue.get()
        try:
            stats.topics.add(event.topic)

            # Persistent counter: total received
            dedup.increment_stat("received")

            # Atomic dedup: insert key once; duplicates are ignored
            inserted = dedup.save(event.topic, event.event_id)
            if not inserted:
                dedup.increment_stat("duplicate_dropped")
                print(f"[DUPLICATE] topic={event.topic} event_id={event.event_id}")
            else:
                processed_events.append(event.model_dump())
                dedup.increment_stat("unique_processed")
                print(f"[PROCESSED] topic={event.topic} event_id={event.event_id}")
        finally:
            queue.task_done()