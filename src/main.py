from fastapi import FastAPI
from typing import List, Union
import asyncio

from .models import Event
from .queue_worker import queue, consumer, processed_events, dedup
from .stats import stats

app = FastAPI()


@app.on_event("startup")
async def startup():
    asyncio.create_task(consumer())


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.post("/publish")
async def publish(events: Union[Event, List[Event]]):
    if not isinstance(events, list):
        events = [events]

    for event in events:
        await queue.put(event)

    return {"status": "accepted", "count": len(events)}


@app.get("/events")
async def get_events(topic: str):
    return [e for e in processed_events if e["topic"] == topic]


@app.get("/stats")
async def get_stats():
    return {
        "received": dedup.get_stat("received"),
        "unique_processed": dedup.get_stat("unique_processed"),
        "duplicate_dropped": dedup.get_stat("duplicate_dropped"),
        "topics": dedup.get_all_topics(),
        "uptime": stats.uptime(),
    }