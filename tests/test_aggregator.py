import pytest
import time
from fastapi.testclient import TestClient

import os
import pathlib

TEST_DB_PATH = pathlib.Path("/tmp/test_dedup.db")
os.environ["DEDUP_DB_PATH"] = str(TEST_DB_PATH)


@pytest.fixture(autouse=True)
def setup_teardown():
    # refresh DB setiap tes
    if TEST_DB_PATH.exists():
        os.remove(TEST_DB_PATH)

    # reload module agar dedup pakai DB test
    import importlib
    import src.queue_worker as queue_worker

    importlib.reload(queue_worker)

    # reload app agar referensi module konsisten
    import src.main as main

    importlib.reload(main)

    # reset stats
    from src.stats import stats

    stats.received = 0
    stats.unique_processed = 0
    stats.duplicate_dropped = 0
    stats.topics = set()

    queue_worker.processed_events.clear()
    queue_worker.reset_queue()

    yield

    if TEST_DB_PATH.exists():
        os.remove(TEST_DB_PATH)


def test_dedup_persistence():
    from src.dedup_store import DedupStore

    store = DedupStore(db_path=TEST_DB_PATH)
    assert store.save("test_topic", "event_1") is True
    assert store.save("test_topic", "event_1") is False
    store.conn.close()

    store2 = DedupStore(db_path=TEST_DB_PATH)
    assert store2.is_duplicate("test_topic", "event_1") is True
    assert store2.save("test_topic", "event_1") is False
    assert store2.save("test_topic", "event_2") is True
    store2.conn.close()


def test_event_schema_validation():
    from src.main import app

    with TestClient(app) as client:
        bad_data = {"topic": "topic_test"}
        response = client.post("/publish", json=bad_data)
        assert response.status_code == 422


def test_api_publish_and_dedup_sync():
    from src.main import app

    with TestClient(app) as client:
        event_data = {
            "topic": "topic_test",
            "event_id": "evt_001",
            "timestamp": "2023-10-01T10:00:00Z",
            "source": "tester",
            "payload": {"key": "value"},
        }

        assert client.post("/publish", json=event_data).status_code == 200
        assert client.post("/publish", json=event_data).status_code == 200

        # tunggu consumer memproses
        for _ in range(80):
            data = client.get("/stats").json()
            if data["unique_processed"] >= 1 and data["received"] >= 2:
                break
            time.sleep(0.05)

        data = client.get("/stats").json()
        assert data["received"] == 2
        assert data["unique_processed"] == 1
        assert data["duplicate_dropped"] == 1

        events = client.get("/events?topic=topic_test").json()
        assert len(events) == 1
        assert events[0]["event_id"] == "evt_001"


def test_stress_small_sync():
    from src.main import app

    with TestClient(app) as client:
        batch = []
        for i in range(100):
            evt_id = f"evt_{i - (i % 2)}"
            batch.append(
                {
                    "topic": "stress_topic",
                    "event_id": evt_id,
                    "timestamp": "2023-10-01T10:00:00Z",
                    "source": "stress_tester",
                    "payload": {"idx": i},
                }
            )

        start = time.time()
        resp = client.post("/publish", json=batch)
        end = time.time()

        assert resp.status_code == 200
        assert end - start < 1.0

        for _ in range(120):
            events = client.get("/events?topic=stress_topic").json()
            if len(events) >= 50:
                break
            time.sleep(0.05)

        events = client.get("/events?topic=stress_topic").json()
        assert len(events) == 50
