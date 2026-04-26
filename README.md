# UTS Event Aggregator (FastAPI + asyncio + SQLite Dedup)

## Overview
Layanan ini bertindak sebagai **event aggregator**:

- Menerima event via HTTP `POST /publish` (single atau batch)
- Melakukan validasi skema event
- Mengantrikan event ke **internal in-memory queue** (`asyncio.Queue`)
- Worker/consumer memproses event dan menerapkan **idempotency/dedup** berbasis `(topic, event_id)`
- Dedup store **persisten** menggunakan **SQLite (local-only)** sehingga setelah restart container event yang sama tidak diproses ulang

## Event Schema (minimal)
```json
{
  "topic": "string",
  "event_id": "string-unik",
  "timestamp": "ISO8601",
  "source": "string",
  "payload": {}
}
```

## Endpoints
- `POST /publish`
  - Body bisa **single event** atau **array of event**
  - Response: `{ "status": "accepted", "count": <n> }`
  - Jika skema tidak valid: `422 Unprocessable Entity`

- `GET /events?topic=...`
  - Mengembalikan daftar event **unik** yang telah diproses (filter by `topic`)

- `GET /stats`
  - Mengembalikan:
    - `received`: total event yang diterima consumer (termasuk duplikat)
    - `unique_processed`: total event unik yang diproses
    - `duplicate_dropped`: total event duplikat yang dibuang
    - `topics`: daftar topic yang pernah diterima
    - `uptime`: uptime service (detik, float)

- `GET /health`
  - Health check untuk Docker/Compose: `{ "status": "ok" }`

## Directory Structure
```
project/
├── src/
│   ├── main.py            # FastAPI app
│   ├── models.py          # Pydantic Event model
│   ├── queue_worker.py    # asyncio queue + consumer
│   ├── dedup_store.py     # SQLite dedup store (persisten)
│   ├── stats.py           # runtime stats
│   └── publisher_sim.py   # publisher simulator (Python, no cargo)
├── tests/
│   └── test_aggregator.py # unit tests (pytest)
├── requirements.txt
├── Dockerfile
├── docker-compose.yml     # distributed demo (opsional/bonus)
├── report.md              # laporan desain
└── scripts/
    ├── publisher.sh
    └── send_events.sh
```

## Run (sesuai ketentuan)
> Port default: **8080**

### Build
```bash
docker build -t uts-aggregator .
```

### Run
```bash
docker run -p 8080:8080 uts-aggregator
```

## Docker Compose Distributed Demo (Opsional / +10%, TANPA cargo)
Compose menjalankan 2 service dalam jaringan internal:
- `aggregator` (FastAPI)
- `publisher` (Python publisher simulator: `python -m src.publisher_sim`)

### 1) Start (compose)
```bash
docker build -t uts-aggregator .
docker compose up -d --build
```

### 2) Health check
```bash
curl -s http://localhost:8080/health
```

### 3) Kirim 200 event, duplikasi 20% (default)
Publisher akan mencetak ringkasan: total, duplicate_ratio, waktu eksekusi, jumlah request ok/gagal, dan snapshot `/stats`.

```bash
docker compose run --rm \
  -e TOTAL=200 \
  -e DUPLICATE_RATIO=0.2 \
  publisher
```

### 4) Kirim 5000 event, duplikasi 20% (minimum requirement)
```bash
docker compose run --rm \
  -e TOTAL=5000 \
  -e DUPLICATE_RATIO=0.2 \
  -e BATCH_SIZE=250 \
  -e CONCURRENCY=8 \
  publisher
```

### 5) Kirim 5000 event, duplikasi 50% (rasio berbeda)
```bash
docker compose run --rm \
  -e TOTAL=5000 \
  -e DUPLICATE_RATIO=0.5 \
  -e BATCH_SIZE=250 \
  -e CONCURRENCY=8 \
  publisher
```

### 6) Lihat snapshot stats kapan saja
```bash
curl -s http://localhost:8080/stats
```

### 7) Stop
```bash
docker compose down
```

> Compose menggunakan volume `aggregator_data` agar file dedup SQLite pada `/tmp` tidak hilang saat container aggregator direstart.

## Local Development (macOS / zsh)
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
uvicorn src.main:app --host 0.0.0.0 --port 8080
```

## Run Tests
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
PYTHONPATH=. pytest -q
```

## Video Demo (YouTube)
- Link: **PASTE_LINK_YOUTUBE_PUBLIC_DI_SINI**

## Report
Lihat `report.md` untuk penjelasan desain: dedup/idempotency, ordering, reliability, dan catatan performa.
# uts-aggregation-distributed-system
# uts-aggregation-distributed-system
# moo0riz-uts-aggregation
# moo0riz-uts-aggregation
# moo0riz-uts-aggregation
# moo0riz-uts-aggregation
# moo0riz-uts-aggregation
# moo0riz-uts-aggregation
