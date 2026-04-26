# UTS Sistem Terdistribusi — Event Aggregator

**Nama:** Mohammad Rizky Kurniadinata
**NIM:** 11231044
**Mata Kuliah:** Sistem Terdistribusi dan Parallel (UTS)

---

## Deskripsi Singkat

Layanan **Event Aggregator** berbasis FastAPI yang menerima event dari satu atau lebih publisher, melakukan deduplikasi idempoten menggunakan SQLite persisten, dan menyediakan endpoint query untuk melihat event yang telah diproses beserta statistik sistem.

Sistem dijalankan sepenuhnya di dalam **Docker container** dan dapat di-scale menggunakan **Docker Compose** untuk skenario multi-service (aggregator + publisher simulator).

---

## Asumsi

| # | Asumsi |
|---|--------|
| 1 | Setiap event memiliki kombinasi `(topic, event_id)` yang unik. Jika kombinasi tersebut sudah pernah diterima, event dianggap **duplikat** dan di-drop. |
| 2 | Ordering dipertahankan secara **best-effort** melalui `asyncio.Queue` (FIFO). Tidak ada jaminan total-order lintas publisher konkuren. |
| 3 | Dedup store menggunakan **SQLite lokal** (bukan database terdistribusi). Ini cukup untuk single-node deployment sesuai scope UTS. |
| 4 | Publisher simulator berjalan sebagai container terpisah dan berkomunikasi ke aggregator via HTTP melalui Docker network. |
| 5 | Data dedup persisten di volume Docker (`aggregator_data`), sehingga restart container tidak menghilangkan state deduplikasi. |
| 6 | Validasi skema event menggunakan **Pydantic**. Event yang tidak memenuhi skema akan ditolak dengan HTTP `422`. |
| 7 | Sistem dirancang untuk **single-node** (1 instance aggregator). Horizontal scaling memerlukan shared dedup store (e.g., Redis/PostgreSQL) yang di luar scope tugas ini. |

---

## Event Schema

```json
{
  "topic": "string",
  "event_id": "string (UUID unik)",
  "timestamp": "ISO 8601 datetime",
  "source": "string",
  "payload": { "key": "value" }
}
```

---

## Endpoints

### `POST /publish`

Menerima satu event atau array of events untuk diproses.

- **Request Body:** single `Event` atau `List[Event]`
- **Response:** `{ "status": "accepted", "count": <n> }`
- **Error:** `422 Unprocessable Entity` jika skema tidak valid

**Contoh (single):**
```bash
curl -X POST http://localhost:8080/publish \
  -H "Content-Type: application/json" \
  -d '{
    "topic": "sensor",
    "event_id": "evt-001",
    "timestamp": "2026-04-26T10:00:00Z",
    "source": "node-a",
    "payload": {"temperature": 27.5}
  }'
```

**Contoh (batch):**
```bash
curl -X POST http://localhost:8080/publish \
  -H "Content-Type: application/json" \
  -d '[
    {"topic":"sensor","event_id":"evt-001","timestamp":"2026-04-26T10:00:00Z","source":"node-a","payload":{"temp":27.5}},
    {"topic":"sensor","event_id":"evt-002","timestamp":"2026-04-26T10:00:01Z","source":"node-b","payload":{"temp":28.1}}
  ]'
```

### `GET /events?topic=<topic>`

Mengembalikan daftar event **unik** yang telah berhasil diproses, difilter berdasarkan `topic`.

- **Query Parameter:** `topic` (wajib)
- **Response:** `List[Event]`

```bash
curl http://localhost:8080/events?topic=sensor
```

### `GET /stats`

Mengembalikan statistik agregasi sistem.

- **Response:**
  ```json
  {
    "received": 200,
    "unique_processed": 160,
    "duplicate_dropped": 40,
    "topics": ["sensor"],
    "uptime": 42.17
  }
  ```

| Field | Keterangan |
|-------|-----------|
| `received` | Total event yang diterima consumer (termasuk duplikat) |
| `unique_processed` | Total event unik yang berhasil diproses |
| `duplicate_dropped` | Total event duplikat yang dibuang |
| `topics` | Daftar topic yang pernah diterima |
| `uptime` | Uptime service dalam detik |

### `GET /health`

Health check endpoint untuk Docker/Compose.

- **Response:** `{ "status": "ok" }`

---

## Struktur Proyek

```
project/
├── src/
│   ├── __init__.py          # Package marker
│   ├── main.py              # FastAPI app + endpoint definitions
│   ├── models.py            # Pydantic Event model
│   ├── queue_worker.py      # asyncio.Queue + consumer worker
│   ├── dedup_store.py       # SQLite-based persistent dedup store
│   ├── stats.py             # Runtime statistics (uptime)
│   └── publisher_sim.py     # Publisher simulator (Python)
├── tests/
│   └── test_aggregator.py   # Unit tests (pytest)
├── scripts/
│   └── send_events.sh       # Helper script
├── requirements.txt         # Python dependencies
├── Dockerfile               # Container image definition
├── docker-compose.yml       # Multi-service orchestration
├── README.md                # Dokumentasi ini
└── report.md                # Laporan desain (Bab 1–7)
```

---

## Cara Build & Run

> **Prasyarat:** Docker dan Docker Compose terinstal.
> **Port default:** `8080`

### 1. Build Docker Image

```bash
docker build -t uts-aggregator .
```

### 2. Run (Single Container)

```bash
docker run -p 8080:8080 uts-aggregator
```

Service akan tersedia di `http://localhost:8080`.

### 3. Run dengan Docker Compose (Aggregator + Publisher)

```bash
docker compose up -d --build
```

Compose akan menjalankan dua service:

| Service | Deskripsi |
|---------|-----------|
| `aggregator` | FastAPI event aggregator (port 8080) |
| `publisher` | Python publisher simulator |

### 4. Kirim Event via Publisher Simulator

**200 event, 20% duplikat (default):**
```bash
docker compose run --rm publisher
```

**5000 event, 20% duplikat:**
```bash
docker compose run --rm \
  -e TOTAL=5000 \
  -e DUPLICATE_RATIO=0.2 \
  -e BATCH_SIZE=250 \
  -e CONCURRENCY=8 \
  publisher
```

**5000 event, 50% duplikat:**
```bash
docker compose run --rm \
  -e TOTAL=5000 \
  -e DUPLICATE_RATIO=0.5 \
  -e BATCH_SIZE=250 \
  -e CONCURRENCY=8 \
  publisher
```

### 5. Cek Stats

```bash
curl -s http://localhost:8080/stats | python3 -m json.tool
```

### 6. Stop

```bash
docker compose down
```

> **Catatan:** Compose menggunakan volume `aggregator_data` agar file dedup SQLite tidak hilang saat container di-restart.

---

## Local Development (tanpa Docker)

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
uvicorn src.main:app --host 0.0.0.0 --port 8080
```

---

## Run Tests

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
PYTHONPATH=. pytest -q
```

---

## Video Demo (YouTube)

> **Link:** **https://youtu.be/gWdkHKbNF6Y**
>
> Durasi: 5–8 menit. Mencakup: build, run, kirim event, cek stats, demo deduplikasi.

---

## Laporan Desain

Lihat [`report.md`](report.md) untuk penjelasan desain lengkap yang dihubungkan ke materi Bab 1–7 Sistem Terdistribusi beserta sitasi.
# distributed-system-event-aggregator
