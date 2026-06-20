# UAS Sistem Terdistribusi — Event Aggregator

**Nama:** Mohammad Rizky Kurniadinata
**NIM:** 11231044
**Mata Kuliah:** Sistem Terdistribusi dan Parallel (UAS)

---

## Deskripsi Singkat

Sistem **Pub-Sub Log Aggregator Terdistribusi** berbasis arsitektur multi-service (FastAPI, Redis, PostgreSQL). Sistem ini menerima event log dari publisher, memasukkannya ke dalam antrean (Redis), dan diproses oleh worker concurrent untuk memastikan deduplikasi yang kuat. Sistem menjamin **idempotency**, **deduplication** persisten, serta **transaksi/kontrol konkurensi** untuk mencegah race condition (sesuai Bab 8–9).

Seluruh sistem berjalan secara terisolasi di dalam **Docker Compose** network.

---

## Arsitektur Layanan

```text
Publisher ──HTTP POST──► Aggregator API ──RPUSH──► Redis (Broker)
                                                        │
                                                        ▼
PostgreSQL ◄────INSERT ON CONFLICT DO NOTHING──── Worker Consumer (x3)
(Storage)
```

1. **Aggregator (FastAPI)**: Menyediakan API `POST /publish` untuk menerima event dan `GET /events` untuk membaca event unik.
2. **Broker (Redis)**: Bertindak sebagai _message queue_ internal yang asinkron.
3. **Worker (Python)**: Consumer yang berjalan paralel (3 replika) mengambil pesan dari Redis secara concurrent dan memprosesnya secara atomik.
4. **Storage (PostgreSQL)**: Menyimpan event yang ter-deduplikasi, audit log, dan status statistik yang diupdate melalui transaksi ACID (mencegah _lost update_ dan race condition).
5. **Publisher Simulator**: Script Python yang mengirimkan >= 20.000 event dengan duplikasi terkonfigurasi untuk tujuan pengujian.

---

## Asumsi dan Kondisi Transaksi

| Asumsi/Ketentuan            | Deskripsi                                                                                                                                                                  |
| --------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Deduplikasi Atomik**      | Event diidentifikasi dari kombinasi `(topic, event_id)`. Deduplikasi diatur pada level constraint unique database PostgreSQL.                                              |
| **Idempotent Upsert**       | Worker menggunakan transaksi `INSERT ... ON CONFLICT (topic, event_id) DO NOTHING`. Worker yang memproses duplikat tidak akan error dan tidak akan melakukan double-count. |
| **Isolation Level**         | `READ COMMITTED` digunakan pada Postgres. Sudah cukup mencegah _dirty read_ dan constraint unik menjaga _write skew_ pada duplikasi.                                       |
| **Statistik Transaksional** | Update count dilakukan dalam skema `UPDATE stats SET value = value + 1` dalam satu transaksi dengan insert. Bebas dari _lost update_.                                      |
| **Jaringan & Data**         | Seluruh trafik adalah internal Compose. Data Redis (AOF) dan Postgres di-mount pada `named volumes` agar tahan terhadap restart/crash.                                     |

---

## Event Schema

Event dikirim dalam bentuk JSON (tunggal atau _array/batch_):

```json
{
  "topic": "sensor.metrics",
  "event_id": "8a32b1f0-4c12-4d2a-a9e9-11234b6f0011",
  "timestamp": "2026-06-20T10:00:00Z",
  "source": "docker-publisher",
  "payload": { "value": 45.2, "unit": "celsius" }
}
```

---

## Endpoints

### `POST /publish`

Menerima single event atau _array of events_. Endpoint merespons secara asinkron setelah memasukkan data ke Redis.

- **Request Body:** single `Event` atau `List[Event]`
- **Response:** `{ "status": "accepted", "count": 1 }`

### `GET /events?topic=<topic>`

Mengembalikan daftar event **unik** dari PostgreSQL berdasarkan `topic` terbaru.

### `GET /stats`

Menampilkan statistik agregasi transaksional yang aktual.

```json
{
  "received": 20000,
  "unique_processed": 14000,
  "duplicate_dropped": 6000,
  "topics": ["sensor.metrics", "sensor.alerts"],
  "uptime": 120.5
}
```

### `GET /audit?topic=<topic>`

Mengembalikan rekaman (log) setiap pesanan masuk, baik itu "processed" (unik) atau "duplicate" dari berbagai worker.

---

## Cara Build & Run

> **Prasyarat:** Docker dan Docker Compose.

### 1. Menjalankan Seluruh Stack Multi-Service

Sistem menggunakan `docker-compose.yml`. Perintah di bawah ini akan mem-build dan menjalankan: PostgreSQL, Redis, Aggregator, 3 Worker, dan Publisher Simulator.

```bash
docker compose up --build -d
```

Tunggu sekitar 10-15 detik hingga database siap dan healthcheck aggregator merespons.

### 2. Memeriksa Statistik Real-Time

Sistem default men-generate 20.000 event dengan 30% duplikat secara otomatis saat Compose di-up. Anda bisa cek di:

```bash
curl -s http://localhost:8080/stats
```

### 3. Menguji Beban Berat (Stress Test)

Untuk membuktikan ketahanan sistem dengan **>20.000 event** dengan berbagai tingkat duplikat:

```bash
docker compose run --rm \
  -e TOTAL=25000 \
  -e DUPLICATE_RATIO=0.35 \
  -e CONCURRENCY=10 \
  publisher
```

### 4. Membuktikan Persistensi Data (Crash Test)

Coba hancurkan (down) container dan bangkitkan kembali. Database _volume_ membuat data statistik dan deduplikasi tetap ada.

```bash
docker compose down
docker compose up -d
curl -s http://localhost:8080/stats
```

_Output stats akan tetap sama seperti sebelumnya._

---

## Cara Menjalankan Tests (20 Tests)

Proyek ini dilengkapi dengan 20 _Unit and Integration tests_ yang mencakup validasi skema, duplikasi (berbagai varian), Race Condition Multi-Thread, atomic transactions, hingga konsistensi stats.

Jalankan pengujian menggunakan `pytest` di dalam lingkungan virtual (SQLite in-memory akan digunakan untuk mensimulasikan transaksi PostgreSQL pada Unit Test):

```bash
python -m venv .venv
source .venv/bin/activate  # (Di windows: .venv\Scripts\activate)
pip install -r requirements.txt
PYTHONPATH=. pytest tests/ -v
```

---

## Struktur Proyek Baru

```
project/
├── aggregator/          # Service API Aggregator & Worker Consumer
│   ├── main.py          # FastAPI
│   ├── worker.py        # Redis Consumer (BLPOP)
│   ├── db.py            # PostgreSQL Transactions & Dedup Logic
│   ├── models.py        # Pydantic Schemas
│   └── Dockerfile
├── publisher/           # Service Publisher Simulator
│   ├── sim.py           # Generator event & stresstest concurrent
│   └── Dockerfile
├── tests/
│   └── test_aggregator.py # 20 Tests Suite
├── docker-compose.yml   # Orkestrasi 5 services utama
├── README.md            # Dokumentasi
└── report.md            # Laporan Desain Teoritis Bab 1-13
```

---

## Video Demo (YouTube)

> **Link:** **https://youtu.be/IpkSvQHBKNk**
