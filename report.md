# Laporan Desain — UTS Event Aggregator

**Mata Kuliah:** Sistem Terdistribusi dan Parallel
**Nama:** Mohammad Rizky Kurniadinata
**NIM:** 11231044

---

## Daftar Isi

1. [Karakteristik & Trade-off](#1-karakteristik--trade-off)
2. [Client-Server vs Publish-Subscribe](#2-client-server-vs-publish-subscribe)
3. [Delivery Semantics & Idempotency](#3-delivery-semantics--idempotency)
4. [Naming Scheme](#4-naming-scheme)
5. [Ordering](#5-ordering)
6. [Failure Modes & Mitigation](#6-failure-modes--mitigation)
7. [Eventual Consistency](#7-eventual-consistency)
8. [Metrik Evaluasi](#8-metrik-evaluasi)
9. [Implementasi dalam Sistem](#9-implementasi-dalam-sistem)
10. [Kesimpulan](#10-kesimpulan)
11. [Referensi](#11-referensi)

---

## 1. Karakteristik & Trade-off

Sistem terdistribusi memiliki beberapa karakteristik utama: **concurrency**, **lack of global clock**, dan **independent failure**. Komponen berjalan secara paralel tanpa koordinasi waktu global yang akurat, sehingga sinkronisasi dan ordering menjadi non-trivial. Selain itu, kegagalan bersifat parsial — satu node dapat gagal tanpa mematikan sistem secara keseluruhan (Tanenbaum & Van Steen, 2017).

Dalam desain Pub-Sub log aggregator, trade-off utama melibatkan **consistency vs availability vs performance**. Dengan menggunakan model publish-subscribe, sistem memperoleh loose coupling dan skalabilitas tinggi, tetapi harus menerima potensi _duplicate messages_ dan _eventual consistency_. Untuk menjaga performa tinggi (throughput besar), sistem biasanya memilih **at-least-once delivery**, yang berarti duplikasi harus ditangani di sisi consumer. Selain itu, ada trade-off antara **latency vs durability**: menyimpan event secara persisten (misalnya ke disk) meningkatkan reliabilitas tetapi menambah latency.

Aggregator juga harus mempertimbangkan trade-off antara **ordering guarantees vs scalability**. Menjamin total ordering mahal secara koordinasi, sehingga sering diabaikan jika tidak diperlukan. Oleh karena itu, desain yang umum adalah mengorbankan ordering ketat demi fault tolerance dan horizontal scalability.

**Implementasi dalam sistem ini:**

- Concurrency ditangani oleh `asyncio.Queue` dan consumer worker yang berjalan asinkron
- Independent failure: publisher dan aggregator berjalan di container terpisah — crash pada publisher tidak mempengaruhi aggregator
- Persistensi dedup store (SQLite) pada Docker volume memberikan durability dengan trade-off latency minimal karena SQLite bersifat lokal

---

## 2. Client-Server vs Publish-Subscribe

Arsitektur **client-server** bersifat langsung (tight coupling), di mana client berkomunikasi langsung dengan server tertentu. Model ini sederhana dan cocok untuk sistem dengan interaksi sinkron dan kebutuhan kontrol yang jelas. Namun, untuk log aggregator, pendekatan ini kurang fleksibel karena setiap publisher harus mengetahui endpoint server dan dapat menyebabkan bottleneck (Tanenbaum & Van Steen, 2017).

Sebaliknya, arsitektur **publish-subscribe (Pub-Sub)** memisahkan publisher dan subscriber melalui broker atau topic. Publisher hanya mengirimkan event ke topic tanpa mengetahui siapa yang akan mengkonsumsi. Ini menghasilkan **decoupling in space, time, and synchronization**, yang sangat penting dalam sistem log aggregator dengan banyak sumber event.

Pub-Sub dipilih ketika:

- Jumlah publisher/subscriber besar dan dinamis
- Dibutuhkan _asynchronous communication_
- Sistem harus _scalable_ dan _fault-tolerant_
- Event perlu diproses oleh banyak consumer

Dalam konteks aggregator, Pub-Sub memungkinkan ingestion data secara paralel dan distribusi beban ke consumer. Namun, kompleksitas meningkat pada aspek _delivery guarantees_, _ordering_, dan _duplicate handling_, yang tidak terlalu dominan pada client-server.

**Implementasi dalam sistem ini:**

Sistem mengadopsi **hybrid approach** — menggunakan pola Pub-Sub secara konseptual di atas protokol client-server (HTTP REST):

```
┌──────────────┐       HTTP POST /publish       ┌──────────────────────────┐
│              │ ─────────────────────────────► │                          │
│   Publisher  │                                │   Aggregator (FastAPI)   │
│  (Simulator) │ ◄───────────────────────────── │                          │
│              │     JSON Response              │  ┌────────────────────┐  │
└──────────────┘                                │  │  asyncio.Queue     │  │
                                                │  │  (internal broker) │  │
                                                │  └────────┬───────────┘  │
                                                │           │              │
                                                │  ┌────────▼───────────┐  │
                                                │  │  Consumer Worker   │  │
                                                │  │  (dedup + persist) │  │
                                                │  └────────┬───────────┘  │
                                                │           │              │
                                                │  ┌────────▼───────────┐  │
                                                │  │  SQLite DedupStore │  │
                                                │  └────────────────────┘  │
                                                └──────────────────────────┘
```

- Publisher mengirim event ke **topic** tertentu via `POST /publish`
- `asyncio.Queue` berfungsi sebagai **internal message broker** yang memisahkan ingestion dari processing
- Consumer memproses event berdasarkan topic — decoupling antara producer dan consumer tercapai

---

## 3. Delivery Semantics & Idempotency

Dalam distributed messaging, terdapat beberapa delivery semantics: **at-most-once**, **at-least-once**, dan **exactly-once**. Pada at-least-once delivery, sistem menjamin bahwa setiap pesan akan diterima minimal sekali, tetapi dapat terjadi duplikasi akibat retry atau kegagalan acknowledgement. Sebaliknya, exactly-once delivery menjamin pesan diproses tepat satu kali, namun implementasinya kompleks dan mahal (Tanenbaum & Van Steen, 2017).

Dalam praktik, banyak sistem memilih **at-least-once** karena lebih sederhana dan lebih tahan terhadap kegagalan jaringan. Namun, konsekuensinya adalah kemungkinan _duplicate processing_. Di sinilah **idempotent consumer** menjadi krusial: operasi yang dilakukan harus memberikan hasil yang sama meskipun dijalankan berkali-kali dengan input yang sama.

Misalnya, jika event dengan `event_id` yang sama dikirim ulang, consumer harus mendeteksi bahwa event tersebut sudah pernah diproses dan mengabaikannya. Tanpa idempotency, sistem dapat menghasilkan data yang inkonsisten, seperti log ganda atau perhitungan yang salah.

Dengan demikian, **idempotency berfungsi sebagai mekanisme praktis untuk mendekati exactly-once behavior** di atas sistem yang hanya menyediakan at-least-once delivery.

**Implementasi dalam sistem ini:**

Idempotency diimplementasikan melalui SQLite `INSERT` dengan constraint `PRIMARY KEY (topic, event_id)`:

```python
# src/dedup_store.py
def save(self, topic, event_id):
    try:
        self.conn.execute(
            "INSERT INTO events (topic, event_id) VALUES (?, ?)",
            (topic, event_id),
        )
        self.conn.commit()
        return True              # event baru → diproses
    except sqlite3.IntegrityError:
        return False             # duplikat → di-drop
```

Jika event yang sama dikirim ulang, `IntegrityError` ditangkap dan event ditandai sebagai duplikat. Consumer kemudian meng-increment counter `duplicate_dropped`:

```python
# src/queue_worker.py
inserted = dedup.save(event.topic, event.event_id)
if not inserted:
    dedup.increment_stat("duplicate_dropped")
else:
    processed_events.append(event.model_dump())
    dedup.increment_stat("unique_processed")
```

---

## 4. Naming Scheme

Penamaan dalam sistem terdistribusi harus **unik**, **scalable**, dan **collision-resistant**. Untuk topic, skema yang umum adalah hierarkis, misalnya:

```
logs.<service>.<environment>.<level>
```

Contoh: `logs.auth.production.error`

Untuk `event_id`, digunakan identifier unik global seperti:

- **UUID v4** (random-based)
- **UUID v7 / ULID** (time-ordered + unique)

Kriteria utama:

- Unik secara global
- Tidak mudah collision
- Mudah di-generate tanpa koordinasi pusat

Dalam konteks deduplication, kombinasi **`(topic, event_id)`** digunakan sebagai primary key. Jika `event_id` tidak unik atau memiliki collision tinggi, sistem dedup akan gagal membedakan event berbeda, menyebabkan data hilang atau salah.

Selain itu, penggunaan identifier berbasis waktu (seperti ULID) membantu dalam ordering ringan dan debugging. Namun, harus tetap berhati-hati terhadap **clock skew** antar node (Tanenbaum & Van Steen, 2017).

**Implementasi dalam sistem ini:**

Event menggunakan compound key `(topic, event_id)` sebagai identifier unik di SQLite:

```sql
CREATE TABLE IF NOT EXISTS events (
    topic TEXT,
    event_id TEXT,
    PRIMARY KEY (topic, event_id)
);
```

Publisher simulator menggunakan **UUID v4** untuk generate `event_id`:

```python
# src/publisher_sim.py
def _make_event(event_id: str | None = None) -> dict:
    return {
        "topic": TOPIC,
        "event_id": event_id or str(uuid.uuid4()),
        ...
    }
```

Service discovery menggunakan **Docker built-in DNS** — nama service `aggregator` di-resolve ke IP container dalam Docker network tanpa perlu mengetahui alamat fisik:

```yaml
environment:
  - AGGREGATOR_URL=http://aggregator:8080
```

---

## 5. Ordering

Total ordering tidak selalu diperlukan dalam log aggregator, terutama jika event bersifat independent dan tidak memiliki dependensi antar event. Menjamin total ordering membutuhkan koordinasi global yang mahal dan dapat menurunkan performa.

Sebagai alternatif, digunakan pendekatan praktis:

- **Timestamp (ISO 8601)** — menyediakan referensi waktu per event
- **Monotonic counter per source** — memberikan ordering lokal

Kombinasi ini memberikan **partial ordering** yang cukup untuk banyak kasus, seperti debugging atau analisis log. Namun, pendekatan ini memiliki keterbatasan:

- Clock skew antar node menyebabkan timestamp tidak akurat
- Event bisa tetap out-of-order saat jaringan delay
- Tidak menjamin konsistensi global

Dalam banyak sistem, cukup menggunakan **causal ordering** atau bahkan tidak ada ordering sama sekali jika tidak berdampak pada hasil akhir (Tanenbaum & Van Steen, 2017).

**Implementasi dalam sistem ini:**

- `asyncio.Queue` memberikan **FIFO ordering** — event diproses sesuai urutan masuk ke queue
- Setiap event menyertakan field `timestamp` (ISO 8601) yang memungkinkan client melakukan sorting sendiri
- Tidak ada jaminan **total order** lintas publisher konkuren — hanya **partial order** (best-effort)

```python
# Event model menyertakan timestamp untuk partial ordering
class Event(BaseModel):
    topic: str
    event_id: str
    timestamp: datetime      # ISO 8601
    source: str
    payload: Dict[str, Any]
```

---

## 6. Failure Modes & Mitigation

Beberapa failure modes utama:

| Failure Mode          | Deskripsi                                        |
| --------------------- | ------------------------------------------------ |
| Duplicate messages    | Akibat retry dari publisher                      |
| Out-of-order delivery | Akibat network delay atau concurrent publishers  |
| Node crash / restart  | Aggregator atau publisher mati tiba-tiba         |
| Network partition     | Koneksi antara publisher dan aggregator terputus |

Strategi mitigasi:

| Strategi                         | Tujuan                                |
| -------------------------------- | ------------------------------------- |
| Retry dengan exponential backoff | Menghindari overload saat failure     |
| Idempotent processing            | Menangani duplikasi tanpa side-effect |
| Durable dedup store (SQLite)     | State tetap ada setelah crash         |
| Queue buffering                  | Menahan event saat consumer lambat    |

Crash pada consumer dapat menyebabkan event diproses ulang setelah restart, sehingga dedup store harus _persistent_. Out-of-order tidak selalu dihindari, tetapi dapat ditoleransi jika sistem tidak membutuhkan ordering ketat.

Pendekatan ini mencerminkan prinsip **fault tolerance** dalam sistem terdistribusi, di mana sistem dirancang untuk tetap berjalan meskipun sebagian komponen gagal (Tanenbaum & Van Steen, 2017).

**Implementasi dalam sistem ini:**

1. **Health check** untuk deteksi kegagalan:

```yaml
# docker-compose.yml
healthcheck:
  test:
    [
      "CMD-SHELL",
      'python3 -c "import urllib.request; urllib.request.urlopen(''http://localhost:8080/health'')" || exit 1',
    ]
  interval: 2s
  timeout: 2s
  retries: 10
```

2. **Dependency management** — publisher menunggu aggregator sehat:

```yaml
publisher:
  depends_on:
    aggregator:
      condition: service_healthy
```

3. **Graceful error handling** di consumer worker:

```python
# src/queue_worker.py
async def consumer():
    while True:
        event = await queue.get()
        try:
            # ... process event ...
        finally:
            queue.task_done()   # selalu dipanggil meski terjadi error
```

4. **Persistent dedup store** pada Docker volume (`aggregator_data`) — setelah restart, event yang sudah diproses tidak akan diproses ulang.

---

## 7. Eventual Consistency

Eventual consistency berarti bahwa jika tidak ada update baru, semua replika atau state sistem akan akhirnya **konvergen ke nilai yang sama**. Dalam log aggregator, ini berarti semua event unik akan akhirnya tercatat, meskipun mungkin ada delay atau duplikasi sementara (Tanenbaum & Van Steen, 2017).

Idempotency dan deduplication memainkan peran penting:

- **Idempotency** memastikan bahwa pemrosesan ulang tidak mengubah hasil akhir
- **Deduplication** memastikan setiap event hanya disimpan sekali

Dengan kombinasi ini, sistem dapat menerima duplicate event (akibat at-least-once delivery) tanpa merusak konsistensi. Walaupun dalam jangka pendek mungkin terjadi inkonsistensi (misalnya event belum diproses atau urutan tidak tepat), pada akhirnya sistem akan mencapai kondisi stabil.

Pendekatan ini lebih scalable dibandingkan strong consistency, karena tidak memerlukan koordinasi global yang mahal.

**Implementasi dalam sistem ini:**

Sistem beroperasi pada **single-node**, sehingga strong consistency secara teknis tercapai pada level storage. Namun, dari perspektif client:

- Event yang baru di-publish belum tentu langsung terlihat di `GET /events` — ada delay sementara event berada di `asyncio.Queue` sebelum diproses oleh consumer
- Ini merupakan bentuk **eventual consistency** pada level aplikasi

State management dalam sistem:

| State                          | Storage   | Persistensi  | Konsistensi setelah restart |
| ------------------------------ | --------- | ------------ | --------------------------- |
| Dedup keys `(topic, event_id)` | SQLite    | ✅ Persisten | ✅ Tersedia                 |
| Counter stats                  | SQLite    | ✅ Persisten | ✅ Tersedia                 |
| Processed events list          | In-memory | ❌ Volatile  | ❌ Reset (trade-off)        |
| Uptime                         | In-memory | ❌ Volatile  | ❌ Reset (by design)        |

---

## 8. Metrik Evaluasi

Metrik penting dalam evaluasi sistem:

| Metrik                    | Deskripsi                                  |
| ------------------------- | ------------------------------------------ |
| **Throughput**            | Jumlah event per detik yang dapat diproses |
| **Latency**               | Waktu dari publish ke processed            |
| **Duplicate rate**        | Persentase event duplikat yang ter-detect  |
| **Error rate**            | Kegagalan pemrosesan                       |
| **Uptime / Availability** | Waktu sistem tersedia                      |

Throughput tinggi sering dicapai dengan mengorbankan ordering dan consistency ketat. Latency dipengaruhi oleh penggunaan persistence dan queue. Duplicate rate penting untuk mengukur efektivitas mekanisme dedup.

Keputusan desain dan dampaknya:

| Keputusan                       | Dampak Positif            | Dampak Negatif       |
| ------------------------------- | ------------------------- | -------------------- |
| At-least-once delivery          | ↑ Reliability             | ↑ Duplicate rate     |
| Persistent dedup store (SQLite) | ↑ Durability              | ↑ Latency (minimal)  |
| Tidak ada total ordering        | ↑ Throughput              | ↓ Order guarantee    |
| Single consumer worker          | Simpel, no race condition | ↓ Throughput paralel |

Evaluasi sistem harus mempertimbangkan trade-off ini dan menyesuaikannya dengan kebutuhan aplikasi (Tanenbaum & Van Steen, 2017).

**Implementasi dalam sistem ini:**

Endpoint `GET /stats` menyediakan metrik real-time:

```json
{
  "received": 200,
  "unique_processed": 160,
  "duplicate_dropped": 40,
  "topics": ["sensor"],
  "uptime": 42.17
}
```

Publisher simulator juga mencetak ringkasan performa setelah selesai, termasuk waktu eksekusi dan jumlah request berhasil/gagal.

---

## 9. Implementasi dalam Sistem

### 9.1 Teknologi yang Digunakan

| Teknologi          | Fungsi                                  |
| ------------------ | --------------------------------------- |
| **FastAPI**        | Web framework (async, high-performance) |
| **Pydantic**       | Validasi skema event                    |
| **asyncio**        | Asynchronous queue + consumer worker    |
| **SQLite**         | Persistent dedup store + stats counter  |
| **Docker**         | Containerization                        |
| **Docker Compose** | Multi-service orchestration             |
| **Python 3.11**    | Runtime                                 |

### 9.2 Alur Pemrosesan Event

```
Publisher ──POST /publish──► FastAPI ──put()──► asyncio.Queue
                                                    │
                                              consumer() loop
                                                    │
                                          ┌─────────▼──────────┐
                                          │ DedupStore.save()   │
                                          │ (SQLite INSERT)     │
                                          └─────────┬──────────┘
                                                    │
                                          ┌─────────▼──────────┐
                                          │ Inserted?           │
                                          ├── YES → append to   │
                                          │    processed_events │
                                          │    + increment      │
                                          │    unique_processed │
                                          ├── NO  → increment   │
                                          │    duplicate_dropped│
                                          └────────────────────┘
```

### 9.3 Struktur Proyek

```
project/
├── src/
│   ├── __init__.py          # Package marker
│   ├── main.py              # FastAPI app + endpoint definitions
│   ├── models.py            # Pydantic Event model
│   ├── queue_worker.py      # asyncio.Queue + consumer worker
│   ├── dedup_store.py       # SQLite-based persistent dedup store
│   ├── stats.py             # Runtime statistics (uptime)
│   └── publisher_sim.py     # Publisher simulator (async, batch)
├── tests/
│   └── test_aggregator.py   # Unit tests (pytest)
├── Dockerfile               # Container image definition
├── docker-compose.yml       # Multi-service orchestration
├── requirements.txt         # Python dependencies
├── README.md                # Dokumentasi build/run
└── report.md                # Laporan desain (dokumen ini)
```

---

## 10. Kesimpulan

Sistem Event Aggregator ini mengimplementasikan konsep-konsep fundamental sistem terdistribusi dalam sebuah aplikasi nyata:

| Konsep                           | Implementasi                                                                           |
| -------------------------------- | -------------------------------------------------------------------------------------- |
| Karakteristik & Trade-off        | Concurrency (asyncio), independent failure (container terpisah), at-least-once + dedup |
| Client-Server vs Pub-Sub         | Hybrid: HTTP REST + internal message broker (asyncio.Queue)                            |
| Delivery Semantics & Idempotency | At-least-once delivery + idempotent consumer (SQLite primary key constraint)           |
| Naming Scheme                    | Compound key `(topic, event_id)`, UUID v4, Docker DNS service discovery                |
| Ordering                         | FIFO via asyncio.Queue, partial order, timestamp-based                                 |
| Failure Modes & Mitigation       | Health checks, graceful error handling, persistent dedup store                         |
| Eventual Consistency             | Eventual consistency pada level aplikasi, strong consistency pada level storage        |
| Metrik Evaluasi                  | Throughput, duplicate rate, uptime via `/stats` endpoint                               |

Meskipun sistem ini berjalan pada single-node dan tidak mengimplementasikan replikasi atau distributed consensus, prinsip-prinsip desain yang digunakan (idempotency, decoupling via queue, persistent state) merupakan fondasi yang dapat di-extend ke deployment terdistribusi yang lebih kompleks.

---

## 11. Referensi

Tanenbaum, A. S., & Van Steen, M. (2017). _Distributed systems: Principles and paradigms_ (2nd ed.). Pearson.

---

## Video Demo

> **Link YouTube (publik):** **https://youtu.be/gWdkHKbNF6Y**
>
> Durasi: 5–8 menit
>
> Isi demo:
>
> 1. Build Docker image
> 2. Run aggregator container
> 3. Kirim event (single & batch) via `curl`
> 4. Demonstrasi deduplikasi (kirim event yang sama dua kali)
> 5. Cek `/stats` dan `/events`
> 6. Docker Compose: run publisher simulator dengan 5000 event
