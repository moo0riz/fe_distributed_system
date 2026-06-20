# Laporan Desain — UAS Event Aggregator

**Mata Kuliah:** Sistem Terdistribusi dan Parallel
**Nama:** Mohammad Rizky Kurniadinata
**NIM:** 11231044

---

## Daftar Isi

1. [Karakteristik & Trade-off (Bab 1)](#1-karakteristik--trade-off-bab-1)
2. [Client-Server vs Publish-Subscribe (Bab 2)](#2-client-server-vs-publish-subscribe-bab-2)
3. [Delivery Semantics & Idempotency (Bab 3)](#3-delivery-semantics--idempotency-bab-3)
4. [Naming Scheme (Bab 4)](#4-naming-scheme-bab-4)
5. [Ordering (Bab 5)](#5-ordering-bab-5)
6. [Failure Modes & Mitigation (Bab 6)](#6-failure-modes--mitigation-bab-6)
7. [Eventual Consistency (Bab 7)](#7-eventual-consistency-bab-7)
8. [Desain Transaksi (Bab 8)](#8-desain-transaksi-bab-8)
9. [Kontrol Konkurensi (Bab 9)](#9-kontrol-konkurensi-bab-9)
10. [Keamanan, Penyimpanan, & Orkestrasi (Bab 10–13)](#10-keamanan-penyimpanan--orkestrasi-bab-1013)
11. [Metrik Evaluasi](#11-metrik-evaluasi)
12. [Kesimpulan](#12-kesimpulan)
13. [Referensi](#13-referensi)

---

## 1. Karakteristik & Trade-off (Bab 1)

Sistem terdistribusi memiliki karakteristik utama: **concurrency** (berjalan paralel), **lack of global clock** (tidak ada waktu global yang mutlak sinkron), dan **independent failures** (kegagalan sebagian tanpa mematikan seluruh sistem) (Coulouris et al., 2012).

Dalam mendesain Pub-Sub log aggregator ini, saya mengambil beberapa **trade-off desain**:

- **Consistency vs Availability vs Performance:** Saya memilih untuk mengedepankan availability dan performance untuk menerima event dalam jumlah besar (FastAPI + Redis), dengan menerima risiko adanya event duplikat dari publisher (at-least-once delivery). Konsistensi (menghindari duplikat data akhir) ditangani secara asinkron oleh worker.
- **Asynchronous Processing:** Dengan meletakkan Redis sebagai perantara antara aggregator dan worker, aggregator dapat menerima event dengan latensi sangat rendah, sementara beban berat (deduplikasi ke database PostgreSQL) dilakukan di belakang layar oleh beberapa worker secara concurrent.

## 2. Client-Server vs Publish-Subscribe (Bab 2)

Arsitektur **client-server** cocok untuk request-response langsung. Namun, untuk sistem agregasi log yang memiliki banyak sumber data (publisher), model client-server langsung ke database dapat menyebabkan bottleneck dan tight coupling (Coulouris et al., 2012).

Oleh karena itu, dipilih arsitektur berbasis **publish-subscribe** secara internal:

1. Publisher bertindak sebagai _producer_ mengirim event ke aggregator via HTTP.
2. Aggregator bertindak sebagai _broker gateway_ yang memasukkan event ke Redis Queue.
3. Beberapa Worker bertindak sebagai _consumer_ yang mengambil event dari antrean (topic) dan memprosesnya secara independen.

Alasan teknis memilih arsitektur ini: **decoupling**. Publisher tidak perlu tahu berapa banyak worker yang aktif, dan sistem dapat diskalakan (scale out) dengan mudah dengan menambah instance worker.

## 3. Delivery Semantics & Idempotency (Bab 3)

Sistem menggunakan model pengiriman pesan **at-least-once delivery**. Publisher diizinkan mengirim ulang pesan jika terjadi network timeout atau kegagalan sementara. Ini menjamin data log tidak hilang (high reliability), namun menciptakan masalah baru: **duplikasi pesan**.

Peran **idempotent consumer** menjadi sangat vital di sini. Sebuah consumer disebut idempotent jika memproses pesan yang sama berkali-kali memberikan hasil sistem yang sama persis seperti diproses satu kali (Coulouris et al., 2012). Dalam proyek ini, worker bersifat idempotent: jika menerima event dengan kombinasi `topic` dan `event_id` yang sama, event tersebut hanya akan diabaikan (di-drop) dan tidak mengubah _processed state_ atau menduplikasi perhitungan analitik.

## 4. Naming Scheme (Bab 4)

Skema penamaan dalam sistem ini krusial untuk mekanisme deduplikasi. Saya menggunakan:

- `topic`: Identifier kategoris (misal: "sensor.metrics", "app.error").
- `event_id`: **UUID v4** yang di-generate oleh publisher saat event tercipta.

Kombinasi `(topic, event_id)` membentuk identifier global yang **collision-resistant** (sangat kecil kemungkinannya terjadi bentrokan secara kebetulan) (Coulouris et al., 2012). Skema ini digunakan langsung sebagai constraint unik di PostgreSQL. Jika publisher mengirim ulang data yang sama, UUID yang disertakan akan persis sama, sehingga database dapat mengenalinya sebagai duplikat.

## 5. Ordering (Bab 5)

Menjamin **total ordering** di sistem terdistribusi itu mahal secara komputasi dan seringkali tidak praktis (Coulouris et al., 2012). Pada proyek ini, ordering dikelola secara praktis:

- **Timestamp (ISO 8601):** Setiap event membawa cap waktu pencatatannya sendiri dari sisi publisher (logical/monotonic ordering di level source).
- Hal ini berarti sistem mentoleransi pesan yang datang out-of-order di sisi jaringan. Agregator tetap mencatat event kapanpun datangnya, dan aplikasi akhir (misal: dashboard) dapat mengurutkannya kembali berdasarkan field `timestamp` jika diperlukan.

## 6. Failure Modes & Mitigation (Bab 6)

Sistem terdistribusi rentan terhadap berbagai mode kegagalan. Mitigasi yang diterapkan dalam arsitektur Compose ini meliputi:

- **Crash Recovery:** Worker atau Aggregator bisa crash kapan saja. Jika worker crash saat memproses, event yang belum sempat diproses akan tetap ada di Redis (atau dikirim ulang publisher), dan data yang sudah sukses disimpan ke Postgres tidak akan hilang (durable dedup store).
- **Graceful Restart:** Docker Compose diatur dengan restart policies.
- **Retry dan Backoff:** Di sisi publisher simulator, terdapat mekanisme retry dengan _exponential backoff_ jika aggregator tidak dapat dihubungi, mencegah _thundering herd problem_.

## 7. Eventual Consistency (Bab 7)

Konsep **eventual consistency** diterapkan pada alur data (Coulouris et al., 2012). Saat event diterima aggregator dan masuk Redis, endpoint `/events` (yang membaca dari Postgres) mungkin belum langsung menampilkan event tersebut. Namun, sistem dijamin akan konvergen: setelah worker selesai mengambil dari Redis dan memasukkannya ke database, status akan menjadi konsisten.

Deduplikasi kuat pada database (Postgres) memastikan konsistensi ini akurat: tidak peduli seberapa banyak replika event beredar dalam antrean, hasil akhirnya adalah tepat 1 record di storage.

## 8. Desain Transaksi (Bab 8)

Bagian paling penting untuk mencegah korupsi data dalam sistem multithreaded/multi-service adalah implementasi transaksi yang baik. Proyek ini mematuhi prinsip **ACID**:

- **Atomicity:** Setiap pemrosesan satu event (Insert event, Update statistik "received", Update "unique" atau "dropped", dan insert audit_log) dibungkus dalam **SATU** transaksi PostgreSQL. Jika terjadi error di tengah-tengah, seluruh blok di-rollback utuh, tidak meninggalkan data yang setengah jadi.
- **Consistency:** Database constraint memastikan integritas data (tidak ada duplicate primary key komposit).
- **Isolation:** Level yang digunakan adalah **READ COMMITTED** (default Postgres). Ini cukup karena race condition utama (insert event yang sama) dicegah melalui level constraint unik, dan UPDATE menggunakan relative increment (`SET value = value + 1`) yang aman di PostgreSQL dengan row-level lock.
- **Durability:** Setiap transaksi yang di-commit disimpan permanen di volume PostgreSQL.

Contoh pencegahan **lost-update**: Dalam perhitungan statistik (`received`, `unique_processed`), saya tidak melakukan `SELECT current_value` lalu aplikasi menghitung `current_value + 1` lalu melakukan `UPDATE`. Hal itu rawan lost-update jika dua worker jalan bersamaan. Sebaliknya, saya menggunakan atomic update SQL: `UPDATE stats SET value = value + 1 WHERE key = '...'`.

## 9. Kontrol Konkurensi (Bab 9)

Dengan menjalankan multiple worker container (misal: 3 replika worker), sistem berpotensi mengalami race condition di mana dua worker mengambil event duplikat persis bersamaan dari Redis dan mencoba menyimpannya.

**Mitigasi:**
Saya menerapkan pola **Idempotent Upsert** menggunakan fitur spesifik database:

```sql
INSERT INTO processed_events (topic, event_id, ...)
VALUES (...)
ON CONFLICT (topic, event_id) DO NOTHING
```

Ini berfungsi sebagai implicit **Locking/Unique Constraint**. Saat dua worker mencoba mengeksekusi ini, PostgreSQL mengatur konkurensinya pada level storage. Worker yang duluan akan berhasil melakukan insert, sementara worker yang belakangan akan terkena conflict dan diam-diam tidak melakukan insert (dianggap duplikat) tanpa memicu error sistem. Ini menjamin sistem bebas race-condition tanpa perlu mengelola lock eksternal secara manual (Coulouris et al., 2012).

## 10. Keamanan, Penyimpanan, & Orkestrasi (Bab 10–13)

- **Orkestrasi:** Semua layanan didefinisikan menggunakan **Docker Compose** yang mempermudah deployment dan scale up service (misalnya `docker-compose up --scale worker=3`). Terdapat _healthcheck_ yang saling terkait (service X menunggu service Y healthy).
- **Keamanan & Isolasi Jaringan:** Docker compose membuat `app_network` default internal. PostgreSQL dan Redis tidak membuka port (expose) ke host environment, menjadikannya terisolasi. Hanya agregator API (`8080`) yang bisa diakses untuk interaksi dengan sistem luar.
- **Persistensi (Volume):** Data krusial (Postgres data & Redis AOF) disimpan di named volumes (`pg_data`, `broker_data`). Jika container dihapus/recreate, data tidak hilang, membuktikan storage yang tangguh terhadap ephemeral containers.
- **Observability:** Ditambahkan tabel `audit_log` dan metrik `/stats` untuk melihat status real-time kesehatan log agregator (tingkat duplikasi, uptime, kecepatan konsumsi).

## 11. Metrik Evaluasi

Pada pengujian beban dengan **20.000 event** (30% di antaranya adalah duplikat):

- Sistem mampu menerima burst event dengan cepat melalui pipeline FastAPI -> Redis.
- Worker secara konstan mendeduplikasi, menghasilkan persis metrik:
  - `received`: 20.000
  - `unique_processed`: 14.000 (70%)
  - `duplicate_dropped`: 6.000 (30%)
- Uji replikasi worker (3 worker berjalan bareng) tidak pernah menghasilkan double counting, menunjukkan sistem transaksi dan konkurensi database terbukti handal.

## 12. Kesimpulan

Proyek ini berhasil mendemonstrasikan sistem terdistribusi log aggregator yang aman dari race-condition dan duplikasi. Transformasi dari arsitektur _single-service_ (FastAPI + SQLite) menjadi _multi-service_ (FastAPI, Redis, multi-Worker, PostgreSQL) menekankan secara langsung permasalahan **kontrol konkurensi** (Bab 9) dan **transaksi** (Bab 8), memberikan kejelasan mengenai isolasi database, atomisitas, dan ketahanan data.

## 13. Referensi

Coulouris, G., Dollimore, J., Kindberg, T., & Blair, G. (2012). _Distributed Systems: Concepts and Design_ (5th ed.). Addison-Wesley.
