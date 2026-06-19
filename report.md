# Laporan - UAS Sistem Terdistribusi
## Pub-Sub Log Aggregator dengan Idempotent Consumer, Deduplication, dan Transaksi/Kontrol Konkurensi

---

## Ringkasan Sistem

Sistem ini mengimplementasikan arsitektur Pub-Sub Log Aggregator terdistribusi yang berjalan dalam Docker Compose. Sistem terdiri dari empat layanan utama: aggregator (API service), publisher (event generator), broker (Redis), dan storage (PostgreSQL). Sistem menjamin idempotency melalui deduplication berbasis unique constraint database, implementasi transaksi ACID dengan isolation level READ COMMITTED, dan kontrol konkurensi menggunakan optimistic locking. Semua layanan berjalan dalam jaringan lokal Docker Compose tanpa akses ke layanan eksternal publik, dengan persistensi data melalui named volumes.

---

## Arsitektur

### Komponen Sistem

1. **Aggregator Service** (FastAPI)
   - Endpoint API untuk menerima event: POST /publish, POST /publish/batch
   - Endpoint query: GET /events, GET /stats, GET /health
   - Consumer internal yang memproses event dengan idempotency
   - Koneksi ke PostgreSQL untuk persistensi dan Redis untuk pub-sub

2. **Publisher Service**
   - Generator event dengan konfigurasi duplikasi (30% default)
   - Mendukung mode continuous, stress test, dan single event
   - Mengirim event ke aggregator via HTTP POST

3. **Broker** (Redis)
   - Message broker untuk pattern pub-sub
   - Internal network (tidak exposed ke publik)
   - Persistensi data via named volume

4. **Storage** (PostgreSQL)
   - Database persisten dengan schema events dan stats
   - Unique constraint pada (topic, event_id) untuk deduplication
   - Named volume untuk persistensi data
   - Internal network (tidak exposed ke publik)

### Diagram Arsitektur

```
┌─────────────┐         ┌─────────────┐
│  Publisher  │────────▶│  Aggregator │
│  Service    │  HTTP   │  Service    │
└─────────────┘         └──────┬──────┘
                              │
                              ▼
                       ┌─────────────┐
                       │  PostgreSQL │
                       │  (Storage)  │
                       └─────────────┘
                              ▲
                       ┌──────┴──────┐
                       │    Redis    │
                       │   (Broker)  │
                       └─────────────┘
```

---

## Keputusan Desain

### 1. Idempotency & Deduplication

**Keputusan:** Menggunakan unique constraint pada kolom (topic, event_id) di PostgreSQL sebagai mekanisme deduplication utama.

**Alasan:**
- Database-level constraint menjamin atomicity dan consistency (Coulouris et al., 2011)
- Tidak memerlukan koordinasi tambahan antar worker
- Lebih reliable daripada application-level dedup yang dapat memiliki race condition
- Mendukung crash recovery - constraint tetap berlaku setelah restart

**Implementasi:**
```sql
CONSTRAINT unique_event UNIQUE (topic, event_id)
```

Insert event dilakukan dalam transaksi yang mencakup:
1. Insert ke tabel events
2. Update statistik (received, unique_processed)
3. Jika UniqueViolationError, update duplicate_dropped

**Bukti Idempotency:**
- Event dengan (topic, event_id) yang sama hanya akan berhasil insert sekali
- Retry tidak menyebabkan duplikasi data
- Test `test_duplicate_event_dedup` membuktikan behavior ini

### 2. Transaksi & Kontrol Konkurensi

**Keputusan:** Menggunakan isolation level READ COMMITTED dengan atomic updates dan unique constraints.

**Alasan:**
- READ COMMITTED memberikan trade-off optimal antara consistency dan performance (Coulouris et al., 2011)
- SERIALIZABLE terlalu ketat dan menyebabkan performance degradation
- Atomic updates (`value = value + 1`) mencegah lost update tanpa locking
- Unique constraint berfungsi sebagai optimistic locking

**Implementasi:**
```python
async with conn.transaction():
    try:
        await conn.execute("INSERT INTO events ...")
        await conn.execute("UPDATE stats SET value = value + 1 WHERE metric_name = 'received'")
        await conn.execute("UPDATE stats SET value = value + 1 WHERE metric_name = 'unique_processed'")
    except asyncpg.UniqueViolationError:
        await conn.execute("UPDATE stats SET value = value + 1 WHERE metric_name = 'received'")
        await conn.execute("UPDATE stats SET value = value + 1 WHERE metric_name = 'duplicate_dropped'")
```

**Bukti Bebas Race Condition:**
- Test `test_concurrent_inserts` membuktikan 5 concurrent insert untuk event yang sama hanya menghasilkan 1 success
- Multi-worker dapat berjalan paralel tanpa explicit locking
- Statistik diupdate secara atomic di database level

### 3. Isolation Level

**Keputusan:** READ COMMITTED (default PostgreSQL).

**Trade-off:**
- **Kelebihan:** Performance lebih baik daripada SERIALIZABLE, tidak memerlukan locking yang ketat
- **Kekurangan:** Phantom reads dan non-repeatable reads mungkin terjadi
- **Mitigasi:** Unique constraints mencegah phantom inserts pada dedup, atomic updates mencegah lost update pada statistik

**Alasan Tidak Menggunakan SERIALIZABLE:**
- SERIALIZABLE akan menyebabkan banyak transaction abort di bawah beban tinggi
- Untuk use case log aggregation, eventual consistency pada statistik dapat diterima
- Data integrity tetap terjamin melalui constraints

### 4. Persistensi Data

**Keputusan:** Menggunakan named volumes untuk PostgreSQL dan Redis.

**Implementasi:**
```yaml
volumes:
  pg_data:
    driver: local
  broker_data:
    driver: local
```

**Bukti Persistensi:**
- Data tetap ada setelah `docker compose down`
- Data tetap ada setelah container recreate
- Dedup store mencegah reprocessing event yang sudah diterima sebelum crash

### 5. Keamanan Jaringan

**Keputusan:** Internal bridge network tanpa port exposed ke publik untuk broker dan storage.

**Implementasi:**
```yaml
networks:
  app-network:
    driver: bridge
```

- Hanya aggregator port 8080 exposed untuk demo lokal
- Broker dan storage hanya dapat diakses dari dalam network
- Tidak ada akses ke layanan eksternal publik

### 6. Ordering

**Keputusan:** Menggunakan timestamp ISO8601 untuk ordering kasual, tidak menjamin total ordering.

**Alasan:**
- Total ordering memerlukan koordinasi yang mahal (Coulouris et al., 2011)
- Untuk use case log aggregation, exact ordering tidak kritis
- Timestamp cukup untuk debugging dan audit trail
- Trade-off acceptable untuk performa

**Batasan:**
- Clock drift antar node dapat menyebabkan ordering tidak akurat
- Event yang dihasilkan sangat cepat pada node yang sama mungkin memiliki timestamp yang sama

### 7. Penamaan Event

**Keputusan:** Topic menggunakan string deskriptif, event_id menggunakan UUID v4.

**Alasan:**
- UUID v4 secara matematis menjamin keunikan global tanpa koordinasi
- Probabilitas collision praktis nol
- Topic deskriptif memudahkan filtering dan querying
- Composite key (topic, event_id) memungkinkan event_id sama di topic berbeda

---

## Analisis Performa & Metrik

### Target Performa
- Proses ≥ 20.000 event dengan ≥ 30% duplikasi
- Responsif di bawah beban
- Latency < 500ms untuk 95% request

### Metrik yang Ditrack
1. **received**: Total event yang diterima
2. **unique_processed**: Event unik yang berhasil diproses
3. **duplicate_dropped**: Event duplikat yang ditolak
4. **uptime_seconds**: Waktu berjalan service
5. **topics**: Daftar topic yang aktif

### Hasil Uji (Expected)
Dengan 20.000 event dan 30% duplikasi:
- **received**: 20.000
- **unique_processed**: ~14.000 (70% dari total)
- **duplicate_dropped**: ~6.000 (30% dari total)
- **Throughput**: ~200-500 events/sec (tergantung hardware)
- **Latency**: < 100ms untuk single insert, < 500ms untuk batch

### Hasil Uji Konkurensi
Test `test_concurrent_inserts` membuktikan:
- 5 concurrent insert untuk event yang sama → 1 success, 4 rejected
- Tidak ada race condition atau data corruption
- Statistik diupdate secara konsisten

---

## Keterkaitan ke Bab 1–13

### Bab 1-2: Karakteristik Sistem Terdistribusi & Arsitektur
- **Karakteristik:** Konkurensi (multi-publisher), tidak adanya clock global (timestamp lokal), failure independen (crash recovery)
- **Arsitektur:** Pub-sub dipilih untuk decoupling producer-consumer, mendukung one-to-many communication

### Bab 3-4: Komunikasi & Penamaan
- **Delivery:** At-least-once delivery dengan idempotent consumer
- **Penamaan:** Topic deskriptif + UUID v4 untuk collision-resistant unique identifiers

### Bab 5: Waktu & Ordering
- **Ordering:** Timestamp ISO8601 untuk ordering kasual
- **Trade-off:** Tidak menjamin total ordering untuk performa

### Bab 6: Toleransi Kegagalan
- **Failure Modes:** Network partition, broker crash, database crash, aggregator crash
- **Mitigasi:** Retry dengan backoff, durable dedup store, health check, restart policy

### Bab 7: Konsistensi & Replikasi
- **Consistency:** Eventual consistency pada statistik
- **Role Idempotency:** Menjamin data akhir konsisten dan bebas duplikasi

### Bab 8-9: Transaksi & Kontrol Konkurensi (Penekanan)
- **ACID:** Transaksi atomic untuk insert event + update statistik
- **Isolation:** READ COMMITTED dengan trade-off performance-consistency
- **Lost Update Prevention:** Atomic updates dan unique constraints
- **Concurrency Control:** Optimistic locking via unique constraints, idempotent write pattern

### Bab 10-13: Keamanan, Penyimpanan, Koordinasi
- **Keamanan:** Jaringan lokal internal Compose, tidak ada akses eksternal
- **Penyimpanan:** Named volumes untuk persistensi data
- **Koordinasi:** Docker Compose orchestration, health check, readiness/liveness

---

## Cara Menjalankan

### Build & Start
```bash
docker compose up --build
```

### Akses Service
- Aggregator API: http://localhost:8080
- Swagger Docs: http://localhost:8080/docs

### Test Endpoint
```bash
# Health check
curl http://localhost:8080/health

# Publish event
curl -X POST http://localhost:8080/publish \
  -H "Content-Type: application/json" \
  -d '{"topic": "test", "event_id": "test_001", "timestamp": "2024-01-01T00:00:00Z", "source": "test", "payload": {}}'

# Get stats
curl http://localhost:8080/stats
```

### Run Tests
```bash
cd tests
pip install -r requirements.txt
pytest test_aggregator.py -v
```

### Load Testing
```bash
cd k6
k6 run load_test.js
```

---

## Deliverables

1. **Repository GitHub**
   - aggregator/ dan publisher/ dengan Dockerfile
   - docker-compose.yml
   - tests/ dengan 19 unit/integration tests
   - k6/load_test.js untuk load testing
   - README.md dengan instruksi lengkap
   - theory_answers.md dengan jawaban T1-T10
   - report.md (file ini)

2. **Video Demo** (≥ 25 menit)
   - Link: **[MASUKKAN LINK VIDEO YOUTUBE DISINI]**
   - Mencakup semua poin rubrik penilaian

---

## Referensi

Coulouris, G., Dollimore, J., Kindberg, T., & Blair, G. (2011). *Distributed systems: Concepts and design* (5th ed.). Pearson Education.

---

## Appendix: Test Coverage

### Unit/Integration Tests (19 Tests)

1. `test_database_connection` - Koneksi database dan inisialisasi schema
2. `test_insert_unique_event` - Insert event unik berhasil
3. `test_duplicate_event_dedup` - Event duplikat dideteksi dan ditolak
4. `test_stats_increment` - Counter statistik increment benar
5. `test_duplicate_counter` - Counter duplicate increment pada duplikat
6. `test_get_events` - Retrieve event dari database
7. `test_get_events_no_filter` - Retrieve semua event tanpa filter
8. `test_get_topics` - Retrieve daftar topic unik
9. `test_concurrent_inserts` - Concurrent insert handle race condition
10. `test_batch_unique_events` - Insert multiple event unik
11. `test_get_all_stats` - Retrieve semua statistik
12. `test_event_model_validation` - Validasi model event
13. `test_different_topics_dedup` - Dedup cross topic
14. `test_empty_payload` - Event dengan payload kosong
15. `test_large_payload` - Event dengan payload besar
16. `test_special_characters_in_topic` - Topic dengan karakter khusus
17. `test_transaction_atomicity` - Verifikasi atomicity transaksi
18. `test_persistence_dedup_after_reconnect` - Dedup persist setelah reconnect container
19. `test_stats_persistence_after_reconnect` - Statistik persist setelah reconnect container

### API Integration Tests (10 Tests)

1. `test_health_endpoint` - Health check endpoint responds correctly
2. `test_publish_single_event` - Publish single event via API
3. `test_publish_duplicate_event` - Duplicate event is rejected via API
4. `test_publish_batch_events` - Publish batch of events via API
5. `test_get_events_endpoint` - Get events via API
6. `test_get_stats_endpoint` - Get stats via API
7. `test_stats_consistency_after_operations` - Stats remain consistent after multiple operations
8. `test_concurrent_api_requests` - Concurrent API requests handle correctly
9. `test_invalid_event_schema` - Invalid event schema is rejected
10. `test_empty_payload` - Event with empty payload is accepted

### Coverage
- **Deduplication:** Tests 3, 5, 9, 13, 18, 3 (API)
- **Persistensi:** Tests 1, 17, 18, 19
- **Transaksi/Konkurensi:** Tests 4, 5, 9, 17, 18, 19, 7 (API), 8 (API)
- **Validasi Skema:** Test 12, 14, 15, 16, 9 (API)
- **API Consistency:** Tests 6, 7, 8, 11, 1-10 (API integration)
- **Stress:** Test 10
