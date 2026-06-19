# UAS Sistem Terdistribusi - Pub-Sub Log Aggregator

Sistem Pub-Sub Log Aggregator terdistribusi dengan Idempotent Consumer, Deduplication, dan Transaksi/Kontrol Konkurensi menggunakan Docker Compose.

## Arsitektur

Sistem terdiri dari 4 layanan utama yang berjalan dalam Docker Compose:

- **aggregator**: API service (FastAPI) untuk menerima dan memproses event dengan idempotency
- **publisher**: Event generator/simulator yang mengirim event (termasuk duplikat) ke aggregator
- **broker**: Redis sebagai message broker untuk pub-sub pattern
- **storage**: PostgreSQL sebagai database persisten dengan dedup store

### Fitur Utama

- **Idempotency**: Event duplikat dideteksi dan ditolak berdasarkan unique constraint (topic, event_id)
- **Deduplication Persisten**: Database dengan named volumes mencegah reprocessing setelah crash/restart
- **Transaksi & Kontrol Konkurensi**: Menggunakan PostgreSQL READ COMMITTED isolation dengan unique constraints dan atomic updates
- **At-least-once Delivery**: Publisher mengirim duplikat, sistem tetap konsisten
- **Observability**: Endpoint `/stats` dan comprehensive logging

## Persyaratan

- Docker Engine 20.10+
- Docker Compose 2.0+
- (Opsional) Python 3.11+ untuk development lokal
- (Opsional) K6 untuk load testing

## Cara Menjalankan

### 1. Build dan Jalankan dengan Docker Compose

```bash
# Build dan start semua service
docker compose up --build

# Atau di background
docker compose up --build -d
```

Service akan tersedia di:
- Aggregator API: http://localhost:8080
- API Documentation (Swagger): http://localhost:8080/docs

### 2. Cek Status Service

```bash
# Cek status semua container
docker compose ps

# Lihat logs aggregator
docker compose logs -f aggregator

# Lihat logs publisher
docker compose logs -f publisher
```

### 3. Test Endpoint

```bash
# Health check
curl http://localhost:8080/health

# Publish single event
curl -X POST http://localhost:8080/publish \
  -H "Content-Type: application/json" \
  -d '{
    "topic": "test_topic",
    "event_id": "test_event_001",
    "timestamp": "2024-01-01T00:00:00Z",
    "source": "manual_test",
    "payload": {"message": "test"}
  }'

# Publish batch events
curl -X POST http://localhost:8080/publish/batch \
  -H "Content-Type: application/json" \
  -d '{
    "events": [
      {
        "topic": "test_topic",
        "event_id": "batch_001",
        "timestamp": "2024-01-01T00:00:00Z",
        "source": "manual_test",
        "payload": {"message": "batch test 1"}
      },
      {
        "topic": "test_topic",
        "event_id": "batch_002",
        "timestamp": "2024-01-01T00:00:00Z",
        "source": "manual_test",
        "payload": {"message": "batch test 2"}
      }
    ]
  }'

# Get events
curl http://localhost:8080/events?topic=test_topic

# Get statistics
curl http://localhost:8080/stats
```

### 4. Stop dan Cleanup

```bash
# Stop semua service
docker compose down

# Stop dan hapus volumes (hapus data)
docker compose down -v
```

## Development Lokal

### Aggregator Service

```bash
cd aggregator

# Install dependencies
pip install -r requirements.txt

# Set environment variables
export DATABASE_URL=postgresql://user:pass@localhost:5432/db
export BROKER_URL=redis://localhost:6379

# Jalankan service
uvicorn main:app --reload --host 0.0.0.0 --port 8080
```

### Publisher Service

```bash
cd publisher

# Install dependencies
pip install -r requirements.txt

# Jalankan publisher (continuous mode)
python publisher.py --mode continuous --duration 60 --rate 10 --duplicate-prob 0.3

# Jalankan publisher (stress test mode)
python publisher.py --mode stress --total 20000 --batch-size 100 --duplicate-prob 0.3

# Jalankan publisher (single event)
python publisher.py --mode single --target http://localhost:8080
```

## Testing

### Unit/Integration Tests

```bash
cd tests

# Install dependencies
pip install -r requirements.txt

# Jalankan semua tests
pytest test_aggregator.py -v

# Jalankan test spesifik
pytest test_aggregator.py::test_insert_unique_event -v
```

### Load Testing dengan K6

```bash
cd k6

# Install K6 (jika belum)
# https://k6.io/docs/getting-started/installation/

# Jalankan load test
k6 run load_test.js

# Dengan environment variables
BASE_URL=http://localhost:8080 TOTAL_EVENTS=20000 DUPLICATE_PROBABILITY=0.3 k6 run load_test.js
```

## Struktur Project

```
.
├── aggregator/
│   ├── main.py              # FastAPI application
│   ├── database.py          # Database layer dengan transaksi & dedup
│   ├── models.py            # Pydantic models
│   ├── config.py            # Configuration
│   ├── requirements.txt     # Python dependencies
│   └── Dockerfile           # Docker image untuk aggregator
├── publisher/
│   ├── publisher.py         # Event generator/simulator
│   ├── requirements.txt     # Python dependencies
│   └── Dockerfile           # Docker image untuk publisher
├── tests/
│   ├── test_aggregator.py   # Unit/integration tests (19 tests)
│   ├── test_api_integration.py  # API integration tests (10 tests)
│   └── requirements.txt     # Test dependencies
├── k6/
│   └── load_test.js         # K6 load test script
├── docker-compose.yml       # Docker Compose orchestration
├── theory_answers.md        # Jawaban teori T1-T10
├── report.md                # Laporan lengkap
└── README.md                # File ini
```

## API Endpoints

### POST /publish
Publish single event ke aggregator.

**Request Body:**
```json
{
  "topic": "string",
  "event_id": "string",
  "timestamp": "ISO8601",
  "source": "string",
  "payload": { ... }
}
```

**Response:**
```json
{
  "status": "accepted|duplicate",
  "topic": "string",
  "event_id": "string",
  "message": "string"
}
```

### POST /publish/batch
Publish multiple events dalam batch.

**Request Body:**
```json
{
  "events": [
    { ...event... },
    { ...event... }
  ]
}
```

**Response:**
```json
{
  "total": 10,
  "accepted": 7,
  "duplicate": 3,
  "error": 0,
  "results": [...]
}
```

### GET /events
Get processed events, opsional filter by topic.

**Query Parameters:**
- `topic` (optional): Filter by topic
- `limit` (optional, default 100): Max events to return

**Response:**
```json
{
  "count": 100,
  "events": [...]
}
```

### GET /stats
Get system statistics.

**Response:**
```json
{
  "received": 15000,
  "unique_processed": 10500,
  "duplicate_dropped": 4500,
  "topics": ["user_activity", "system_logs", ...],
  "uptime_seconds": 3600.5
}
```

### GET /health
Health check endpoint.

**Response:**
```json
{
  "status": "healthy",
  "service": "UAS Log Aggregator"
}
```

## Keputusan Desain

### Idempotency & Deduplication
- Menggunakan unique constraint pada kolom (topic, event_id) di PostgreSQL
- Insert dalam transaksi atomic dengan update statistik
- Duplicate detection melalui UniqueViolationError catch

### Transaksi & Kontrol Konkurensi
- Isolation level: READ COMMITTED (PostgreSQL default)
- Atomic updates untuk statistik: `UPDATE stats SET value = value + 1`
- Unique constraint sebagai optimistic locking untuk dedup
- Multi-worker support tanpa explicit locking

### Persistensi
- Named volumes untuk PostgreSQL data (pg_data)
- Named volumes untuk Redis data (broker_data)
- Data tetap ada meski container dihapus/recreated

### Keamanan Jaringan
- Internal bridge network (app-network)
- Tidak ada port exposed ke publik untuk broker dan storage
- Hanya aggregator port 8080 exposed untuk demo lokal

### Ordering
- Timestamp ISO8601 untuk ordering kasual
- Tidak menjamin total ordering (trade-off untuk performa)
- Cukup untuk use case log aggregation

## Asumsi

- Sistem berjalan di jaringan lokal Docker Compose
- Tidak ada akses ke layanan eksternal publik
- Clock drift dapat ditoleransi untuk use case ini
- Eventual consistency dapat diterima untuk statistik
- UUID v4 memberikan keunikan global yang cukup

## Troubleshooting

### Container tidak start
```bash
# Cek logs
docker compose logs aggregator
docker compose logs storage

# Cek health status
docker compose ps
```

### Database connection error
- Pastikan container storage sudah ready (health check)
- Cek environment variables di docker-compose.yml
- Tunggu beberapa detik setelah `docker compose up`

### Port 8080 already in use
```bash
# Ubah port mapping di docker-compose.yml
# Contoh: "8081:8080" alih-alih "8080:8080"
```

### Data hilang setelah restart
- Pastikan menggunakan named volumes (bukan bind mounts)
- Jangan gunakan `docker compose down -v` untuk hapus data
- Cek volume dengan `docker volume ls`

## Video Demo

Link video demo (YouTube unlisted/public): **[MASUKKAN LINK VIDEO YOUTUBE DISINI]**

Video mencakup:
- Arsitektur multi-service dan alasan desain
- Build image dan menjalankan Compose
- Pengiriman event duplikat dan bukti idempotency
- Demonstrasi transaksi/konkurensi multi-worker
- GET /events dan GET /stats sebelum/sesudah
- Crash/recreate container + bukti data persisten
- Keamanan jaringan lokal
- Observability (logging, metrik)

## Referensi

- Coulouris, G., Dollimore, J., Kindberg, T., & Blair, G. (2011). *Distributed systems: Concepts and design* (5th ed.). Pearson Education.
- FastAPI Documentation: https://fastapi.tiangolo.com/
- PostgreSQL Documentation: https://www.postgresql.org/docs/
- Docker Compose Documentation: https://docs.docker.com/compose/
# UAS-SISTER-A
