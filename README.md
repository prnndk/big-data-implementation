# BPJS Kesehatan — Big Data Architecture

Arsitektur big data untuk aplikasi BPJS Kesehatan dengan **PostgreSQL** (primary + read replica), **Debezium CDC**, **Kafka**, **Spark** (Medallion Architecture), **MinIO**, **Elasticsearch**, **FastAPI**, dan frontend **HTML**.

## 🏗️ Architecture

```
┌─────────────┐     ┌──────────────────┐     ┌────────────────┐
│  HTML/CSS   │────▶│  FastAPI (8000)   │────▶│  PG Primary    │
│  (Nginx:80) │◀────│  Uvicorn         │◀────│  (5578)        │
└─────────────┘     └──────────────────┘     └───────┬────────┘
                           │                         │
                    Read Replica            Streaming Replication
                           │                         │
                    ┌──────▼──────┐          ┌───────▼────────┐
                    │ PG Replica  │          │   Debezium     │
                    │ (5579)      │          │   CDC          │
                    └─────────────┘          └───────┬────────┘
                                                     │
                                              ┌──────▼──────┐
                                              │   Kafka      │
                                              │   (9092)     │
                                              └──────┬──────┘
                                                     │
                    ┌────────────────────────────────┘
                    │ Medallion Architecture (Spark)
                    │
              ┌─────▼─────┐  ┌─────────────┐  ┌──────────────┐
              │  Bronze    │─▶│   Silver     │─▶│    Gold      │
              │  (raw)     │  │  (clean)     │  │ (denorm+ES)  │
              │  MinIO     │  │  MinIO       │  │ MinIO + ES   │
              │  .parquet  │  │  .parquet    │  │  .parquet    │
              └────────────┘  └─────────────┘  └──────┬───────┘
                                                      │
                                               ┌──────▼──────┐
                                               │Elasticsearch│
                                               │  (9200)     │
                                               └─────────────┘
```

## 📦 Services

| Service | Image | Host Port | Purpose |
|---------|-------|-----------|---------|
| postgres-primary | postgres:15 | **5578** | Main database (writes) |
| postgres-replica | postgres:15 | **5579** | Read replica (reads) |
| zookeeper | cp-zookeeper:7.5.0 | 2181 | Kafka coordination |
| kafka | cp-kafka:7.5.0 | 9092 | Message streaming |
| kafka-connect | debezium/connect:2.4 | 8083 | CDC connector |
| minio | minio/minio | 9000, 9001 | S3-compatible storage |
| spark-master | apache/spark:3.5.3 | 8080, 7077 | Spark master |
| spark-worker | apache/spark:3.5.3 | 8081 | Spark worker |
| elasticsearch | elasticsearch:8.11.0 | 9200 | Full-text search |
| backend | python:3.11 | 8000 | FastAPI API server |
| nginx | nginx:alpine | 80 | Frontend static files |

## 🚀 Quick Start

### 1. Start All Services

```bash
docker compose up -d
```

Wait for all services to be healthy:

```bash
docker compose ps
```

### 2. Register Debezium Connector

```bash
# Wait for Kafka Connect to be ready (~30 seconds after startup)
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d @debezium/register-connector.json

# Verify connector status
curl http://localhost:8083/connectors/bpjs-pg-connector/status
```

### 3. Open the Application

- **Frontend**: http://localhost
- **API Docs**: http://localhost:8000/docs

### 4. Generate Sample Data

Via the Dashboard UI (http://localhost), click **"⚡ Generate Bulk"** to generate data.

Or via API:

```bash
# Small seed (20 peserta, 10 faskes, 50 kunjungan)
curl -X POST http://localhost:8000/api/seed/small

# Custom bulk (e.g. 500 peserta, 50 faskes, 2000 kunjungan)
curl -X POST http://localhost:8000/api/seed/generate \
  -H "Content-Type: application/json" \
  -d '{"jumlah_peserta": 500, "jumlah_faskes": 50, "jumlah_kunjungan": 2000}'
```

### 5. Run Spark Jobs (Medallion Architecture)

```bash
# Bronze: Kafka CDC events → raw parquet on MinIO
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
  /opt/spark-apps/bronze_job.py batch

# Silver: raw parquet → clean, deduplicated parquet
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
  /opt/spark-apps/silver_job.py

# Gold: clean parquet → denormalized parquet + Elasticsearch index
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262,org.elasticsearch:elasticsearch-spark-30_2.12:8.11.0 \
  /opt/spark-apps/gold_job.py
```

### 6. Verify Elasticsearch Index

```bash
# Check index exists
curl http://localhost:9200/kunjungan_gold/_count

# Test search
curl "http://localhost:9200/kunjungan_gold/_search?q=demam&pretty"
```

### 7. Search via Frontend

Open http://localhost/kunjungan.html and use the search bar to search visits by patient name, facility, or diagnosis keywords.

## 📂 Project Structure

```
big-data-impmenetation/
├── docker-compose.yml          # All services
├── .env                        # Environment variables
├── README.md
│
├── postgres/
│   ├── init-primary.sql        # Schema + replication setup
│   ├── primary-pg_hba.conf     # Auth config
│   └── init-replica.sh         # Replica bootstrap script
│
├── backend/
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── main.py                 # FastAPI entry point
│   ├── database.py             # Primary + Replica engines
│   ├── models.py               # SQLAlchemy ORM
│   ├── schemas.py              # Pydantic schemas
│   └── routes/
│       ├── peserta.py          # CRUD peserta
│       ├── faskes.py           # CRUD faskes
│       ├── kunjungan.py        # CRUD + ES search
│       ├── dashboard.py        # Aggregates + word cloud
│       └── seed.py             # Bulk data generation
│
├── frontend/
│   ├── index.html              # Dashboard (charts + word cloud)
│   ├── kunjungan.html          # Visit search (ES) + list
│   ├── peserta.html            # Member management
│   ├── faskes.html             # Facility management
│   └── css/
│       └── style.css           # Minimalist design system
│
├── spark/
│   ├── bronze_job.py           # Kafka → raw parquet (MinIO)
│   ├── silver_job.py           # Clean + deduplicate parquet
│   └── gold_job.py             # Denormalize → ES index
│
├── debezium/
│   ├── register-connector.json # Debezium PG connector config
│   └── register.sh             # Registration script
│
└── nginx/
    └── nginx.conf              # Static files + API proxy
```

## 🔍 Data Flow

1. **Write**: User creates peserta/faskes/kunjungan → FastAPI → **PostgreSQL Primary** (port 5578)
2. **Replicate**: Primary streams WAL → **PostgreSQL Replica** (port 5579) in real-time
3. **Read**: All read queries → **Read Replica** for load distribution
4. **CDC**: **Debezium** captures changes → **Kafka** topics
5. **Bronze**: **Spark** reads Kafka → writes raw `.parquet` to **MinIO** `bronze/`
6. **Silver**: **Spark** cleans & deduplicates → writes `.parquet` to **MinIO** `silver/`
7. **Gold**: **Spark** joins tables → writes denormalized `.parquet` to **MinIO** `gold/` + indexes to **Elasticsearch**
8. **Search**: Frontend search → FastAPI → **Elasticsearch** multi-match query
9. **Dashboard**: Frontend charts → FastAPI → **Read Replica** aggregates

## 🛠️ Admin UIs

| Tool | URL |
|------|-----|
| Frontend Dashboard | http://localhost |
| FastAPI Swagger | http://localhost:8000/docs |
| MinIO Console | http://localhost:9001 (admin: `minio_admin` / `minio_secret_2024`) |
| Spark Master UI | http://localhost:8080 |
| Kafka Connect | http://localhost:8083/connectors |
| Elasticsearch | http://localhost:9200 |
