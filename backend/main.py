import os
from contextlib import asynccontextmanager
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from elasticsearch import Elasticsearch

from routes.peserta import router as peserta_router
from routes.faskes import router as faskes_router
from routes.kunjungan import router as kunjungan_router
from routes.dashboard import router as dashboard_router
from routes.seed import router as seed_router


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Startup and shutdown events."""
    # Startup: verify Elasticsearch connection
    es_host = os.getenv("ES_HOST", "http://localhost:9200")
    try:
        es = Elasticsearch(es_host)
        if es.ping():
            print(f"✅ Connected to Elasticsearch at {es_host}")
        else:
            print(f"⚠️  Elasticsearch not reachable at {es_host}")
    except Exception as e:
        print(f"⚠️  Elasticsearch connection failed: {e}")

    print("🚀 BPJS Kesehatan API server started")
    yield
    print("🛑 BPJS Kesehatan API server shutting down")


app = FastAPI(
    title="BPJS Kesehatan - Big Data API",
    description="API untuk aplikasi BPJS Kesehatan dengan arsitektur big data (PostgreSQL, Debezium CDC, Spark, Elasticsearch)",
    version="1.0.0",
    lifespan=lifespan,
)

# CORS
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Include routers
app.include_router(peserta_router)
app.include_router(faskes_router)
app.include_router(kunjungan_router)
app.include_router(dashboard_router)
app.include_router(seed_router)


@app.get("/api/health")
async def health_check():
    """Health check endpoint."""
    es_host = os.getenv("ES_HOST", "http://localhost:9200")
    es_status = "unknown"
    try:
        es = Elasticsearch(es_host)
        es_status = "connected" if es.ping() else "disconnected"
    except Exception:
        es_status = "error"

    return {
        "status": "healthy",
        "service": "BPJS Kesehatan API",
        "elasticsearch": es_status,
    }
