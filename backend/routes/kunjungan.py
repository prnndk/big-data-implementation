import os
from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select
from database import get_primary_db, get_replica_db
from models import Kunjungan, Peserta, Faskes
from schemas import KunjunganCreate, KunjunganResponse
from typing import List, Optional
from elasticsearch import Elasticsearch

router = APIRouter(prefix="/api/kunjungan", tags=["Kunjungan"])

ES_HOST = os.getenv("ES_HOST", "http://localhost:9200")


def get_es_client():
    return Elasticsearch(ES_HOST)


@router.get("/", response_model=List[KunjunganResponse])
async def list_kunjungan(
    skip: int = 0,
    limit: int = 50,
    db: AsyncSession = Depends(get_replica_db)
):
    """List all kunjungan with peserta & faskes names (reads from replica)."""
    query = (
        select(
            Kunjungan.id,
            Kunjungan.peserta_id,
            Kunjungan.faskes_id,
            Kunjungan.tanggal_kunjungan,
            Kunjungan.poli,
            Kunjungan.diagnosis_awal,
            Kunjungan.created_at,
            Peserta.nama.label("peserta_nama"),
            Faskes.nama.label("faskes_nama"),
        )
        .join(Peserta, Kunjungan.peserta_id == Peserta.id)
        .join(Faskes, Kunjungan.faskes_id == Faskes.id)
        .order_by(Kunjungan.id.desc())
        .offset(skip)
        .limit(limit)
    )
    result = await db.execute(query)
    rows = result.all()
    return [
        KunjunganResponse(
            id=r.id,
            peserta_id=r.peserta_id,
            faskes_id=r.faskes_id,
            tanggal_kunjungan=r.tanggal_kunjungan,
            poli=r.poli,
            diagnosis_awal=r.diagnosis_awal,
            created_at=r.created_at,
            peserta_nama=r.peserta_nama,
            faskes_nama=r.faskes_nama,
        )
        for r in rows
    ]


@router.post("/", response_model=KunjunganResponse, status_code=201)
async def create_kunjungan(data: KunjunganCreate, db: AsyncSession = Depends(get_primary_db)):
    """Create a new kunjungan (writes to primary)."""
    kunjungan = Kunjungan(**data.model_dump())
    db.add(kunjungan)
    await db.commit()
    await db.refresh(kunjungan)
    return kunjungan


@router.get("/search")
async def search_kunjungan(
    q: str = Query(..., min_length=1, description="Search query"),
    size: int = Query(50, ge=1, le=200),
):
    """
    Search kunjungan via Elasticsearch.
    Searches across: peserta_nama, faskes_nama, diagnosis_awal.
    """
    es = get_es_client()
    index_name = "kunjungan_gold"

    # Check if index exists
    if not es.indices.exists(index=index_name):
        return {"results": [], "total": 0, "message": "Elasticsearch index not yet created. Run Spark gold job first."}

    body = {
        "query": {
            "multi_match": {
                "query": q,
                "fields": ["peserta_nama^2", "faskes_nama^2", "diagnosis_awal", "poli"],
                "type": "best_fields",
                "fuzziness": "AUTO"
            }
        },
        "size": size,
        "sort": [{"_score": "desc"}, {"tanggal_kunjungan": "desc"}]
    }

    result = es.search(index=index_name, body=body)

    hits = result.get("hits", {})
    return {
        "results": [
            {
                "id": hit["_source"].get("id"),
                "peserta_nama": hit["_source"].get("peserta_nama"),
                "no_bpjs": hit["_source"].get("no_bpjs"),
                "faskes_nama": hit["_source"].get("faskes_nama"),
                "poli": hit["_source"].get("poli"),
                "diagnosis_awal": hit["_source"].get("diagnosis_awal"),
                "tanggal_kunjungan": hit["_source"].get("tanggal_kunjungan"),
                "score": hit["_score"],
            }
            for hit in hits.get("hits", [])
        ],
        "total": hits.get("total", {}).get("value", 0),
    }
