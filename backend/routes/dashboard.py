import re
from collections import Counter
from fastapi import APIRouter, Depends
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, func
from database import get_replica_db
from models import Kunjungan, Faskes
from schemas import AggregateItem, WordCloudItem
from typing import List

router = APIRouter(prefix="/api/dashboard", tags=["Dashboard"])

# Indonesian stop words to exclude from word cloud
STOP_WORDS = {
    "dan", "atau", "yang", "di", "ke", "dari", "untuk", "dengan", "pada",
    "ini", "itu", "adalah", "dalam", "oleh", "sebagai", "karena", "tidak",
    "akan", "sudah", "telah", "juga", "serta", "dapat", "bisa", "harus",
    "ada", "merasa", "sangat", "pasien", "keluhan", "bahwa", "sedang",
    "seperti", "secara", "lebih", "saat", "hari", "dua", "tiga",
    "pertama", "kedua", "ketiga", "satu", "sejak", "setelah", "sebelum",
    "begitu", "tersebut", "lalu", "kemudian", "atas", "bawah", "kiri",
    "kanan", "tengah", "antara", "tentang", "tanpa", "tetapi", "namun",
    "sering", "kadang", "hampir", "selalu", "belum", "sudah", "masih",
    "pernah", "hanya", "lagi", "maka", "agar", "supaya", "diri",
    "masing", "para", "semua", "beberapa", "banyak", "sedikit",
    "suatu", "sebuah", "orang", "hal", "berupa", "terasa", "dirasakan",
    "mengalami", "dialami", "mengeluh", "mengeluhkan",
}


@router.get("/kunjungan-per-poli", response_model=List[AggregateItem])
async def kunjungan_per_poli(db: AsyncSession = Depends(get_replica_db)):
    """Count kunjungan grouped by poli (reads from replica)."""
    result = await db.execute(
        select(Kunjungan.poli, func.count(Kunjungan.id).label("count"))
        .group_by(Kunjungan.poli)
        .order_by(func.count(Kunjungan.id).desc())
    )
    rows = result.all()
    return [AggregateItem(label=row.poli, count=row.count) for row in rows]


@router.get("/kunjungan-per-faskes", response_model=List[AggregateItem])
async def kunjungan_per_faskes(db: AsyncSession = Depends(get_replica_db)):
    """Count kunjungan grouped by faskes (reads from replica)."""
    result = await db.execute(
        select(Faskes.nama, func.count(Kunjungan.id).label("count"))
        .join(Faskes, Kunjungan.faskes_id == Faskes.id)
        .group_by(Faskes.nama)
        .order_by(func.count(Kunjungan.id).desc())
    )
    rows = result.all()
    return [AggregateItem(label=row.nama, count=row.count) for row in rows]


@router.get("/wordcloud-diagnosis", response_model=List[WordCloudItem])
async def wordcloud_diagnosis(db: AsyncSession = Depends(get_replica_db)):
    """Generate word frequency from diagnosis_awal for word cloud (reads from replica)."""
    result = await db.execute(select(Kunjungan.diagnosis_awal))
    diagnoses = result.scalars().all()

    # Count word frequencies
    word_counter = Counter()
    for diagnosis in diagnoses:
        if diagnosis:
            # Clean and tokenize
            words = re.findall(r'[a-zA-Z]+', diagnosis.lower())
            # Filter stop words and short words
            meaningful = [w for w in words if w not in STOP_WORDS and len(w) > 2]
            word_counter.update(meaningful)

    # Return top 100 words
    return [
        WordCloudItem(text=word, value=count)
        for word, count in word_counter.most_common(100)
    ]
