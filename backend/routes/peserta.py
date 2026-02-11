from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select
from database import get_primary_db, get_replica_db
from models import Peserta
from schemas import PesertaCreate, PesertaResponse
from typing import List

router = APIRouter(prefix="/api/peserta", tags=["Peserta"])


@router.get("/", response_model=List[PesertaResponse])
async def list_peserta(
    skip: int = 0,
    limit: int = 50,
    db: AsyncSession = Depends(get_replica_db)
):
    """List all peserta (reads from replica)."""
    result = await db.execute(
        select(Peserta).order_by(Peserta.id.desc()).offset(skip).limit(limit)
    )
    return result.scalars().all()


@router.get("/{peserta_id}", response_model=PesertaResponse)
async def get_peserta(peserta_id: int, db: AsyncSession = Depends(get_replica_db)):
    """Get a single peserta by ID (reads from replica)."""
    result = await db.execute(select(Peserta).where(Peserta.id == peserta_id))
    peserta = result.scalar_one_or_none()
    if not peserta:
        raise HTTPException(status_code=404, detail="Peserta not found")
    return peserta


@router.post("/", response_model=PesertaResponse, status_code=201)
async def create_peserta(data: PesertaCreate, db: AsyncSession = Depends(get_primary_db)):
    """Create a new peserta (writes to primary)."""
    peserta = Peserta(**data.model_dump())
    db.add(peserta)
    await db.commit()
    await db.refresh(peserta)
    return peserta
