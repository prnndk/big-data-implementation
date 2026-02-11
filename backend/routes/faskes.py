from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select
from database import get_primary_db, get_replica_db
from models import Faskes
from schemas import FaskesCreate, FaskesResponse
from typing import List

router = APIRouter(prefix="/api/faskes", tags=["Faskes"])


@router.get("/", response_model=List[FaskesResponse])
async def list_faskes(
    skip: int = 0,
    limit: int = 50,
    db: AsyncSession = Depends(get_replica_db)
):
    """List all faskes (reads from replica)."""
    result = await db.execute(
        select(Faskes).order_by(Faskes.id.desc()).offset(skip).limit(limit)
    )
    return result.scalars().all()


@router.get("/{faskes_id}", response_model=FaskesResponse)
async def get_faskes(faskes_id: int, db: AsyncSession = Depends(get_replica_db)):
    """Get a single faskes by ID (reads from replica)."""
    result = await db.execute(select(Faskes).where(Faskes.id == faskes_id))
    faskes = result.scalar_one_or_none()
    if not faskes:
        raise HTTPException(status_code=404, detail="Faskes not found")
    return faskes


@router.post("/", response_model=FaskesResponse, status_code=201)
async def create_faskes(data: FaskesCreate, db: AsyncSession = Depends(get_primary_db)):
    """Create a new faskes (writes to primary)."""
    faskes = Faskes(**data.model_dump())
    db.add(faskes)
    await db.commit()
    await db.refresh(faskes)
    return faskes
