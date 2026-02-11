import os
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession, async_sessionmaker
from sqlalchemy.orm import DeclarativeBase

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql+asyncpg://bpjs_admin:bpjs_secret_2024@localhost:5578/bpjs_kesehatan")
DATABASE_REPLICA_URL = os.getenv("DATABASE_REPLICA_URL", "postgresql+asyncpg://bpjs_admin:bpjs_secret_2024@localhost:5579/bpjs_kesehatan")

# Primary engine (writes)
primary_engine = create_async_engine(DATABASE_URL, echo=False, pool_size=10, max_overflow=20)

# Replica engine (reads)
replica_engine = create_async_engine(DATABASE_REPLICA_URL, echo=False, pool_size=10, max_overflow=20)

PrimarySessionLocal = async_sessionmaker(bind=primary_engine, class_=AsyncSession, expire_on_commit=False)
ReplicaSessionLocal = async_sessionmaker(bind=replica_engine, class_=AsyncSession, expire_on_commit=False)


class Base(DeclarativeBase):
    pass


async def get_primary_db():
    """Get a session connected to the PRIMARY database (for writes)."""
    async with PrimarySessionLocal() as session:
        try:
            yield session
        finally:
            await session.close()


async def get_replica_db():
    """Get a session connected to the READ REPLICA (for reads)."""
    try:
        async with ReplicaSessionLocal() as session:
            try:
                yield session
            finally:
                await session.close()
    except Exception:
        # Fallback to primary if replica is not available
        async with PrimarySessionLocal() as session:
            try:
                yield session
            finally:
                await session.close()
