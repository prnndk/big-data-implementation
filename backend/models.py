from sqlalchemy import Column, Integer, String, Text, Date, DateTime, ForeignKey, CheckConstraint
from sqlalchemy.orm import relationship
from sqlalchemy.sql import func
from database import Base


class Peserta(Base):
    __tablename__ = "peserta"

    id = Column(Integer, primary_key=True, index=True)
    no_bpjs = Column(String(13), unique=True, nullable=False, index=True)
    nama = Column(String(255), nullable=False)
    tanggal_lahir = Column(Date, nullable=False)
    jenis_kelamin = Column(String(1), nullable=False)
    alamat = Column(Text)
    kelas_perawatan = Column(Integer, nullable=False)
    created_at = Column(DateTime, server_default=func.now())
    updated_at = Column(DateTime, server_default=func.now(), onupdate=func.now())

    kunjungan = relationship("Kunjungan", back_populates="peserta")


class Faskes(Base):
    __tablename__ = "faskes"

    id = Column(Integer, primary_key=True, index=True)
    kode_faskes = Column(String(20), unique=True, nullable=False, index=True)
    nama = Column(String(255), nullable=False)
    tipe = Column(String(20), nullable=False)
    alamat = Column(Text)
    kota = Column(String(100), nullable=False)
    created_at = Column(DateTime, server_default=func.now())

    kunjungan = relationship("Kunjungan", back_populates="faskes")


class Kunjungan(Base):
    __tablename__ = "kunjungan"

    id = Column(Integer, primary_key=True, index=True)
    peserta_id = Column(Integer, ForeignKey("peserta.id", ondelete="CASCADE"), nullable=False)
    faskes_id = Column(Integer, ForeignKey("faskes.id", ondelete="CASCADE"), nullable=False)
    tanggal_kunjungan = Column(Date, nullable=False, server_default=func.current_date())
    poli = Column(String(100), nullable=False)
    diagnosis_awal = Column(Text, nullable=False)
    created_at = Column(DateTime, server_default=func.now())

    peserta = relationship("Peserta", back_populates="kunjungan")
    faskes = relationship("Faskes", back_populates="kunjungan")
