from pydantic import BaseModel
from typing import Optional
from datetime import date, datetime


# ============================================
# Peserta Schemas
# ============================================

class PesertaCreate(BaseModel):
    no_bpjs: str
    nama: str
    tanggal_lahir: date
    jenis_kelamin: str
    alamat: Optional[str] = None
    kelas_perawatan: int


class PesertaResponse(BaseModel):
    id: int
    no_bpjs: str
    nama: str
    tanggal_lahir: date
    jenis_kelamin: str
    alamat: Optional[str] = None
    kelas_perawatan: int
    created_at: Optional[datetime] = None

    class Config:
        from_attributes = True


# ============================================
# Faskes Schemas
# ============================================

class FaskesCreate(BaseModel):
    kode_faskes: str
    nama: str
    tipe: str
    alamat: Optional[str] = None
    kota: str


class FaskesResponse(BaseModel):
    id: int
    kode_faskes: str
    nama: str
    tipe: str
    alamat: Optional[str] = None
    kota: str
    created_at: Optional[datetime] = None

    class Config:
        from_attributes = True


# ============================================
# Kunjungan Schemas
# ============================================

class KunjunganCreate(BaseModel):
    peserta_id: int
    faskes_id: int
    tanggal_kunjungan: date
    poli: str
    diagnosis_awal: str


class KunjunganResponse(BaseModel):
    id: int
    peserta_id: int
    faskes_id: int
    tanggal_kunjungan: date
    poli: str
    diagnosis_awal: str
    created_at: Optional[datetime] = None
    peserta_nama: Optional[str] = None
    faskes_nama: Optional[str] = None

    class Config:
        from_attributes = True


# ============================================
# Dashboard Schemas
# ============================================

class AggregateItem(BaseModel):
    label: str
    count: int


class WordCloudItem(BaseModel):
    text: str
    value: int


# ============================================
# Bulk Generate Schema
# ============================================

class BulkGenerateRequest(BaseModel):
    jumlah_peserta: int = 100
    jumlah_faskes: int = 20
    jumlah_kunjungan: int = 500
