-- ===========================================
-- BPJS Kesehatan Database Schema
-- ===========================================

-- Enable extensions
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- ===========================================
-- TABLES
-- ===========================================

CREATE TABLE peserta (
    id SERIAL PRIMARY KEY,
    no_bpjs VARCHAR(13) UNIQUE NOT NULL,
    nama VARCHAR(255) NOT NULL,
    tanggal_lahir DATE NOT NULL,
    jenis_kelamin VARCHAR(1) NOT NULL CHECK (jenis_kelamin IN ('L', 'P')),
    alamat TEXT,
    kelas_perawatan INTEGER NOT NULL CHECK (kelas_perawatan IN (1, 2, 3)),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE faskes (
    id SERIAL PRIMARY KEY,
    kode_faskes VARCHAR(20) UNIQUE NOT NULL,
    nama VARCHAR(255) NOT NULL,
    tipe VARCHAR(20) NOT NULL CHECK (tipe IN ('Puskesmas', 'Klinik', 'Rumah Sakit')),
    alamat TEXT,
    kota VARCHAR(100) NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE kunjungan (
    id SERIAL PRIMARY KEY,
    peserta_id INTEGER NOT NULL REFERENCES peserta(id) ON DELETE CASCADE,
    faskes_id INTEGER NOT NULL REFERENCES faskes(id) ON DELETE CASCADE,
    tanggal_kunjungan DATE NOT NULL DEFAULT CURRENT_DATE,
    poli VARCHAR(100) NOT NULL,
    diagnosis_awal TEXT NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ===========================================
-- INDEXES
-- ===========================================

CREATE INDEX idx_kunjungan_peserta ON kunjungan(peserta_id);
CREATE INDEX idx_kunjungan_faskes ON kunjungan(faskes_id);
CREATE INDEX idx_kunjungan_tanggal ON kunjungan(tanggal_kunjungan);
CREATE INDEX idx_kunjungan_poli ON kunjungan(poli);
CREATE INDEX idx_peserta_nama ON peserta(nama);
CREATE INDEX idx_faskes_kota ON faskes(kota);

-- ===========================================
-- PUBLICATION FOR DEBEZIUM CDC
-- ===========================================

CREATE PUBLICATION dbz_publication FOR ALL TABLES;

-- ===========================================
-- REPLICATION USER
-- ===========================================

DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'replicator') THEN
        CREATE ROLE replicator WITH REPLICATION LOGIN PASSWORD 'repl_secret_2024';
    END IF;
END
$$;

-- Grant necessary permissions
GRANT SELECT ON ALL TABLES IN SCHEMA public TO replicator;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO replicator;
