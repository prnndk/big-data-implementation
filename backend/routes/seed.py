import random
from datetime import date, timedelta
from fastapi import APIRouter, Depends
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import text
from database import get_primary_db
from models import Peserta, Faskes, Kunjungan
from schemas import BulkGenerateRequest

router = APIRouter(prefix="/api/seed", tags=["Seed Data"])

# ==================================
# Realistic Indonesian Data Templates
# ==================================

NAMA_DEPAN = [
    "Ahmad", "Budi", "Cahya", "Dewi", "Eko", "Fitri", "Gunawan", "Hadi",
    "Indra", "Joko", "Kartini", "Lestari", "Made", "Nur", "Oki", "Putri",
    "Rahmat", "Siti", "Tri", "Umar", "Vina", "Wati", "Yani", "Zainal",
    "Agus", "Bambang", "Citra", "Dian", "Endang", "Fajar", "Galih",
    "Hendra", "Irfan", "Jasmine", "Kurnia", "Linda", "Mega", "Nanda",
    "Oscar", "Prabowo", "Ratna", "Surya", "Taufik", "Utami", "Wahyu",
    "Rini", "Sari", "Ayu", "Bagus", "Doni", "Eka", "Febri", "Gita",
]

NAMA_BELAKANG = [
    "Pratama", "Putri", "Wijaya", "Kusuma", "Santoso", "Wibowo", "Nugroho",
    "Hidayat", "Permana", "Suryadi", "Handoko", "Saputra", "Rahayu",
    "Utomo", "Setiawan", "Purnama", "Laksono", "Hartono", "Susanto",
    "Kurniawan", "Firmansyah", "Ramadhan", "Adriano", "Prasetyo", "Iskandar",
    "Hakim", "Fauzi", "Ardiansyah", "Salim", "Maulana",
]

KOTA_LIST = [
    "Jakarta Pusat", "Jakarta Selatan", "Jakarta Barat", "Jakarta Timur", "Jakarta Utara",
    "Bandung", "Surabaya", "Semarang", "Yogyakarta", "Medan",
    "Makassar", "Palembang", "Denpasar", "Malang", "Bogor",
    "Bekasi", "Tangerang", "Depok", "Solo", "Cirebon",
]

ALAMAT_JALAN = [
    "Jl. Merdeka", "Jl. Sudirman", "Jl. Gatot Subroto", "Jl. Diponegoro",
    "Jl. Ahmad Yani", "Jl. Pahlawan", "Jl. Veteran", "Jl. Cendana",
    "Jl. Melati", "Jl. Mawar", "Jl. Kenanga", "Jl. Anggrek",
    "Jl. Kartini", "Jl. Hasanuddin", "Jl. Imam Bonjol", "Jl. Thamrin",
]

TIPE_FASKES = ["Puskesmas", "Klinik", "Rumah Sakit"]

POLI_LIST = [
    "Poli Umum", "Poli Gigi", "Poli Anak", "Poli Mata",
    "Poli Jantung", "Poli Paru", "Poli Kulit", "Poli Saraf",
    "Poli Bedah", "Poli Orthopedi", "Poli THT", "Poli Kandungan",
    "Poli Dalam", "Poli Jiwa", "Poli Urologi",
]

NAMA_FASKES_TEMPLATES = {
    "Puskesmas": [
        "Puskesmas {kota} Indah", "Puskesmas {kota} Sehat", "Puskesmas {kota} Utama",
        "Puskesmas Kecamatan {kota}", "Puskesmas {kota} Sejahtera",
    ],
    "Klinik": [
        "Klinik Sehat Sentosa {kota}", "Klinik Medika {kota}", "Klinik Pratama {kota}",
        "Klinik Husada {kota}", "Klinik Harapan {kota}",
    ],
    "Rumah Sakit": [
        "RS Umum Daerah {kota}", "RS Harapan Bunda {kota}", "RS Medika {kota}",
        "RS Pusat Pertamina {kota}", "RS Islam {kota}",
    ],
}

DIAGNOSIS_TEMPLATES = [
    "Pasien datang dengan keluhan {gejala} sejak {durasi} yang lalu, diagnosis awal mengarah pada {penyakit}",
    "Keluhan utama {gejala} yang dialami selama {durasi}, diduga merupakan gejala {penyakit}",
    "Pasien mengeluhkan {gejala} disertai {gejala2}, kemungkinan besar merupakan {penyakit}",
    "Diagnosis awal {penyakit} berdasarkan gejala {gejala} yang dirasakan pasien sejak {durasi}",
    "Pasien dirujuk dengan keluhan {gejala} dan {gejala2}, suspek {penyakit} yang perlu pemeriksaan lanjutan",
    "Hasil anamnesis menunjukkan {gejala} kronik selama {durasi}, assessment mengarah ke {penyakit}",
    "Pasien datang dengan riwayat {gejala} berulang, pemeriksaan fisik menunjukkan tanda-tanda {penyakit}",
    "Keluhan {gejala} akut disertai {gejala2}, working diagnosis {penyakit} stadium awal",
]

GEJALA_LIST = [
    "demam tinggi", "batuk berdahak", "nyeri kepala hebat", "sesak napas",
    "nyeri dada", "mual dan muntah", "diare berkepanjangan", "nyeri perut",
    "nyeri sendi", "ruam kulit", "pusing berputar", "sakit tenggorokan",
    "nyeri pinggang", "gangguan penglihatan", "tekanan darah tinggi",
    "gula darah tidak terkontrol", "nyeri otot", "bengkak pada kaki",
    "batuk berdarah", "keringat dingin", "lemas berkepanjangan",
    "susah tidur", "nafsu makan menurun", "berat badan turun drastis",
    "gatal-gatal seluruh tubuh", "kesemutan pada tangan dan kaki",
]

PENYAKIT_LIST = [
    "Infeksi Saluran Pernapasan Atas (ISPA)", "Hipertensi Grade II",
    "Diabetes Mellitus Tipe 2", "Gastritis Akut", "Demam Berdarah Dengue",
    "Bronkitis Akut", "Infeksi Saluran Kemih", "Dermatitis Atopik",
    "Osteoarthritis", "Vertigo Perifer", "Faringitis Akut",
    "Konjungtivitis", "Migrain", "Asma Bronkial", "Pneumonia",
    "Tuberkulosis Paru", "Anemia Defisiensi Besi", "Dispepsia Fungsional",
    "Sindrom Nefrotik", "Gagal Jantung Kongestif", "Otitis Media Akut",
    "Rinitis Alergi", "Tifoid", "Malaria", "Hepatitis A",
    "Hernia Inguinalis", "Appendisitis Akut", "Batu Ginjal",
    "Carpal Tunnel Syndrome", "Fibromialgia",
]

DURASI_LIST = [
    "2 hari", "3 hari", "1 minggu", "2 minggu", "1 bulan",
    "3 bulan", "6 bulan", "beberapa hari", "seminggu",
]


def generate_no_bpjs():
    return "".join([str(random.randint(0, 9)) for _ in range(13)])


def generate_diagnosis():
    template = random.choice(DIAGNOSIS_TEMPLATES)
    gejala = random.choice(GEJALA_LIST)
    gejala2 = random.choice([g for g in GEJALA_LIST if g != gejala])
    penyakit = random.choice(PENYAKIT_LIST)
    durasi = random.choice(DURASI_LIST)
    return template.format(gejala=gejala, gejala2=gejala2, penyakit=penyakit, durasi=durasi)


@router.post("/generate")
async def generate_bulk_data(
    req: BulkGenerateRequest,
    db: AsyncSession = Depends(get_primary_db)
):
    """Generate bulk realistic data for peserta, faskes, and kunjungan."""
    generated = {"peserta": 0, "faskes": 0, "kunjungan": 0}

    # --- Generate Peserta ---
    peserta_ids = []
    for i in range(req.jumlah_peserta):
        nama = f"{random.choice(NAMA_DEPAN)} {random.choice(NAMA_BELAKANG)}"
        jk = random.choice(["L", "P"])
        tgl_lahir = date(
            random.randint(1950, 2005),
            random.randint(1, 12),
            random.randint(1, 28),
        )
        kota = random.choice(KOTA_LIST)
        jalan = random.choice(ALAMAT_JALAN)
        no_rt = random.randint(1, 20)
        no_rw = random.randint(1, 10)
        alamat = f"{jalan} No. {random.randint(1, 200)}, RT {no_rt:02d}/RW {no_rw:02d}, {kota}"

        peserta = Peserta(
            no_bpjs=generate_no_bpjs(),
            nama=nama,
            tanggal_lahir=tgl_lahir,
            jenis_kelamin=jk,
            alamat=alamat,
            kelas_perawatan=random.choice([1, 2, 3]),
        )
        db.add(peserta)
        await db.flush()
        peserta_ids.append(peserta.id)
        generated["peserta"] += 1

    # --- Generate Faskes ---
    faskes_ids = []
    used_kodes = set()
    for i in range(req.jumlah_faskes):
        tipe = random.choice(TIPE_FASKES)
        kota = random.choice(KOTA_LIST)
        template = random.choice(NAMA_FASKES_TEMPLATES[tipe])
        nama = template.format(kota=kota)

        kode = f"FK{random.randint(10000, 99999)}"
        while kode in used_kodes:
            kode = f"FK{random.randint(10000, 99999)}"
        used_kodes.add(kode)

        jalan = random.choice(ALAMAT_JALAN)
        alamat = f"{jalan} No. {random.randint(1, 300)}, {kota}"

        faskes = Faskes(
            kode_faskes=kode,
            nama=nama,
            tipe=tipe,
            alamat=alamat,
            kota=kota,
        )
        db.add(faskes)
        await db.flush()
        faskes_ids.append(faskes.id)
        generated["faskes"] += 1

    # --- Generate Kunjungan ---
    for i in range(req.jumlah_kunjungan):
        tgl = date.today() - timedelta(days=random.randint(0, 365))
        kunjungan = Kunjungan(
            peserta_id=random.choice(peserta_ids),
            faskes_id=random.choice(faskes_ids),
            tanggal_kunjungan=tgl,
            poli=random.choice(POLI_LIST),
            diagnosis_awal=generate_diagnosis(),
        )
        db.add(kunjungan)
        generated["kunjungan"] += 1

    await db.commit()

    return {
        "status": "success",
        "generated": generated,
        "message": f"Generated {generated['peserta']} peserta, {generated['faskes']} faskes, {generated['kunjungan']} kunjungan",
    }


@router.post("/small")
async def seed_small_data(db: AsyncSession = Depends(get_primary_db)):
    """Insert a small set of sample data for quick testing."""
    req = BulkGenerateRequest(jumlah_peserta=20, jumlah_faskes=10, jumlah_kunjungan=50)
    return await generate_bulk_data(req, db)
