"""
Gold Layer — Spark Batch Job
Reads clean data from Silver (parquet), joins tables into a denormalized view,
and indexes into Elasticsearch for full-text search.
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, expr, date_add, lit, to_date


def create_spark_session():
    return (
        SparkSession.builder
        .appName("BPJS-Gold-Layer")
        .config("spark.jars.packages",
                "org.apache.hadoop:hadoop-aws:3.3.4,"
                "com.amazonaws:aws-java-sdk-bundle:1.12.262,"
                "org.elasticsearch:elasticsearch-spark-30_2.12:8.11.0")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "minio_admin")
        .config("spark.hadoop.fs.s3a.secret.key", "minio_secret_2024")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        # Elasticsearch config
        .config("es.nodes", "elasticsearch")
        .config("es.port", "9200")
        .config("es.nodes.wan.only", "true")
        .config("es.index.auto.create", "true")
        .config("es.write.operation", "upsert")
        .config("es.mapping.id", "id")
        .getOrCreate()
    )


def run_gold():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    print("📖 Reading silver layer data...")

    # Read silver tables
    try:
        kunjungan_df = spark.read.parquet("s3a://silver/kunjungan/")
        peserta_df = spark.read.parquet("s3a://silver/peserta/")
        faskes_df = spark.read.parquet("s3a://silver/faskes/")
    except Exception as e:
        print(f"❌ Error reading silver data: {e}")
        print("   Make sure silver_job.py has been run first.")
        spark.stop()
        return

    print(f"  📦 Kunjungan: {kunjungan_df.count()} records")
    print(f"  📦 Peserta: {peserta_df.count()} records")
    print(f"  📦 Faskes: {faskes_df.count()} records")

    # Rename columns to avoid conflicts during join
    peserta_renamed = peserta_df.select(
        col("id").alias("peserta_pk"),
        col("no_bpjs"),
        col("nama").alias("peserta_nama"),
        col("jenis_kelamin"),
        col("kelas_perawatan"),
        col("alamat").alias("peserta_alamat"),
    )

    faskes_renamed = faskes_df.select(
        col("id").alias("faskes_pk"),
        col("kode_faskes"),
        col("nama").alias("faskes_nama"),
        col("tipe").alias("faskes_tipe"),
        col("kota").alias("faskes_kota"),
    )

    # Join: kunjungan + peserta + faskes
    gold_df = (
        kunjungan_df
        .join(peserta_renamed, kunjungan_df.peserta_id == peserta_renamed.peserta_pk, "left")
        .join(faskes_renamed, kunjungan_df.faskes_id == faskes_renamed.faskes_pk, "left")
        .select(
            kunjungan_df.id,
            col("peserta_id"),
            col("no_bpjs"),
            col("peserta_nama"),
            col("jenis_kelamin"),
            col("kelas_perawatan"),
            col("faskes_id"),
            col("kode_faskes"),
            col("faskes_nama"),
            col("faskes_tipe"),
            col("faskes_kota"),
            col("poli"),
            col("diagnosis_awal"),
            # Convert epoch days to date string
            date_add(lit("1970-01-01").cast("date"), col("tanggal_kunjungan")).alias("tanggal_kunjungan"),
        )
    )

    total = gold_df.count()
    print(f"\n🏅 Gold layer: {total} denormalized records")

    # Save to MinIO gold bucket as well
    print("💾 Writing gold parquet to MinIO...")
    gold_df.write.mode("overwrite").parquet("s3a://gold/kunjungan_denormalized/")

    # Index to Elasticsearch
    print("📤 Indexing to Elasticsearch (kunjungan_gold)...")

    # Convert date column to string for ES
    gold_es = gold_df.withColumn(
        "tanggal_kunjungan",
        col("tanggal_kunjungan").cast("string")
    )

    (
        gold_es.write
        .format("org.elasticsearch.spark.sql")
        .option("es.resource", "kunjungan_gold")
        .option("es.mapping.id", "id")
        .option("es.write.operation", "upsert")
        .option("es.nodes", "elasticsearch:9200")
        .option("es.nodes.wan.only", "true")
        .mode("overwrite")
        .save()
    )

    print(f"✅ Successfully indexed {total} records to Elasticsearch!")
    print("🎉 Gold layer processing complete!")
    spark.stop()


if __name__ == "__main__":
    run_gold()
