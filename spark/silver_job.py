"""
Silver Layer — Spark Batch Job
Reads raw CDC events from Bronze (parquet), extracts the 'after' payload,
flattens and deduplicates, writes clean data to MinIO silver bucket.
"""
import json
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, get_json_object, row_number, lit, current_timestamp
)
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, LongType
)

# Schema definitions for the 'after' payload of each table
peserta_schema = StructType([
    StructField("id", IntegerType()),
    StructField("no_bpjs", StringType()),
    StructField("nama", StringType()),
    StructField("tanggal_lahir", IntegerType()),   # Debezium sends dates as epoch days
    StructField("jenis_kelamin", StringType()),
    StructField("alamat", StringType()),
    StructField("kelas_perawatan", IntegerType()),
    StructField("created_at", LongType()),
    StructField("updated_at", LongType()),
])

faskes_schema = StructType([
    StructField("id", IntegerType()),
    StructField("kode_faskes", StringType()),
    StructField("nama", StringType()),
    StructField("tipe", StringType()),
    StructField("alamat", StringType()),
    StructField("kota", StringType()),
    StructField("created_at", LongType()),
])

kunjungan_schema = StructType([
    StructField("id", IntegerType()),
    StructField("peserta_id", IntegerType()),
    StructField("faskes_id", IntegerType()),
    StructField("tanggal_kunjungan", IntegerType()),  # epoch days
    StructField("poli", StringType()),
    StructField("diagnosis_awal", StringType()),
    StructField("created_at", LongType()),
])


def create_spark_session():
    return (
        SparkSession.builder
        .appName("BPJS-Silver-Layer")
        .config("spark.jars.packages",
                "org.apache.hadoop:hadoop-aws:3.3.4,"
                "com.amazonaws:aws-java-sdk-bundle:1.12.262")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "minio_admin")
        .config("spark.hadoop.fs.s3a.secret.key", "minio_secret_2024")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .getOrCreate()
    )


def process_table(spark, table_name, schema, topic):
    """Read bronze CDC events for a table, extract 'after', deduplicate, write to silver."""
    print(f"\n🔧 Processing {table_name}...")

    bronze_path = f"s3a://bronze/cdc_events/topic={topic}/"
    try:
        raw_df = spark.read.parquet(bronze_path)
    except Exception as e:
        print(f"  ⚠️  No data found for {topic}: {e}")
        return

    print(f"  📦 Read {raw_df.count()} raw CDC events")

    # Extract 'after' JSON from the value field
    # Filter out deletes (op='d' where after is null)
    extracted = raw_df.withColumn(
        "after_json", get_json_object(col("value"), "$.after")
    ).withColumn(
        "op", get_json_object(col("value"), "$.op")
    ).filter(
        col("op") != "d"  # exclude deletes
    ).filter(
        col("after_json").isNotNull()
    )

    # Parse the after JSON into structured columns
    parsed = extracted.withColumn("data", from_json(col("after_json"), schema))
    flattened = parsed.select("data.*", col("kafka_timestamp"))

    # Deduplicate: keep the latest record per primary key (id)
    window = Window.partitionBy("id").orderBy(col("kafka_timestamp").desc())
    deduplicated = (
        flattened
        .withColumn("row_num", row_number().over(window))
        .filter(col("row_num") == 1)
        .drop("row_num")
    )

    final_count = deduplicated.count()
    print(f"  ✅ {final_count} clean records after deduplication")

    # Write to silver
    silver_path = f"s3a://silver/{table_name}/"
    deduplicated.write.mode("overwrite").parquet(silver_path)
    print(f"  💾 Written to {silver_path}")


def run_silver():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    tables = [
        ("peserta", peserta_schema, "bpjs.public.peserta"),
        ("faskes", faskes_schema, "bpjs.public.faskes"),
        ("kunjungan", kunjungan_schema, "bpjs.public.kunjungan"),
    ]

    for table_name, schema, topic in tables:
        process_table(spark, table_name, schema, topic)

    print("\n🎉 Silver layer processing complete!")
    spark.stop()


if __name__ == "__main__":
    run_silver()
