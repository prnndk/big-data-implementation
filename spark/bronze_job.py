"""
Bronze Layer — Spark Structured Streaming Job
Reads CDC events from Kafka (Debezium) and writes raw data as Parquet to MinIO bronze bucket.
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, LongType

# CDC envelope schema (Debezium JSON without schemas)
cdc_schema = StructType([
    StructField("before", StringType(), True),
    StructField("after", StringType(), True),
    StructField("source", StringType(), True),
    StructField("op", StringType(), True),       # c=create, u=update, d=delete, r=read(snapshot)
    StructField("ts_ms", LongType(), True),
    StructField("transaction", StringType(), True),
])


def create_spark_session():
    return (
        SparkSession.builder
        .appName("BPJS-Bronze-Layer")
        .config("spark.jars.packages",
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,"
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


def run_bronze_streaming():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    kafka_bootstrap = "kafka:29092"
    topics = "bpjs.public.peserta,bpjs.public.faskes,bpjs.public.kunjungan"

    # Read from Kafka
    df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", topics)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    # Parse key and value as strings, keep topic and timestamp
    parsed = df.select(
        col("topic"),
        col("partition"),
        col("offset"),
        col("timestamp").alias("kafka_timestamp"),
        col("key").cast("string").alias("key"),
        col("value").cast("string").alias("value"),
        current_timestamp().alias("ingested_at"),
    )

    # Write to MinIO as Parquet, partitioned by topic
    query = (
        parsed.writeStream
        .format("parquet")
        .option("path", "s3a://bronze/cdc_events/")
        .option("checkpointLocation", "s3a://bronze/_checkpoints/bronze_streaming/")
        .partitionBy("topic")
        .trigger(processingTime="30 seconds")
        .start()
    )

    print("✅ Bronze streaming job started. Writing CDC events to s3a://bronze/cdc_events/")
    query.awaitTermination()


def run_bronze_batch():
    """Batch alternative: read all existing Kafka messages and write to parquet."""
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    kafka_bootstrap = "kafka:29092"
    topics = "bpjs.public.peserta,bpjs.public.faskes,bpjs.public.kunjungan"

    df = (
        spark.read
        .format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", topics)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
    )

    parsed = df.select(
        col("topic"),
        col("partition"),
        col("offset"),
        col("timestamp").alias("kafka_timestamp"),
        col("key").cast("string").alias("key"),
        col("value").cast("string").alias("value"),
    )

    row_count = parsed.count()
    print(f"📦 Read {row_count} CDC events from Kafka")

    parsed.write.mode("overwrite").partitionBy("topic").parquet("s3a://bronze/cdc_events/")
    print("✅ Bronze batch job completed. Data written to s3a://bronze/cdc_events/")
    spark.stop()


if __name__ == "__main__":
    import sys
    mode = sys.argv[1] if len(sys.argv) > 1 else "batch"
    if mode == "stream":
        run_bronze_streaming()
    else:
        run_bronze_batch()
