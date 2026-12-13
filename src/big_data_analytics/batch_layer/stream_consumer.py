import logging

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json

from .config import (  # type: ignore
    KAFKA_BROKER,
    LOGIN_TOPIC,
    LOGINS_SCHEMA,
    MINIO_PASSWORD,
    MINIO_URL,
    MINIO_USER,
    RAW_LOGINS_PATH,
    RAW_TX_PATH,
    SPARK_CONFIG,
    TRANSACTION_TOPIC,
    TRANSACTIONS_SCHEMA,
)

logger = logging.getLogger(__name__)


def consume():

    spark = (
        SparkSession.builder.appName("StreamConsumer")
        .config("spark.jars.packages", SPARK_CONFIG)
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_URL)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_USER)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_PASSWORD)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )
    logger.info(f"Consuming messages from topic {TRANSACTION_TOPIC}")
    df_transactions = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe", TRANSACTION_TOPIC)
        .option("startingOffsets", "earliest")
        .load()
        .select(
            from_json(col("value").cast("string"), TRANSACTIONS_SCHEMA).alias("data")
        )
        .select("data.*")
    )
    logger.info(f"Consuming messages from topic {LOGIN_TOPIC}")

    df_logins = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe", LOGIN_TOPIC)
        .option("startingOffsets", "earliest")
        .load()
        .select(from_json(col("value").cast("string"), LOGINS_SCHEMA).alias("data"))
        .select("data.*")
    )
    logger.info("Writing transactions to MinIO")
    parq_transactions = (
        df_transactions.writeStream.format("parquet")
        .outputMode("append")
        .partitionBy("step", "type")
        .option("path", RAW_TX_PATH)
        .option("checkpointLocation", "s3a://checkpoints/raw-transactions-data/")
        .trigger(availableNow=True)
        .start()
    )
    logger.info("Writing logins to MinIO")
    parq_logins = (
        df_logins.writeStream.format("parquet")
        .outputMode("append")
        .partitionBy("step")
        .option("path", RAW_LOGINS_PATH)
        .option("checkpointLocation", "s3a://checkpoints/raw-logins-data/")
        .trigger(availableNow=True)
        .start()
    )

    parq_transactions.awaitTermination()
    parq_logins.awaitTermination()
    spark.stop()
