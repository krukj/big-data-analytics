import logging

from batch_layer.config import (  # type: ignore
    MINIO_PASSWORD,
    MINIO_URL,
    MINIO_USER,
    SPARK_CONFIG,
)
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
)
from pyspark.sql.utils import AnalysisException

logger = logging.getLogger(__name__)


class DataCleaner:
    def __init__(self, lookback_steps: int = 1):
        self.spark = (
            SparkSession.builder.appName("StreamCleaner")
            .config("spark.jars.packages", SPARK_CONFIG)
            .config("spark.hadoop.fs.s3a.endpoint", MINIO_URL)
            .config("spark.hadoop.fs.s3a.access.key", MINIO_USER)
            .config("spark.hadoop.fs.s3a.secret.key", MINIO_PASSWORD)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config(
                "spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem"
            )
            .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
            .getOrCreate()
        )
        self.lookback_steps = lookback_steps

    def _get_last_processed_step(self, clean_path: str) -> int | None:
        try:
            df_clean = self.spark.read.parquet(clean_path)
            if "step" not in df_clean.columns:
                return None
            row = df_clean.select(F.max("step").alias("max_step")).first()
            return row["max_step"] if row is not None else None
        except AnalysisException:
            return None

    def _read_incremental(self, raw_path: str, clean_path: str) -> DataFrame:
        df = self.spark.read.parquet(raw_path)
        last_step = self._get_last_processed_step(clean_path)

        if last_step is not None and "step" in df.columns:
            start_step = max(0, last_step - self.lookback_steps)
            df = df.filter(F.col("step") >= start_step)

        return df

    def clean_transactions(self, df: DataFrame) -> DataFrame:
        df = df.dropDuplicates()

        for col_name in ("amount", "oldbalanceOrg", "newbalanceOrig"):
            if col_name in df.columns:
                df = df.withColumn(col_name, F.col(col_name).cast(DoubleType()))

        if {"amount", "oldbalanceOrg", "newbalanceOrig"}.issubset(df.columns):
            df = df.withColumn(
                "amount",
                F.when(
                    F.col("amount").isNull(),
                    F.abs(F.col("oldbalanceOrg") - F.col("newbalanceOrig")),
                ).otherwise(F.col("amount")),
            )

        if {"amount", "oldbalanceOrg", "newbalanceOrig", "type"}.issubset(df.columns):
            df = df.withColumn(
                "oldbalanceOrg",
                F.when(
                    F.col("oldbalanceOrg").isNull()
                    & F.col("type").isin(["CASH_OUT", "PAYMENT", "TRANSFER"]),
                    F.col("newbalanceOrig") + F.col("amount"),
                ).otherwise(F.col("oldbalanceOrg")),
            ).withColumn(
                "oldbalanceOrg",
                F.when(
                    F.col("oldbalanceOrg").isNull() & F.col("type").isin(["CASH_IN"]),
                    F.col("newbalanceOrig") - F.col("amount"),
                ).otherwise(F.col("oldbalanceOrg")),
            )

        if "newbalanceOrig" in df.columns:
            df = df.withColumn(
                "newbalanceOrig",
                F.when(
                    F.col("newbalanceOrig").isNull()
                    & F.col("type").isin(["CASH_OUT", "PAYMENT", "TRANSFER"]),
                    F.col("oldbalanceOrg") - F.col("amount"),
                ).otherwise(F.col("newbalanceOrig")),
            ).withColumn(
                "newbalanceOrig",
                F.when(
                    F.col("newbalanceOrig").isNull() & F.col("type").isin(["CASH_IN"]),
                    F.col("oldbalanceOrg") + F.col("amount"),
                ).otherwise(F.col("newbalanceOrig")),
            )

        return df

    def clean_logins(self, df: DataFrame) -> DataFrame:
        return df.dropDuplicates()

    def save_to_minio(self, df: DataFrame, path: str, partition_by: list[str]):
        if df.limit(1).count() > 0:
            df.write.mode("overwrite").partitionBy(*partition_by).parquet(path)

    def run(self):
        try:
            raw_tx_path = "s3a://raw-transactions-data/"
            clean_tx_path = "s3a://clean-transactions-data/"
            raw_logins_path = "s3a://raw-logins-data/"
            clean_logins_path = "s3a://clean-logins-data/"

            logger.info("Reading data")
            df_transactions = self._read_incremental(raw_tx_path, clean_tx_path)
            df_logins = self._read_incremental(raw_logins_path, clean_logins_path)
            logger.info(f"Read {df_transactions.count()} rows of transaction data")
            logger.info(f"Read {df_logins.count()} rows of logins data")

            logger.info("Cleaning data")
            clean_transactions = self.clean_transactions(df_transactions)
            clean_logins = self.clean_logins(df_logins)

            logger.info("Saving data to MinIO")
            self.save_to_minio(clean_transactions, clean_tx_path, ["step", "type"])
            self.save_to_minio(clean_logins, clean_logins_path, ["step"])
        finally:
            self.spark.stop()
