import logging

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
)

from .base import BaseSparkReader

logger = logging.getLogger(__name__)


class DataCleaner(BaseSparkReader):
    def __init__(self, lookback_steps: int = 1, app_name: str = "SparkDataCleaner"):
        super().__init__(lookback_steps, app_name)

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
            last_processed_step_tx = self._get_max_step_from_parquet(clean_tx_path)
            df_transactions = self._read_incremental_from_path(
                raw_tx_path, last_processed_step_tx
            )
            last_processed_step_logins = self._get_max_step_from_parquet(
                clean_logins_path
            )
            df_logins = self._read_incremental_from_path(
                raw_logins_path, last_processed_step_logins
            )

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
