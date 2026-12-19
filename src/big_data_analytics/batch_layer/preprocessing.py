import logging

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
)

from .base import BaseSparkReader
from .config import CLEAN_LOGINS_PATH, CLEAN_TX_PATH, RAW_LOGINS_PATH, RAW_TX_PATH

logger = logging.getLogger(__name__)


class DataCleaner(BaseSparkReader):
    def __init__(self, lookback_steps: int = 1, app_name: str = "SparkDataCleaner"):
        super().__init__(lookback_steps, app_name)

    def clean_transactions(self, df: DataFrame) -> DataFrame:
        df = df.dropDuplicates()

        for col_name in ("amount", "oldbalanceOrg", "newbalanceOrig"):
            if col_name in df.columns:
                value = F.col(col_name).cast(DoubleType())
                df = df.withColumn(
                    col_name, F.when(F.isnan(value), None).otherwise(value)
                )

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
            logger.info("Reading data")
            last_processed_step_tx = self._get_max_step_from_parquet(CLEAN_TX_PATH)
            df_transactions = self._read_incremental_from_path(
                RAW_TX_PATH, last_processed_step_tx
            )
            last_processed_step_logins = self._get_max_step_from_parquet(
                CLEAN_LOGINS_PATH
            )
            df_logins = self._read_incremental_from_path(
                RAW_LOGINS_PATH, last_processed_step_logins
            )

            logger.info(f"Read {df_transactions.count()} rows of transaction data")
            logger.info(f"Read {df_logins.count()} rows of logins data")

            logger.info("Cleaning data")
            clean_transactions = self.clean_transactions(df_transactions)
            clean_logins = self.clean_logins(df_logins)

            logger.info("Saving data to MinIO")
            self.save_to_minio(clean_transactions, CLEAN_TX_PATH, ["step", "type"])
            self.save_to_minio(clean_logins, CLEAN_LOGINS_PATH, ["step"])
        finally:
            self.spark.stop()
