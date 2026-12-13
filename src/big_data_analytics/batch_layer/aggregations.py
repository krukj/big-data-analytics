import logging

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    LongType,
)
from pyspark.sql.utils import AnalysisException

from .base import BaseSparkReader
from .config import CLEAN_LOGINS_PATH, CLEAN_TX_PATH, KEYSPACE

logger = logging.getLogger(__name__)

FORMAT = "org.apache.spark.sql.cassandra"


class DataAggregator(BaseSparkReader):
    def __init__(self, lookback_steps: int = 1, app_name: str = "SparkAggregator"):
        super().__init__(lookback_steps, app_name)

    def _get_last_processed_step_from_cassandra(self, table: str) -> int | None:
        try:
            df = (
                self.spark.read.format(FORMAT)
                .options(table=table, keyspace=KEYSPACE)
                .load()
            )
            if "step" not in df.columns:
                return None
            row = df.select(F.max("step").alias("max_step")).first()
            return int(row["max_step"]) if row and row["max_step"] else None
        except AnalysisException:
            return None

    def write_to_cassandra(self, df: DataFrame, table: str) -> None:
        if df.limit(1).count() == 0:
            logger.info(f"Not rows to write to Cassandra tabel {KEYSPACE}.{table}")
            return
        df.write.format(FORMAT).mode("append").options(
            table=table, keyspace=KEYSPACE
        ).save()

    def transactions_stats_by_step(self, df: DataFrame) -> DataFrame:

        df_typed = df.withColumn(
            "amount", F.col("amount").cast(DoubleType())
        ).withColumn("day", (F.col("step") / 24).cast("int"))
        base_stats = df_typed.groupBy("step").agg(
            F.count("*").alias("tx_count"),
            F.sum("amount").cast(DoubleType()).alias("total_amount"),
            F.avg("amount").cast(DoubleType()).alias("avg_amount"),
            F.max("amount").cast(DoubleType()).alias("max_amount"),
        )

        by_type = (
            df_typed.withColumn("type", F.coalesce(F.col("type"), F.lit("UNKNOWN")))
            .groupBy("step", "type")
            .agg(
                F.count("*").cast(LongType()).alias("type_count"),
                F.sum("amount").cast(DoubleType()).alias("type_amount"),
            )
            .groupBy("step")
            .agg(
                F.map_from_entries(
                    F.collect_list(F.struct("type", "type_count"))
                ).alias("count_by_type"),
                F.map_from_entries(
                    F.collect_list(F.struct("type", "type_amount"))
                ).alias("amount_by_type"),
            )
        )

        return (
            base_stats.join(by_type, on="step", how="left")
            .withColumn(
                "day",
                F.greatest(
                    F.lit(0), ((F.col("step") - F.lit(1)) / F.lit(24)).cast("int")
                ),
            )
            .withColumn("computed_at", F.current_timestamp())
            .select(
                "day",
                "step",
                "tx_count",
                "total_amount",
                "avg_amount",
                "max_amount",
                "count_by_type",
                "amount_by_type",
                "computed_at",
            )
        )

    def recipient_profiles(self, df: DataFrame) -> DataFrame:
        return (
            df.filter(F.col("nameDest").isNotNull())
            .withColumn("amount", F.col("amount").cast(DoubleType()))
            .groupBy("nameDest")
            .agg(
                F.count("*").cast(LongType()).alias("tx_count"),
                F.sum("amount").cast(DoubleType()).alias("total_amount"),
                F.avg("amount").cast(DoubleType()).alias("avg_amount"),
                F.max("amount").cast(DoubleType()).alias("max_amount"),
                F.countDistinct("nameOrig").cast(LongType()).alias("distinct_senders"),
                F.count_if(F.col("type") == "CASH_OUT")
                .cast(LongType())
                .alias("cash_out_count"),
                F.count_if(F.col("type") == "TRANSFER")
                .cast(LongType())
                .alias("transfer_count"),
                F.min("step").cast("int").alias("first_step"),
                F.max("step").cast("int").alias("last_step"),
            )
            .withColumnRenamed("nameDest", "name_dest")
            .withColumn("computed_at", F.current_timestamp())
            .select(
                "name_dest",
                "tx_count",
                "total_amount",
                "avg_amount",
                "max_amount",
                "distinct_senders",
                "cash_out_count",
                "transfer_count",
                "first_step",
                "last_step",
                "computed_at",
            )
        )

    def login_stats_by_step(self, df: DataFrame) -> DataFrame:
        df_typed = df.withColumn("step", F.col("step").cast("int"))

        base_stats = df_typed.groupBy("step").agg(
            F.count("*").cast(LongType()).alias("login_count"),
            F.countDistinct("account_id").cast(LongType()).alias("distinct_accounts"),
            F.countDistinct("device_id").cast(LongType()).alias("distinct_devices"),
        )

        by_event_type = (
            df_typed.withColumn(
                "event_type", F.coalesce(F.col("event_type"), F.lit("UNKNOWN"))
            )
            .groupBy("step", "event_type")
            .agg(F.count("*").cast(LongType()).alias("cnt"))
            .groupBy("step")
            .agg(
                F.map_from_entries(F.collect_list(F.struct("event_type", "cnt"))).alias(
                    "count_by_event_type"
                )
            )
        )

        by_device = (
            df_typed.withColumn(
                "device_type", F.coalesce(F.col("device_type"), F.lit("UNKNOWN"))
            )
            .groupBy("step", "device_type")
            .agg(F.count("*").cast(LongType()).alias("cnt"))
            .groupBy("step")
            .agg(
                F.map_from_entries(
                    F.collect_list(F.struct("device_type", "cnt"))
                ).alias("count_by_device")
            )
        )

        return (
            base_stats.join(by_event_type, on="step", how="left")
            .join(by_device, on="step", how="left")
            .withColumn(
                "day",
                F.greatest(
                    F.lit(0), ((F.col("step") - F.lit(1)) / F.lit(24)).cast("int")
                ),
            )
            .withColumn("computed_at", F.current_timestamp())
            .select(
                "day",
                "step",
                "login_count",
                "distinct_accounts",
                "distinct_devices",
                "count_by_event_type",
                "count_by_device",
                "computed_at",
            )
        )

    def run(self):
        try:
            logger.info("Starting creating aggregations")
            last_processed_step = self._get_last_processed_step_from_cassandra(
                "transaction_stats_by_step"
            )
            df_transactions = self._read_incremental_from_path(
                CLEAN_TX_PATH, last_processed_step
            )

            stats_tx = self.transactions_stats_by_step(df_transactions)
            self.write_to_cassandra(stats_tx, "transaction_stats_by_step")
            logger.info(
                "Created aggregations for table transaction_stats_by_step and saved them to Cassandra"
            )

            stats_recipient_profiles = self.recipient_profiles(df_transactions)
            self.write_to_cassandra(stats_recipient_profiles, "recipient_profiles")
            logger.info(
                "Created aggregations for table recipient_profiles and saved them to Cassandra"
            )

            last_login_step = self._get_last_processed_step_from_cassandra(
                "login_stats_by_step"
            )
            df_logins = self._read_incremental_from_path(
                CLEAN_LOGINS_PATH, last_login_step
            )
            stats_logins = self.login_stats_by_step(df_logins)
            self.write_to_cassandra(stats_logins, "login_stats_by_step")
            logger.info(
                "Created aggregations for table login_stats_by_step and saved them to Cassandra"
            )

        finally:
            self.spark.stop()
