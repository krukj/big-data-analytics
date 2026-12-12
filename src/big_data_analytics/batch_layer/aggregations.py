import logging

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    LongType,
)
from pyspark.sql.utils import AnalysisException

from .base import BaseSparkReader
from .config import KEYSPACE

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

    def transactions_stats_by_step(self, df: DataFrame):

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

    def run(self):
        try:
            logger.info("Starting creating aggregations")
            clean_tx_path = "s3a://clean-transactions-data/"
            last_processed_step = self._get_last_processed_step_from_cassandra(
                "transaction_stats_by_step"
            )
            df_transactions = self._read_incremental_from_path(
                clean_tx_path, last_processed_step
            )
            stats = self.transactions_stats_by_step(df_transactions)
            self.write_to_cassandra(stats, "transaction_stats_by_step")
            logger.info(
                "Created aggregations for table transaction_stats_by_step and saved them to Cassandra"
            )

        finally:
            self.spark.stop()
