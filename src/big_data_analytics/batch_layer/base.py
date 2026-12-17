from abc import ABC

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.utils import AnalysisException

from .config import (
    CASSANDRA_HOST,
    CASSANDRA_PORT,
    MINIO_PASSWORD,
    MINIO_URL,
    MINIO_USER,
    SPARK_CONFIG,
)


class BaseSparkReader(ABC):
    def __init__(
        self,
        lookback_steps: int = 1,
        app_name: str = "SparkJob",
        extra_config: dict[str, str] | None = None,
    ):
        self.spark = (
            SparkSession.builder.appName(app_name)
            .config(map=extra_config or {})
            .config("spark.jars.packages", SPARK_CONFIG)
            .config("spark.hadoop.fs.s3a.endpoint", MINIO_URL)
            .config("spark.hadoop.fs.s3a.access.key", MINIO_USER)
            .config("spark.hadoop.fs.s3a.secret.key", MINIO_PASSWORD)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config(
                "spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem"
            )
            .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
            .config("spark.cassandra.connection.host", CASSANDRA_HOST)
            .config("spark.cassandra.connection.port", str(CASSANDRA_PORT))
            .getOrCreate()
        )
        self.lookback_steps = lookback_steps

    def _get_max_step_from_parquet(self, path: str) -> int | None:
        try:
            df_clean = self.spark.read.parquet(path)
            if "step" not in df_clean.columns:
                return None
            row = df_clean.select(F.max("step").alias("max_step")).first()
            return int(row["max_step"]) if row is not None else None
        except AnalysisException:
            return None

    def _read_incremental_from_path(
        self, source_path: str, last_processed_step: int | None = None
    ) -> DataFrame:
        df = self.spark.read.parquet(source_path)

        if last_processed_step is not None and "step" in df.columns:
            start_step = max(0, last_processed_step - self.lookback_steps)
            df = df.filter(F.col("step") >= start_step)

        return df
