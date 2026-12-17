import argparse
import logging
import time
from datetime import UTC, datetime

from pyspark.ml import PipelineModel
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    MapType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
from pyspark.sql.utils import AnalysisException

from big_data_analytics.config import (
    KEYSPACE,
    MINIO_BUCKET_BATCH,
    MINIO_HISTORICAL_OBJECT_NAME,
    RANDOM_SEED,
    SPLIT_STEP,
)

from .anomaly_model import (
    add_anomaly_flag,
    add_anomaly_score,
    build_model_pipeline,
    prepare_transactions,
)
from .base import BaseSparkReader
from .config import CLEAN_TX_PATH
from .model_features import CATEGORICAL_COLUMN, NUMERIC_COLUMNS
from .model_registry import MODEL_PREFIX, MODEL_TYPE, ModelRegistry

logger = logging.getLogger(__name__)

HISTORICAL_PATH = f"s3a://{MINIO_BUCKET_BATCH}/{MINIO_HISTORICAL_OBJECT_NAME}"
MODEL_COLUMNS = ["step", CATEGORICAL_COLUMN, *NUMERIC_COLUMNS]

TRAIN_LAST_STEP = 300
VALIDATION_LAST_STEP = 400

N_CLUSTERS = 100
TRAIN_SAMPLE_FRACTION = 0.3
SPARK_MEMORY_CONFIG = {
    "spark.master": "local[4]",
    "spark.driver.memory": "2g",
    "spark.sql.shuffle.partitions": "16",
}
THRESHOLD_QUANTILE = 0.9999
FALSE_POSITIVE_MARGIN = 0.2

MODEL_RUNS_SCHEMA = StructType(
    [
        StructField("model_name", StringType()),
        StructField("trained_at", TimestampType()),
        StructField("model_version", StringType()),
        StructField("train_step_from", IntegerType()),
        StructField("train_step_to", IntegerType()),
        StructField("train_rows", LongType()),
        StructField("threshold", DoubleType()),
        StructField("metrics", MapType(StringType(), DoubleType())),
        StructField("artifact_path", StringType()),
    ]
)


def is_not_worse(new: dict, champion: dict) -> bool:
    """New model misses no more fraud and has at most 20% more false positives."""
    return new["missed_fraud"] <= champion["missed_fraud"] and new[
        "false_positives"
    ] <= champion["false_positives"] * (1 + FALSE_POSITIVE_MARGIN)


def calculate_metrics(flagged: DataFrame) -> dict[str, float]:
    """Compares is_anomaly with isFraud."""
    fraud = F.col("isFraud") == 1
    alert = F.col("is_anomaly")
    counts = flagged.agg(
        F.count(F.when(fraud & alert, 1)).alias("tp"),
        F.count(F.when(~fraud & alert, 1)).alias("fp"),
        F.count(F.when(fraud & ~alert, 1)).alias("fn"),
    ).first()
    tp, fp, fn = counts["tp"], counts["fp"], counts["fn"]
    return {
        "precision": tp / (tp + fp) if tp + fp else 0.0,
        "recall": tp / (tp + fn) if tp + fn else 0.0,
        "false_positives": float(fp),
        "missed_fraud": float(fn),
    }


class ModelRetrainer(BaseSparkReader):
    def __init__(self, registry: ModelRegistry | None = None):
        super().__init__(app_name="ModelRetraining", extra_config=SPARK_MEMORY_CONFIG)
        self.registry = registry or ModelRegistry()

    def read_historical(self) -> DataFrame:
        df = self.spark.read.parquet(HISTORICAL_PATH)
        return df.select(*MODEL_COLUMNS, "isFraud")

    def read_new_batches(self) -> DataFrame | None:
        """Cleaned stream data without duplicates, or None when there is none yet."""
        try:
            df = self.spark.read.parquet(CLEAN_TX_PATH)
        except AnalysisException:
            logger.warning("No new batches in %s", CLEAN_TX_PATH)
            return None
        return (
            df.dropDuplicates()
            .filter(F.col("step") > SPLIT_STEP)
            .select(*MODEL_COLUMNS)
        )

    def split_data(
        self, historical: DataFrame, new_batches: DataFrame | None
    ) -> tuple[DataFrame, DataFrame, DataFrame]:
        """Returns prepared training, validation and test transactions."""
        step = F.col("step")
        train = historical.filter(step <= TRAIN_LAST_STEP).select(*MODEL_COLUMNS)
        if new_batches is not None:
            train = train.unionByName(new_batches)
        validation = historical.filter(
            (step > TRAIN_LAST_STEP) & (step <= VALIDATION_LAST_STEP)
        )
        test = historical.filter((step > VALIDATION_LAST_STEP) & (step <= SPLIT_STEP))

        train = prepare_transactions(train).filter("origin_balance_emptied = 0")
        return train, prepare_transactions(validation), prepare_transactions(test)

    def find_threshold(self, model: PipelineModel, validation: DataFrame) -> float:
        scored = add_anomaly_score(
            validation.filter("origin_balance_emptied = 0"), model
        )
        return scored.approxQuantile("anomaly_score", [THRESHOLD_QUANTILE], 0.0)[0]

    def evaluate(
        self, model: PipelineModel, threshold: float, test: DataFrame
    ) -> dict[str, float]:
        return calculate_metrics(
            add_anomaly_flag(add_anomaly_score(test, model), threshold)
        )

    def should_promote(self, metrics: dict, test: DataFrame) -> bool:
        champion = self.registry.get_champion()
        if champion is None:
            logger.info("No champion yet, the new model becomes the champion")
            return True
        if champion.get("model_type") != MODEL_TYPE:
            logger.warning(
                "Champion %s is a different model type and cannot be compared. "
                "Use --promote to replace it.",
                champion["model_version"],
            )
            return False

        champion_model = PipelineModel.load(
            self.registry.spark_path(champion["model_key"])
        )
        champion_metrics = self.evaluate(champion_model, champion["threshold"], test)
        logger.info(
            "Champion %s metrics: %s", champion["model_version"], champion_metrics
        )
        return is_not_worse(metrics, champion_metrics)

    def record_run(self, metadata: dict, trained_at: datetime, promoted: bool) -> None:
        """Adds a row to the model_runs table in Cassandra."""
        row = {
            "model_name": metadata["model_name"],
            "trained_at": trained_at,
            "model_version": metadata["model_version"],
            "train_step_from": metadata["train_step_from"],
            "train_step_to": metadata["train_step_to"],
            "train_rows": metadata["train_rows"],
            "threshold": metadata["threshold"],
            "metrics": {**metadata["metrics"], "promoted": float(promoted)},
            "artifact_path": self.registry.spark_path(metadata["model_key"]),
        }
        self.spark.createDataFrame([row], MODEL_RUNS_SCHEMA).write.format(
            "org.apache.spark.sql.cassandra"
        ).mode("append").options(table="model_runs", keyspace=KEYSPACE).save()

    def has_new_data(self, train_rows: int) -> bool:
        """Compares training rows with the newest saved version."""
        latest = self.registry.get_latest()
        return latest is None or latest["train_rows"] != train_rows

    def run(
        self,
        force_promote: bool = False,
        historical_only: bool = False,
        force: bool = False,
    ) -> dict | None:
        """Returns metadata of the new version, or None when training was skipped."""
        try:
            new_batches = None if historical_only else self.read_new_batches()
            train, validation, test = self.split_data(
                self.read_historical(), new_batches
            )
            train_stats = train.agg(
                F.count("*").alias("rows"),
                F.min("step").alias("first"),
                F.max("step").alias("last"),
            ).first()
            logger.info(
                "Training data: %s rows, steps %s-%s",
                train_stats["rows"],
                train_stats["first"],
                train_stats["last"],
            )

            if not (force or force_promote or self.has_new_data(train_stats["rows"])):
                logger.info("No new data since the last version, training skipped")
                return None

            sample = train.sample(fraction=TRAIN_SAMPLE_FRACTION, seed=RANDOM_SEED)
            start = time.monotonic()
            model = build_model_pipeline(N_CLUSTERS, RANDOM_SEED).fit(sample)
            train_seconds = round(time.monotonic() - start, 1)
            trained_at = datetime.now(UTC)

            threshold = self.find_threshold(model, validation)
            metrics = self.evaluate(model, threshold, test)
            logger.info("New model threshold: %s, metrics: %s", threshold, metrics)

            promote = force_promote or self.should_promote(metrics, test)

            version = self.registry.next_version()
            model_key = self.registry.model_key(version)
            metadata = {
                "model_name": MODEL_PREFIX,
                "model_type": MODEL_TYPE,
                "model_version": version,
                "model_key": model_key,
                "bucket": self.registry.bucket,
                "threshold": threshold,
                "threshold_quantile": THRESHOLD_QUANTILE,
                "n_clusters": N_CLUSTERS,
                "train_sample_fraction": TRAIN_SAMPLE_FRACTION,
                "trained_at": trained_at.isoformat(),
                "train_step_from": int(train_stats["first"]),
                "train_step_to": int(train_stats["last"]),
                "train_rows": train_stats["rows"],
                "metrics": {**metrics, "train_seconds": train_seconds},
            }
            model.write().overwrite().save(self.registry.spark_path(model_key))
            self.registry.save_metadata(metadata)
            logger.info("Saved model %s", version)

            if promote:
                self.registry.promote(metadata)
                logger.info("Model %s is the new champion", version)
            else:
                logger.info("Champion was not changed")

            self.record_run(metadata, trained_at, promote)
            return {**metadata, "promoted": promote}
        finally:
            self.spark.stop()


def main():
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
    )
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--promote",
        action="store_true",
        help="make the new model the champion without comparing it",
    )
    parser.add_argument(
        "--historical-only",
        action="store_true",
        help="train without new batches, used for the first model",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="train even when there is no new data",
    )
    args = parser.parse_args()
    ModelRetrainer().run(
        force_promote=args.promote,
        historical_only=args.historical_only,
        force=args.force,
    )


if __name__ == "__main__":
    main()
