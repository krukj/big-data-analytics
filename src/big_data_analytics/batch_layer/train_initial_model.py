import json
import logging
import time
from datetime import UTC, datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from big_data_analytics.batch_layer.anomaly_model import (
    build_model_pipeline,
)
from big_data_analytics.batch_layer.model_config import (
    INITIAL_MODEL_VERSION,
    LOCAL_MODEL_DIR,
    MODEL_COLUMNS,
    N_CLUSTERS,
    SPARK_MEMORY_CONFIG,
    THRESHOLD_QUANTILE,
)
from big_data_analytics.batch_layer.model_registry import (
    MODEL_PREFIX,
    MODEL_TYPE,
    VERSIONS_PREFIX,
)
from big_data_analytics.batch_layer.model_utils import (
    evaluate,
    find_threshold,
    split_data,
)
from big_data_analytics.config import (
    BATCH_PARQUET,
    MINIO_MODEL_BUCKET,
    RANDOM_SEED,
)

logger = logging.getLogger(__name__)


class InitialModel:
    def __init__(self):
        self.spark = (
            SparkSession.builder.appName("InitialModel")
            .config(map=SPARK_MEMORY_CONFIG)
            .getOrCreate()
        )

    def read_historical(self) -> DataFrame:
        df = self.spark.read.parquet(str(BATCH_PARQUET))
        return df.select(*MODEL_COLUMNS, "isFraud")

    def run(
        self,
    ) -> dict:
        """Returns metadata of the new version"""
        try:
            train, validation, test = split_data(self.read_historical())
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

            start = time.monotonic()
            model = build_model_pipeline(N_CLUSTERS, RANDOM_SEED).fit(train)
            train_seconds = round(time.monotonic() - start, 1)
            trained_at = datetime.now(UTC)

            threshold = find_threshold(model, validation)
            metrics = evaluate(model, threshold, test)
            logger.info("New model threshold: %s, metrics: %s", threshold, metrics)

            metadata = {
                "model_name": MODEL_PREFIX,
                "model_type": MODEL_TYPE,
                "model_version": INITIAL_MODEL_VERSION,
                "model_key": f"{VERSIONS_PREFIX}{MODEL_PREFIX}_{INITIAL_MODEL_VERSION}",
                "bucket": MINIO_MODEL_BUCKET,
                "threshold": threshold,
                "threshold_quantile": THRESHOLD_QUANTILE,
                "n_clusters": N_CLUSTERS,
                "trained_at": trained_at.isoformat(),
                "train_step_from": int(train_stats["first"]),
                "train_step_to": int(train_stats["last"]),
                "train_rows": train_stats["rows"],
                "metrics": {**metrics, "train_seconds": train_seconds},
            }
            model_path = LOCAL_MODEL_DIR / f"{MODEL_PREFIX}_{INITIAL_MODEL_VERSION}"

            model.write().overwrite().save(str(model_path))
            (
                LOCAL_MODEL_DIR / f"{MODEL_PREFIX}_{INITIAL_MODEL_VERSION}.json"
            ).write_text(json.dumps(metadata, indent=4))
            logger.info("Saved model %s", INITIAL_MODEL_VERSION)

            return metadata
        finally:
            self.spark.stop()


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
    )
    InitialModel().run()
