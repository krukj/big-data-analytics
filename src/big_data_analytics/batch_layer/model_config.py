from pathlib import Path

from big_data_analytics.batch_layer.model_features import (
    CATEGORICAL_COLUMN,
    NUMERIC_COLUMNS,
)

TRAIN_LAST_STEP = 300
VALIDATION_LAST_STEP = 400
N_CLUSTERS = 100
TRAIN_SAMPLE_FRACTION = 1.0
THRESHOLD_QUANTILE = 0.9999
FALSE_POSITIVE_MARGIN = 0.2
SPARK_MEMORY_CONFIG = {
    "spark.master": "local[4]",
    "spark.driver.memory": "2g",
    "spark.sql.shuffle.partitions": "16",
}
MODEL_COLUMNS = ["step", CATEGORICAL_COLUMN, *NUMERIC_COLUMNS]
HISTORICAL_RETRAIN_SAMPLE = 0.3

INITIAL_MODEL_VERSION = "1.0.0"
LOCAL_MODEL_DIR = Path(__file__).resolve().parents[1] / "analytics" / "models"
