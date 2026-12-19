from pyspark.ml import PipelineModel
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from big_data_analytics.batch_layer.anomaly_model import (
    add_anomaly_flag,
    add_anomaly_score,
    prepare_transactions,
)
from big_data_analytics.batch_layer.model_config import (
    FALSE_POSITIVE_MARGIN,
    MODEL_COLUMNS,
    THRESHOLD_QUANTILE,
    TRAIN_LAST_STEP,
    VALIDATION_LAST_STEP,
)
from big_data_analytics.config import RANDOM_SEED, SPLIT_STEP


def split_data(
    historical: DataFrame,
    new_batches: DataFrame | None = None,
    historical_fraction: bool = False,
) -> tuple[DataFrame, DataFrame, DataFrame]:
    """Returns prepared training, validation and test transactions."""
    step = F.col("step")
    train = (
        historical.filter(step <= TRAIN_LAST_STEP)
        .select(*MODEL_COLUMNS)
        .sample(historical_fraction if historical_fraction else 1.0, seed=RANDOM_SEED)
    )
    if new_batches is not None:
        train = train.unionByName(new_batches)

    validation = historical.filter(
        (step > TRAIN_LAST_STEP) & (step <= VALIDATION_LAST_STEP)
    )
    test = historical.filter((step > VALIDATION_LAST_STEP) & (step <= SPLIT_STEP))

    train = prepare_transactions(train).filter("origin_balance_emptied = 0")
    return train, prepare_transactions(validation), prepare_transactions(test)


def find_threshold(model: PipelineModel, validation: DataFrame) -> float:
    scored = add_anomaly_score(validation.filter("origin_balance_emptied = 0"), model)
    return scored.approxQuantile("anomaly_score", [THRESHOLD_QUANTILE], 0.0)[0]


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


def evaluate(
    model: PipelineModel, threshold: float, test: DataFrame
) -> dict[str, float]:
    return calculate_metrics(
        add_anomaly_flag(add_anomaly_score(test, model), threshold)
    )
