import pytest
from batch_layer.model_config import MODEL_COLUMNS  # type: ignore
from batch_layer.model_utils import (  # type: ignore
    calculate_metrics,
    is_not_worse,
    split_data,
)
from pyspark.sql import SparkSession

EMPTIED = ("TRANSFER", 100.0, 100.0, 0.0, 0.0, 0.0)
REGULAR = ("PAYMENT", 50.0, 200.0, 150.0, 0.0, 0.0)


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("pytest-model-utils")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.mark.quality
def test_split_keeps_validation_and_test_out_of_training(spark):
    """Verify training uses steps 1-300 and new batches, without emptied accounts.

    Steps:
    1. Create historical transactions on both sides of steps 300, 400 and 500
       boundaries, with one emptied account in step 1, and one new batch row
       in step 501.
    2. Call split_data and read the steps of each part.
    Expected:
    - Training: 1, 300, 501; the emptied account is left out.
    - Validation: 301, 400. Test: 401, 500.
    """
    historical = spark.createDataFrame(
        [(step, *REGULAR, 0) for step in (1, 300, 301, 400, 401, 500)]
        + [(1, *EMPTIED, 1)],
        [*MODEL_COLUMNS, "isFraud"],
    )
    new_batches = spark.createDataFrame([(501, *REGULAR)], MODEL_COLUMNS)

    parts = split_data(historical, new_batches)

    steps = [sorted(row["step"] for row in part.collect()) for part in parts]
    assert steps == [[1, 300, 501], [301, 400], [401, 500]]


@pytest.mark.quality
def test_split_without_new_batches_uses_historical_only(spark):
    """Verify the initial model is trained on historical steps 1-300 only.

    Steps:
    1. Create historical transactions in steps 1, 300 and 301.
    2. Call split_data without new batches.
    Expected:
    - Training: 1, 300. Validation: 301. Test: empty.
    """
    historical = spark.createDataFrame(
        [(step, *REGULAR, 0) for step in (1, 300, 301)],
        [*MODEL_COLUMNS, "isFraud"],
    )

    parts = split_data(historical)

    steps = [sorted(row["step"] for row in part.collect()) for part in parts]
    assert steps == [[1, 300], [301], []]


@pytest.mark.quality
def test_historical_fraction_samples_only_historical_training(spark):
    """Verify sampling for retraining keeps new batches, validation and test whole.

    Steps:
    1. Create 200 historical transactions in step 1, one in step 301 and one in
       step 401, and 5 new batch rows in step 501.
    2. Call split_data twice with historical_fraction 0.5.
    Expected:
    - Training has some but not all of the 200 historical rows.
    - All 5 new batch rows are in training.
    - Validation and test keep their single row.
    - Both calls give the same training rows (fixed seed).
    """
    historical = spark.createDataFrame(
        [(1, *REGULAR, 0)] * 200 + [(301, *REGULAR, 0), (401, *REGULAR, 0)],
        [*MODEL_COLUMNS, "isFraud"],
    )
    new_batches = spark.createDataFrame([(501, *REGULAR)] * 5, MODEL_COLUMNS)

    train, validation, test = split_data(
        historical, new_batches, historical_fraction=0.5
    )
    steps = [row["step"] for row in train.collect()]
    again = split_data(historical, new_batches, historical_fraction=0.5)[0].count()

    assert 0 < steps.count(1) < 200
    assert steps.count(501) == 5
    assert validation.count() == 1
    assert test.count() == 1
    assert again == len(steps)


def test_calculate_metrics(spark):
    """Verify metrics are computed from alerts and fraud labels.

    Steps:
    1. Create 3 detected frauds, 1 missed fraud, 1 false alert and 5 correct
       legitimate transactions.
    2. Call calculate_metrics.
    Expected:
    - precision 0.75, recall 0.75, false_positives 1, missed_fraud 1.
    """
    rows = [(1, True)] * 3 + [(1, False)] + [(0, True)] + [(0, False)] * 5
    metrics = calculate_metrics(spark.createDataFrame(rows, ["isFraud", "is_anomaly"]))
    assert metrics == {
        "precision": 0.75,
        "recall": 0.75,
        "false_positives": 1.0,
        "missed_fraud": 1.0,
    }


@pytest.mark.parametrize(
    ("missed", "false_positives", "expected"),
    [(2, 30, True), (2, 36, True), (2, 37, False), (3, 10, False), (0, 30, True)],
)
def test_is_not_worse(missed, false_positives, expected):
    """Verify the promotion rule for a champion with 2 missed frauds and 30 false positives.

    Steps:
    1. Call is_not_worse for new models with different results.
    Expected:
    - Up to 36 false positives (20% more) are accepted, 37 are not.
    - One more missed fraud is never accepted.
    """
    new = {"missed_fraud": missed, "false_positives": false_positives}
    champion = {"missed_fraud": 2, "false_positives": 30}
    assert is_not_worse(new, champion) is expected
