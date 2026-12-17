from unittest.mock import Mock

import pytest
from batch_layer.retrain_model import (  # type: ignore
    MODEL_COLUMNS,
    ModelRetrainer,
    calculate_metrics,
    is_not_worse,
)
from pyspark.sql import SparkSession

EMPTIED = ("TRANSFER", 100.0, 100.0, 0.0, 0.0, 0.0)
REGULAR = ("PAYMENT", 50.0, 200.0, 150.0, 0.0, 0.0)


class FakeRegistry:
    def __init__(self, champion=None, latest=None):
        self.champion = champion
        self.latest = latest

    def get_champion(self):
        return self.champion

    def get_latest(self):
        return self.latest


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("pytest-retrain-model")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture
def retrainer(spark) -> ModelRetrainer:
    instance = object.__new__(ModelRetrainer)
    instance.spark = spark
    return instance


@pytest.mark.quality
def test_split_keeps_validation_and_test_out_of_training(spark, retrainer):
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

    parts = retrainer.split_data(historical, new_batches)

    steps = [sorted(row["step"] for row in part.collect()) for part in parts]
    assert steps == [[1, 300, 501], [301, 400], [401, 500]]


@pytest.mark.quality
def test_new_batches_have_no_duplicates(spark, retrainer, tmp_path, monkeypatch):
    """Verify a transaction stored in several batch files is read once.

    Steps:
    1. Write two identical rows of step 501 and one row of step 500 to parquet.
    2. Call read_new_batches on that folder.
    Expected:
    - One row remains, from step 501.
    """
    path = str(tmp_path / "clean")
    spark.createDataFrame(
        [(501, *REGULAR), (501, *REGULAR), (500, *REGULAR)], MODEL_COLUMNS
    ).write.parquet(path)
    monkeypatch.setattr("batch_layer.retrain_model.CLEAN_TX_PATH", path)

    assert [row["step"] for row in retrainer.read_new_batches().collect()] == [501]


def test_missing_batches_are_allowed(retrainer, tmp_path, monkeypatch):
    """Verify retraining can run before any stream batch was saved.

    Steps:
    1. Point CLEAN_TX_PATH to a folder that does not exist.
    2. Call read_new_batches.
    Expected:
    - The result is None and no exception is raised.
    """
    monkeypatch.setattr(
        "batch_layer.retrain_model.CLEAN_TX_PATH", str(tmp_path / "missing")
    )
    assert retrainer.read_new_batches() is None


@pytest.mark.parametrize(
    ("historical_only", "expected"), [(True, None), (False, "new batches")]
)
def test_historical_only_skips_new_batches(monkeypatch, historical_only, expected):
    """Verify --historical-only trains the model without new batches.

    Steps:
    1. Replace data reading with fixed values and stop the run at split_data.
    2. Call run with and without historical_only.
    Expected:
    - With historical_only split_data gets None instead of new batches.
    - Without it split_data gets the new batches.
    """

    class StopRun(Exception):
        pass

    received = []

    def fake_split(historical, new_batches):
        received.append((historical, new_batches))
        raise StopRun

    retrainer = object.__new__(ModelRetrainer)
    retrainer.spark = Mock()
    monkeypatch.setattr(retrainer, "read_historical", lambda: "historical")
    monkeypatch.setattr(retrainer, "read_new_batches", lambda: "new batches")
    monkeypatch.setattr(retrainer, "split_data", fake_split)

    with pytest.raises(StopRun):
        retrainer.run(historical_only=historical_only)

    assert received == [("historical", expected)]


@pytest.mark.parametrize(
    ("saved_rows", "options", "trained"),
    [
        (None, {}, True),
        (1, {}, True),
        (2, {}, False),
        (2, {"force": True}, True),
        (2, {"force_promote": True}, True),
    ],
)
def test_training_is_skipped_without_new_data(
    spark, monkeypatch, saved_rows, options, trained
):
    """Verify a model is trained only when the training data has changed.

    Steps:
    1. Prepare 2 training rows and a newest version that is missing, was
       trained on 1 row, or was trained on 2 rows.
    2. Call run, also with force and force_promote, and stop it at training.
    Expected:
    - Training starts without a saved version and when row counts differ.
    - With equal row counts run returns None and does not train.
    - force and force_promote start training despite equal row counts.
    """

    class TrainingStarted(Exception):
        pass

    train = spark.createDataFrame([(1,), (2,)], ["step"])
    retrainer = object.__new__(ModelRetrainer)
    retrainer.spark = Mock()
    retrainer.registry = FakeRegistry(
        latest=None if saved_rows is None else {"train_rows": saved_rows}
    )
    monkeypatch.setattr(retrainer, "read_historical", lambda: None)
    monkeypatch.setattr(retrainer, "read_new_batches", lambda: None)
    monkeypatch.setattr(retrainer, "split_data", lambda *_: (train, None, None))
    monkeypatch.setattr(
        "batch_layer.retrain_model.build_model_pipeline",
        Mock(side_effect=TrainingStarted),
    )

    if trained:
        with pytest.raises(TrainingStarted):
            retrainer.run(**options)
    else:
        assert retrainer.run(**options) is None
    retrainer.spark.stop.assert_called_once()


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


@pytest.mark.parametrize(
    ("champion", "expected"), [(None, True), ({"model_version": "1.0.0"}, False)]
)
def test_champion_of_another_type_is_not_replaced(retrainer, champion, expected):
    """Verify the SVM champion is replaced only on request.

    Steps:
    1. Call should_promote without a champion, then with the SVM champion,
       which has no model_type.
    Expected:
    - Without a champion the new model is promoted.
    - With the SVM champion it is not promoted.
    """
    retrainer.registry = FakeRegistry(champion)
    assert retrainer.should_promote({}, test=None) is expected
