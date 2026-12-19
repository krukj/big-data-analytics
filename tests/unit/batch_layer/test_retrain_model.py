from unittest.mock import Mock

import pytest
from batch_layer.model_config import (  # type: ignore
    HISTORICAL_RETRAIN_SAMPLE,
    MODEL_COLUMNS,
)
from batch_layer.retrain_model import ModelRetrainer  # type: ignore
from pyspark.sql import SparkSession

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
    - Both runs sample the historical data with HISTORICAL_RETRAIN_SAMPLE.
    """

    class StopRun(Exception):
        pass

    received = []

    def fake_split(historical, new_batches, historical_fraction=1.0):
        received.append((historical, new_batches, historical_fraction))
        raise StopRun

    retrainer = object.__new__(ModelRetrainer)
    retrainer.spark = Mock()
    monkeypatch.setattr(retrainer, "read_historical", lambda: "historical")
    monkeypatch.setattr(retrainer, "read_new_batches", lambda: "new batches")
    monkeypatch.setattr("batch_layer.retrain_model.split_data", fake_split)

    with pytest.raises(StopRun):
        retrainer.run(historical_only=historical_only)

    assert received == [("historical", expected, HISTORICAL_RETRAIN_SAMPLE)]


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
    monkeypatch.setattr(
        "batch_layer.retrain_model.split_data",
        lambda *_, **__: (train, None, None),
    )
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
