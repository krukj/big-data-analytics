import json

import pytest
from batch_layer.model_config import (  # type: ignore
    INITIAL_MODEL_VERSION,
    LOCAL_MODEL_DIR,
)
from batch_layer.model_registry import MODEL_PREFIX  # type: ignore
from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession
from speed_layer.prediction import AnomalyPredictor  # type: ignore

MODEL_NAME = f"{MODEL_PREFIX}_{INITIAL_MODEL_VERSION}"
COLUMNS = [
    "step",
    "type",
    "amount",
    "oldbalanceOrg",
    "newbalanceOrig",
    "oldbalanceDest",
    "newbalanceDest",
]
COMPLETE = (501, "PAYMENT", 50.0, 200.0, 150.0, 0.0, 0.0)
EMPTIED = (501, "TRANSFER", 100.0, 100.0, 0.0, 0.0, 0.0)
INCOMPLETE = (501, "PAYMENT", None, 200.0, 150.0, 0.0, 0.0)
SCORE_COLUMNS = ["anomaly_score", "is_anomaly", "model_version", "scored_at"]


class FakeLoader:
    def __init__(self, champion):
        self.champion = champion

    def load_champion(self):
        return self.champion


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("pytest-prediction")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture(scope="session")
def initial_champion(spark):
    """The committed initial model and its metadata, as the loader returns them."""
    model = PipelineModel.load(str(LOCAL_MODEL_DIR / MODEL_NAME))
    metadata = json.loads((LOCAL_MODEL_DIR / f"{MODEL_NAME}.json").read_text())
    return model, metadata


def test_without_champion_rows_are_kept_unscored(spark):
    """Verify transactions are still written when no model can be loaded.

    Steps:
    1. Predict two transactions with a loader that returns no champion.
    Expected:
    - Both rows are returned.
    - All prediction columns exist and are empty.
    """
    df = spark.createDataFrame([COMPLETE, INCOMPLETE], COLUMNS)

    rows = AnomalyPredictor(FakeLoader(None)).predict(df).collect()

    assert len(rows) == 2
    assert all(row[column] is None for row in rows for column in SCORE_COLUMNS)


def test_champion_scores_complete_rows_and_keeps_incomplete(spark, initial_champion):
    """Verify scoring with the initial model, as the speed layer does it.

    Steps:
    1. Predict a regular, an account-emptying and an incomplete transaction
       with the committed initial model.
    Expected:
    - All three rows are returned.
    - Complete rows get a score and the model version.
    - The account-emptying transaction is flagged by the balance rule.
    - The incomplete row has empty prediction columns.
    """
    df = spark.createDataFrame([COMPLETE, EMPTIED, INCOMPLETE], COLUMNS)

    rows = AnomalyPredictor(FakeLoader(initial_champion)).predict(df).collect()
    by_type = {(row["type"], row["amount"] is None): row for row in rows}
    regular = by_type[("PAYMENT", False)]
    emptied = by_type[("TRANSFER", False)]
    incomplete = by_type[("PAYMENT", True)]

    assert len(rows) == 3
    assert regular["anomaly_score"] is not None
    assert regular["model_version"] == INITIAL_MODEL_VERSION
    assert emptied["is_anomaly"] is True
    assert all(incomplete[column] is None for column in SCORE_COLUMNS)
