import numpy as np
import pytest
from batch_layer.anomaly_model import (  # type: ignore
    add_anomaly_flag,
    add_anomaly_score,
    build_model_pipeline,
    prepare_transactions,
)
from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession

COLUMNS = [
    "type",
    "amount",
    "oldbalanceOrg",
    "newbalanceOrig",
    "oldbalanceDest",
    "newbalanceDest",
]
NORMAL = [
    (typ, 100.0 + i, 1000.0 + i, 900.0, 50.0 + i, 150.0 + i)
    for typ in ("PAYMENT", "TRANSFER")
    for i in range(10)
]


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("pytest-anomaly-model")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture
def normal(spark):
    return prepare_transactions(spark.createDataFrame(NORMAL, COLUMNS))


@pytest.fixture
def model(normal):
    return build_model_pipeline(k=2, seed=42).fit(normal)


def test_score_is_distance_to_nearest_center(normal, model):
    """Verify the Spark expression gives the Euclidean distance to the nearest center.

    Steps:
    1. Fit the pipeline with 2 clusters on 20 sample transactions and score them.
    2. Compute the distance to every center with NumPy and take the smallest.
    Expected:
    - anomaly_score equals the NumPy result for every transaction.
    """
    centers = np.array(model.stages[-1].clusterCenters())
    rows = add_anomaly_score(normal, model).collect()

    assert len(rows) == 20
    for row in rows:
        distances = np.linalg.norm(centers - row["features"].toArray(), axis=1)
        assert row["anomaly_score"] == pytest.approx(distances.min())


def test_unusual_transaction_has_the_highest_score(spark, normal, model):
    """Verify a transaction far from the training data gets a higher score.

    Steps:
    1. Fit the pipeline on transactions of about 100.
    2. Score them and one TRANSFER of 10,000,000 from a balance of 25,000,000.
    Expected:
    - The large transfer scores higher than every training transaction.
    """
    row = ("TRANSFER", 1e7, 2.5e7, 1.5e7, 0.0, 0.0)
    unusual = prepare_transactions(spark.createDataFrame([row], COLUMNS))

    highest = add_anomaly_score(normal, model).agg({"anomaly_score": "max"}).first()[0]
    assert add_anomaly_score(unusual, model).first()["anomaly_score"] > highest


def test_saved_model_gives_the_same_scores(normal, model, tmp_path):
    """Verify a model loaded from disk scores transactions like the original.

    Steps:
    1. Save the fitted pipeline and load it as PipelineModel.
    2. Score the sample transactions with both models.
    Expected:
    - The scores are equal.
    """
    model.write().overwrite().save(str(tmp_path / "model"))
    loaded = PipelineModel.load(str(tmp_path / "model"))

    def scores(fitted):
        return [r["anomaly_score"] for r in add_anomaly_score(normal, fitted).collect()]

    assert scores(loaded) == pytest.approx(scores(model))


def test_alert_comes_from_rule_or_threshold(spark):
    """Verify a transaction is flagged by the balance rule or by the threshold.

    Steps:
    1. Create rows: rule 1 with low score, rule 0 with score equal to
       the threshold, rule 0 with low score.
    2. Call add_anomaly_flag with threshold 2.0.
    Expected:
    - The first two rows are flagged, the third is not.
    """
    df = spark.createDataFrame(
        [(1, 1, 0.5), (2, 0, 2.0), (3, 0, 1.9)],
        ["id", "origin_balance_emptied", "anomaly_score"],
    )
    flags = {r["id"]: r["is_anomaly"] for r in add_anomaly_flag(df, 2.0).collect()}
    assert flags == {1: True, 2: True, 3: False}
