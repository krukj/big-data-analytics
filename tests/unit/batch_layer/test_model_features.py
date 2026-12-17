import math

import pytest
from batch_layer.model_features import (  # type: ignore
    add_origin_balance_emptied,
    build_feature_pipeline,
    drop_incomplete,
    log_transform,
)
from pyspark.sql import SparkSession

COLUMNS = [
    "type",
    "amount",
    "oldbalanceOrg",
    "newbalanceOrig",
    "oldbalanceDest",
    "newbalanceDest",
]
ROWS = [
    ("TRANSFER", 100.0, 100.0, 0.0, 0.0, 0.0),
    ("CASH_OUT", 0.0, 0.0, 0.0, 0.0, 0.0),
    ("PAYMENT", 50.0, 200.0, 150.0, 0.0, 0.0),
]


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("pytest-model-features")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture
def transactions(spark):
    return spark.createDataFrame(ROWS, COLUMNS)


def test_rule_flags_only_emptied_accounts(transactions):
    """Verify the rule flags only transactions that empty the origin account.

    Steps:
    1. Call add_origin_balance_emptied on three transactions: amount equal to the origin
       balance, zero amount with zero balance, amount lower than the balance.
    2. Read origin_balance_emptied for each transaction type.
    Expected:
    - TRANSFER (100.0 of 100.0): flag is 1.
    - CASH_OUT (0.0 of 0.0) and PAYMENT (50.0 of 200.0): flag is 0.
    """
    rows = add_origin_balance_emptied(transactions).collect()
    flags = {r["type"]: r["origin_balance_emptied"] for r in rows}
    assert flags == {"TRANSFER": 1, "CASH_OUT": 0, "PAYMENT": 0}


def test_rule_tolerance_grows_with_balance(spark):
    """Verify small rounding differences are accepted only for large balances.

    Steps:
    1. Create two transactions 0.005 below the origin balance: one with
       a balance of 10,000,000 and one with a balance of 100.
    2. Call add_origin_balance_emptied and read the flags.
    Expected:
    - Balance 10,000,000: flag is 1.
    - Balance 100: flag is 0.
    """
    rows = [
        ("TRANSFER", 9_999_999.995, 10_000_000.0, 0.0, 0.0, 0.0),
        ("CASH_OUT", 99.995, 100.0, 0.0, 0.0, 0.0),
    ]
    result = add_origin_balance_emptied(spark.createDataFrame(rows, COLUMNS)).collect()
    flags = {r["type"]: r["origin_balance_emptied"] for r in result}
    assert flags == {"TRANSFER": 1, "CASH_OUT": 0}


def test_rows_with_missing_balance_are_dropped(spark):
    """Verify transactions with a missing model column are removed.

    Steps:
    1. Create three complete transactions and one with a null oldbalanceDest.
    2. Call drop_incomplete and count the remaining rows.
    Expected:
    - 3 rows remain.
    """
    rows = [*ROWS, ("DEBIT", 10.0, 20.0, 10.0, None, 0.0)]
    assert drop_incomplete(spark.createDataFrame(rows, COLUMNS)).count() == 3


def test_log_transform_keeps_original_amount(transactions):
    """Verify log columns are added without changing the original values.

    Steps:
    1. Call log_transform on the sample transactions.
    2. Read amount and amount_log of the TRANSFER row.
    Expected:
    - amount is still 100.0.
    - amount_log equals log1p(100.0).
    """
    row = log_transform(transactions).filter("type = 'TRANSFER'").first()
    assert row["amount"] == 100.0
    assert row["amount_log"] == pytest.approx(math.log1p(100.0))


@pytest.mark.quality
def test_negative_balance_is_treated_as_zero(spark):
    """Verify a negative balance from data cleaning does not create a missing value.

    Steps:
    1. Create a transaction with newbalanceOrig of -500.0.
    2. Call log_transform and read newbalanceOrig_log.
    Expected:
    - newbalanceOrig_log is 0.0, not null.
    """
    row = ("CASH_OUT", 600.0, 100.0, -500.0, 0.0, 0.0)
    result = log_transform(spark.createDataFrame([row], COLUMNS)).first()
    assert result["newbalanceOrig_log"] == 0.0


def test_pipeline_creates_numeric_and_type_features(transactions):
    """Verify the pipeline builds one vector of numeric and one-hot type features.

    Steps:
    1. Call log_transform, then fit and apply build_feature_pipeline.
    2. Read the features vector of each transaction.
    Expected:
    - Each vector has 8 values: 5 numeric and 3 for the transaction types.
    - Types are in alphabetical order: CASH_OUT is [1, 0, 0], TRANSFER is [0, 0, 1].
    """
    logged = log_transform(transactions)
    result = build_feature_pipeline().fit(logged).transform(logged)
    features = {r["type"]: r["features"].toArray() for r in result.collect()}
    # 5 numeric columns, then types in alphabetical order
    assert all(len(v) == 8 for v in features.values())
    assert list(features["CASH_OUT"][5:]) == [1.0, 0.0, 0.0]
    assert list(features["TRANSFER"][5:]) == [0.0, 0.0, 1.0]
