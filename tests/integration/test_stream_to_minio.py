"""
Unit tests for batch_layer/preprocessing.py :: DataCleaner:
de-duplication and imputation of missing financial fields in batch DataFrames.
"""

import math
from typing import Any

import pandas as pd
import pytest
from pyspark.sql import SparkSession

from big_data_analytics.batch_layer.preprocessing import DataCleaner

OUTFLOW_TYPES = ["CASH_OUT", "PAYMENT", "TRANSFER"]
FINANCIAL_COLUMNS = ["amount", "oldbalanceOrg", "newbalanceOrig"]


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("pytest-data-cleaner")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture
def cleaner(spark: SparkSession) -> DataCleaner:
    instance = object.__new__(DataCleaner)
    instance.spark = spark
    instance.lookback_steps = 1
    return instance


def message(
    typ: str = "CASH_OUT",
    amount: float | None = 600.0,
    old: float | None = 1000.0,
    new: float | None = 400.0,
    step: int = 505,
    orig: str = "C1",
    dest: str = "C9",
    **overrides: Any,
) -> dict[str, Any]:
    """One transaction record (JSON dict, nulls as None)."""
    payload: dict[str, Any] = {
        "step": step,
        "type": typ,
        "amount": amount,
        "nameOrig": orig,
        "oldbalanceOrg": old,
        "newbalanceOrig": new,
        "nameDest": dest,
        "oldbalanceDest": 0.0,
        "newbalanceDest": 0.0,
        "isFraud": 0,
        "isFlaggedFraud": 0,
        "second_offset": 0,
        "event_time": (step - 1) * 3600,
    }
    payload.update(overrides)
    return payload


def is_missing(value: Any) -> bool:
    return value is None or (isinstance(value, float) and math.isnan(value))


REFERENCE_ROW = message(orig="C_REF")


def to_spark_df(spark: SparkSession, rows: list[dict[str, Any]]):
    pdf = pd.DataFrame(rows)
    # Stream batches have a fixed schema; without it a column that is None in
    # every row has no type Spark can infer.
    financial = [column for column in FINANCIAL_COLUMNS if column in pdf.columns]
    pdf[financial] = pdf[financial].astype("float64")
    return spark.createDataFrame(pdf)


def clean_tx(cleaner: DataCleaner, rows: list[dict[str, Any]]) -> pd.DataFrame:
    sdf = to_spark_df(cleaner.spark, rows)
    cleaned_sdf = cleaner.clean_transactions(sdf)
    return cleaned_sdf.toPandas().reset_index(drop=True)


def clean_tx_one(cleaner: DataCleaner, faulty_row: dict[str, Any]) -> pd.Series:
    """
    Clean ``faulty_row`` inside a batch that also holds a complete reference row
    and return the cleaned faulty row.
    """
    out = clean_tx(cleaner, [faulty_row, REFERENCE_ROW])
    matched = out[out["nameOrig"] == faulty_row["nameOrig"]]
    assert len(matched) == 1
    return matched.iloc[0]


def test_exact_duplicates_are_removed(cleaner: DataCleaner):
    first = message(orig="C1")
    second = message(orig="C2", amount=5.0, old=5.0, new=0.0)
    out = clean_tx(cleaner, [first, first, second, first])

    assert len(out) == 2
    assert out.duplicated().sum() == 0
    assert set(out["nameOrig"]) == {"C1", "C2"}


@pytest.mark.parametrize(
    "typ, old, new, expected_amount",
    [
        ("CASH_OUT", 1000.0, 400.0, 600.0),
        ("CASH_IN", 400.0, 1000.0, 600.0),
        ("PAYMENT", 50.0, 50.0, 0.0),
    ],
)
def test_missing_amount_is_absolute_balance_difference(
    cleaner: DataCleaner, typ: str, old: float, new: float, expected_amount: float
):
    row = clean_tx_one(cleaner, message(typ=typ, amount=None, old=old, new=new))
    assert row["amount"] == pytest.approx(expected_amount)


@pytest.mark.parametrize("typ", OUTFLOW_TYPES)
def test_missing_old_balance_for_outflow_is_new_plus_amount(
    cleaner: DataCleaner, typ: str
):
    row = clean_tx_one(cleaner, message(typ=typ, amount=600.0, old=None, new=400.0))
    assert row["oldbalanceOrg"] == pytest.approx(1000.0)


def test_missing_old_balance_for_cash_in_is_new_minus_amount(cleaner: DataCleaner):
    row = clean_tx_one(
        cleaner, message(typ="CASH_IN", amount=600.0, old=None, new=1000.0)
    )
    assert row["oldbalanceOrg"] == pytest.approx(400.0)


@pytest.mark.parametrize("typ", OUTFLOW_TYPES)
def test_missing_new_balance_for_outflow_is_old_minus_amount(
    cleaner: DataCleaner, typ: str
):
    row = clean_tx_one(cleaner, message(typ=typ, amount=600.0, old=1000.0, new=None))
    assert row["newbalanceOrig"] == pytest.approx(400.0)


def test_missing_new_balance_for_cash_in_is_old_plus_amount(cleaner: DataCleaner):
    row = clean_tx_one(
        cleaner, message(typ="CASH_IN", amount=600.0, old=400.0, new=None)
    )
    assert row["newbalanceOrig"] == pytest.approx(1000.0)


def test_complete_rows_pass_through_unchanged(cleaner: DataCleaner):
    rows = [
        message(orig="C1"),
        message(typ="CASH_IN", amount=10.0, old=0.0, new=10.0, orig="C2"),
    ]
    out = clean_tx(cleaner, rows)
    expected = pd.DataFrame(rows)
    out_sorted = out.sort_values("nameOrig").reset_index(drop=True)
    expected_sorted = expected.sort_values("nameOrig").reset_index(drop=True)
    pd.testing.assert_frame_equal(
        out_sorted[expected_sorted.columns],
        expected_sorted,
        check_dtype=False,
    )


def test_login_events_are_only_deduplicated(cleaner: DataCleaner):
    login = {
        "event_id": "E0000001",
        "account_id": "C1",
        "device_id": "D000001",
        "event_type": "LOGIN_FAILED",
        "step": 505,
        "second_offset": 10,
        "event_time": 504 * 3600 + 10,
        "device_type": "mobile",
        "operating_system": "iOS 11.1.2",
        "browser": "mobile safari 11.0",
        "device_info": "iOS Device",
        "screen_resolution": "2208x1242",
    }
    sdf = to_spark_df(cleaner.spark, [login, login])
    out = cleaner.clean_logins(sdf).toPandas().reset_index(drop=True)

    assert len(out) == 1
    assert list(out.columns) == list(login.keys())
    assert out.iloc[0].to_dict() == login


@pytest.mark.quality
def test_no_residual_nulls_in_financial_columns_after_single_fault(
    cleaner: DataCleaner,
):
    rows = [
        message(typ=typ, orig=f"C_{col}_{typ}", **{col: None})
        for col in FINANCIAL_COLUMNS
        for typ in OUTFLOW_TYPES + ["CASH_IN"]
    ]
    out = clean_tx(cleaner, rows)

    assert len(out) == len(rows)
    assert out[FINANCIAL_COLUMNS].isna().sum().sum() == 0


@pytest.mark.quality
def test_imputed_rows_satisfy_balance_arithmetic(cleaner: DataCleaner):
    rows = [
        message(typ="CASH_OUT", amount=None, old=1000.0, new=400.0, orig="C1"),
        message(typ="TRANSFER", amount=600.0, old=None, new=400.0, orig="C2"),
        message(typ="PAYMENT", amount=600.0, old=1000.0, new=None, orig="C3"),
        message(typ="CASH_IN", amount=None, old=400.0, new=1000.0, orig="C4"),
        message(typ="CASH_IN", amount=600.0, old=None, new=1000.0, orig="C5"),
        message(typ="CASH_IN", amount=600.0, old=400.0, new=None, orig="C6"),
    ]
    out = clean_tx(cleaner, rows)
    sign = out["type"].map(lambda typ: 1 if typ == "CASH_IN" else -1)
    residual = out["oldbalanceOrg"] + sign * out["amount"] - out["newbalanceOrig"]
    assert residual.abs().max() == pytest.approx(0.0)


@pytest.mark.parametrize("column", FINANCIAL_COLUMNS)
def test_batch_with_fully_null_financial_column_is_cleaned(
    cleaner: DataCleaner, column: str
):
    out = clean_tx(
        cleaner,
        [
            message(orig="C1", **{column: None}),
            message(orig="C2", **{column: None}),
        ],
    )
    assert len(out) == 2
    assert out[column].notna().all()
