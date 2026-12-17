from pyspark.ml import Pipeline
from pyspark.ml.feature import (
    OneHotEncoder,
    RobustScaler,
    StringIndexer,
    VectorAssembler,
)
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

NUMERIC_COLUMNS = [
    "amount",
    "oldbalanceOrg",
    "newbalanceOrig",
    "oldbalanceDest",
    "newbalanceDest",
]
CATEGORICAL_COLUMN = "type"


def drop_incomplete(df: DataFrame) -> DataFrame:
    """Drops transactions with missing values in the model columns."""
    return df.dropna(subset=[*NUMERIC_COLUMNS, CATEGORICAL_COLUMN])


def add_origin_balance_emptied(df: DataFrame) -> DataFrame:
    """Adds origin_balance_emptied: 1 if the transaction empties the account, else 0."""
    tolerance = 1e-6 + 1e-9 * F.abs(F.col("oldbalanceOrg"))
    empties_account = (F.col("oldbalanceOrg") > 0) & (
        F.abs(F.col("amount") - F.col("oldbalanceOrg")) <= tolerance
    )
    return df.withColumn(
        "origin_balance_emptied", F.when(empties_account, 1).otherwise(0)
    )


def log_transform(df: DataFrame) -> DataFrame:
    """Adds <column>_log columns and keeps the original values.

    Balances filled in during cleaning can be negative. PaySim stores 0 in such
    cases, so negative values are treated as 0.
    """
    return df.withColumns(
        {f"{c}_log": F.log1p(F.greatest(F.col(c), F.lit(0.0))) for c in NUMERIC_COLUMNS}
    )


def build_feature_pipeline() -> Pipeline:
    """Scaling and one-hot encoding. Fit it on training data only."""
    return Pipeline(
        stages=[
            VectorAssembler(
                inputCols=[f"{c}_log" for c in NUMERIC_COLUMNS], outputCol="numeric"
            ),
            RobustScaler(
                inputCol="numeric", outputCol="numeric_scaled", withCentering=True
            ),
            StringIndexer(
                inputCol=CATEGORICAL_COLUMN,
                outputCol="type_index",
                stringOrderType="alphabetAsc",
            ),
            OneHotEncoder(
                inputCol="type_index", outputCol="type_onehot", dropLast=False
            ),
            VectorAssembler(
                inputCols=["numeric_scaled", "type_onehot"], outputCol="features"
            ),
        ]
    )
