from functools import reduce

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from big_data_analytics.batch_layer.anomaly_model import (
    add_anomaly_flag,
    add_anomaly_score,
    prepare_transactions,
)
from big_data_analytics.batch_layer.model_features import (
    CATEGORICAL_COLUMN,
    NUMERIC_COLUMNS,
)

from .model_loader import ModelLoader


class AnomalyPredictor:
    def __init__(self, model_loader: ModelLoader | None = None):
        self.model_loader = model_loader or ModelLoader()

    def predict(self, df: DataFrame) -> DataFrame:
        """Scores transactions using the current champion model.

        Applies feature preprocessing, computes anomaly scores and flags anomalies using the balance rule and the model threshold.
        Adds the model version and scoring timestamp to the results.
        Preserves incomplete transactions without prediction results.
        """
        champion = self.model_loader.load_champion()
        if champion is None:
            return self._without_scores(df)
        model, metadata = champion

        incomplete_condition = reduce(
            lambda a, b: a | b,
            [F.col(c).isNull() | F.isnan(F.col(c)) for c in NUMERIC_COLUMNS]
            + [F.col(CATEGORICAL_COLUMN).isNull()],
        )

        complete = df.filter(~incomplete_condition)
        incomplete = df.filter(incomplete_condition)

        prepared = prepare_transactions(complete)
        scored = add_anomaly_score(prepared, model)
        flagged = add_anomaly_flag(scored, metadata["threshold"])

        predictions = flagged.withColumn(
            "model_version", F.lit(metadata["model_version"])
        ).withColumn("scored_at", F.current_timestamp())

        return predictions.unionByName(
            self._without_scores(incomplete), allowMissingColumns=True
        )

    @staticmethod
    def _without_scores(df: DataFrame) -> DataFrame:
        """Adds empty prediction columns, for rows that cannot be scored."""
        return (
            df.withColumn("anomaly_score", F.lit(None).cast("double"))
            .withColumn("is_anomaly", F.lit(None).cast("boolean"))
            .withColumn("model_version", F.lit(None).cast("string"))
            .withColumn("scored_at", F.lit(None).cast("timestamp"))
        )
