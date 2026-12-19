from functools import reduce

from pyspark.sql import DataFrame
from pyspark.sql import functions as sf

from big_data_analytics.batch_layer.anomaly_model import (
    add_anomaly_flag,
    add_anomaly_score,
    prepare_transactions,
)
from big_data_analytics.batch_layer.model_features import NUMERIC_COLUMNS, CATEGORICAL_COLUMN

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
        model, metadata = self.model_loader.load_champion()

        incomplete_condition = reduce(
            lambda a, b: a | b,
            [
                sf.col(c).isNull() | sf.isnan(sf.col(c))
                for c in NUMERIC_COLUMNS
            ]
            + [sf.col(CATEGORICAL_COLUMN).isNull()],
        )
        
        complete = df.filter(~incomplete_condition)
        incomplete = df.filter(incomplete_condition)

        prepared = prepare_transactions(complete)
        scored = add_anomaly_score(prepared, model)
        flagged = add_anomaly_flag(scored, metadata["threshold"])

        predictions = (
            flagged
            .withColumn("model_version", sf.lit(metadata["model_version"]))
            .withColumn("scored_at", sf.current_timestamp())
        )

        incomplete = (
            incomplete
            .withColumn("anomaly_score", sf.lit(None).cast("double"))
            .withColumn("is_anomaly", sf.lit(None).cast("boolean"))
            .withColumn("model_version", sf.lit(None).cast("string"))
            .withColumn("scored_at", sf.lit(None).cast("timestamp"))
        )

        return predictions.unionByName(incomplete, allowMissingColumns=True)
