from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.clustering import KMeans
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from .model_features import (
    add_origin_balance_emptied,
    build_feature_pipeline,
    drop_incomplete,
    log_transform,
)


def prepare_transactions(df: DataFrame) -> DataFrame:
    """Adds the balance rule and the columns the model pipeline needs."""
    return log_transform(add_origin_balance_emptied(drop_incomplete(df)))


def build_model_pipeline(k: int, seed: int, max_iter: int = 20) -> Pipeline:
    """Feature pipeline followed by KMeans, saved and loaded as one model."""
    kmeans = KMeans(
        k=k,
        seed=seed,
        maxIter=max_iter,
        featuresCol="features",
        predictionCol="cluster",
    )
    return Pipeline(stages=[*build_feature_pipeline().getStages(), kmeans])


def add_anomaly_score(df: DataFrame, model: PipelineModel) -> DataFrame:
    """Adds anomaly_score: distance to the nearest cluster center.

    Expects the output of prepare_transactions. Higher score = more anomalous.
    """
    centers = F.array(
        *[
            F.array(*[F.lit(float(value)) for value in center])
            for center in model.stages[-1].clusterCenters()
        ]
    )
    squared_differences = F.zip_with(
        vector_to_array("features"),
        F.element_at(centers, F.col("cluster") + 1),
        lambda x, y: (x - y) * (x - y),
    )
    distance = F.sqrt(
        F.aggregate(squared_differences, F.lit(0.0), lambda total, x: total + x)
    )
    return model.transform(df).withColumn("anomaly_score", distance)


def add_anomaly_flag(df: DataFrame, threshold: float) -> DataFrame:
    """Adds is_anomaly: caught by the balance rule or by the model threshold."""
    return df.withColumn(
        "is_anomaly",
        (F.col("origin_balance_emptied") == 1) | (F.col("anomaly_score") >= threshold),
    )
