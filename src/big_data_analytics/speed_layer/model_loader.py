import logging

from pyspark.ml import PipelineModel

from big_data_analytics.batch_layer.model_registry import MODEL_TYPE, ModelRegistry

logger = logging.getLogger(__name__)


class ModelLoader:
    def __init__(self, registry: ModelRegistry | None = None):
        self.registry = registry or ModelRegistry()
        self.model: PipelineModel | None = None
        self.metadata: dict | None = None

    def load_champion(self) -> tuple[PipelineModel, dict] | None:
        """Loads the current champion model and its metadata from MinIO.

        Reuses the cached model if the champion metadata has not changed.
        Returns None when there is no usable champion (none promoted yet, or a
        model type the speed layer cannot load), so the caller can keep
        processing transactions without scores.
        """
        champion = self.registry.get_champion()

        if champion is None:
            logger.warning(
                "No champion model yet, transactions are written unscored. "
                "Run the retrain_model DAG to train the first model."
            )
            return None
        if champion.get("model_type") != MODEL_TYPE:
            logger.warning(
                "Champion %s has model type %r, expected %r. Transactions are "
                "written unscored until a %s model is promoted.",
                champion.get("model_version"),
                champion.get("model_type"),
                MODEL_TYPE,
                MODEL_TYPE,
            )
            return None

        if self.model is None or self.metadata != champion:
            model_path = self.registry.spark_path(champion["model_key"])
            logger.info(
                "Loading champion model %s from %s",
                champion["model_version"],
                model_path,
            )
            self.model = PipelineModel.load(model_path)
            self.metadata = champion

        return self.model, self.metadata
