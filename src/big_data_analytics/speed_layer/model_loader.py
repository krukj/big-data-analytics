import logging
from pyspark.ml import PipelineModel
from big_data_analytics.batch_layer.model_registry import MODEL_TYPE, ModelRegistry

logger = logging.getLogger(__name__)


class ModelLoader:
    def __init__(self, registry: ModelRegistry | None = None):
        self.registry = registry or ModelRegistry()
        self.model: PipelineModel | None = None
        self.metadata: dict | None = None

    def load_champion(self) -> tuple[PipelineModel, dict]:
        """Loads the current champion model and its metadata from MinIO.

        Reuses the cached model if the champion metadata has not changed.
        """
        champion = self.registry.get_champion()

        if champion is None:
            raise RuntimeError("No champion model found")
        if champion["model_type"] != MODEL_TYPE:
            raise RuntimeError(f"Unsupported model type: {champion['model_type']}")
        if self.model is None or self.metadata != champion:
            model_path = self.registry.spark_path(champion["model_key"])

            logger.info("Loading champion model %s", champion["model_version"])

            model = PipelineModel.load(model_path)
            self.model = model
            self.metadata = champion

        return self.model, self.metadata
