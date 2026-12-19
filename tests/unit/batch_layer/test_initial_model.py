import json

import pytest
from batch_layer.model_config import (  # type: ignore
    INITIAL_MODEL_VERSION,
    LOCAL_MODEL_DIR,
    N_CLUSTERS,
)
from batch_layer.model_registry import (  # type: ignore
    MODEL_PREFIX,
    MODEL_TYPE,
    ModelRegistry,
)
from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession

MODEL_DIR = LOCAL_MODEL_DIR / f"{MODEL_PREFIX}_{INITIAL_MODEL_VERSION}"
METADATA_PATH = LOCAL_MODEL_DIR / f"{MODEL_PREFIX}_{INITIAL_MODEL_VERSION}.json"


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("pytest-initial-model")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_initial_model_metadata_is_complete():
    """Verify the committed initial model has the metadata the pipeline reads.

    Steps:
    1. Read the metadata JSON next to the initial model folder.
    Expected:
    - model_type is the Spark KMeans type, so the speed layer can load it.
    - model_key is where the registry expects version 1.0.0.
    - threshold and train_rows are set, for scoring and for retraining.
    """
    metadata = json.loads(METADATA_PATH.read_text())

    assert metadata["model_type"] == MODEL_TYPE
    assert metadata["model_version"] == INITIAL_MODEL_VERSION
    assert metadata["model_key"] == ModelRegistry(s3=object()).model_key(
        INITIAL_MODEL_VERSION
    )
    assert metadata["threshold"] > 0
    assert metadata["train_rows"] > 0


def test_initial_model_loads_with_all_stages(spark):
    """Verify the committed initial model folder is complete and loadable.

    Steps:
    1. Load the initial model folder with PipelineModel.load.
    Expected:
    - Loading succeeds, so no stage data file is missing from the folder
      (for example one left out of the repository by .gitignore).
    - The last stage is KMeans with N_CLUSTERS cluster centers.
    """
    model = PipelineModel.load(str(MODEL_DIR))

    assert len(model.stages[-1].clusterCenters()) == N_CLUSTERS
