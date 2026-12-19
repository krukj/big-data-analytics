from unittest.mock import Mock

import pytest
from batch_layer.model_registry import MODEL_TYPE  # type: ignore
from speed_layer import model_loader  # type: ignore
from speed_layer.model_loader import ModelLoader  # type: ignore

KMEANS_CHAMPION = {
    "model_version": "1.0.0",
    "model_type": MODEL_TYPE,
    "model_key": "models/versions/paysim_kmeans_1.0.0",
    "threshold": 1.5,
}


class FakeRegistry:
    def __init__(self, champion=None):
        self.champion = champion

    def get_champion(self):
        return self.champion

    def spark_path(self, key):
        return f"s3a://models/{key}"


@pytest.fixture
def load(monkeypatch):
    """Replaces PipelineModel.load, so no Spark or MinIO is needed."""
    fake_load = Mock(side_effect=lambda path: f"model from {path}")
    monkeypatch.setattr(model_loader.PipelineModel, "load", fake_load)
    return fake_load


@pytest.mark.parametrize(
    "champion",
    [None, {"model_version": "1.0.0", "model_key": "paysim_ocsvm_1.0.0.joblib"}],
    ids=["no-champion", "svm-champion"],
)
def test_no_usable_champion_returns_none(load, champion):
    """Verify the speed layer keeps running when there is no Spark champion.

    Steps:
    1. Call load_champion with no champion, then with the old SVM champion,
       which has no model_type.
    Expected:
    - load_champion returns None instead of raising.
    - No model is loaded.
    """
    loader = ModelLoader(registry=FakeRegistry(champion))

    assert loader.load_champion() is None
    load.assert_not_called()


def test_champion_is_loaded_once_and_cached(load):
    """Verify the champion model is not reloaded for every micro-batch.

    Steps:
    1. Call load_champion twice with the same champion.
    Expected:
    - The model is loaded once, from the champion's model_key.
    - Both calls return the same model and metadata.
    """
    loader = ModelLoader(registry=FakeRegistry(KMEANS_CHAMPION))

    first = loader.load_champion()
    second = loader.load_champion()

    load.assert_called_once_with(f"s3a://models/{KMEANS_CHAMPION['model_key']}")
    assert first == second == (first[0], KMEANS_CHAMPION)


def test_new_champion_is_loaded_after_promotion(load):
    """Verify a model promoted by retraining reaches the speed layer.

    Steps:
    1. Load champion 1.0.0, then change the registry to champion 1.1.0.
    2. Call load_champion again.
    Expected:
    - The second call loads the 1.1.0 model and returns its metadata.
    """
    registry = FakeRegistry(KMEANS_CHAMPION)
    loader = ModelLoader(registry=registry)
    loader.load_champion()

    registry.champion = {
        **KMEANS_CHAMPION,
        "model_version": "1.1.0",
        "model_key": "models/versions/paysim_kmeans_1.1.0",
    }
    _, metadata = loader.load_champion()

    assert load.call_count == 2
    assert metadata["model_version"] == "1.1.0"
