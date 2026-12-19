import io
import json

import pytest
from batch_layer import model_to_minio  # type: ignore
from batch_layer.model_registry import CHAMPION_KEY, MODEL_TYPE  # type: ignore
from botocore.exceptions import ClientError

MODEL_KEY = "models/versions/paysim_kmeans_1.0.0"
METADATA = {
    "model_name": "paysim_kmeans",
    "model_type": MODEL_TYPE,
    "model_version": "1.0.0",
    "model_key": MODEL_KEY,
    "threshold": 1.5,
    "train_rows": 10,
}


class FakeS3:
    """Keeps uploaded files and JSON objects in a dict."""

    def __init__(self, objects=None):
        self.objects = dict(objects or {})

    def upload_file(self, filename, bucket, key):
        with open(filename, "rb") as file:
            self.objects[key] = file.read()

    def put_object(self, Bucket, Key, Body, **kwargs):
        self.objects[Key] = Body

    def get_object(self, Bucket, Key):
        if Key not in self.objects:
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        return {"Body": io.BytesIO(self.objects[Key])}

    def json(self, key):
        return json.loads(self.objects[key])


@pytest.fixture
def model_dir(tmp_path):
    """A saved Spark model folder with its metadata JSON next to it."""
    model = tmp_path / "paysim_kmeans_1.0.0"
    (model / "metadata").mkdir(parents=True)
    (model / "metadata" / "part-00000").write_text("{}")
    (model / "metadata" / ".part-00000.crc").write_text("crc")
    (model / "stages" / "5_KMeans" / "data").mkdir(parents=True)
    (model / "stages" / "5_KMeans" / "data" / "part-00000.parquet").write_text("x")
    (tmp_path / "paysim_kmeans_1.0.0.json").write_text(json.dumps(METADATA))
    return model


def upload(monkeypatch, model_dir, s3):
    monkeypatch.setattr(model_to_minio, "get_minio_client", lambda: s3)
    monkeypatch.setattr(model_to_minio, "ensure_bucket_exists", lambda *_: None)
    model_to_minio.upload_initial_model(model_dir)


def test_model_folder_is_uploaded_under_model_key(monkeypatch, model_dir):
    """Verify the initial model keeps its folder structure in MinIO.

    Steps:
    1. Create a model folder with metadata, a stage data file and a .crc file.
    2. Call upload_initial_model.
    Expected:
    - Every model file is stored under the model_key from the metadata.
    - Spark .crc checksum files are not uploaded.
    - The metadata is stored as <model_key>.json, where retraining looks for it.
    """
    s3 = FakeS3()
    upload(monkeypatch, model_dir, s3)

    assert f"{MODEL_KEY}/metadata/part-00000" in s3.objects
    assert f"{MODEL_KEY}/stages/5_KMeans/data/part-00000.parquet" in s3.objects
    assert not any(key.endswith(".crc") for key in s3.objects)
    assert s3.json(f"{MODEL_KEY}.json") == METADATA


@pytest.mark.parametrize(
    ("champion", "expected_version"),
    [
        (None, "1.0.0"),
        ({"model_version": "1.0.0", "model_key": "x.joblib"}, "1.0.0"),
        ({"model_version": "1.2.0", "model_type": MODEL_TYPE}, "1.2.0"),
    ],
    ids=["no-champion", "old-svm-champion", "retrained-champion"],
)
def test_initial_model_becomes_champion_only_when_needed(
    monkeypatch, model_dir, champion, expected_version
):
    """Verify the initial model never replaces a champion promoted by retraining.

    Steps:
    1. Start with no champion, the old SVM champion without model_type, or a
       KMeans champion 1.2.0 promoted by retraining.
    2. Call upload_initial_model.
    Expected:
    - Without a champion and with the SVM champion, 1.0.0 becomes the champion.
    - The retrained KMeans champion 1.2.0 is kept.
    """
    objects = {} if champion is None else {CHAMPION_KEY: json.dumps(champion).encode()}
    s3 = FakeS3(objects)
    upload(monkeypatch, model_dir, s3)

    assert s3.json(CHAMPION_KEY)["model_version"] == expected_version


def test_missing_metadata_is_reported(monkeypatch, model_dir):
    """Verify a model folder without its metadata JSON is not uploaded.

    Steps:
    1. Remove the metadata JSON next to the model folder.
    2. Call upload_initial_model.
    Expected:
    - FileNotFoundError is raised and nothing is uploaded.
    """
    (model_dir.parent / "paysim_kmeans_1.0.0.json").unlink()
    s3 = FakeS3()

    with pytest.raises(FileNotFoundError):
        upload(monkeypatch, model_dir, s3)
    assert s3.objects == {}
