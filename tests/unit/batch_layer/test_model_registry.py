import io
import json

import pytest
from batch_layer.model_registry import CHAMPION_KEY, ModelRegistry  # type: ignore
from botocore.exceptions import ClientError

SVM_KEY = "models/versions/paysim_ocsvm_1.0.0.joblib"


class FakeS3:
    """Keeps objects in a dict and supports the calls made by ModelRegistry."""

    def __init__(self, keys=()):
        self.objects = {key: b"" for key in keys}

    def get_object(self, Bucket, Key):
        if Key not in self.objects:
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        return {"Body": io.BytesIO(self.objects[Key])}

    def put_object(self, Bucket, Key, Body, **kwargs):
        self.objects[Key] = Body

    def get_paginator(self, name):
        return self

    def paginate(self, Bucket, Prefix):
        keys = [key for key in self.objects if key.startswith(Prefix)]
        return [{"Contents": [{"Key": key} for key in keys]}] if keys else [{}]


@pytest.mark.parametrize(
    ("keys", "expected"),
    [
        ([], "1.0.0"),
        ([SVM_KEY], "2.0.0"),
        ([SVM_KEY, "models/versions/paysim_kmeans_2.0.0.json"], "2.1.0"),
        (
            [
                "models/versions/paysim_kmeans_2.9.0/metadata/part-00000",
                "models/versions/paysim_kmeans_2.10.0.json",
            ],
            "2.11.0",
        ),
    ],
)
def test_next_version(keys, expected):
    """Verify the next KMeans version follows the versions already in the bucket.

    Steps:
    1. Create a bucket that is empty, has only the SVM model, has one KMeans
       version, or has KMeans versions 2.9.0 and 2.10.0.
    2. Call next_version.
    Expected:
    - 1.0.0, 2.0.0, 2.1.0 and 2.11.0 respectively.
    """
    assert ModelRegistry(s3=FakeS3(keys)).next_version() == expected


def test_champion_is_none_in_empty_bucket():
    """Verify a missing champion.json is reported as no champion.

    Steps:
    1. Call get_champion on an empty bucket.
    Expected:
    - The result is None and no exception is raised.
    """
    assert ModelRegistry(s3=FakeS3()).get_champion() is None


def test_only_promote_changes_the_champion():
    """Verify saving a version does not replace the champion, promoting does.

    Steps:
    1. Call save_metadata for version 2.0.0 and read the champion.
    2. Call promote for the same version and read the champion again.
    Expected:
    - After saving there is no champion and the version metadata is stored.
    - After promoting the champion is 2.0.0 with status champion.
    """
    s3 = FakeS3()
    registry = ModelRegistry(s3=s3)
    key = registry.model_key("2.0.0")
    metadata = {"model_version": "2.0.0", "model_key": key}

    registry.save_metadata(metadata)
    assert CHAMPION_KEY not in s3.objects
    assert json.loads(s3.objects[f"{key}.json"]) == metadata

    registry.promote(metadata)
    assert registry.get_champion() == {**metadata, "status": "champion"}


def test_get_latest_returns_the_newest_saved_version():
    """Verify the newest KMeans version is found even when it is not the champion.

    Steps:
    1. Call get_latest on a bucket with only the SVM model.
    2. Save metadata of versions 2.9.0 and 2.10.0, and a 2.11.0 model without
       metadata, then call get_latest again.
    Expected:
    - None for the first call, 2.10.0 for the second.
    """
    s3 = FakeS3([SVM_KEY])
    registry = ModelRegistry(s3=s3)
    assert registry.get_latest() is None

    for version in ("2.9.0", "2.10.0"):
        registry.save_metadata(
            {"model_version": version, "model_key": registry.model_key(version)}
        )
    s3.objects[f"{registry.model_key('2.11.0')}/metadata/part-00000"] = b""

    assert registry.get_latest()["model_version"] == "2.10.0"
