"""
Deployment checks for the MinIO storage setup (batch_layer/run_minio.py).

Require:  docker compose up -d minio batch-layer
"""

import pytest
from botocore.exceptions import ClientError

from big_data_analytics.config import MINIO_BUCKET_BATCH, MINIO_HISTORICAL_OBJECT_NAME

pytestmark = pytest.mark.integration

EXPECTED_BUCKETS = {
    "historical-data",
    "raw-transactions-data",
    "raw-logins-data",
    "clean-transactions-data",
    "clean-logins-data",
    "processed-data",
    "checkpoints",
    "models",
}


def test_required_buckets_exist(s3):
    """Verify run_minio.py created every bucket the pipelines write to.

    Steps:
    1. List the MinIO buckets with boto3.
        Expected:
    - All raw, clean, historical, processed, checkpoints and models buckets exist.
    """
    names = {bucket["Name"] for bucket in s3.list_buckets()["Buckets"]}
    assert EXPECTED_BUCKETS <= names


def test_historical_dataset_is_uploaded(s3):
    """Verify the historical PaySim parquet is uploaded to MinIO.

    Steps:
    1. Request the metadata (head_object) of paysim/historical_paysim.parquet in the
            historical-data bucket.
        Expected:
    - The object exists.
    - Its size is greater than 0 bytes.
    """
    try:
        head = s3.head_object(
            Bucket=MINIO_BUCKET_BATCH, Key=MINIO_HISTORICAL_OBJECT_NAME
        )
    except ClientError as error:
        pytest.fail(f"historical object missing: {error}")
    assert head["ContentLength"] > 0
