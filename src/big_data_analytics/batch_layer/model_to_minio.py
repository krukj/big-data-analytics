import json
import logging
from pathlib import Path

import boto3
from botocore.exceptions import ClientError

from big_data_analytics.batch_layer.model_registry import MODEL_TYPE, ModelRegistry
from big_data_analytics.config import (
    MINIO_MODEL_BUCKET,
    MINIO_PASSWORD,
    MINIO_URL,
    MINIO_USER,
)

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)


def get_minio_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_URL,
        aws_access_key_id=MINIO_USER,
        aws_secret_access_key=MINIO_PASSWORD,
    )


def ensure_bucket_exists(s3, bucket: str):
    try:
        s3.head_bucket(Bucket=bucket)
        logger.info(f"Bucket '{bucket}' already exists.")

    except ClientError as error:
        status_code = error.response.get("ResponseMetadata", {}).get("HTTPStatusCode")

        if status_code == 404:
            s3.create_bucket(Bucket=bucket)
            logger.info(f"Created bucket '{bucket}'.")
        else:
            raise


def upload_initial_model(model_dir: str):
    model_dir = Path(model_dir)
    metadata_path = model_dir.parent / f"{model_dir.name}.json"
    if not model_dir.is_dir() or not metadata_path.is_file():
        raise FileNotFoundError(f"Initial model not found: {model_dir}")
    metadata = json.loads(metadata_path.read_text())
    s3 = get_minio_client()
    ensure_bucket_exists(s3, MINIO_MODEL_BUCKET)
    registry = ModelRegistry(s3=s3)

    # Object location inside MinIO.
    for file in model_dir.rglob("*"):
        if file.is_file() and not file.name.endswith(".crc"):
            key = f"{metadata['model_key']}/{file.relative_to(model_dir).as_posix()}"
            s3.upload_file(str(file), MINIO_MODEL_BUCKET, key)

    registry.save_metadata(metadata)

    champion = registry.get_champion()
    if champion is None or champion.get("model_type") != MODEL_TYPE:
        registry.promote(metadata)
        logger.info("Model %s is the champion", metadata["model_version"])
    else:
        logger.info("Champion %s kept", champion["model_version"])
