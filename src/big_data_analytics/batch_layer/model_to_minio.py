
import os
import json
import argparse
import boto3
from botocore.exceptions import ClientError
from big_data_analytics.config import (
    MINIO_PASSWORD,
    MINIO_URL,
    MINIO_USER,
    MINIO_MODEL_BUCKET
)
from pathlib import Path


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
        print(f"Bucket '{bucket}' already exists.")

    except ClientError as error:
        status_code = error.response.get(
            "ResponseMetadata", {}
        ).get("HTTPStatusCode")

        if status_code == 404:
            s3.create_bucket(Bucket=bucket)
            print(f"Created bucket '{bucket}'.")
        else:
            raise


def upload_initial_model(model_path: str):
    model_path = Path(model_path)

    if not model_path.is_file():
        raise FileNotFoundError(
            f"Model artifact not found: {model_path.resolve()}"
        )

    s3 = get_minio_client()
    bucket = MINIO_MODEL_BUCKET
    version = "1.0.0"

    ensure_bucket_exists(s3, bucket)

    # Object location inside MinIO.
    model_key = f"models/versions/paysim_ocsvm_{version}.joblib"

    # Upload model artifact.
    s3.upload_file(
        str(model_path),
        bucket,
        model_key,
    )

    # Register the initial champion model.
    champion = {
        "model_name": "paysim_ocsvm_filtered",
        "model_version": version,
        "model_key": model_key,
        "bucket": bucket,
        "status": "champion",
    }

    s3.put_object(
        Bucket=bucket,
        Key="models/champion.json",
        Body=json.dumps(champion, indent=4).encode("utf-8"),
        ContentType="application/json",
    )

    print(f"Uploaded model: s3://{bucket}/{model_key}")
    print(f"Champion pointer: s3://{bucket}/models/champion.json")
    print(f"Champion version: {version}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--model-path",
        default="../analytics/models/paysim_ocsvm_1.0.0.joblib",
    )

    args = parser.parse_args()
    upload_initial_model(args.model_path)

