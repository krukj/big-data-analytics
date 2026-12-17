import json
import re

import boto3
from botocore.exceptions import ClientError

from big_data_analytics.config import (
    MINIO_MODEL_BUCKET,
    MINIO_PASSWORD,
    MINIO_URL,
    MINIO_USER,
)

VERSIONS_PREFIX = "models/versions/"
CHAMPION_KEY = "models/champion.json"
MODEL_PREFIX = "paysim_kmeans"
MODEL_TYPE = "spark_kmeans"

VERSION_PATTERN = re.compile(r"(paysim_[a-z]+)_(\d+)\.(\d+)\.(\d+)")


class ModelRegistry:
    def __init__(self, s3=None, bucket: str = MINIO_MODEL_BUCKET):
        self.bucket = bucket
        self.s3 = s3 or boto3.client(
            "s3",
            endpoint_url=MINIO_URL,
            aws_access_key_id=MINIO_USER,
            aws_secret_access_key=MINIO_PASSWORD,
        )

    def get_champion(self) -> dict | None:
        """Returns champion.json, or None when no champion was set yet."""
        try:
            response = self.s3.get_object(Bucket=self.bucket, Key=CHAMPION_KEY)
        except ClientError as error:
            if error.response["Error"]["Code"] == "NoSuchKey":
                return None
            raise
        return json.loads(response["Body"].read())

    def next_version(self) -> str:
        """Next minor version of the KMeans model, or a new major one if it is the first."""
        versions = set()
        pages = self.s3.get_paginator("list_objects_v2").paginate(
            Bucket=self.bucket, Prefix=VERSIONS_PREFIX
        )
        for page in pages:
            for item in page.get("Contents", []):
                match = VERSION_PATTERN.search(item["Key"])
                if match:
                    versions.add((match[1], int(match[2]), int(match[3])))

        own_versions = [
            (major, minor) for name, major, minor in versions if name == MODEL_PREFIX
        ]
        if own_versions:
            major, minor = max(own_versions)
            return f"{major}.{minor + 1}.0"
        return f"{max((major for _, major, _ in versions), default=0) + 1}.0.0"

    def model_key(self, version: str) -> str:
        return f"{VERSIONS_PREFIX}{MODEL_PREFIX}_{version}"

    def spark_path(self, key: str) -> str:
        return f"s3a://{self.bucket}/{key}"

    def save_metadata(self, metadata: dict) -> None:
        self._put_json(f"{metadata['model_key']}.json", metadata)

    def promote(self, metadata: dict) -> None:
        self._put_json(CHAMPION_KEY, {**metadata, "status": "champion"})

    def _put_json(self, key: str, content: dict) -> None:
        self.s3.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=json.dumps(content, indent=4).encode("utf-8"),
            ContentType="application/json",
        )
