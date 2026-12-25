"""Immutable data files in an S3-compatible object store (SeaweedFS locally;
MinIO, Garage or AWS S3 work the same way)."""

from __future__ import annotations

import os
import tempfile
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime

import boto3
from botocore.config import Config as BotoConfig
from botocore.exceptions import ClientError


@dataclass
class S3Config:
    endpoint: str
    access_key: str
    secret_key: str
    bucket: str = "superstore"
    ca: str | None = None  # check the server's certificate against this file, not the public CAs


class BlobStore:
    def __init__(self, cfg: S3Config):
        self.bucket = cfg.bucket
        self.s3 = boto3.client(
            "s3",
            endpoint_url=cfg.endpoint,
            aws_access_key_id=cfg.access_key,
            aws_secret_access_key=cfg.secret_key,
            region_name="us-east-1",
            verify=cfg.ca,
            # The default timeouts are a minute each, times the retries.
            config=BotoConfig(s3={"addressing_style": "path"}, retries={"max_attempts": 5},
                              connect_timeout=3, read_timeout=30, max_pool_connections=50),
        )

    def ensure_bucket(self) -> None:
        try:
            self.s3.head_bucket(Bucket=self.bucket)
        except ClientError:
            try:
                self.s3.create_bucket(Bucket=self.bucket)
            except self.s3.exceptions.BucketAlreadyOwnedByYou:
                pass  # another service that is starting was faster

    def put(self, key: str, data: bytes) -> None:
        """Keys are never reused, so a file never changes once written."""
        self.s3.put_object(Bucket=self.bucket, Key=key, Body=data,
                           ContentType="application/vnd.apache.parquet")

    def get(self, key: str) -> bytes:
        return self.s3.get_object(Bucket=self.bucket, Key=key)["Body"].read()

    def download(self, key: str, path: str) -> None:
        """Download to a temp file, then rename, so a concurrent reader never
        sees a partial file."""
        directory = os.path.dirname(path)
        os.makedirs(directory, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=directory, prefix=".dl-")
        try:
            with os.fdopen(fd, "wb") as f:
                self.s3.download_fileobj(self.bucket, key, f)
            os.replace(tmp, path)
        except BaseException:
            try:
                os.unlink(tmp)
            except FileNotFoundError:
                pass
            raise

    def copy(self, key: str, to: str) -> None:
        self.s3.copy_object(Bucket=self.bucket, Key=to, CopySource={"Bucket": self.bucket, "Key": key})

    def list(self, prefix: str) -> Iterator[tuple[str, datetime]]:
        """All keys under a prefix, in order, and when each was written."""
        for page in self.s3.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=prefix):
            for o in page.get("Contents", []):
                yield o["Key"], o["LastModified"]

    def delete(self, key: str) -> None:
        """Deleting a key that is already gone is not an error, so a garbage
        collection pass that died half way can simply run again."""
        self.s3.delete_object(Bucket=self.bucket, Key=key)
