"""S3-compatible object storage client and Medallion key builders."""

from __future__ import annotations

import gzip
import json
from datetime import date, datetime
from typing import Any

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

from weather_platform.config import Settings, StorageSettings, get_settings

_NOT_FOUND_CODES = frozenset({"404", "NoSuchBucket", "NoSuchKey", "NotFound"})
_BUCKET_ALREADY_EXISTS_CODES = frozenset({"BucketAlreadyOwnedByYou", "BucketAlreadyExists"})


def _normalize_iso_date(obs_date: date | datetime | str) -> str:
    """Normalize a date, datetime, or ISO date string into YYYY-MM-DD."""
    if isinstance(obs_date, datetime):
        return obs_date.date().isoformat()
    if isinstance(obs_date, date):
        return obs_date.isoformat()
    if isinstance(obs_date, str):
        cleaned = obs_date.strip()
        if not cleaned:
            raise ValueError("obs_date must not be empty.")
        date_part = cleaned[:10]
        return date.fromisoformat(date_part).isoformat()
    raise TypeError(f"Unsupported obs_date type: {type(obs_date).__name__}")


def _require_non_empty(value: str, field_name: str) -> str:
    cleaned = value.strip().strip("/")
    if not cleaned:
        raise ValueError(f"{field_name} must be a non-empty string.")
    return cleaned


def build_bronze_key(
    source: str,
    location_slug: str,
    obs_date: date | datetime | str,
    filename: str = "raw.json.gz",
) -> str:
    """Build a standardized Bronze layer object key.

    Format: ``source={source}/location={location_slug}/dt={YYYY-MM-DD}/{filename}``
    """
    src = _require_non_empty(source, "source")
    slug = _require_non_empty(location_slug, "location_slug")
    dt_str = _normalize_iso_date(obs_date)
    fname = _require_non_empty(filename, "filename")
    return f"source={src}/location={slug}/dt={dt_str}/{fname}"


def build_silver_key(
    dataset: str,
    year: int,
    month: int,
    location_slug: str,
    filename: str = "data.parquet",
) -> str:
    """Build a standardized Silver layer object key.

    Format: ``{dataset}/year={YYYY}/month={MM:02d}/location={location_slug}/{filename}``
    """
    ds = _require_non_empty(dataset, "dataset")
    slug = _require_non_empty(location_slug, "location_slug")
    fname = _require_non_empty(filename, "filename")
    if not isinstance(year, int) or isinstance(year, bool) or year < 1900 or year > 9999:
        raise ValueError(f"year must be a 4-digit integer, got {year!r}.")
    if not isinstance(month, int) or isinstance(month, bool) or not 1 <= month <= 12:
        raise ValueError(f"month must be an integer in [1, 12], got {month!r}.")
    return f"{ds}/year={year:04d}/month={month:02d}/location={slug}/{fname}"


def build_quarantine_key(
    source: str,
    location_slug: str,
    obs_date: date | datetime | str,
    run_id: str,
) -> str:
    """Build a standardized Quarantine layer object key.

    Format: ``source={source}/location={location_slug}/dt={YYYY-MM-DD}/run_id={run_id}.json.gz``
    """
    src = _require_non_empty(source, "source")
    slug = _require_non_empty(location_slug, "location_slug")
    dt_str = _normalize_iso_date(obs_date)
    rid = _require_non_empty(run_id, "run_id")
    return f"source={src}/location={slug}/dt={dt_str}/run_id={rid}.json.gz"


def _is_not_found_error(exc: ClientError) -> bool:
    error_code = str(exc.response.get("Error", {}).get("Code", ""))
    status_code = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
    return status_code == 404 or error_code in _NOT_FOUND_CODES


def _resolve_storage_settings(
    settings: Settings | StorageSettings | None,
) -> StorageSettings:
    if settings is None:
        return get_settings().storage
    if isinstance(settings, Settings):
        return settings.storage
    return settings


class ObjectStorageClient:
    """Thin S3-compatible client supporting both MinIO and AWS S3."""

    def __init__(
        self,
        settings: Settings | StorageSettings | None = None,
        *,
        client: Any | None = None,
    ) -> None:
        self._settings = _resolve_storage_settings(settings)
        self._client = client if client is not None else self._build_s3_client(self._settings)

    @staticmethod
    def _build_s3_client(cfg: StorageSettings) -> Any:
        config_kwargs: dict[str, Any] = {
            "retries": {"total_max_attempts": 3, "mode": "standard"},
            "connect_timeout": 5,
            "read_timeout": 30,
            "signature_version": "s3v4",
        }
        if cfg.endpoint_url:
            config_kwargs["s3"] = {"addressing_style": "path"}

        client_kwargs: dict[str, Any] = {
            "region_name": cfg.region,
            "config": Config(**config_kwargs),
        }
        if cfg.endpoint_url:
            client_kwargs["endpoint_url"] = cfg.endpoint_url
        if cfg.access_key:
            client_kwargs["aws_access_key_id"] = cfg.access_key
        if cfg.secret_key:
            client_kwargs["aws_secret_access_key"] = cfg.secret_key

        return boto3.client("s3", **client_kwargs)

    @property
    def settings(self) -> StorageSettings:
        """Return the resolved StorageSettings."""
        return self._settings

    @property
    def client(self) -> Any:
        """Return the underlying boto3 S3 client."""
        return self._client

    def ensure_bucket(self, bucket: str) -> bool:
        """Ensure a bucket exists, creating it if missing.

        Returns True if the bucket was newly created, False if it already existed.
        """
        try:
            self._client.head_bucket(Bucket=bucket)
            return False
        except ClientError as exc:
            if not _is_not_found_error(exc):
                raise

        create_kwargs: dict[str, Any] = {"Bucket": bucket}
        if self._settings.region and self._settings.region != "us-east-1":
            create_kwargs["CreateBucketConfiguration"] = {
                "LocationConstraint": self._settings.region,
            }

        try:
            self._client.create_bucket(**create_kwargs)
            return True
        except ClientError as exc:
            error_code = str(exc.response.get("Error", {}).get("Code", ""))
            if error_code in _BUCKET_ALREADY_EXISTS_CODES:
                return False
            raise

    def ensure_default_buckets(self) -> list[str]:
        """Ensure bronze, silver, and quarantine buckets exist."""
        buckets = list(self._settings.default_buckets)
        for bucket in buckets:
            self.ensure_bucket(bucket)
        return buckets

    def put_bytes(
        self,
        bucket: str,
        key: str,
        data: bytes,
        content_type: str = "application/octet-stream",
        *,
        content_encoding: str | None = None,
        metadata: dict[str, str] | None = None,
    ) -> str:
        """Upload raw bytes to an object and return its s3:// URI."""
        put_kwargs: dict[str, Any] = {
            "Bucket": bucket,
            "Key": key,
            "Body": data,
            "ContentType": content_type,
        }
        if content_encoding:
            put_kwargs["ContentEncoding"] = content_encoding
        if metadata:
            put_kwargs["Metadata"] = metadata

        self._client.put_object(**put_kwargs)
        return f"s3://{bucket}/{key}"

    def put_json_gz(self, bucket: str, key: str, payload: Any) -> str:
        """Serialize a payload to UTF-8 JSON, gzip-compress it, and upload it."""
        serialized = json.dumps(payload, ensure_ascii=False, default=str).encode("utf-8")
        compressed = gzip.compress(serialized)
        return self.put_bytes(
            bucket=bucket,
            key=key,
            data=compressed,
            content_type="application/json",
            content_encoding="gzip",
        )

    def get_bytes(self, bucket: str, key: str) -> bytes:
        """Download and return the raw bytes of an object."""
        response = self._client.get_object(Bucket=bucket, Key=key)
        body = response["Body"]
        try:
            return bytes(body.read())
        finally:
            body.close()

    def get_json_gz(self, bucket: str, key: str) -> Any:
        """Download, decompress, and deserialize a gzip-compressed JSON object."""
        raw_bytes = self.get_bytes(bucket, key)
        decompressed = gzip.decompress(raw_bytes)
        return json.loads(decompressed.decode("utf-8"))

    def object_exists(self, bucket: str, key: str) -> bool:
        """Return True if the specified object exists, False if not found."""
        try:
            self._client.head_object(Bucket=bucket, Key=key)
            return True
        except ClientError as exc:
            if _is_not_found_error(exc):
                return False
            raise

    def list_keys(self, bucket: str, prefix: str = "") -> list[str]:
        """List all object keys in a bucket matching an optional prefix."""
        paginator = self._client.get_paginator("list_objects_v2")
        paginate_kwargs: dict[str, Any] = {"Bucket": bucket}
        if prefix:
            paginate_kwargs["Prefix"] = prefix

        keys: list[str] = []
        for page in paginator.paginate(**paginate_kwargs):
            for item in page.get("Contents", []):
                key = item.get("Key")
                if key is not None:
                    keys.append(key)
        return keys
