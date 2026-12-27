"""Unit tests for weather_platform.storage (100% offline via moto and mocks)."""

from __future__ import annotations

import gzip
import io
import json
from datetime import date, datetime
from unittest.mock import MagicMock

import pytest
from botocore.exceptions import ClientError

from weather_platform.config import StorageSettings
from weather_platform.storage import (
    ObjectStorageClient,
    build_bronze_key,
    build_quarantine_key,
    build_silver_key,
)


def _client_error(code: str, status_code: int) -> ClientError:
    return ClientError(
        error_response={
            "Error": {"Code": code, "Message": code},
            "ResponseMetadata": {"HTTPStatusCode": status_code},
        },
        operation_name="TestOperation",
    )


class TestMedallionKeyBuilders:
    def test_build_bronze_key_formats(self) -> None:
        assert (
            build_bronze_key("open-meteo", "hanoi", "2026-04-19")
            == "source=open-meteo/location=hanoi/dt=2026-04-19/raw.json.gz"
        )
        assert (
            build_bronze_key("visualcrossing", "ho-chi-minh", date(2026, 5, 1), "payload.json.gz")
            == "source=visualcrossing/location=ho-chi-minh/dt=2026-05-01/payload.json.gz"
        )
        assert (
            build_bronze_key("open-meteo", "da-nang", datetime(2026, 6, 15, 10, 30))
            == "source=open-meteo/location=da-nang/dt=2026-06-15/raw.json.gz"
        )

    def test_build_silver_key_zero_pads_month_and_validates(self) -> None:
        assert (
            build_silver_key("weather_daily", 2026, 4, "hanoi")
            == "weather_daily/year=2026/month=04/location=hanoi/data.parquet"
        )
        assert (
            build_silver_key("air_quality", 2026, 12, "singapore", "part-000.parquet")
            == "air_quality/year=2026/month=12/location=singapore/part-000.parquet"
        )
        with pytest.raises(ValueError, match="month"):
            build_silver_key("weather_daily", 2026, 13, "hanoi")
        with pytest.raises(ValueError, match="year"):
            build_silver_key("weather_daily", 99, 4, "hanoi")

    def test_build_quarantine_key(self) -> None:
        assert (
            build_quarantine_key("open-meteo", "hanoi", date(2026, 4, 19), "run-123")
            == "source=open-meteo/location=hanoi/dt=2026-04-19/run_id=run-123.json.gz"
        )

    def test_rejects_blank_segments_and_bad_dates(self) -> None:
        with pytest.raises(ValueError):
            build_bronze_key("   ", "hanoi", "2026-04-19")
        with pytest.raises(ValueError):
            build_bronze_key("open-meteo", "hanoi", "not-a-date")


class TestObjectStorageClientWithMoto:
    def test_bucket_lifecycle_gzip_roundtrip_and_listing(self) -> None:
        moto = pytest.importorskip("moto")

        with moto.mock_aws():
            cfg = StorageSettings(
                _env_file=None,
                endpoint_url=None,
                access_key="testing",
                secret_key="testing",
                region="us-east-1",
            )
            storage = ObjectStorageClient(settings=cfg)

            assert storage.ensure_bucket("bronze") is True
            assert storage.ensure_bucket("bronze") is False

            buckets = storage.ensure_default_buckets()
            assert buckets == ["bronze", "silver", "quarantine"]

            key = build_bronze_key("open-meteo", "hanoi", "2026-04-19")
            payload = {
                "location": "hanoi",
                "city": "Ha Noi",
                "metrics": {"temp": 31.2, "humidity": 78},
            }

            assert storage.object_exists("bronze", key) is False
            uri = storage.put_json_gz("bronze", key, payload)
            assert uri == f"s3://bronze/{key}"
            assert storage.object_exists("bronze", key) is True
            assert storage.get_json_gz("bronze", key) == payload

            extra_key = build_bronze_key("open-meteo", "da-nang", "2026-04-19")
            storage.put_bytes(
                "bronze",
                extra_key,
                b"raw-bytes",
                content_type="application/octet-stream",
            )
            assert storage.get_bytes("bronze", extra_key) == b"raw-bytes"

            silver_key = build_silver_key("weather_daily", 2026, 4, "hanoi")
            binary_payload = b"PAR1\x00\x01\x02binary-parquet-payloadPAR1"
            silver_uri = storage.put_bytes(
                "silver",
                silver_key,
                binary_payload,
                content_type="application/vnd.apache.parquet",
            )
            assert silver_uri == f"s3://silver/{silver_key}"
            assert storage.get_bytes("silver", silver_key) == binary_payload

            all_keys = storage.list_keys("bronze", prefix="source=open-meteo/")
            assert sorted(all_keys) == sorted([key, extra_key])
            assert storage.list_keys("bronze", prefix="source=missing/") == []

    def test_ensure_bucket_non_us_east_1_region(self) -> None:
        moto = pytest.importorskip("moto")

        with moto.mock_aws():
            cfg = StorageSettings(
                _env_file=None,
                endpoint_url=None,
                access_key="testing",
                secret_key="testing",
                region="ap-southeast-1",
            )
            storage = ObjectStorageClient(settings=cfg)

            assert storage.ensure_bucket("regional-bronze") is True
            assert storage.ensure_bucket("regional-bronze") is False


class TestObjectStorageClientErrorHandlingAndMocking:
    def test_get_bytes_always_closes_body_stream(self) -> None:
        raw_payload = b"PAR1-test-bytes"
        body = MagicMock(wraps=io.BytesIO(raw_payload))

        mock_s3 = MagicMock()
        mock_s3.get_object.return_value = {"Body": body}

        storage = ObjectStorageClient(
            settings=StorageSettings(_env_file=None),
            client=mock_s3,
        )
        assert storage.get_bytes("silver", "data.parquet") == raw_payload
        body.close.assert_called_once()

    def test_get_bytes_closes_body_stream_on_read_error(self) -> None:
        body = MagicMock()
        body.read.side_effect = OSError("stream interrupted")

        mock_s3 = MagicMock()
        mock_s3.get_object.return_value = {"Body": body}

        storage = ObjectStorageClient(
            settings=StorageSettings(_env_file=None),
            client=mock_s3,
        )
        with pytest.raises(OSError, match="stream interrupted"):
            storage.get_bytes("silver", "broken.parquet")
        body.close.assert_called_once()

    def test_get_json_gz_always_closes_body_stream(self) -> None:
        payload = {"status": "ok", "values": [1, 2, 3]}
        compressed = gzip.compress(json.dumps(payload).encode("utf-8"))
        body = MagicMock(wraps=io.BytesIO(compressed))

        mock_s3 = MagicMock()
        mock_s3.get_object.return_value = {"Body": body}

        storage = ObjectStorageClient(
            settings=StorageSettings(_env_file=None),
            client=mock_s3,
        )
        assert storage.get_json_gz("bronze", "k.json.gz") == payload
        body.close.assert_called_once()

    def test_object_exists_propagates_non_404_errors(self) -> None:
        mock_s3 = MagicMock()
        mock_s3.head_object.side_effect = _client_error("AccessDenied", 403)

        storage = ObjectStorageClient(
            settings=StorageSettings(_env_file=None),
            client=mock_s3,
        )
        with pytest.raises(ClientError):
            storage.object_exists("bronze", "secret/key")

    def test_ensure_bucket_handles_concurrent_creation_race(self) -> None:
        mock_s3 = MagicMock()
        mock_s3.head_bucket.side_effect = _client_error("404", 404)
        mock_s3.create_bucket.side_effect = _client_error("BucketAlreadyOwnedByYou", 409)

        storage = ObjectStorageClient(
            settings=StorageSettings(_env_file=None),
            client=mock_s3,
        )
        assert storage.ensure_bucket("bronze") is False

    def test_ensure_bucket_propagates_forbidden_error(self) -> None:
        mock_s3 = MagicMock()
        mock_s3.head_bucket.side_effect = _client_error("403", 403)

        storage = ObjectStorageClient(
            settings=StorageSettings(_env_file=None),
            client=mock_s3,
        )
        with pytest.raises(ClientError):
            storage.ensure_bucket("forbidden-bucket")
