"""Unit tests for weather_platform.ingestion (100% offline via MockTransport & moto)."""

from __future__ import annotations

import io
import json
import logging
from datetime import UTC, date, datetime, timedelta
from typing import Any

import httpx
import pytest

from weather_platform.config import ExternalAPISettings, StorageSettings
from weather_platform.ingestion import (
    DATASET_OPEN_METEO_AIR_QUALITY,
    DATASET_OPEN_METEO_FORECAST,
    DATASET_OPEN_METEO_WEATHER,
    DATASET_VISUAL_CROSSING_WEATHER,
    OPEN_METEO_AIR_QUALITY_HOURLY_VARS,
    OPEN_METEO_FORECAST_HOURLY_VARS,
    OPEN_METEO_HISTORICAL_DAILY_VARS,
    OPEN_METEO_HISTORICAL_HOURLY_VARS,
    OPEN_METEO_SOURCE,
    VISUAL_CROSSING_SOURCE,
    BronzeWriteResult,
    OpenMeteoAPIError,
    OpenMeteoClient,
    ResilientHttpClient,
    VisualCrossingClient,
    VisualCrossingNotConfiguredError,
    build_bronze_envelope,
    build_bronze_filename,
    chunk_date_range,
    ingest_open_meteo_air_quality_chunk,
    ingest_open_meteo_forecast,
    ingest_open_meteo_weather_chunk,
    ingest_visual_crossing_chunk,
    is_retryable_exception,
    is_retryable_status,
    sanitize_url_for_logging,
    write_bronze_payload,
)
from weather_platform.locations import Location
from weather_platform.storage import ObjectStorageClient


def _make_location(
    slug: str = "hanoi",
    name: str = "Hanoi",
    *,
    latitude: float = 21.0285,
    longitude: float = 105.8542,
    timezone: str = "Asia/Ho_Chi_Minh",
    tz_offset: float = 7.0,
    country: str = "Vietnam",
    country_code: str = "VN",
    region: str = "Red River Delta",
    climate_zone: str = "Humid Subtropical",
    is_capital: bool = True,
) -> Location:
    return Location(
        slug=slug,
        name=name,
        country=country,
        country_code=country_code,
        region=region,
        climate_zone=climate_zone,
        latitude=latitude,
        longitude=longitude,
        timezone=timezone,
        tz_offset=tz_offset,
        is_capital=is_capital,
    )


def _capture_logger_stream(logger_name: str) -> tuple[logging.Logger, io.StringIO, Any]:
    target = logging.getLogger(logger_name)
    stream = io.StringIO()
    handler = target.handlers[0]
    assert isinstance(handler, logging.StreamHandler)
    original_stream = handler.stream
    handler.stream = stream
    return target, stream, original_stream


class TestResilientHttpClient:
    def test_retries_on_429_and_succeeds(self) -> None:
        attempts = 0
        sleeps: list[float] = []

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal attempts
            attempts += 1
            if attempts < 3:
                return httpx.Response(429, json={"error": "rate_limited"}, request=request)
            return httpx.Response(200, json={"ok": True, "attempt": attempts}, request=request)

        transport = httpx.MockTransport(handler)
        with ResilientHttpClient(
            timeout=5.0,
            max_attempts=4,
            wait_min=0.0,
            wait_max=0.0,
            transport=transport,
            sleep_fn=sleeps.append,
        ) as client:
            data = client.get_json("https://api.example.test/weather")

        assert data == {"ok": True, "attempt": 3}
        assert attempts == 3
        assert len(sleeps) == 2

    def test_retries_on_503_and_succeeds(self) -> None:
        attempts = 0
        sleeps: list[float] = []

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                return httpx.Response(503, text="Service Unavailable", request=request)
            if attempts == 2:
                return httpx.Response(502, text="Bad Gateway", request=request)
            return httpx.Response(200, json={"status": "recovered"}, request=request)

        with ResilientHttpClient(
            max_attempts=4,
            wait_min=0.0,
            wait_max=0.0,
            transport=httpx.MockTransport(handler),
            sleep_fn=sleeps.append,
        ) as client:
            data = client.get_json("https://api.example.test/health")

        assert data == {"status": "recovered"}
        assert attempts == 3
        assert len(sleeps) == 2

    def test_raises_after_exhausting_retries_on_503(self) -> None:
        attempts = 0

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal attempts
            attempts += 1
            return httpx.Response(503, text="Still down", request=request)

        with ResilientHttpClient(
            max_attempts=3,
            wait_min=0.0,
            wait_max=0.0,
            transport=httpx.MockTransport(handler),
            sleep_fn=lambda _: None,
        ) as client:
            with pytest.raises(httpx.HTTPStatusError) as exc_info:
                client.get_json("https://api.example.test/outage")

        assert exc_info.value.response.status_code == 503
        assert attempts == 3

    def test_retries_on_timeout_and_transport_error(self) -> None:
        attempts = 0

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise httpx.ReadTimeout("timed out", request=request)
            if attempts == 2:
                raise httpx.ConnectError("connection reset", request=request)
            return httpx.Response(200, json={"recovered": True}, request=request)

        with ResilientHttpClient(
            max_attempts=4,
            wait_min=0.0,
            wait_max=0.0,
            transport=httpx.MockTransport(handler),
            sleep_fn=lambda _: None,
        ) as client:
            data = client.get_json("https://api.example.test/flaky")

        assert data == {"recovered": True}
        assert attempts == 3

    @pytest.mark.parametrize("status_code", [400, 401, 403, 404, 422])
    def test_fails_fast_without_retry_on_non_retryable_4xx(self, status_code: int) -> None:
        attempts = 0
        sleeps: list[float] = []

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal attempts
            attempts += 1
            return httpx.Response(status_code, json={"error": True}, request=request)

        with ResilientHttpClient(
            max_attempts=5,
            wait_min=0.0,
            wait_max=0.0,
            transport=httpx.MockTransport(handler),
            sleep_fn=sleeps.append,
        ) as client:
            with pytest.raises(httpx.HTTPStatusError) as exc_info:
                client.get_json("https://api.example.test/bad-request")

        assert exc_info.value.response.status_code == status_code
        assert attempts == 1
        assert sleeps == []

    def test_rate_limit_pacing_enforces_min_interval_without_real_sleep(self) -> None:
        now = 100.0
        sleeps: list[float] = []

        def fake_clock() -> float:
            return now

        def fake_sleep(seconds: float) -> None:
            nonlocal now
            sleeps.append(seconds)
            now += seconds

        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json={"ok": True}, request=request)

        with ResilientHttpClient(
            max_attempts=1,
            min_interval_seconds=0.5,
            transport=httpx.MockTransport(handler),
            sleep_fn=fake_sleep,
            clock_fn=fake_clock,
        ) as client:
            client.get_json("https://api.example.test/1")
            now += 0.1
            client.get_json("https://api.example.test/2")
            now += 0.6
            client.get_json("https://api.example.test/3")

        assert len(sleeps) == 1
        assert sleeps[0] == pytest.approx(0.4, abs=1e-6)

    def test_sanitize_url_masks_sensitive_query_params(self) -> None:
        raw_url = (
            "https://weather.visualcrossing.com/timeline/21.0,105.8"
            "?unitGroup=metric&key=SUPER_SECRET_123&token=TOK_999&include=days"
        )
        sanitized = sanitize_url_for_logging(raw_url)
        assert "SUPER_SECRET_123" not in sanitized
        assert "TOK_999" not in sanitized
        assert "unitGroup=metric" in sanitized
        assert "include=days" in sanitized
        assert "key=%2A%2A%2A" in sanitized or "key=***" in sanitized

    def test_retry_predicates_and_validation_errors(self) -> None:
        assert is_retryable_status(429) is True
        assert is_retryable_status(500) is True
        assert is_retryable_status(503) is True
        assert is_retryable_status(400) is False
        assert is_retryable_status(404) is False
        assert is_retryable_exception(ValueError("not http")) is False

        with pytest.raises(ValueError, match="timeout"):
            ResilientHttpClient(timeout=0)
        with pytest.raises(ValueError, match="max_attempts"):
            ResilientHttpClient(max_attempts=0)
        with pytest.raises(ValueError, match="wait_min"):
            ResilientHttpClient(wait_min=5.0, wait_max=1.0)
        with pytest.raises(ValueError, match="min_interval_seconds"):
            ResilientHttpClient(min_interval_seconds=-0.1)

        non_dict_transport = httpx.MockTransport(
            lambda req: httpx.Response(200, json=[1, 2, 3], request=req)
        )
        with ResilientHttpClient(transport=non_dict_transport) as client:
            with pytest.raises(ValueError, match="Expected JSON object"):
                client.get_json("https://api.example.test/list")


class TestChunkDateRange:
    def test_single_day_range(self) -> None:
        day = date(2026, 4, 19)
        assert chunk_date_range(day, day) == [(day, day)]

    def test_two_year_730_day_range_is_contiguous_and_bounded(self) -> None:
        start = date(2024, 4, 20)
        end = start + timedelta(days=729)  # Exactly 730 inclusive days
        chunks = chunk_date_range(start, end, max_days=31)

        assert chunks[0][0] == start
        assert chunks[-1][1] == end
        assert len(chunks) == 25

        total_days = 0
        for idx, (c_start, c_end) in enumerate(chunks):
            assert c_start <= c_end
            span = (c_end - c_start).days + 1
            assert 1 <= span <= 31
            assert c_start.year == c_end.year and c_start.month == c_end.month
            total_days += span
            if idx > 0:
                prev_end = chunks[idx - 1][1]
                assert c_start == prev_end + timedelta(days=1)

        assert total_days == 730

    def test_leap_year_february_and_non_month_aligned_modes(self) -> None:
        leap_chunks = chunk_date_range(date(2024, 1, 1), date(2024, 3, 31), max_days=31)
        assert leap_chunks == [
            (date(2024, 1, 1), date(2024, 1, 31)),
            (date(2024, 2, 1), date(2024, 2, 29)),
            (date(2024, 3, 1), date(2024, 3, 31)),
        ]

        rolling_chunks = chunk_date_range(
            date(2024, 1, 25),
            date(2024, 2, 5),
            max_days=10,
            align_month=False,
        )
        assert rolling_chunks == [
            (date(2024, 1, 25), date(2024, 2, 3)),
            (date(2024, 2, 4), date(2024, 2, 5)),
        ]

        wide_chunks = chunk_date_range(date(2024, 1, 1), date(2024, 3, 31), max_days=60)
        assert wide_chunks == [
            (date(2024, 1, 1), date(2024, 2, 29)),
            (date(2024, 3, 1), date(2024, 3, 31)),
        ]

    def test_rejects_invalid_date_range_and_max_days(self) -> None:
        with pytest.raises(ValueError, match="start_date"):
            chunk_date_range(date(2026, 5, 2), date(2026, 5, 1))
        with pytest.raises(ValueError, match="max_days"):
            chunk_date_range(date(2026, 5, 1), date(2026, 5, 2), max_days=0)


class TestOpenMeteoClient:
    def test_fetch_historical_weather_sends_exact_params(self) -> None:
        captured: list[httpx.Request] = []

        def handler(request: httpx.Request) -> httpx.Response:
            captured.append(request)
            return httpx.Response(
                200,
                json={
                    "latitude": 21.0285,
                    "longitude": 105.8542,
                    "timezone": "Asia/Ho_Chi_Minh",
                    "daily": {"time": ["2026-04-01"]},
                    "hourly": {"time": ["2026-04-01T00:00"]},
                },
                request=request,
            )

        hanoi = _make_location()
        api_settings = ExternalAPISettings(_env_file=None)
        http = ResilientHttpClient(
            max_attempts=2,
            wait_min=0.0,
            wait_max=0.0,
            transport=httpx.MockTransport(handler),
        )
        with http:
            client = OpenMeteoClient(http_client=http, settings=api_settings)
            payload = client.fetch_historical_weather(
                hanoi,
                date(2026, 4, 1),
                date(2026, 4, 30),
            )

        assert payload["timezone"] == "Asia/Ho_Chi_Minh"
        assert len(captured) == 1
        req = captured[0]
        assert str(req.url).startswith("https://archive-api.open-meteo.com/v1/archive?")
        params = dict(req.url.params)
        assert params["latitude"] == str(hanoi.latitude)
        assert params["longitude"] == str(hanoi.longitude)
        assert params["start_date"] == "2026-04-01"
        assert params["end_date"] == "2026-04-30"
        assert params["timezone"] == "Asia/Ho_Chi_Minh"
        assert params["temperature_unit"] == "celsius"
        assert params["wind_speed_unit"] == "kmh"
        assert params["precipitation_unit"] == "mm"
        assert params["daily"] == ",".join(OPEN_METEO_HISTORICAL_DAILY_VARS)
        assert params["hourly"] == ",".join(OPEN_METEO_HISTORICAL_HOURLY_VARS)
        assert len(OPEN_METEO_HISTORICAL_DAILY_VARS) == 20
        assert len(OPEN_METEO_HISTORICAL_HOURLY_VARS) == 16

    def test_fetch_forecast_sends_exact_params(self) -> None:
        captured: list[httpx.Request] = []

        def handler(request: httpx.Request) -> httpx.Response:
            captured.append(request)
            return httpx.Response(
                200,
                json={
                    "latitude": 1.3521,
                    "longitude": 103.8198,
                    "timezone": "Asia/Singapore",
                    "hourly": {"time": ["2026-04-20T00:00"]},
                },
                request=request,
            )

        singapore = _make_location(
            slug="singapore",
            name="Singapore",
            latitude=1.3521,
            longitude=103.8198,
            timezone="Asia/Singapore",
            tz_offset=8.0,
            country="Singapore",
            country_code="SG",
            region="ASEAN",
            climate_zone="Tropical Rainforest",
        )
        http = ResilientHttpClient(
            max_attempts=2,
            wait_min=0.0,
            wait_max=0.0,
            transport=httpx.MockTransport(handler),
        )
        with http:
            client = OpenMeteoClient(
                http_client=http,
                settings=ExternalAPISettings(_env_file=None),
            )
            payload = client.fetch_forecast(singapore, forecast_days=7)

        assert payload["timezone"] == "Asia/Singapore"
        req = captured[0]
        assert str(req.url).startswith("https://api.open-meteo.com/v1/forecast?")
        params = dict(req.url.params)
        assert params["latitude"] == "1.3521"
        assert params["longitude"] == "103.8198"
        assert params["forecast_days"] == "7"
        assert params["timezone"] == "Asia/Singapore"
        assert params["temperature_unit"] == "celsius"
        assert params["wind_speed_unit"] == "kmh"
        assert params["precipitation_unit"] == "mm"
        assert params["hourly"] == ",".join(OPEN_METEO_FORECAST_HOURLY_VARS)
        assert len(OPEN_METEO_FORECAST_HOURLY_VARS) == 11

    def test_fetch_air_quality_sends_exact_params(self) -> None:
        captured: list[httpx.Request] = []

        def handler(request: httpx.Request) -> httpx.Response:
            captured.append(request)
            return httpx.Response(
                200,
                json={
                    "latitude": -6.2088,
                    "longitude": 106.8456,
                    "timezone": "Asia/Jakarta",
                    "hourly": {"time": ["2026-04-01T00:00"], "pm2_5": [28.4]},
                },
                request=request,
            )

        jakarta = _make_location(
            slug="jakarta",
            name="Jakarta",
            latitude=-6.2088,
            longitude=106.8456,
            timezone="Asia/Jakarta",
            tz_offset=7.0,
            country="Indonesia",
            country_code="ID",
            region="ASEAN",
            climate_zone="Tropical Monsoon",
        )
        http = ResilientHttpClient(
            max_attempts=2,
            wait_min=0.0,
            wait_max=0.0,
            transport=httpx.MockTransport(handler),
        )
        with http:
            client = OpenMeteoClient(
                http_client=http,
                settings=ExternalAPISettings(_env_file=None),
            )
            payload = client.fetch_air_quality(jakarta, date(2026, 4, 1), date(2026, 4, 15))

        assert payload["hourly"]["pm2_5"] == [28.4]
        req = captured[0]
        assert str(req.url).startswith("https://air-quality-api.open-meteo.com/v1/air-quality?")
        params = dict(req.url.params)
        assert params["latitude"] == "-6.2088"
        assert params["longitude"] == "106.8456"
        assert params["start_date"] == "2026-04-01"
        assert params["end_date"] == "2026-04-15"
        assert params["timezone"] == "Asia/Jakarta"
        assert params["hourly"] == ",".join(OPEN_METEO_AIR_QUALITY_HOURLY_VARS)
        assert len(OPEN_METEO_AIR_QUALITY_HOURLY_VARS) == 9

    def test_raises_on_open_meteo_error_body_and_invalid_inputs(self) -> None:
        transport = httpx.MockTransport(
            lambda req: httpx.Response(
                200,
                json={"error": True, "reason": "Invalid parameter"},
                request=req,
            )
        )
        loc = _make_location()
        with ResilientHttpClient(transport=transport) as http:
            client = OpenMeteoClient(
                http_client=http,
                settings=ExternalAPISettings(_env_file=None),
            )
            with pytest.raises(OpenMeteoAPIError, match="Invalid parameter"):
                client.fetch_historical_weather(loc, date(2026, 4, 1), date(2026, 4, 2))
            with pytest.raises(ValueError, match="start_date"):
                client.fetch_air_quality(loc, date(2026, 4, 5), date(2026, 4, 1))
            with pytest.raises(ValueError, match="forecast_days"):
                client.fetch_forecast(loc, forecast_days=0)


class TestVisualCrossingClient:
    def test_skips_safely_with_warning_when_api_key_missing(self) -> None:
        called = False

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal called
            called = True
            return httpx.Response(200, json={}, request=request)

        loc = _make_location()
        settings = ExternalAPISettings(_env_file=None, visualcrossing_api_key=None)
        vc_logger, stream, original_stream = _capture_logger_stream(
            "weather_platform.ingestion.visual_crossing"
        )
        try:
            with ResilientHttpClient(transport=httpx.MockTransport(handler)) as http:
                client = VisualCrossingClient(http_client=http, settings=settings)
                assert client.is_configured is False
                result = client.fetch_weather_if_configured(loc, date(2026, 4, 1), date(2026, 4, 2))
                assert result is None
                with pytest.raises(VisualCrossingNotConfiguredError):
                    client.fetch_weather(loc, date(2026, 4, 1), date(2026, 4, 2))
        finally:
            vc_logger.handlers[0].stream = original_stream

        assert called is False
        log_output = stream.getvalue().strip()
        assert log_output
        parsed = json.loads(log_output.splitlines()[-1])
        assert parsed["level"] == "WARNING"
        assert parsed["location_slug"] == "hanoi"

    def test_fetches_with_expected_params_and_never_logs_api_key(
        self,
        sample_visual_crossing_payload: dict[str, Any],
    ) -> None:
        secret_key = "VC_TOP_SECRET_API_KEY_987654"
        captured: list[httpx.Request] = []
        attempts = 0

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal attempts
            attempts += 1
            captured.append(request)
            if attempts == 1:
                return httpx.Response(429, text="Rate limited", request=request)
            return httpx.Response(200, json=sample_visual_crossing_payload, request=request)

        hcm = _make_location(
            slug="ho-chi-minh",
            name="Ho Chi Minh City",
            latitude=10.8231,
            longitude=106.6297,
            is_capital=False,
        )
        settings = ExternalAPISettings(_env_file=None, visualcrossing_api_key=secret_key)

        vc_logger, vc_stream, vc_orig = _capture_logger_stream(
            "weather_platform.ingestion.visual_crossing"
        )
        http_logger, http_stream, http_orig = _capture_logger_stream(
            "weather_platform.ingestion.http_client"
        )
        try:
            with ResilientHttpClient(
                max_attempts=3,
                wait_min=0.0,
                wait_max=0.0,
                transport=httpx.MockTransport(handler),
                sleep_fn=lambda _: None,
            ) as http:
                client = VisualCrossingClient(http_client=http, settings=settings)
                assert client.is_configured is True
                payload = client.fetch_weather_if_configured(
                    hcm,
                    date(2026, 4, 19),
                    date(2026, 4, 19),
                )
        finally:
            vc_logger.handlers[0].stream = vc_orig
            http_logger.handlers[0].stream = http_orig

        assert payload is not None
        assert payload["resolvedAddress"] == "Ho Chi Minh City, Vietnam"
        assert attempts == 2
        req = captured[-1]
        assert str(req.url).startswith(
            "https://weather.visualcrossing.com/VisualCrossingWebServices/"
            "rest/services/timeline/10.8231,106.6297/2026-04-19/2026-04-19?"
        )
        params = dict(req.url.params)
        assert params["unitGroup"] == "metric"
        assert params["include"] == "days,hours"
        assert params["contentType"] == "json"
        assert params["key"] == secret_key

        all_logs = vc_stream.getvalue() + "\n" + http_stream.getvalue()
        assert secret_key not in all_logs
        assert "ho-chi-minh" in vc_stream.getvalue()


class TestBronzeWriterAndOrchestrators:
    def test_build_bronze_filename_and_envelope(self) -> None:
        assert build_bronze_filename(date(2026, 4, 19), date(2026, 4, 19)) == "raw.json.gz"
        assert (
            build_bronze_filename(date(2026, 4, 1), date(2026, 4, 30))
            == "2026-04-01_to_2026-04-30.json.gz"
        )
        with pytest.raises(ValueError, match="date_start"):
            build_bronze_filename(date(2026, 4, 10), date(2026, 4, 1))

        fixed_ts = datetime(2026, 4, 20, 1, 30, 0, tzinfo=UTC)
        envelope = build_bronze_envelope(
            source=OPEN_METEO_SOURCE,
            dataset_source=DATASET_OPEN_METEO_FORECAST,
            location_slug="hanoi",
            payload={"hourly": {"time": ["2026-04-20T00:00"]}},
            date_start=date(2026, 4, 20),
            date_end=date(2026, 4, 20),
            endpoint_url="https://api.open-meteo.com/v1/forecast?key=SHOULD_MASK",
            forecast_issued_date=date(2026, 4, 20),
            extracted_at_utc=fixed_ts,
        )

        assert set(envelope.keys()) == {"_metadata", "payload"}
        meta = envelope["_metadata"]
        assert meta["source"] == OPEN_METEO_SOURCE
        assert meta["dataset_source"] == DATASET_OPEN_METEO_FORECAST
        assert meta["location_slug"] == "hanoi"
        assert meta["date_start"] == "2026-04-20"
        assert meta["date_end"] == "2026-04-20"
        assert meta["forecast_issued_date"] == "2026-04-20"
        assert meta["extracted_at_utc"] == fixed_ts.isoformat()
        assert "SHOULD_MASK" not in meta["endpoint_url"]
        assert envelope["payload"] == {"hourly": {"time": ["2026-04-20T00:00"]}}

    def test_write_bronze_payload_skip_existing_vs_overwrite(self) -> None:
        moto = pytest.importorskip("moto")

        with moto.mock_aws():
            storage = ObjectStorageClient(
                settings=StorageSettings(
                    _env_file=None,
                    endpoint_url=None,
                    access_key="testing",
                    secret_key="testing",
                    region="us-east-1",
                )
            )
            storage.ensure_default_buckets()

            first = write_bronze_payload(
                storage,
                source=OPEN_METEO_SOURCE,
                dataset_source=DATASET_OPEN_METEO_WEATHER,
                location_slug="hanoi",
                obs_date=date(2026, 4, 1),
                date_start=date(2026, 4, 1),
                date_end=date(2026, 4, 30),
                payload={"version": 1, "daily": {"time": ["2026-04-01"]}},
                endpoint_url="https://archive-api.open-meteo.com/v1/archive",
                skip_existing=True,
                overwrite=False,
            )
            assert isinstance(first, BronzeWriteResult)
            assert first.skipped is False
            assert first.bucket == "bronze"
            assert (
                first.key == "source=open_meteo_weather/location=hanoi/dt=2026-04-01/"
                "2026-04-01_to_2026-04-30.json.gz"
            )
            assert first.uri == f"s3://bronze/{first.key}"
            assert first.extracted_at_utc.tzinfo is not None

            skipped = write_bronze_payload(
                storage,
                source=OPEN_METEO_SOURCE,
                dataset_source=DATASET_OPEN_METEO_WEATHER,
                location_slug="hanoi",
                obs_date=date(2026, 4, 1),
                date_start=date(2026, 4, 1),
                date_end=date(2026, 4, 30),
                payload={"version": 2, "daily": {"time": ["2026-04-01"]}},
                endpoint_url="https://archive-api.open-meteo.com/v1/archive",
                skip_existing=True,
                overwrite=False,
            )
            assert skipped.skipped is True
            stored_after_skip = storage.get_json_gz("bronze", first.key)
            assert stored_after_skip["payload"]["version"] == 1

            overwritten = write_bronze_payload(
                storage,
                source=OPEN_METEO_SOURCE,
                dataset_source=DATASET_OPEN_METEO_WEATHER,
                location_slug="hanoi",
                obs_date=date(2026, 4, 1),
                date_start=date(2026, 4, 1),
                date_end=date(2026, 4, 30),
                payload={"version": 3, "daily": {"time": ["2026-04-01"]}},
                endpoint_url="https://archive-api.open-meteo.com/v1/archive",
                skip_existing=True,
                overwrite=True,
            )
            assert overwritten.skipped is False
            stored_after_overwrite = storage.get_json_gz("bronze", first.key)
            assert stored_after_overwrite["payload"]["version"] == 3

    def test_location_orchestrators_are_resumable_and_support_all_sources(
        self,
        sample_visual_crossing_payload: dict[str, Any],
    ) -> None:
        moto = pytest.importorskip("moto")
        call_counts = {"weather": 0, "air_quality": 0, "forecast": 0, "vc": 0}

        def handler(request: httpx.Request) -> httpx.Response:
            url_str = str(request.url)
            if "archive-api.open-meteo.com" in url_str:
                call_counts["weather"] += 1
                return httpx.Response(
                    200,
                    json={
                        "latitude": 21.0285,
                        "longitude": 105.8542,
                        "daily": {"time": ["2026-04-01"]},
                        "hourly": {"time": ["2026-04-01T00:00"]},
                    },
                    request=request,
                )
            if "air-quality-api.open-meteo.com" in url_str:
                call_counts["air_quality"] += 1
                return httpx.Response(
                    200,
                    json={
                        "latitude": 21.0285,
                        "longitude": 105.8542,
                        "hourly": {"time": ["2026-04-01T00:00"], "pm2_5": [21.5]},
                    },
                    request=request,
                )
            if "api.open-meteo.com/v1/forecast" in url_str:
                call_counts["forecast"] += 1
                return httpx.Response(
                    200,
                    json={
                        "latitude": 21.0285,
                        "longitude": 105.8542,
                        "hourly": {"time": ["2026-04-20T00:00"], "temperature_2m": [28.0]},
                    },
                    request=request,
                )
            if "visualcrossing.com" in url_str:
                call_counts["vc"] += 1
                return httpx.Response(200, json=sample_visual_crossing_payload, request=request)
            return httpx.Response(404, request=request)

        hanoi = _make_location()
        transport = httpx.MockTransport(handler)

        with moto.mock_aws():
            storage = ObjectStorageClient(
                settings=StorageSettings(
                    _env_file=None,
                    endpoint_url=None,
                    access_key="testing",
                    secret_key="testing",
                    region="us-east-1",
                )
            )
            storage.ensure_default_buckets()

            with ResilientHttpClient(
                max_attempts=2,
                wait_min=0.0,
                wait_max=0.0,
                transport=transport,
            ) as http:
                om_client = OpenMeteoClient(
                    http_client=http,
                    settings=ExternalAPISettings(_env_file=None),
                )

                # 1. Historical weather chunk: writes once, skips on rerun without extra HTTP call
                w1 = ingest_open_meteo_weather_chunk(
                    hanoi,
                    date(2026, 4, 1),
                    date(2026, 4, 30),
                    client=om_client,
                    storage_client=storage,
                )
                w2 = ingest_open_meteo_weather_chunk(
                    hanoi,
                    date(2026, 4, 1),
                    date(2026, 4, 30),
                    client=om_client,
                    storage_client=storage,
                )
                assert w1.skipped is False
                assert w2.skipped is True
                assert call_counts["weather"] == 1

                # 2. Air quality chunk (single day -> raw.json.gz)
                aq1 = ingest_open_meteo_air_quality_chunk(
                    hanoi,
                    date(2026, 4, 19),
                    date(2026, 4, 19),
                    client=om_client,
                    storage_client=storage,
                )
                aq2 = ingest_open_meteo_air_quality_chunk(
                    hanoi,
                    date(2026, 4, 19),
                    date(2026, 4, 19),
                    client=om_client,
                    storage_client=storage,
                )
                assert aq1.skipped is False
                assert aq1.key == (
                    f"source={DATASET_OPEN_METEO_AIR_QUALITY}/location=hanoi/dt=2026-04-19/raw.json.gz"
                )
                assert aq2.skipped is True
                assert call_counts["air_quality"] == 1

                # 3. Forecast snapshot
                f1 = ingest_open_meteo_forecast(
                    hanoi,
                    client=om_client,
                    storage_client=storage,
                    forecast_days=7,
                    issued_date=date(2026, 4, 20),
                )
                f2 = ingest_open_meteo_forecast(
                    hanoi,
                    client=om_client,
                    storage_client=storage,
                    forecast_days=7,
                    issued_date=date(2026, 4, 20),
                )
                assert f1.skipped is False
                assert f2.skipped is True
                assert call_counts["forecast"] == 1
                forecast_doc = storage.get_json_gz("bronze", f1.key)
                assert forecast_doc["_metadata"]["forecast_issued_date"] == "2026-04-20"
                assert forecast_doc["_metadata"]["dataset_source"] == DATASET_OPEN_METEO_FORECAST

                # 4. Visual Crossing without key -> None, 0 HTTP calls, 0 S3 objects
                vc_unconfigured = VisualCrossingClient(
                    http_client=http,
                    settings=ExternalAPISettings(_env_file=None, visualcrossing_api_key=None),
                )
                vc_none = ingest_visual_crossing_chunk(
                    hanoi,
                    date(2026, 4, 19),
                    date(2026, 4, 19),
                    client=vc_unconfigured,
                    storage_client=storage,
                )
                assert vc_none is None
                assert call_counts["vc"] == 0

                # 5. Visual Crossing with key -> writes cleanly without leaking key into Bronze
                secret_key = "VC_BRONZE_SECRET_KEY"
                vc_configured = VisualCrossingClient(
                    http_client=http,
                    settings=ExternalAPISettings(
                        _env_file=None,
                        visualcrossing_api_key=secret_key,
                    ),
                )
                vc1 = ingest_visual_crossing_chunk(
                    hanoi,
                    date(2026, 4, 19),
                    date(2026, 4, 19),
                    client=vc_configured,
                    storage_client=storage,
                )
                vc2 = ingest_visual_crossing_chunk(
                    hanoi,
                    date(2026, 4, 19),
                    date(2026, 4, 19),
                    client=vc_configured,
                    storage_client=storage,
                )
                assert vc1 is not None and vc1.skipped is False
                assert vc2 is not None and vc2.skipped is True
                assert call_counts["vc"] == 1
                vc_doc = storage.get_json_gz("bronze", vc1.key)
                assert vc_doc["_metadata"]["source"] == VISUAL_CROSSING_SOURCE
                assert vc_doc["_metadata"]["dataset_source"] == DATASET_VISUAL_CROSSING_WEATHER
                assert secret_key not in json.dumps(vc_doc)
