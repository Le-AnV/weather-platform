"""Offline unit tests for Polars transforms, timezone handling, and Silver/Quarantine pipeline."""

from __future__ import annotations

import io
from collections.abc import Iterator
from datetime import UTC, date, datetime, time
from typing import Any

import polars as pl
import pytest
from moto import mock_aws

from weather_platform.config import StorageSettings
from weather_platform.contracts import load_contract, validate_silver_dataframe
from weather_platform.etl.silver_pipeline import (
    BronzeContractError,
    ContractSlaBreachError,
    process_bronze_key_to_silver,
    process_dataframe_to_silver,
)
from weather_platform.etl.transforms import (
    map_wmo_weather_code,
    transform_open_meteo_air_quality,
    transform_open_meteo_forecast,
    transform_open_meteo_weather,
    transform_visual_crossing_weather,
)
from weather_platform.locations import get_location_by_slug
from weather_platform.storage import ObjectStorageClient, build_bronze_key

FIXED_INGESTED_AT = datetime(2026, 4, 19, 12, 0, tzinfo=UTC)


@pytest.fixture
def moto_storage() -> Iterator[ObjectStorageClient]:
    """Provide an offline S3/MinIO ObjectStorageClient backed by moto with default buckets."""
    with mock_aws():
        settings = StorageSettings(
            endpoint_url=None,
            access_key="testing",
            secret_key="testing",
            region="us-east-1",
            bucket_bronze="bronze",
            bucket_silver="silver",
            bucket_quarantine="quarantine",
        )
        client = ObjectStorageClient(settings)
        client.ensure_default_buckets()
        yield client


def _build_open_meteo_weather_payload(
    *,
    timezone_name: str,
    daily_dates: list[str],
    hourly_times: list[str],
    hourly_temps: list[float] | None = None,
    hourly_humidity: list[float] | None = None,
    hourly_precip: list[float] | None = None,
    hourly_rain: list[float] | None = None,
) -> dict[str, Any]:
    nd = len(daily_dates)
    nh = len(hourly_times)
    return {
        "latitude": 21.0285,
        "longitude": 105.8542,
        "timezone": timezone_name,
        "utc_offset_seconds": 28800 if timezone_name == "Asia/Singapore" else 25200,
        "daily": {
            "time": daily_dates,
            "weather_code": [3] * nd,
            "temperature_2m_max": [33.0] * nd,
            "temperature_2m_min": [23.0] * nd,
            "temperature_2m_mean": [28.0] * nd,
            "apparent_temperature_max": [36.5] * nd,
            "apparent_temperature_min": [25.0] * nd,
            "apparent_temperature_mean": [30.5] * nd,
            "sunrise": [f"{d}T05:32" for d in daily_dates],
            "sunset": [f"{d}T18:14" for d in daily_dates],
            "daylight_duration": [45720.0] * nd,
            "sunshine_duration": [30000.0] * nd,
            "uv_index_max": [8.5] * nd,
            "precipitation_sum": [2.4] * nd,
            "rain_sum": [2.4] * nd,
            "snowfall_sum": [0.0] * nd,
            "precipitation_hours": [6.0] * nd,
            "wind_speed_10m_max": [18.0] * nd,
            "wind_gusts_10m_max": [29.0] * nd,
            "wind_direction_10m_dominant": [150.0] * nd,
            "shortwave_radiation_sum": [19.2] * nd,
        },
        "hourly": {
            "time": hourly_times,
            "temperature_2m": hourly_temps if hourly_temps is not None else [26.0] * nh,
            "relative_humidity_2m": hourly_humidity if hourly_humidity is not None else [78.0] * nh,
            "dew_point_2m": [21.5] * nh,
            "apparent_temperature": [29.0] * nh,
            "precipitation": hourly_precip if hourly_precip is not None else [0.5] * nh,
            "rain": hourly_rain if hourly_rain is not None else [0.5] * nh,
            "snowfall": [0.0] * nh,
            "snow_depth": [0.0] * nh,
            "weather_code": [61] * nh,
            "pressure_msl": [1011.0] * nh,
            "surface_pressure": [1009.5] * nh,
            "cloud_cover": [70.0] * nh,
            "wind_speed_10m": [10.0] * nh,
            "wind_direction_10m": [145.0] * nh,
            "wind_gusts_10m": [18.0] * nh,
            "shortwave_radiation": [120.0] * nh,
        },
    }


def _build_open_meteo_aq_payload(
    *,
    timezone_name: str,
    hourly_times: list[str],
) -> dict[str, Any]:
    nh = len(hourly_times)
    return {
        "latitude": 21.0285,
        "longitude": 105.8542,
        "timezone": timezone_name,
        "utc_offset_seconds": 25200,
        "hourly": {
            "time": hourly_times,
            "pm2_5": [32.5] * nh,
            "pm10": [54.0] * nh,
            "carbon_monoxide": [410.0] * nh,
            "nitrogen_dioxide": [21.0] * nh,
            "sulphur_dioxide": [7.5] * nh,
            "ozone": [44.0] * nh,
            "uv_index": [1.5] * nh,
            "us_aqi": [94.0] * nh,
            "european_aqi": [58.0] * nh,
        },
    }


def _build_open_meteo_forecast_payload(
    *,
    timezone_name: str,
    hourly_times: list[str],
) -> dict[str, Any]:
    nh = len(hourly_times)
    return {
        "latitude": 1.3521,
        "longitude": 103.8198,
        "timezone": timezone_name,
        "utc_offset_seconds": 28800,
        "hourly": {
            "time": hourly_times,
            "temperature_2m": [28.5] * nh,
            "relative_humidity_2m": [82.0] * nh,
            "apparent_temperature": [32.5] * nh,
            "precipitation_probability": [45.0] * nh,
            "precipitation": [0.8] * nh,
            "rain": [0.8] * nh,
            "weather_code": [80] * nh,
            "pressure_msl": [1009.2] * nh,
            "cloud_cover": [65.0] * nh,
            "wind_speed_10m": [11.5] * nh,
            "wind_direction_10m": [180.0] * nh,
        },
    }


# =============================================================================
# 1. WMO Code Mapping & Timezone Transform Tests
# =============================================================================


class TestTransformsAndTimezones:
    def test_wmo_weather_code_mapping(self) -> None:
        assert map_wmo_weather_code(0) == ("Clear sky", "clear-day")
        assert map_wmo_weather_code(63) == ("Moderate rain", "rain")
        assert map_wmo_weather_code(95) == ("Thunderstorm", "thunder-rain")
        assert map_wmo_weather_code(42) == ("WMO code 42", "cloudy")
        assert map_wmo_weather_code(None) == (None, None)
        assert map_wmo_weather_code(150) == (None, None)

    def test_hanoi_utc_plus_7_year_rollover(self) -> None:
        hanoi = get_location_by_slug("hanoi")
        assert hanoi is not None

        payload = _build_open_meteo_weather_payload(
            timezone_name="Asia/Ho_Chi_Minh",
            daily_dates=["2026-01-01"],
            hourly_times=["2026-01-01T00:00", "2026-01-01T07:00", "2026-01-01T23:00"],
        )
        envelope = {"_metadata": {"source": "open_meteo"}, "payload": payload}
        daily_df, hourly_df = transform_open_meteo_weather(
            envelope, hanoi, ingested_at=FIXED_INGESTED_AT
        )

        # Daily assertions
        assert daily_df.height == 1
        assert daily_df.columns == load_contract("silver", "weather_daily").column_names
        assert daily_df["source"][0] == "open_meteo"
        assert daily_df["obs_date"][0] == date(2026, 1, 1)
        assert daily_df["conditions"][0] == "Overcast"
        assert daily_df["icon"][0] == "cloudy"
        assert daily_df["precipcover"][0] == pytest.approx(25.0)
        assert daily_df["sunrise"][0] == time(5, 32, 0)
        assert daily_df["sunset"][0] == time(18, 14, 0)
        assert validate_silver_dataframe("weather_daily", daily_df).valid_rows == 1

        # Hourly assertions: 2026-01-01T00:00+07:00 -> 2025-12-31T17:00:00Z
        assert hourly_df.height == 3
        assert hourly_df.columns == load_contract("silver", "weather_hourly").column_names
        assert hourly_df["obs_date"].to_list() == [date(2026, 1, 1)] * 3
        assert hourly_df["obs_hour"].to_list() == [0, 7, 23]
        assert hourly_df["obs_timestamp_utc"].to_list() == [
            datetime(2025, 12, 31, 17, 0, tzinfo=UTC),
            datetime(2026, 1, 1, 0, 0, tzinfo=UTC),
            datetime(2026, 1, 1, 16, 0, tzinfo=UTC),
        ]
        assert validate_silver_dataframe("weather_hourly", hourly_df).valid_rows == 3

    def test_singapore_utc_plus_8_and_forecast_lead_hours(self) -> None:
        singapore = get_location_by_slug("singapore")
        assert singapore is not None

        forecast_payload = _build_open_meteo_forecast_payload(
            timezone_name="Asia/Singapore",
            hourly_times=[
                "2026-01-01T00:00",
                "2026-01-01T08:00",
                "2026-01-02T00:00",
            ],
        )
        df = transform_open_meteo_forecast(
            forecast_payload,
            singapore,
            forecast_issued_date=date(2026, 1, 1),
            ingested_at=FIXED_INGESTED_AT,
        )

        assert df.height == 3
        assert df.columns == load_contract("silver", "weather_forecast_hourly").column_names
        assert df["lead_hours"].to_list() == [0, 8, 24]
        assert df["target_timestamp_utc"].to_list() == [
            datetime(2025, 12, 31, 16, 0, tzinfo=UTC),
            datetime(2026, 1, 1, 0, 0, tzinfo=UTC),
            datetime(2026, 1, 1, 16, 0, tzinfo=UTC),
        ]
        assert df["conditions"][0] == "Slight rain showers"
        assert df["rain"][0] == pytest.approx(0.8)
        assert df["weather_code"][0] == 80
        assert validate_silver_dataframe("weather_forecast_hourly", df).valid_rows == 3

    def test_jakarta_utc_plus_7_southern_hemisphere_day_rollover(self) -> None:
        jakarta = get_location_by_slug("jakarta")
        assert jakarta is not None
        assert jakarta.latitude < 0

        aq_payload = _build_open_meteo_aq_payload(
            timezone_name="Asia/Jakarta",
            hourly_times=["2026-04-19T06:00", "2026-04-19T07:00"],
        )
        aq_df = transform_open_meteo_air_quality(aq_payload, jakarta, ingested_at=FIXED_INGESTED_AT)

        assert aq_df.height == 2
        assert aq_df.columns == load_contract("silver", "air_quality_hourly").column_names
        assert aq_df["obs_date"].to_list() == [date(2026, 4, 19), date(2026, 4, 19)]
        assert aq_df["obs_hour"].to_list() == [6, 7]
        assert aq_df["obs_timestamp_utc"].to_list() == [
            datetime(2026, 4, 18, 23, 0, tzinfo=UTC),
            datetime(2026, 4, 19, 0, 0, tzinfo=UTC),
        ]
        assert validate_silver_dataframe("air_quality_hourly", aq_df).valid_rows == 2

    def test_visual_crossing_transform_matches_silver_contracts(
        self, sample_visual_crossing_payload: dict[str, Any]
    ) -> None:
        hcm = get_location_by_slug("ho-chi-minh")
        assert hcm is not None

        daily_df, hourly_df = transform_visual_crossing_weather(
            sample_visual_crossing_payload, hcm, ingested_at=FIXED_INGESTED_AT
        )
        assert daily_df.height == 1
        assert daily_df["source"][0] == "visual_crossing"
        assert daily_df["sunrise"][0] == time(5, 42, 10)
        assert daily_df["sunset"][0] == time(18, 5, 30)
        assert daily_df["weather_code"][0] is None
        assert validate_silver_dataframe("weather_daily", daily_df).valid_rows == 1

        assert hourly_df.height == 2
        assert hourly_df["source"][0] == "visual_crossing"
        assert hourly_df["obs_hour"].to_list() == [3, 14]
        assert hourly_df["obs_timestamp_utc"].to_list() == [
            datetime(2026, 4, 18, 20, 0, tzinfo=UTC),
            datetime(2026, 4, 19, 7, 0, tzinfo=UTC),
        ]
        assert validate_silver_dataframe("weather_hourly", hourly_df).valid_rows == 2


# =============================================================================
# 2. Silver Pipeline, Quarantine Audit & Snappy Parquet Round-Trip on moto[s3]
# =============================================================================


class TestSilverPipelineMotoS3:
    def test_snappy_parquet_round_trip_and_multi_month_partitioning(
        self, moto_storage: ObjectStorageClient
    ) -> None:
        hanoi = get_location_by_slug("hanoi")
        assert hanoi is not None

        payload = _build_open_meteo_weather_payload(
            timezone_name="Asia/Ho_Chi_Minh",
            daily_dates=["2026-03-31", "2026-04-01"],
            hourly_times=["2026-03-31T23:00", "2026-04-01T00:00"],
        )
        daily_df, hourly_df = transform_open_meteo_weather(
            payload, hanoi, ingested_at=FIXED_INGESTED_AT
        )

        result = process_dataframe_to_silver(
            dataset="weather_hourly",
            df=hourly_df,
            storage_client=moto_storage,
            source="open_meteo",
            location_slug="hanoi",
            obs_date=date(2026, 4, 1),
            run_id="run-multi-month-001",
        )

        assert result.rows_extracted == 2
        assert result.rows_valid == 2
        assert result.rows_quarantined == 0
        assert result.quarantine_key is None
        assert result.silver_keys == [
            "weather_hourly/year=2026/month=03/location=hanoi/data.parquet",
            "weather_hourly/year=2026/month=04/location=hanoi/data.parquet",
        ]

        # Read back raw Snappy Parquet bytes from moto[s3] and verify round-trip fidelity
        for key in result.silver_keys:
            raw_bytes = moto_storage.get_bytes("silver", key)
            assert raw_bytes[:4] == b"PAR1"
            assert raw_bytes[-4:] == b"PAR1"
            loaded = pl.read_parquet(io.BytesIO(raw_bytes))
            assert loaded.height == 1
            assert loaded.schema == hourly_df.schema

        # Verify daily write & idempotent partition merge on re-run with newer ingested_at
        res1 = process_dataframe_to_silver(
            dataset="weather_daily",
            df=daily_df.filter(pl.col("obs_date") == date(2026, 4, 1)),
            storage_client=moto_storage,
            source="open_meteo",
            location_slug="hanoi",
            obs_date=date(2026, 4, 1),
            run_id="run-day1",
        )
        assert res1.silver_keys == ["weather_daily/year=2026/month=04/location=hanoi/data.parquet"]

        # Append day 2 + updated day 1 into the exact same monthly partition
        day1_updated = daily_df.filter(pl.col("obs_date") == date(2026, 4, 1)).with_columns(
            pl.lit(29.5).alias("temp"),
            pl.lit(datetime(2026, 4, 20, 1, 0, tzinfo=UTC)).alias("ingested_at"),
        )
        day2_payload = _build_open_meteo_weather_payload(
            timezone_name="Asia/Ho_Chi_Minh",
            daily_dates=["2026-04-02"],
            hourly_times=["2026-04-02T00:00"],
        )
        day2_daily, _ = transform_open_meteo_weather(
            day2_payload, hanoi, ingested_at=FIXED_INGESTED_AT
        )
        process_dataframe_to_silver(
            dataset="weather_daily",
            df=pl.concat([day1_updated, day2_daily]),
            storage_client=moto_storage,
            source="open_meteo",
            location_slug="hanoi",
            obs_date=date(2026, 4, 2),
            run_id="run-day2",
        )

        merged_bytes = moto_storage.get_bytes(
            "silver", "weather_daily/year=2026/month=04/location=hanoi/data.parquet"
        )
        merged_df = pl.read_parquet(io.BytesIO(merged_bytes))
        assert merged_df.height == 2
        assert merged_df["obs_date"].to_list() == [date(2026, 4, 1), date(2026, 4, 2)]
        assert merged_df["temp"][0] == pytest.approx(29.5)

    def test_quarantine_below_sla_writes_both_silver_and_quarantine(
        self, moto_storage: ObjectStorageClient
    ) -> None:
        hanoi = get_location_by_slug("hanoi")
        assert hanoi is not None

        # 24 hours with 1 corrupted row (4.17% <= 5% SLA)
        hours = [f"2026-04-19T{h:02d}:00" for h in range(24)]
        temps = [27.0] * 24
        temps[12] = 95.0  # Physically impossible temperature
        payload = _build_open_meteo_weather_payload(
            timezone_name="Asia/Ho_Chi_Minh",
            daily_dates=["2026-04-19"],
            hourly_times=hours,
            hourly_temps=temps,
        )
        _, hourly_df = transform_open_meteo_weather(payload, hanoi, ingested_at=FIXED_INGESTED_AT)

        result = process_dataframe_to_silver(
            dataset="weather_hourly",
            df=hourly_df,
            storage_client=moto_storage,
            source="open_meteo",
            location_slug="hanoi",
            obs_date=date(2026, 4, 19),
            run_id="run-partial-q",
            fail_on_sla_breach=True,
        )

        assert result.rows_extracted == 24
        assert result.rows_valid == 23
        assert result.rows_quarantined == 1
        assert result.sla_breached is False
        assert result.quarantine_key == (
            "source=open_meteo/location=hanoi/dt=2026-04-19/run_id=run-partial-q.json.gz"
        )
        assert len(result.silver_keys) == 1

        # Verify quarantine audit JSON.gz contents
        audit = moto_storage.get_json_gz("quarantine", result.quarantine_key)
        assert audit["run_id"] == "run-partial-q"
        assert audit["dataset"] == "weather_hourly"
        assert audit["rows_quarantined"] == 1
        assert len(audit["records"]) == 1
        assert audit["records"][0]["temp"] == pytest.approx(95.0)
        assert any("temp:bounds" in r for r in audit["records"][0]["violation_reasons"])

        # Verify Silver Parquet contains only the 23 clean rows
        silver_df = pl.read_parquet(
            io.BytesIO(moto_storage.get_bytes("silver", result.silver_keys[0]))
        )
        assert silver_df.height == 23

    def test_sla_breach_persists_quarantine_before_raising(
        self, moto_storage: ObjectStorageClient
    ) -> None:
        hanoi = get_location_by_slug("hanoi")
        assert hanoi is not None

        # 24 hours with 2 corrupted rows (8.33% > 5% SLA)
        hours = [f"2026-04-19T{h:02d}:00" for h in range(24)]
        humidity = [75.0] * 24
        humidity[2] = 140.0
        humidity[3] = -10.0
        payload = _build_open_meteo_weather_payload(
            timezone_name="Asia/Ho_Chi_Minh",
            daily_dates=["2026-04-19"],
            hourly_times=hours,
            hourly_humidity=humidity,
        )
        _, hourly_df = transform_open_meteo_weather(payload, hanoi, ingested_at=FIXED_INGESTED_AT)

        with pytest.raises(ContractSlaBreachError) as exc_info:
            process_dataframe_to_silver(
                dataset="weather_hourly",
                df=hourly_df,
                storage_client=moto_storage,
                source="open_meteo",
                location_slug="hanoi",
                obs_date=date(2026, 4, 19),
                run_id="run-sla-breach",
                fail_on_sla_breach=True,
            )

        err = exc_info.value
        assert err.quarantined_count == 2
        assert err.quarantine_ratio == pytest.approx(2 / 24)
        assert err.quarantine_key is not None

        # Quarantine audit MUST be persisted even when SLA exception is raised
        assert moto_storage.object_exists("quarantine", err.quarantine_key) is True
        audit = moto_storage.get_json_gz("quarantine", err.quarantine_key)
        assert audit["sla_breached"] is True
        assert len(audit["records"]) == 2
        # Silver bucket must NOT have received data on failed SLA gate
        assert moto_storage.list_keys("silver") == []

        # With fail_on_sla_breach=False, valid rows still proceed to Silver
        soft_res = process_dataframe_to_silver(
            dataset="weather_hourly",
            df=hourly_df,
            storage_client=moto_storage,
            source="open_meteo",
            location_slug="hanoi",
            obs_date=date(2026, 4, 19),
            run_id="run-sla-soft",
            fail_on_sla_breach=False,
        )
        assert soft_res.sla_breached is True
        assert soft_res.rows_valid == 22
        assert len(soft_res.silver_keys) == 1

    def test_process_bronze_key_to_silver_all_four_sources(
        self,
        moto_storage: ObjectStorageClient,
        sample_visual_crossing_payload: dict[str, Any],
    ) -> None:
        hanoi = get_location_by_slug("hanoi")
        singapore = get_location_by_slug("singapore")
        hcm = get_location_by_slug("ho-chi-minh")
        assert hanoi and singapore and hcm

        # 1. open_meteo_weather
        om_weather_key = build_bronze_key("open_meteo_weather", "hanoi", date(2026, 4, 19))
        moto_storage.put_json_gz(
            "bronze",
            om_weather_key,
            {
                "_metadata": {
                    "source": "open_meteo",
                    "dataset_source": "open_meteo_weather",
                    "date_start": "2026-04-19",
                },
                "payload": _build_open_meteo_weather_payload(
                    timezone_name="Asia/Ho_Chi_Minh",
                    daily_dates=["2026-04-19"],
                    hourly_times=["2026-04-19T00:00", "2026-04-19T01:00"],
                ),
            },
        )
        weather_results = process_bronze_key_to_silver(
            "open_meteo_weather",
            om_weather_key,
            hanoi,
            moto_storage,
            run_id="run-bronze-om-weather",
            ingested_at=FIXED_INGESTED_AT,
        )
        assert [r.dataset for r in weather_results] == ["weather_daily", "weather_hourly"]
        assert weather_results[0].rows_valid == 1
        assert weather_results[1].rows_valid == 2

        # 2. open_meteo_air_quality
        om_aq_key = build_bronze_key("open_meteo_air_quality", "hanoi", date(2026, 4, 19))
        moto_storage.put_json_gz(
            "bronze",
            om_aq_key,
            _build_open_meteo_aq_payload(
                timezone_name="Asia/Ho_Chi_Minh",
                hourly_times=["2026-04-19T00:00", "2026-04-19T01:00"],
            ),
        )
        aq_results = process_bronze_key_to_silver(
            "open_meteo_air_quality",
            om_aq_key,
            hanoi,
            moto_storage,
            run_id="run-bronze-om-aq",
            ingested_at=FIXED_INGESTED_AT,
        )
        assert [r.dataset for r in aq_results] == ["air_quality_hourly"]
        assert aq_results[0].rows_valid == 2

        # 3. open_meteo_forecast
        om_fc_key = build_bronze_key("open_meteo_forecast", "singapore", date(2026, 4, 19))
        moto_storage.put_json_gz(
            "bronze",
            om_fc_key,
            {
                "_metadata": {"forecast_issued_date": "2026-04-19"},
                "payload": _build_open_meteo_forecast_payload(
                    timezone_name="Asia/Singapore",
                    hourly_times=["2026-04-19T00:00", "2026-04-19T06:00"],
                ),
            },
        )
        fc_results = process_bronze_key_to_silver(
            "open_meteo_forecast",
            om_fc_key,
            singapore,
            moto_storage,
            run_id="run-bronze-om-fc",
            ingested_at=FIXED_INGESTED_AT,
        )
        assert [r.dataset for r in fc_results] == ["weather_forecast_hourly"]
        assert fc_results[0].rows_valid == 2
        assert fc_results[0].silver_keys == [
            "weather_forecast_hourly/year=2026/month=04/location=singapore/data.parquet"
        ]

        # 4. visual_crossing_weather
        vc_key = build_bronze_key("visual_crossing_weather", "ho-chi-minh", date(2026, 4, 19))
        moto_storage.put_json_gz("bronze", vc_key, sample_visual_crossing_payload)
        vc_results = process_bronze_key_to_silver(
            "visual_crossing_weather",
            vc_key,
            hcm,
            moto_storage,
            run_id="run-bronze-vc",
            ingested_at=FIXED_INGESTED_AT,
        )
        assert [r.dataset for r in vc_results] == ["weather_daily", "weather_hourly"]
        assert vc_results[0].rows_valid == 1
        assert vc_results[1].rows_valid == 2

    def test_process_bronze_key_tolerates_non_breaking_schema_drift(
        self, moto_storage: ObjectStorageClient
    ) -> None:
        hanoi = get_location_by_slug("hanoi")
        assert hanoi is not None

        drifted_payload = _build_open_meteo_weather_payload(
            timezone_name="Asia/Ho_Chi_Minh",
            daily_dates=["2026-04-19"],
            hourly_times=["2026-04-19T00:00", "2026-04-19T01:00"],
        )
        # Drop optional nullable field and add unexpected upstream field
        del drifted_payload["hourly"]["surface_pressure"]
        drifted_payload["hourly"]["upstream_extra_metric"] = [1.0, 2.0]

        key = build_bronze_key("open_meteo_weather", "hanoi", date(2026, 4, 19))
        moto_storage.put_json_gz("bronze", key, drifted_payload)

        results = process_bronze_key_to_silver(
            "open_meteo_weather",
            key,
            hanoi,
            moto_storage,
            run_id="run-drift-ok",
            ingested_at=FIXED_INGESTED_AT,
        )
        assert len(results) == 2
        assert results[1].rows_valid == 2
        hourly_silver = pl.read_parquet(
            io.BytesIO(moto_storage.get_bytes("silver", results[1].silver_keys[0]))
        )
        assert hourly_silver["surface_pressure"].null_count() == 2

    def test_process_bronze_key_raises_on_invalid_bronze_payload(
        self, moto_storage: ObjectStorageClient
    ) -> None:
        hanoi = get_location_by_slug("hanoi")
        assert hanoi is not None

        bad_key = build_bronze_key("open_meteo_weather", "hanoi", date(2026, 4, 19))
        moto_storage.put_json_gz("bronze", bad_key, {"latitude": 21.0})  # missing required sections

        with pytest.raises(BronzeContractError, match="open_meteo_weather"):
            process_bronze_key_to_silver(
                "open_meteo_weather",
                bad_key,
                hanoi,
                moto_storage,
                run_id="run-bad-bronze",
            )

        with pytest.raises(ValueError, match="Unsupported dataset_source"):
            process_bronze_key_to_silver(
                "unknown_provider",
                bad_key,
                hanoi,
                moto_storage,
                run_id="run-bad-source",
            )
