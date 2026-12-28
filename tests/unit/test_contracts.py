"""Offline unit tests for YAML Data Contracts, Bronze drift detection, and Pandera Silver gates."""

from __future__ import annotations

import re
from datetime import UTC, date, datetime, time
from pathlib import Path
from typing import Any

import polars as pl
import pytest
from pydantic import ValidationError

from weather_platform.contracts import (
    BoundsSpec,
    ColumnSpec,
    ContractSchemaError,
    DataContract,
    SlaSpec,
    load_all_contracts,
    load_contract,
    unwrap_bronze_payload,
    validate_bronze_payload,
    validate_silver_dataframe,
)
from weather_platform.etl.transforms import (
    AIR_QUALITY_HOURLY_SCHEMA,
    WEATHER_DAILY_SCHEMA,
    WEATHER_FORECAST_HOURLY_SCHEMA,
    WEATHER_HOURLY_SCHEMA,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
SQL_INIT_PATH = REPO_ROOT / "infra" / "postgres" / "init" / "02_create_raw_and_meta_tables.sql"

INGESTED_T1 = datetime(2026, 4, 19, 10, 0, tzinfo=UTC)
INGESTED_T2 = datetime(2026, 4, 19, 12, 0, tzinfo=UTC)


def _extract_sql_table_columns(table_name: str) -> list[str]:
    sql_text = SQL_INIT_PATH.read_text(encoding="utf-8")
    pattern = rf"CREATE TABLE IF NOT EXISTS raw\.{table_name} \((.*?)\n\);"
    match = re.search(pattern, sql_text, re.DOTALL)
    assert match is not None, f"Table raw.{table_name} not found in {SQL_INIT_PATH}"

    columns: list[str] = []
    for raw_line in match.group(1).splitlines():
        stripped = raw_line.strip()
        if not stripped or stripped.startswith("--") or stripped.upper().startswith("PRIMARY KEY"):
            continue
        columns.append(stripped.split()[0])
    return columns


def _make_open_meteo_weather_payload() -> dict[str, Any]:
    return {
        "latitude": 21.03,
        "longitude": 105.85,
        "timezone": "Asia/Ho_Chi_Minh",
        "utc_offset_seconds": 25200,
        "daily": {
            "time": ["2026-04-19"],
            "weather_code": [3],
            "temperature_2m_max": [32.5],
            "temperature_2m_min": [23.0],
            "temperature_2m_mean": [27.5],
            "apparent_temperature_max": [36.0],
            "apparent_temperature_min": [25.0],
            "apparent_temperature_mean": [30.0],
            "sunrise": ["2026-04-19T05:35"],
            "sunset": ["2026-04-19T18:18"],
            "daylight_duration": [45780.0],
            "sunshine_duration": [28800.0],
            "uv_index_max": [8.2],
            "precipitation_sum": [1.5],
            "rain_sum": [1.5],
            "snowfall_sum": [0.0],
            "precipitation_hours": [3.0],
            "wind_speed_10m_max": [18.5],
            "wind_gusts_10m_max": [31.0],
            "wind_direction_10m_dominant": [140.0],
            "shortwave_radiation_sum": [19.4],
        },
        "hourly": {
            "time": ["2026-04-19T00:00", "2026-04-19T01:00"],
            "temperature_2m": [24.0, 23.5],
            "relative_humidity_2m": [82.0, 84.0],
            "dew_point_2m": [20.5, 20.4],
            "apparent_temperature": [26.0, 25.5],
            "precipitation": [0.5, 0.0],
            "rain": [0.5, 0.0],
            "snowfall": [0.0, 0.0],
            "snow_depth": [0.0, 0.0],
            "weather_code": [61, 3],
            "pressure_msl": [1011.2, 1010.8],
            "surface_pressure": [1009.5, 1009.1],
            "cloud_cover": [75.0, 80.0],
            "wind_speed_10m": [9.0, 8.5],
            "wind_direction_10m": [135.0, 140.0],
            "wind_gusts_10m": [16.0, 15.0],
            "shortwave_radiation": [0.0, 0.0],
        },
    }


def _make_open_meteo_forecast_payload() -> dict[str, Any]:
    return {
        "latitude": 1.35,
        "longitude": 103.82,
        "timezone": "Asia/Singapore",
        "utc_offset_seconds": 28800,
        "hourly": {
            "time": ["2026-04-19T00:00", "2026-04-19T01:00"],
            "temperature_2m": [27.8, 27.4],
            "relative_humidity_2m": [84.0, 85.0],
            "apparent_temperature": [31.5, 31.0],
            "precipitation_probability": [30.0, 20.0],
            "precipitation": [0.2, 0.0],
            "rain": [0.2, 0.0],
            "weather_code": [80, 2],
            "pressure_msl": [1009.0, 1008.7],
            "cloud_cover": [65.0, 50.0],
            "wind_speed_10m": [10.2, 9.8],
            "wind_direction_10m": [180.0, 175.0],
        },
    }


def _make_open_meteo_aq_payload() -> dict[str, Any]:
    return {
        "latitude": 21.03,
        "longitude": 105.85,
        "timezone": "Asia/Ho_Chi_Minh",
        "utc_offset_seconds": 25200,
        "hourly": {
            "time": ["2026-04-19T00:00", "2026-04-19T01:00"],
            "pm2_5": [35.2, 33.8],
            "pm10": [58.0, 55.1],
            "carbon_monoxide": [420.0, 410.0],
            "nitrogen_dioxide": [24.5, 22.1],
            "sulphur_dioxide": [8.4, 7.9],
            "ozone": [42.0, 40.5],
            "uv_index": [0.0, 0.0],
            "us_aqi": [99.0, 96.0],
            "european_aqi": [62.0, 60.0],
        },
    }


def _make_daily_row(**overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "source": "open_meteo",
        "location_slug": "hanoi",
        "obs_date": date(2026, 4, 19),
        "conditions": "Overcast",
        "icon": "cloudy",
        "description": None,
        "weather_code": 3,
        "tempmax": 33.0,
        "tempmin": 23.0,
        "temp": 28.0,
        "feelslikemax": 37.0,
        "feelslikemin": 25.0,
        "feelslike": 31.0,
        "dew": 21.0,
        "humidity": 78.0,
        "precip": 5.0,
        "precipprob": 60.0,
        "precipcover": 25.0,
        "rain": 4.5,
        "snow": 0.0,
        "snowdepth": 0.0,
        "windgust": 25.0,
        "windspeed": 12.0,
        "winddir": 140.0,
        "pressure": 1010.0,
        "cloudcover": 65.0,
        "visibility": 10.0,
        "solarradiation": 200.0,
        "solarenergy": 18.0,
        "uvindex": 8.0,
        "severerisk": 10.0,
        "sunrise": time(5, 35, 0),
        "sunset": time(18, 18, 0),
        "sunshine_duration": 28800.0,
        "daylight_duration": 45780.0,
        "moonphase": 0.25,
        "ingested_at": INGESTED_T1,
    }
    row.update(overrides)
    return row


def _make_hourly_row(**overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "source": "open_meteo",
        "location_slug": "hanoi",
        "obs_timestamp_utc": datetime(2026, 4, 19, 0, 0, tzinfo=UTC),
        "obs_date": date(2026, 4, 19),
        "obs_hour": 7,
        "conditions": "Partly cloudy",
        "icon": "partly-cloudy-day",
        "weather_code": 2,
        "temp": 27.5,
        "feelslike": 30.2,
        "humidity": 76.0,
        "dew": 22.0,
        "precip": 2.0,
        "precipprob": None,
        "rain": 1.8,
        "snow": 0.0,
        "snowdepth": 0.0,
        "windgust": 18.0,
        "windspeed": 10.0,
        "winddir": 135.0,
        "pressure": 1011.0,
        "surface_pressure": 1009.0,
        "visibility": None,
        "cloudcover": 45.0,
        "solarradiation": 350.0,
        "solarenergy": None,
        "uvindex": None,
        "severerisk": None,
        "ingested_at": INGESTED_T1,
    }
    row.update(overrides)
    return row


def _make_aq_row(**overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "source": "open_meteo",
        "location_slug": "hanoi",
        "obs_timestamp_utc": datetime(2026, 4, 19, 0, 0, tzinfo=UTC),
        "obs_date": date(2026, 4, 19),
        "obs_hour": 7,
        "pm2_5": 35.2,
        "pm10": 58.0,
        "carbon_monoxide": 420.0,
        "nitrogen_dioxide": 24.5,
        "sulphur_dioxide": 8.4,
        "ozone": 42.0,
        "uv_index": 2.5,
        "us_aqi": 99.0,
        "european_aqi": 62.0,
        "ingested_at": INGESTED_T1,
    }
    row.update(overrides)
    return row


def _make_forecast_row(**overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "source": "open_meteo",
        "location_slug": "singapore",
        "forecast_issued_date": date(2026, 4, 19),
        "target_timestamp_utc": datetime(2026, 4, 19, 0, 0, tzinfo=UTC),
        "lead_hours": 8,
        "temp": 29.0,
        "feelslike": 33.5,
        "humidity": 80.0,
        "precip": 1.0,
        "precipprob": 40.0,
        "rain": 1.0,
        "windspeed": 11.0,
        "winddir": 180.0,
        "cloudcover": 60.0,
        "pressure": 1009.5,
        "conditions": "Slight rain showers",
        "weather_code": 80,
        "ingested_at": INGESTED_T1,
    }
    row.update(overrides)
    return row


# =============================================================================
# 1. YAML Contract Loader Tests
# =============================================================================


class TestContractLoader:
    def test_load_all_twelve_contracts(self) -> None:
        contracts = load_all_contracts()
        expected_keys = {
            "bronze/open_meteo_weather",
            "bronze/open_meteo_forecast",
            "bronze/open_meteo_air_quality",
            "bronze/visual_crossing_weather",
            "silver/weather_daily",
            "silver/weather_hourly",
            "silver/air_quality_hourly",
            "silver/weather_forecast_hourly",
            "gold/fact_weather_daily",
            "gold/fact_weather_hourly",
            "gold/mart_city_weather_aqi_daily",
            "gold/mart_forecast_accuracy",
        }
        assert set(contracts.keys()) == expected_keys

        for key, contract in contracts.items():
            assert isinstance(contract, DataContract), key
            assert contract.contract.version == "1.0.0"
            assert contract.contract.status == "active"
            expected_owner = (
                "analytics-engineering" if contract.contract.layer == "gold" else "data-engineering"
            )
            assert contract.contract.owner == expected_owner
            assert isinstance(contract.sla, SlaSpec)
            assert contract.columns
            assert contract.quality_rules
            assert contract.quarantine.bucket == "quarantine"
            assert contract.evolution_policy.breaking

    def test_load_all_contracts_filtered_by_layer(self) -> None:
        bronze = load_all_contracts(layer="bronze")
        silver = load_all_contracts(layer="silver")
        gold = load_all_contracts(layer="gold")
        assert len(bronze) == 4
        assert len(silver) == 4
        assert len(gold) == 4
        assert all(c.contract.layer == "bronze" for c in bronze.values())
        assert all(c.contract.layer == "silver" for c in silver.values())
        assert all(c.contract.layer == "gold" for c in gold.values())

    def test_gold_contracts_match_dbt_marts_models_yaml(self) -> None:
        import yaml

        marts_yml = REPO_ROOT / "warehouse" / "dbt" / "models" / "marts" / "_marts_models.yml"
        parsed = yaml.safe_load(marts_yml.read_text(encoding="utf-8"))
        dbt_models = {m["name"]: m for m in parsed["models"]}

        gold = load_all_contracts(layer="gold")
        assert len(gold) == 4
        for contract in gold.values():
            dataset = contract.contract.dataset
            assert dataset in dbt_models, f"Missing dbt model definition for {dataset}"
            dbt_model = dbt_models[dataset]
            assert dbt_model["config"]["contract"]["enforced"] is True
            gold_cols = [c.name for c in contract.columns]
            dbt_cols = [c["name"] for c in dbt_model["columns"]]
            assert gold_cols == dbt_cols, f"Column mismatch for gold contract '{dataset}'"

    @pytest.mark.parametrize(
        ("dataset", "expected_pk"),
        [
            ("weather_daily", ["source", "location_slug", "obs_date"]),
            ("weather_hourly", ["source", "location_slug", "obs_timestamp_utc"]),
            ("air_quality_hourly", ["source", "location_slug", "obs_timestamp_utc"]),
            (
                "weather_forecast_hourly",
                ["source", "location_slug", "forecast_issued_date", "target_timestamp_utc"],
            ),
        ],
    )
    def test_silver_contracts_match_postgres_ddl_100_percent(
        self, dataset: str, expected_pk: list[str]
    ) -> None:
        contract = load_contract("silver", dataset)
        sql_cols = _extract_sql_table_columns(dataset)

        assert contract.column_names == sql_cols
        assert contract.primary_key == expected_pk
        assert contract.storage.warehouse_target == f"raw.{dataset}"

        source_col = contract.get_column("source")
        assert source_col is not None
        assert source_col.allowed_values == ["open_meteo", "visual_crossing"]

    def test_loader_error_cases(self) -> None:
        with pytest.raises(ValueError, match="Invalid contract layer"):
            load_contract("platinum", "weather_daily")
        with pytest.raises(FileNotFoundError):
            load_contract("silver", "nonexistent_dataset")

    def test_model_validation_rejects_invalid_bounds_and_duplicate_cols(self) -> None:
        with pytest.raises(ValidationError, match="cannot exceed max"):
            BoundsSpec(min=50.0, max=10.0)

        sample = load_contract("silver", "air_quality_hourly")
        raw = sample.model_dump(by_alias=True)
        raw["schema"].append(ColumnSpec(name="pm2_5", type="float64").model_dump())
        with pytest.raises(ValidationError, match="Duplicate columns"):
            DataContract.model_validate(raw)


# =============================================================================
# 2. Bronze Validation & Schema Drift Detection Tests
# =============================================================================


class TestBronzeValidation:
    def test_unwrap_bronze_envelope_and_raw_passthrough(self) -> None:
        payload = {"latitude": 21.0, "longitude": 105.8}
        envelope = {"_metadata": {"source": "open_meteo"}, "payload": payload}

        unwrapped, meta = unwrap_bronze_payload(envelope)
        assert unwrapped == payload
        assert meta == {"source": "open_meteo"}

        raw_out, no_meta = unwrap_bronze_payload(payload)
        assert raw_out == payload
        assert no_meta is None

    def test_valid_bronze_payloads_all_four_contracts(
        self, sample_visual_crossing_payload: dict[str, Any]
    ) -> None:
        om_weather = _make_open_meteo_weather_payload()
        envelope = {
            "_metadata": {"dataset_source": "open_meteo_weather", "location_slug": "hanoi"},
            "payload": om_weather,
        }
        res_weather = validate_bronze_payload("open_meteo_weather", envelope)
        assert res_weather.is_valid is True
        assert res_weather.has_schema_drift is False
        assert res_weather.record_counts == {"daily": 1, "hourly": 2}

        res_forecast = validate_bronze_payload(
            "open_meteo_forecast", _make_open_meteo_forecast_payload()
        )
        assert res_forecast.is_valid is True
        assert res_forecast.has_schema_drift is False
        assert res_forecast.record_counts == {"hourly": 2}

        res_aq = validate_bronze_payload("open_meteo_air_quality", _make_open_meteo_aq_payload())
        assert res_aq.is_valid is True
        assert res_aq.has_schema_drift is False
        assert res_aq.record_counts == {"hourly": 2}

        res_vc = validate_bronze_payload("visual_crossing_weather", sample_visual_crossing_payload)
        assert res_vc.is_valid is True
        assert res_vc.has_schema_drift is False
        assert res_vc.record_counts == {"days": 1, "hours": 2}

    def test_bronze_missing_required_keys_fails(self) -> None:
        bad = {"timezone": "Asia/Ho_Chi_Minh"}
        result = validate_bronze_payload("open_meteo_weather", bad)
        assert result.is_valid is False
        joined = " ".join(result.errors)
        assert "latitude" in joined
        assert "longitude" in joined
        assert "daily" in joined
        assert "hourly" in joined

    def test_bronze_array_length_mismatch_fails(self) -> None:
        payload = _make_open_meteo_weather_payload()
        payload["hourly"]["temperature_2m"] = [24.0]  # time has 2 items
        result = validate_bronze_payload("open_meteo_weather", payload)
        assert result.is_valid is False
        assert any(
            "Array length mismatch" in err and "temperature_2m" in err for err in result.errors
        )

    def test_bronze_schema_drift_detected_as_warnings(self) -> None:
        payload = _make_open_meteo_weather_payload()
        del payload["hourly"]["surface_pressure"]
        payload["hourly"]["experimental_heat_index"] = [28.0, 27.5]

        result = validate_bronze_payload("open_meteo_weather", payload)
        assert result.is_valid is True
        assert result.has_schema_drift is True
        assert result.missing_expected_fields == {"hourly": ["surface_pressure"]}
        assert result.unexpected_fields == {"hourly": ["experimental_heat_index"]}
        assert len(result.drift_warnings) == 2

    def test_bronze_visual_crossing_missing_day_datetime_fails(
        self, sample_visual_crossing_payload: dict[str, Any]
    ) -> None:
        payload = dict(sample_visual_crossing_payload)
        payload["days"] = [{"temp": 30.0}]
        result = validate_bronze_payload("visual_crossing_weather", payload)
        assert result.is_valid is False
        assert any("missing required field 'datetime'" in err for err in result.errors)


# =============================================================================
# 3. Silver Pandera Validation, Quarantine & SLA Tests
# =============================================================================


class TestSilverValidation:
    def test_valid_dataframes_pass_all_four_silver_contracts(self) -> None:
        cases = [
            ("weather_daily", pl.DataFrame([_make_daily_row()], schema=WEATHER_DAILY_SCHEMA)),
            ("weather_hourly", pl.DataFrame([_make_hourly_row()], schema=WEATHER_HOURLY_SCHEMA)),
            (
                "air_quality_hourly",
                pl.DataFrame([_make_aq_row()], schema=AIR_QUALITY_HOURLY_SCHEMA),
            ),
            (
                "weather_forecast_hourly",
                pl.DataFrame([_make_forecast_row()], schema=WEATHER_FORECAST_HOURLY_SCHEMA),
            ),
        ]
        for dataset, df in cases:
            res = validate_silver_dataframe(dataset, df)
            assert res.total_rows == 1, dataset
            assert res.valid_rows == 1, dataset
            assert res.quarantined_count == 0, dataset
            assert res.quarantine_ratio == 0.0, dataset
            assert res.sla_breached is False, dataset
            assert res.violation_counts == {}, dataset

    def test_quarantines_bounds_cross_column_and_unknown_slug_on_daily(self) -> None:
        rows = [
            # Valid row (including within 0.01 tolerance: tempmin == temp + 0.005)
            _make_daily_row(
                obs_date=date(2026, 4, 15),
                tempmin=25.005,
                temp=25.0,
                tempmax=30.0,
                precip=2.0,
                rain=2.005,
            ),
            # Out-of-bounds temperature
            _make_daily_row(obs_date=date(2026, 4, 16), temp=65.0, tempmax=66.0),
            # Humidity > 100%
            _make_daily_row(obs_date=date(2026, 4, 17), humidity=125.0),
            # tempmin > tempmax violation
            _make_daily_row(obs_date=date(2026, 4, 18), tempmin=35.0, temp=30.0, tempmax=28.0),
            # rain > precip + 0.01 violation
            _make_daily_row(obs_date=date(2026, 4, 19), precip=1.0, rain=3.5),
            # Unknown location slug
            _make_daily_row(obs_date=date(2026, 4, 20), location_slug="atlantis"),
            # Invalid source
            _make_daily_row(obs_date=date(2026, 4, 21), source="unknown_api"),
        ]
        df = pl.DataFrame(rows, schema=WEATHER_DAILY_SCHEMA)
        result = validate_silver_dataframe("weather_daily", df)

        assert result.total_rows == 7
        assert result.valid_rows == 1
        assert result.quarantined_count == 6
        assert result.sla_breached is True
        assert result.quarantine_ratio == pytest.approx(6 / 7)

        reasons_by_date = {
            row["obs_date"]: row["violation_reasons"] for row in result.quarantined_rows
        }
        assert any("temp:bounds" in r for r in reasons_by_date[date(2026, 4, 16)])
        assert any("humidity:bounds" in r for r in reasons_by_date[date(2026, 4, 17)])
        assert "temp_range_consistency" in reasons_by_date[date(2026, 4, 18)]
        assert "precip_non_negative_rain" in reasons_by_date[date(2026, 4, 19)]
        assert "location_slug:valid_catalog_location" in reasons_by_date[date(2026, 4, 20)]
        assert any("source:allowed_values" in r for r in reasons_by_date[date(2026, 4, 21)])

    def test_hourly_quarantine_null_temp_rain_and_sla_boundary(self) -> None:
        # 24 rows, 1 invalid -> 1/24 = 4.17% <= 5% SLA (not breached)
        rows = [
            _make_hourly_row(
                obs_timestamp_utc=datetime(2026, 4, 19, h, 0, tzinfo=UTC),
                obs_hour=h,
            )
            for h in range(24)
        ]
        rows[5] = _make_hourly_row(
            obs_timestamp_utc=datetime(2026, 4, 19, 5, 0, tzinfo=UTC),
            obs_hour=5,
            temp=None,
            precip=0.5,
            rain=2.0,
        )
        df = pl.DataFrame(rows, schema=WEATHER_HOURLY_SCHEMA)
        res = validate_silver_dataframe("weather_hourly", df)

        assert res.total_rows == 24
        assert res.valid_rows == 23
        assert res.quarantined_count == 1
        assert res.quarantine_ratio == pytest.approx(1 / 24)
        assert res.sla_breached is False
        reasons = res.quarantined_rows[0]["violation_reasons"]
        assert "temp:not_nullable" in reasons
        assert "precip_non_negative_rain" in reasons

        # Add 1 more bad row -> 2/24 = 8.33% > 5% SLA (breached!)
        rows[10] = _make_hourly_row(
            obs_timestamp_utc=datetime(2026, 4, 19, 10, 0, tzinfo=UTC),
            obs_hour=10,
            humidity=150.0,
        )
        res_breach = validate_silver_dataframe(
            "weather_hourly", pl.DataFrame(rows, schema=WEATHER_HOURLY_SCHEMA)
        )
        assert res_breach.quarantined_count == 2
        assert res_breach.quarantine_ratio == pytest.approx(2 / 24)
        assert res_breach.sla_breached is True

    def test_forecast_negative_lead_hours_quarantined(self) -> None:
        rows = [
            _make_forecast_row(lead_hours=0),
            _make_forecast_row(
                target_timestamp_utc=datetime(2026, 4, 18, 14, 0, tzinfo=UTC),
                lead_hours=-2,
            ),
        ]
        df = pl.DataFrame(rows, schema=WEATHER_FORECAST_HOURLY_SCHEMA)
        res = validate_silver_dataframe("weather_forecast_hourly", df)
        assert res.valid_rows == 1
        assert res.quarantined_count == 1
        assert "non_negative_lead_hours" in res.quarantined_rows[0]["violation_reasons"]

    def test_deduplication_keeps_latest_ingested_at_by_primary_key(self) -> None:
        ts = datetime(2026, 4, 19, 0, 0, tzinfo=UTC)
        rows = [
            _make_hourly_row(obs_timestamp_utc=ts, temp=25.0, ingested_at=INGESTED_T1),
            _make_hourly_row(obs_timestamp_utc=ts, temp=26.5, ingested_at=INGESTED_T2),
            _make_hourly_row(obs_timestamp_utc=ts, temp=24.0, ingested_at=INGESTED_T1),
        ]
        df = pl.DataFrame(rows, schema=WEATHER_HOURLY_SCHEMA)
        res = validate_silver_dataframe("weather_hourly", df)
        assert res.total_rows == 3
        assert res.quarantined_count == 0
        assert res.valid_rows == 1
        assert res.valid_df["temp"][0] == pytest.approx(26.5)
        assert res.valid_df["ingested_at"][0] == INGESTED_T2

    def test_empty_dataframe_and_schema_error_handling(self) -> None:
        empty_valid = pl.DataFrame(schema=AIR_QUALITY_HOURLY_SCHEMA)
        res = validate_silver_dataframe("air_quality_hourly", empty_valid)
        assert res.total_rows == 0
        assert res.valid_rows == 0
        assert res.quarantined_count == 0
        assert res.sla_breached is False

        # Empty DataFrame missing columns -> ContractSchemaError
        empty_broken = pl.DataFrame({"source": pl.Series([], dtype=pl.String)})
        with pytest.raises(ContractSchemaError):
            validate_silver_dataframe("air_quality_hourly", empty_broken)

        # Non-empty DataFrame with wrong dtype -> all rows quarantined & SLA breached
        bad_dtype_df = pl.DataFrame(
            [_make_aq_row()], schema=AIR_QUALITY_HOURLY_SCHEMA
        ).with_columns(pl.col("pm2_5").cast(pl.String))
        res_bad = validate_silver_dataframe("air_quality_hourly", bad_dtype_df)
        assert res_bad.valid_rows == 0
        assert res_bad.quarantined_count == 1
        assert res_bad.sla_breached is True
        bad_reasons = res_bad.quarantined_rows[0]["violation_reasons"]
        assert any("schema:wrong_dtype:pm2_5" in r for r in bad_reasons)

    def test_custom_valid_slugs_override(self) -> None:
        df = pl.DataFrame(
            [_make_aq_row(location_slug="custom-test-city")],
            schema=AIR_QUALITY_HOURLY_SCHEMA,
        )
        res_default = validate_silver_dataframe("air_quality_hourly", df)
        assert res_default.quarantined_count == 1

        res_custom = validate_silver_dataframe(
            "air_quality_hourly", df, valid_slugs={"custom-test-city"}
        )
        assert res_custom.valid_rows == 1
        assert res_custom.quarantined_count == 0
