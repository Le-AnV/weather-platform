"""Unit tests for weather_platform.etl.normalizers."""

from __future__ import annotations

from datetime import date, datetime
from typing import Any

import pytest

from weather_platform.etl.normalizers import (
    extract_hour,
    get_part_of_day,
    make_date_id,
    normalize_conditions,
    normalize_time_only,
    parse_visual_crossing_payload,
    safe_float,
    safe_str,
)


class TestScalarNormalizers:
    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            (28.5, 28.5),
            (0, 0.0),
            (-12.3, -12.3),
            (" 31.25 ", 31.25),
            (None, None),
            ("", None),
            ("   ", None),
            ("nan", None),
            ("NaN", None),
            ("null", None),
            ("N/A", None),
            ("inf", None),
            (float("nan"), None),
            (float("inf"), None),
            (float("-inf"), None),
            (True, None),
            (False, None),
            ("not-a-number", None),
        ],
    )
    def test_safe_float(self, raw: Any, expected: float | None) -> None:
        assert safe_float(raw) == expected

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ("  Hanoi  ", "Hanoi"),
            (123, "123"),
            (None, None),
            ("", None),
            ("   ", None),
            (float("nan"), None),
        ],
    )
    def test_safe_str(self, raw: Any, expected: str | None) -> None:
        assert safe_str(raw) == expected

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ("Rain, Partially cloudy", "Rain"),
            ("  Partially   cloudy ,  Overcast ", "Partially cloudy"),
            (", Overcast", "Overcast"),
            ("Clear", "Clear"),
            (" , , ", None),
            ("", None),
            (None, None),
        ],
    )
    def test_normalize_conditions(self, raw: Any, expected: str | None) -> None:
        assert normalize_conditions(raw) == expected


class TestTimeAndDateHelpers:
    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ("05:42:10", "05:42:10"),
            ("5:42", "05:42:00"),
            ("14", "14:00:00"),
            ("2026-04-19T05:42:10+07:00", "05:42:10"),
            ("2026-04-19T05:42:10-05:00", "05:42:10"),
            ("2026-04-19T18:05:30.456Z", "18:05:30"),
            ("2026-04-19 07:05:00", "07:05:00"),
            ("25:00:00", None),
            ("12:60:00", None),
            ("2026-04-19", None),
            ("invalid", None),
            ("", None),
            (None, None),
        ],
    )
    def test_normalize_time_only(self, raw: Any, expected: str | None) -> None:
        assert normalize_time_only(raw) == expected

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ("00:00:00", 0),
            ("14:30:00", 14),
            ("2026-04-19T23:15:00+07:00", 23),
            (datetime(2026, 4, 19, 8, 45), 8),
            (9, 9),
            (True, None),
            (24, None),
            (-1, None),
            ("bad", None),
            (None, None),
        ],
    )
    def test_extract_hour(self, raw: Any, expected: int | None) -> None:
        assert extract_hour(raw) == expected

    @pytest.mark.parametrize(
        ("hour", "expected"),
        [
            (None, "night"),
            (0, "night"),
            (5, "night"),
            (6, "morning"),
            (11, "morning"),
            (12, "afternoon"),
            (17, "afternoon"),
            (18, "evening"),
            (23, "evening"),
        ],
    )
    def test_get_part_of_day(self, hour: int | None, expected: str) -> None:
        assert get_part_of_day(hour) == expected

    @pytest.mark.parametrize("bad_hour", [-1, 24, True])
    def test_get_part_of_day_rejects_invalid_hours(self, bad_hour: Any) -> None:
        with pytest.raises(ValueError):
            get_part_of_day(bad_hour)

    def test_make_date_id(self) -> None:
        assert make_date_id("2026-04-19") == 20260419
        assert make_date_id("2026-04-19T12:30:00Z") == 20260419
        assert make_date_id(date(2026, 1, 5)) == 20260105
        assert make_date_id(datetime(2026, 12, 31, 23, 59)) == 20261231

        with pytest.raises(ValueError):
            make_date_id("2026-02-30")
        with pytest.raises(ValueError):
            make_date_id("2026")


class TestParseVisualCrossingPayload:
    def test_parses_full_payload(self, sample_visual_crossing_payload: dict[str, Any]) -> None:
        parsed = parse_visual_crossing_payload(sample_visual_crossing_payload)

        assert len(parsed["metadata"]) == 1
        meta = parsed["metadata"][0]
        assert meta["address"] == "Ho Chi Minh"
        assert meta["resolved_city"] == "Ho Chi Minh City"
        assert meta["resolved_country"] == "Vietnam"
        assert meta["latitude"] == 10.7769
        assert meta["longitude"] == 106.7009
        assert meta["timezone"] == "Asia/Ho_Chi_Minh"
        assert meta["tz_offset"] == 7.0

        assert len(parsed["daily"]) == 1
        daily = parsed["daily"][0]
        assert daily["date"] == "2026-04-19"
        assert daily["date_id"] == 20260419
        assert daily["conditions"] == "Rain"
        assert daily["icon"] == "rain"
        assert daily["description"] == "Partly cloudy with afternoon showers."
        assert daily["sunrise"] == "05:42:10"
        assert daily["sunset"] == "18:05:30"
        assert daily["temp"] == 30.5

        assert len(parsed["hourly"]) == 2
        h0, h1 = parsed["hourly"]
        assert h0["date_id"] == 20260419
        assert h0["time"] == "03:00:00"
        assert h0["hour"] == 3
        assert h0["part_of_day"] == "night"
        assert h0["snow"] is None
        assert h0["snowdepth"] is None
        assert h0["windgust"] is None

        assert h1["time"] == "14:00:00"
        assert h1["hour"] == 14
        assert h1["part_of_day"] == "afternoon"
        assert h1["conditions"] == "Rain"
        assert h1["uvindex"] is None

    def test_handles_empty_and_partial_payloads_safely(self) -> None:
        assert parse_visual_crossing_payload({}) == {
            "metadata": [],
            "daily": [],
            "hourly": [],
        }

        partial = {
            "resolvedAddress": "Singapore",
            "days": [
                {"datetime": "2026-04-19", "hours": None},
                "invalid-entry",
            ],
        }
        parsed = parse_visual_crossing_payload(partial)

        assert len(parsed["metadata"]) == 1
        assert parsed["metadata"][0]["resolved_city"] == "Singapore"
        assert parsed["metadata"][0]["resolved_country"] is None
        assert len(parsed["daily"]) == 1
        assert parsed["daily"][0]["temp"] is None
        assert parsed["hourly"] == []
