"""Unit tests for weather_platform.locations."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import yaml
from pydantic import ValidationError

from weather_platform.locations import (
    Location,
    LocationCatalog,
    filter_by_country,
    filter_by_region,
    get_location_by_slug,
    load_locations,
)


def _make_location_dict(**overrides: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "slug": "hanoi",
        "name": "Hanoi",
        "country": "Vietnam",
        "country_code": "VN",
        "region": "Red River Delta",
        "climate_zone": "Humid Subtropical",
        "latitude": 21.0285,
        "longitude": 105.8542,
        "timezone": "Asia/Ho_Chi_Minh",
        "tz_offset": 7.0,
        "is_capital": True,
    }
    base.update(overrides)
    return base


class TestLocationModelValidation:
    def test_valid_location(self) -> None:
        loc = Location(**_make_location_dict())
        assert loc.slug == "hanoi"
        assert loc.country_code == "VN"
        assert loc.is_capital is True

    @pytest.mark.parametrize(
        "bad_slug",
        ["Hanoi", "ho_chi_minh", "da nang", "-hanoi", "hanoi-", "ha--noi", ""],
    )
    def test_rejects_non_kebab_case_slug(self, bad_slug: str) -> None:
        with pytest.raises(ValidationError):
            Location(**_make_location_dict(slug=bad_slug))

    @pytest.mark.parametrize("bad_lat", [-90.1, 90.1, 120.0])
    def test_rejects_out_of_range_latitude(self, bad_lat: float) -> None:
        with pytest.raises(ValidationError):
            Location(**_make_location_dict(latitude=bad_lat))

    @pytest.mark.parametrize("bad_lon", [-180.1, 180.1, 250.0])
    def test_rejects_out_of_range_longitude(self, bad_lon: float) -> None:
        with pytest.raises(ValidationError):
            Location(**_make_location_dict(longitude=bad_lon))

    @pytest.mark.parametrize("bad_tz", ["Invalid/Timezone", "UTC+7", "Mars/Olympus", ""])
    def test_rejects_invalid_iana_timezone(self, bad_tz: str) -> None:
        with pytest.raises(ValidationError):
            Location(**_make_location_dict(timezone=bad_tz))

    @pytest.mark.parametrize("bad_code", ["vn", "VNM", "V", "12", ""])
    def test_rejects_invalid_country_code(self, bad_code: str) -> None:
        with pytest.raises(ValidationError):
            Location(**_make_location_dict(country_code=bad_code))


class TestLocationCatalogAndLoading:
    def test_rejects_duplicate_slugs(self, tmp_path: Path) -> None:
        yaml_file = tmp_path / "dup.yaml"
        yaml_file.write_text(
            yaml.safe_dump(
                {
                    "locations": [
                        _make_location_dict(slug="hanoi"),
                        _make_location_dict(slug="hanoi", name="Hanoi Duplicate"),
                    ]
                }
            ),
            encoding="utf-8",
        )

        with pytest.raises(ValidationError, match="Duplicate location slugs"):
            load_locations(yaml_file)

    def test_missing_file_raises_file_not_found(self, tmp_path: Path) -> None:
        with pytest.raises(FileNotFoundError):
            load_locations(tmp_path / "does_not_exist.yaml")

    def test_missing_top_level_key_raises_value_error(self, tmp_path: Path) -> None:
        bad_yaml = tmp_path / "bad.yaml"
        bad_yaml.write_text(yaml.safe_dump({"cities": []}), encoding="utf-8")

        with pytest.raises(ValueError, match="top-level 'locations'"):
            load_locations(bad_yaml)

    def test_env_var_overrides_default_path(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        custom_yaml = tmp_path / "custom_locations.yaml"
        custom_yaml.write_text(
            yaml.safe_dump(
                {
                    "locations": [
                        _make_location_dict(slug="hanoi"),
                        _make_location_dict(
                            slug="singapore",
                            name="Singapore",
                            country="Singapore",
                            country_code="SG",
                            region="ASEAN",
                            climate_zone="Tropical Rainforest",
                            latitude=1.3521,
                            longitude=103.8198,
                            timezone="Asia/Singapore",
                            tz_offset=8.0,
                            is_capital=True,
                        ),
                    ]
                }
            ),
            encoding="utf-8",
        )
        monkeypatch.setenv("LOCATIONS_CONFIG_PATH", str(custom_yaml))

        locations = load_locations()
        assert len(locations) == 2
        assert get_location_by_slug("singapore", locations) is not None
        assert get_location_by_slug("unknown", locations) is None
        assert [loc.slug for loc in filter_by_country("sg", locations)] == ["singapore"]
        assert [loc.slug for loc in filter_by_region("red river delta", locations)] == ["hanoi"]

        catalog = LocationCatalog.from_yaml()
        assert len(catalog) == 2
        assert catalog.get_by_slug("hanoi") is not None
        assert len(catalog.filter_by_country("VN")) == 1
        assert len(catalog.filter_by_region("ASEAN")) == 1

    def test_load_real_repo_locations_yaml_if_present(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        repo_locations = Path(__file__).resolve().parents[2] / "config" / "locations.yaml"
        if not repo_locations.is_file():
            pytest.skip("config/locations.yaml not present yet")

        monkeypatch.delenv("LOCATIONS_CONFIG_PATH", raising=False)
        locations = load_locations()

        assert len(locations) == 25
        vn_locations = filter_by_country("VN", locations)
        asean_non_vn = [loc for loc in locations if loc.country_code != "VN"]

        assert len(vn_locations) == 20
        assert len(asean_non_vn) == 5
        assert {loc.country_code for loc in asean_non_vn} == {"TH", "SG", "MY", "ID", "PH"}
        assert all(loc.is_capital for loc in asean_non_vn)
        assert get_location_by_slug("hanoi", locations) is not None
        assert get_location_by_slug("ho-chi-minh", locations) is not None
        assert get_location_by_slug("bangkok", locations) is not None
