"""Location catalog schema, validation, and lookup helpers."""

from __future__ import annotations

import os
import re
from collections.abc import Iterator, Sequence
from pathlib import Path
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

SLUG_PATTERN = re.compile(r"^[a-z0-9]+(?:-[a-z0-9]+)*$")
COUNTRY_CODE_PATTERN = re.compile(r"^[A-Z]{2}$")


class Location(BaseModel):
    """Validated geographic location definition from config/locations.yaml."""

    model_config = ConfigDict(frozen=True)

    slug: str = Field(min_length=1)
    name: str = Field(min_length=1)
    country: str = Field(min_length=1)
    country_code: str
    region: str = Field(min_length=1)
    climate_zone: str = Field(min_length=1)
    latitude: float = Field(ge=-90.0, le=90.0)
    longitude: float = Field(ge=-180.0, le=180.0)
    timezone: str
    tz_offset: float = Field(ge=-12.0, le=14.0)
    is_capital: bool

    @field_validator("slug")
    @classmethod
    def _validate_slug(cls, value: str) -> str:
        if not SLUG_PATTERN.match(value):
            raise ValueError(
                f"Location slug '{value}' must be kebab-case (lowercase alphanumeric and hyphens)."
            )
        return value

    @field_validator("country_code")
    @classmethod
    def _validate_country_code(cls, value: str) -> str:
        if not COUNTRY_CODE_PATTERN.match(value):
            raise ValueError(
                f"country_code '{value}' must be exactly 2 uppercase ASCII letters (ISO 3166-1)."
            )
        return value

    @field_validator("timezone")
    @classmethod
    def _validate_timezone(cls, value: str) -> str:
        if not value or not value.strip():
            raise ValueError("timezone must be a non-empty IANA timezone name.")
        try:
            ZoneInfo(value)
        except (ZoneInfoNotFoundError, KeyError, ValueError) as exc:
            raise ValueError(f"Invalid IANA timezone '{value}'.") from exc
        return value


class LocationCatalog(BaseModel):
    """Collection of validated locations guaranteeing unique slugs."""

    model_config = ConfigDict(frozen=True)

    locations: tuple[Location, ...] = Field(default_factory=tuple)

    @model_validator(mode="after")
    def _validate_unique_slugs(self) -> LocationCatalog:
        seen: set[str] = set()
        duplicates: list[str] = []
        for loc in self.locations:
            if loc.slug in seen:
                duplicates.append(loc.slug)
            seen.add(loc.slug)
        if duplicates:
            dup_list = ", ".join(sorted(set(duplicates)))
            raise ValueError(f"Duplicate location slugs found: {dup_list}")
        return self

    def __len__(self) -> int:
        return len(self.locations)

    def __iter__(self) -> Iterator[Location]:  # type: ignore[override]
        return iter(self.locations)

    def get_by_slug(self, slug: str) -> Location | None:
        """Return the matching location for a slug, or None if not found."""
        target = slug.strip().lower()
        for loc in self.locations:
            if loc.slug == target:
                return loc
        return None

    def filter_by_country(self, country_code: str) -> list[Location]:
        """Return all locations matching the given ISO-2 country code."""
        target = country_code.strip().upper()
        return [loc for loc in self.locations if loc.country_code == target]

    def filter_by_region(self, region: str) -> list[Location]:
        """Return all locations matching the given region name (case-insensitive)."""
        target = region.strip().lower()
        return [loc for loc in self.locations if loc.region.lower() == target]

    @classmethod
    def from_yaml(cls, path: Path | str | None = None) -> LocationCatalog:
        """Load and validate a LocationCatalog from a YAML file."""
        resolved = resolve_locations_path(path)
        if not resolved.is_file():
            raise FileNotFoundError(f"Locations config file not found: {resolved}")

        with resolved.open("r", encoding="utf-8") as fh:
            raw = yaml.safe_load(fh)

        if not isinstance(raw, dict) or "locations" not in raw:
            raise ValueError(
                f"Locations YAML at {resolved} must contain a top-level 'locations' key."
            )

        raw_locations = raw["locations"]
        if not isinstance(raw_locations, list):
            raise ValueError(f"'locations' in {resolved} must be a list of location objects.")

        return cls.model_validate({"locations": raw_locations})


def resolve_locations_path(path: Path | str | None = None) -> Path:
    """Resolve the locations YAML path from explicit argument, env var, or repo default."""
    if path is not None:
        return Path(path)

    env_path = os.getenv("LOCATIONS_CONFIG_PATH")
    if env_path and env_path.strip():
        return Path(env_path.strip())

    repo_default = Path(__file__).resolve().parents[2] / "config" / "locations.yaml"
    if repo_default.is_file():
        return repo_default

    cwd_candidate = Path.cwd() / "config" / "locations.yaml"
    if cwd_candidate.is_file():
        return cwd_candidate

    return repo_default


def load_locations(path: Path | str | None = None) -> list[Location]:
    """Load and validate all configured locations from YAML."""
    catalog = LocationCatalog.from_yaml(path)
    return list(catalog.locations)


def get_location_by_slug(
    slug: str,
    locations: Sequence[Location] | None = None,
) -> Location | None:
    """Find a location by slug from the provided sequence or default catalog."""
    items = load_locations() if locations is None else locations
    target = slug.strip().lower()
    for loc in items:
        if loc.slug == target:
            return loc
    return None


def filter_by_country(
    country_code: str,
    locations: Sequence[Location] | None = None,
) -> list[Location]:
    """Filter locations by ISO-2 country code (case-insensitive)."""
    items = load_locations() if locations is None else locations
    target = country_code.strip().upper()
    return [loc for loc in items if loc.country_code == target]


def filter_by_region(
    region: str,
    locations: Sequence[Location] | None = None,
) -> list[Location]:
    """Filter locations by region name (case-insensitive)."""
    items = load_locations() if locations is None else locations
    target = region.strip().lower()
    return [loc for loc in items if loc.region.lower() == target]
