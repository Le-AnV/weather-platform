"""Bronze payload and Silver Pandera/Polars contract validators."""

from __future__ import annotations

import math
from collections import Counter
from typing import Any

import pandera.polars as pa
import polars as pl
from pandera.errors import SchemaErrorReason, SchemaErrors
from pydantic import BaseModel, ConfigDict, Field

from weather_platform.contracts.loader import ColumnSpec, DataContract, load_contract
from weather_platform.locations import load_locations

CONTRACT_TYPE_TO_POLARS: dict[str, pl.DataType] = {
    "string": pl.String,
    "int16": pl.Int16,
    "int32": pl.Int32,
    "int64": pl.Int64,
    "float64": pl.Float64,
    "boolean": pl.Boolean,
    "date": pl.Date,
    "time": pl.Time,
    "timestamptz": pl.Datetime("us", "UTC"),
}

_SCHEMA_LEVEL_REASONS = frozenset(
    {
        SchemaErrorReason.COLUMN_NOT_IN_DATAFRAME,
        SchemaErrorReason.WRONG_DATATYPE,
        SchemaErrorReason.COLUMN_NOT_IN_SCHEMA,
        SchemaErrorReason.WRONG_FIELD_NAME,
    }
)


class ContractSchemaError(ValueError):
    """Raised when an empty or structurally incompatible DataFrame violates a Silver schema."""


class BronzeValidationResult(BaseModel):
    """Validation and schema-drift inspection result for a Bronze JSON payload."""

    model_config = ConfigDict(frozen=True)

    contract_name: str
    is_valid: bool
    errors: list[str] = Field(default_factory=list)
    drift_warnings: list[str] = Field(default_factory=list)
    missing_expected_fields: dict[str, list[str]] = Field(default_factory=dict)
    unexpected_fields: dict[str, list[str]] = Field(default_factory=dict)
    record_counts: dict[str, int] = Field(default_factory=dict)

    @property
    def has_schema_drift(self) -> bool:
        """Return True when upstream payload fields deviate from expected contract fields."""
        return bool(self.drift_warnings)


class SilverValidationResult(BaseModel):
    """Row-level Pandera validation outcome separating valid records from quarantined records."""

    model_config = ConfigDict(arbitrary_types_allowed=True, frozen=True)

    dataset: str
    valid_df: pl.DataFrame
    quarantined_rows: list[dict[str, Any]]
    violation_counts: dict[str, int]
    total_rows: int
    valid_rows: int
    quarantined_count: int
    quarantine_ratio: float
    sla_breached: bool


def unwrap_bronze_payload(
    raw_or_envelope: dict[str, Any],
) -> tuple[dict[str, Any], dict[str, Any] | None]:
    """Unwrap a Bronze ``{"_metadata", "payload"}`` envelope if present."""
    if (
        isinstance(raw_or_envelope, dict)
        and "_metadata" in raw_or_envelope
        and "payload" in raw_or_envelope
        and isinstance(raw_or_envelope["payload"], dict)
    ):
        raw_meta = raw_or_envelope.get("_metadata")
        metadata = raw_meta if isinstance(raw_meta, dict) else None
        return raw_or_envelope["payload"], metadata
    return raw_or_envelope, None


def _is_finite_number(value: Any) -> bool:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(float(value))
    )


def _validate_bronze_object_section(
    col: ColumnSpec,
    section: Any,
    errors: list[str],
    drift_warnings: list[str],
    missing_expected: dict[str, list[str]],
    unexpected: dict[str, list[str]],
    record_counts: dict[str, int],
) -> None:
    if not isinstance(section, dict):
        errors.append(f"Section '{col.name}' must be a JSON object, got {type(section).__name__}.")
        return

    req_fields = col.required_fields or []
    for req in req_fields:
        if req not in section or section[req] is None:
            errors.append(f"Section '{col.name}' is missing required field '{req}'.")
        elif not isinstance(section[req], list):
            errors.append(
                f"Section '{col.name}.{req}' must be a list, got {type(section[req]).__name__}."
            )

    axis_key = "time" if "time" in section and isinstance(section["time"], list) else None
    if axis_key is not None:
        expected_len = len(section[axis_key])
        record_counts[col.name] = expected_len
        for field_name, field_values in section.items():
            if not isinstance(field_values, list):
                errors.append(
                    f"Field '{col.name}.{field_name}' must be a list, "
                    f"got {type(field_values).__name__}."
                )
            elif len(field_values) != expected_len:
                errors.append(
                    f"Array length mismatch in '{col.name}': field '{field_name}' has "
                    f"{len(field_values)} items, expected {expected_len}."
                )

    if col.expected_fields:
        expected_set = set(col.expected_fields)
        actual_set = set(section.keys())
        missing = sorted(expected_set - actual_set)
        extra = sorted(actual_set - expected_set)
        if missing:
            missing_expected[col.name] = missing
            drift_warnings.append(
                f"Schema drift in '{col.name}': missing expected field(s): {', '.join(missing)}"
            )
        if extra:
            unexpected[col.name] = extra
            drift_warnings.append(
                f"Schema drift in '{col.name}': unexpected field(s): {', '.join(extra)}"
            )


def _validate_bronze_array_section(
    col: ColumnSpec,
    items: Any,
    errors: list[str],
    drift_warnings: list[str],
    missing_expected: dict[str, list[str]],
    unexpected: dict[str, list[str]],
    record_counts: dict[str, int],
) -> None:
    if not isinstance(items, list):
        errors.append(f"Section '{col.name}' must be a JSON array, got {type(items).__name__}.")
        return

    record_counts[col.name] = len(items)
    req_fields = col.required_fields or []
    observed_keys: set[str] = set()
    hourly_count = 0

    for idx, entry in enumerate(items):
        if not isinstance(entry, dict):
            errors.append(
                f"Element {col.name}[{idx}] must be a JSON object, got {type(entry).__name__}."
            )
            continue
        observed_keys.update(entry.keys())
        for req in req_fields:
            val = entry.get(req)
            if val is None or (isinstance(val, str) and not val.strip()):
                errors.append(f"Element {col.name}[{idx}] is missing required field '{req}'.")
        nested_hours = entry.get("hours")
        if isinstance(nested_hours, list):
            hourly_count += len(nested_hours)

    if hourly_count > 0:
        record_counts["hours"] = hourly_count

    if items and col.expected_fields:
        expected_set = set(col.expected_fields)
        missing = sorted(expected_set - observed_keys)
        extra = sorted(observed_keys - expected_set)
        if missing:
            missing_expected[col.name] = missing
            drift_warnings.append(
                f"Schema drift in '{col.name}': missing expected field(s): {', '.join(missing)}"
            )
        if extra:
            unexpected[col.name] = extra
            drift_warnings.append(
                f"Schema drift in '{col.name}': unexpected field(s): {', '.join(extra)}"
            )


def validate_bronze_payload(
    contract_name: str,
    raw_or_envelope: dict[str, Any],
    *,
    contract: DataContract | None = None,
) -> BronzeValidationResult:
    """Validate a raw Bronze API payload (or envelope) and detect upstream schema drift."""
    resolved_contract = contract if contract is not None else load_contract("bronze", contract_name)
    payload, _metadata = unwrap_bronze_payload(raw_or_envelope)

    errors: list[str] = []
    drift_warnings: list[str] = []
    missing_expected: dict[str, list[str]] = {}
    unexpected: dict[str, list[str]] = {}
    record_counts: dict[str, int] = {}

    if not isinstance(payload, dict) or not payload:
        errors.append("Bronze payload must be a non-empty JSON object.")
        return BronzeValidationResult(
            contract_name=resolved_contract.contract.dataset,
            is_valid=False,
            errors=errors,
        )

    for col in resolved_contract.columns:
        value = payload.get(col.name)
        if value is None:
            if not col.nullable:
                errors.append(f"Missing required top-level key '{col.name}'.")
            continue

        if col.type == "float64":
            if not _is_finite_number(value):
                errors.append(f"Top-level key '{col.name}' must be a finite number.")
            elif col.bounds is not None:
                numeric_val = float(value)
                if col.bounds.min is not None and numeric_val < col.bounds.min:
                    errors.append(
                        f"Top-level key '{col.name}' value {numeric_val} < min {col.bounds.min}."
                    )
                if col.bounds.max is not None and numeric_val > col.bounds.max:
                    errors.append(
                        f"Top-level key '{col.name}' value {numeric_val} > max {col.bounds.max}."
                    )
        elif col.type in {"int16", "int32", "int64"}:
            if not isinstance(value, int) or isinstance(value, bool):
                errors.append(f"Top-level key '{col.name}' must be an integer.")
        elif col.type == "string":
            if not isinstance(value, str) or not value.strip():
                errors.append(f"Top-level key '{col.name}' must be a non-empty string.")
        elif col.type == "object":
            _validate_bronze_object_section(
                col,
                value,
                errors,
                drift_warnings,
                missing_expected,
                unexpected,
                record_counts,
            )
        elif col.type == "array":
            _validate_bronze_array_section(
                col,
                value,
                errors,
                drift_warnings,
                missing_expected,
                unexpected,
                record_counts,
            )

    return BronzeValidationResult(
        contract_name=resolved_contract.contract.dataset,
        is_valid=len(errors) == 0,
        errors=errors,
        drift_warnings=drift_warnings,
        missing_expected_fields=missing_expected,
        unexpected_fields=unexpected,
        record_counts=record_counts,
    )


def _check_temp_range_consistency(data: pa.PolarsData) -> pl.LazyFrame:
    tol = 0.01
    return data.lazyframe.select(
        (
            pl.col("tempmin").is_null()
            | pl.col("temp").is_null()
            | (pl.col("tempmin") <= pl.col("temp") + tol)
        )
        & (
            pl.col("temp").is_null()
            | pl.col("tempmax").is_null()
            | (pl.col("temp") <= pl.col("tempmax") + tol)
        )
        & (
            pl.col("tempmin").is_null()
            | pl.col("tempmax").is_null()
            | (pl.col("tempmin") <= pl.col("tempmax") + tol)
        )
    )


def _check_precip_non_negative_rain(data: pa.PolarsData) -> pl.LazyFrame:
    tol = 0.01
    return data.lazyframe.select(
        pl.col("rain").is_null()
        | pl.col("precip").is_null()
        | (pl.col("rain") <= pl.col("precip") + tol)
    )


def _check_non_negative_lead_hours(data: pa.PolarsData) -> pl.LazyFrame:
    return data.lazyframe.select(pl.col("lead_hours").is_null() | (pl.col("lead_hours") >= 0))


_CROSS_COLUMN_CHECKS: dict[str, tuple[Any, str]] = {
    "temp_range_consistency": (
        _check_temp_range_consistency,
        "temp_range_consistency",
    ),
    "precip_non_negative_rain": (
        _check_precip_non_negative_rain,
        "precip_non_negative_rain",
    ),
    "non_negative_lead_hours": (
        _check_non_negative_lead_hours,
        "non_negative_lead_hours",
    ),
}


def build_empty_silver_dataframe(contract: DataContract) -> pl.DataFrame:
    """Create a typed 0-row Polars DataFrame matching a Silver DataContract schema."""
    schema_dict: dict[str, pl.DataType] = {}
    for col in contract.columns:
        dtype = CONTRACT_TYPE_TO_POLARS.get(col.type)
        if dtype is None:
            raise ValueError(f"Unsupported Silver contract column type '{col.type}'.")
        schema_dict[col.name] = dtype
    return pl.DataFrame(schema=schema_dict)


def build_pandera_schema(
    contract: DataContract,
    *,
    valid_slugs: set[str] | None = None,
) -> pa.DataFrameSchema:
    """Dynamically construct a Pandera Polars DataFrameSchema from a YAML Silver contract."""
    columns: dict[str, pa.Column] = {}
    resolved_slugs: list[str] | None = None

    for col in contract.columns:
        dtype = CONTRACT_TYPE_TO_POLARS.get(col.type)
        if dtype is None:
            raise ValueError(
                f"Unsupported Silver contract type '{col.type}' on column '{col.name}'."
            )

        checks: list[pa.Check] = []
        if col.allowed_values is not None:
            checks.append(
                pa.Check.isin(
                    col.allowed_values,
                    error=f"allowed_values({','.join(map(str, col.allowed_values))})",
                )
            )

        if col.reference and "locations.yaml" in col.reference:
            if resolved_slugs is None:
                slug_set = (
                    valid_slugs
                    if valid_slugs is not None
                    else {loc.slug for loc in load_locations()}
                )
                resolved_slugs = sorted(slug_set)
            checks.append(pa.Check.isin(resolved_slugs, error="valid_catalog_location"))

        if col.bounds is not None:
            low = col.bounds.min
            high = col.bounds.max
            if low is not None and high is not None:
                checks.append(
                    pa.Check.in_range(
                        low,
                        high,
                        include_min=True,
                        include_max=True,
                        error=f"bounds[{low},{high}]",
                    )
                )
            elif low is not None:
                checks.append(pa.Check.greater_than_or_equal_to(low, error=f"min_bound[{low}]"))
            elif high is not None:
                checks.append(pa.Check.less_than_or_equal_to(high, error=f"max_bound[{high}]"))

        columns[col.name] = pa.Column(
            dtype=dtype,
            nullable=col.nullable,
            checks=checks,
            required=True,
            coerce=False,
        )

    df_checks: list[pa.Check] = []
    for rule in contract.quality_rules:
        if rule.name in _CROSS_COLUMN_CHECKS:
            check_fn, label = _CROSS_COLUMN_CHECKS[rule.name]
            df_checks.append(pa.Check(check_fn, name=rule.name, error=label))

    return pa.DataFrameSchema(
        columns=columns,
        checks=df_checks,
        strict=False,
        coerce=False,
    )


def deduplicate_by_primary_key(df: pl.DataFrame, contract: DataContract) -> pl.DataFrame:
    """Deduplicate a Silver DataFrame on its contract primary key keeping the latest record."""
    ordered_cols = contract.column_names
    if df.height == 0:
        return df.select(ordered_cols)

    pk = contract.primary_key
    if not pk:
        return df.select(ordered_cols)

    working = df.select(ordered_cols).with_row_index(name="_row_order")
    sort_cols = ["ingested_at", "_row_order"] if "ingested_at" in ordered_cols else ["_row_order"]
    deduped = (
        working.sort(sort_cols)
        .unique(subset=pk, keep="last", maintain_order=False)
        .drop("_row_order")
        .sort(pk)
    )
    return deduped


def _extract_schema_level_reasons(exc: SchemaErrors) -> list[str]:
    reasons: list[str] = []
    seen: set[str] = set()
    for err in exc.schema_errors:
        if err.reason_code in _SCHEMA_LEVEL_REASONS:
            col_name = getattr(err.schema, "name", None)
            if err.reason_code == SchemaErrorReason.COLUMN_NOT_IN_DATAFRAME:
                missing_col = str(err.failure_cases)
                if isinstance(err.failure_cases, pl.DataFrame) and err.failure_cases.height > 0:
                    missing_col = str(err.failure_cases.row(0)[0])
                reason = f"schema:missing_column:{missing_col}"
            elif err.reason_code == SchemaErrorReason.WRONG_DATATYPE:
                reason = f"schema:wrong_dtype:{col_name}:{err.check}"
            else:
                reason = f"schema:{err.reason_code.value}:{col_name or err.check}"
            if reason not in seen:
                seen.add(reason)
                reasons.append(reason)
    return reasons


def validate_silver_dataframe(
    dataset: str,
    df: pl.DataFrame,
    *,
    valid_slugs: set[str] | None = None,
    contract: DataContract | None = None,
) -> SilverValidationResult:
    """Validate a Polars DataFrame against its Silver YAML contract via Pandera.

    Splits passing rows from contract-violating rows, attaches per-row violation reasons,
    deduplicates passing rows by primary key (keeping the newest record), and evaluates
    the contract's ``max_quarantine_ratio`` SLA threshold.
    """
    resolved_contract = contract if contract is not None else load_contract("silver", dataset)
    schema = build_pandera_schema(resolved_contract, valid_slugs=valid_slugs)
    total_rows = df.height

    try:
        schema.validate(df, lazy=True)
    except SchemaErrors as exc:
        schema_reasons = _extract_schema_level_reasons(exc)
        if schema_reasons:
            if total_rows == 0:
                raise ContractSchemaError(
                    f"Empty DataFrame violates Silver contract '{resolved_contract.contract.id}': "
                    f"{'; '.join(schema_reasons)}"
                ) from exc

            quarantined_rows = [
                {**row, "violation_reasons": list(schema_reasons)} for row in df.to_dicts()
            ]
            violation_counts = {reason: total_rows for reason in schema_reasons}
            quarantine_ratio = 1.0
            sla_breached = quarantine_ratio > resolved_contract.sla.max_quarantine_ratio
            return SilverValidationResult(
                dataset=resolved_contract.contract.dataset,
                valid_df=build_empty_silver_dataframe(resolved_contract),
                quarantined_rows=quarantined_rows,
                violation_counts=violation_counts,
                total_rows=total_rows,
                valid_rows=0,
                quarantined_count=total_rows,
                quarantine_ratio=quarantine_ratio,
                sla_breached=sla_breached,
            )

        failure_cases = exc.failure_cases
        row_reasons: dict[int, list[str]] = {}

        if isinstance(failure_cases, pl.DataFrame) and failure_cases.height > 0:
            for case in failure_cases.to_dicts():
                idx = case.get("index")
                if idx is None:
                    continue
                row_idx = int(idx)
                col_name = case.get("column")
                check_label = str(case.get("check") or "validation_error")
                reason = f"{col_name}:{check_label}" if col_name else check_label
                reasons_list = row_reasons.setdefault(row_idx, [])
                if reason not in reasons_list:
                    reasons_list.append(reason)

        bad_indices = sorted(row_reasons.keys())
        bad_index_set = set(bad_indices)
        violation_counter: Counter[str] = Counter()

        quarantined_rows = []
        for idx in bad_indices:
            reasons_sorted = sorted(row_reasons[idx])
            for reason in reasons_sorted:
                violation_counter[reason] += 1
            row_dict = df.row(idx, named=True)
            row_dict["violation_reasons"] = reasons_sorted
            quarantined_rows.append(row_dict)

        valid_raw = (
            df.with_row_index(name="_val_idx")
            .filter(~pl.col("_val_idx").is_in(bad_indices))
            .drop("_val_idx")
        )
        valid_df = deduplicate_by_primary_key(valid_raw, resolved_contract)
        quarantined_count = len(bad_index_set)
        quarantine_ratio = (quarantined_count / total_rows) if total_rows > 0 else 0.0
        sla_breached = quarantine_ratio > resolved_contract.sla.max_quarantine_ratio

        return SilverValidationResult(
            dataset=resolved_contract.contract.dataset,
            valid_df=valid_df,
            quarantined_rows=quarantined_rows,
            violation_counts=dict(sorted(violation_counter.items())),
            total_rows=total_rows,
            valid_rows=valid_df.height,
            quarantined_count=quarantined_count,
            quarantine_ratio=quarantine_ratio,
            sla_breached=sla_breached,
        )

    valid_df = deduplicate_by_primary_key(df, resolved_contract)
    return SilverValidationResult(
        dataset=resolved_contract.contract.dataset,
        valid_df=valid_df,
        quarantined_rows=[],
        violation_counts={},
        total_rows=total_rows,
        valid_rows=valid_df.height,
        quarantined_count=0,
        quarantine_ratio=0.0,
        sla_breached=False,
    )
