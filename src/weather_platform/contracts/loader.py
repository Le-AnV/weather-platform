"""Pydantic v2 Data Contract models and YAML contract loaders."""

from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

SEMVER_PATTERN = re.compile(r"^\d+\.\d+\.\d+$")
VALID_LAYERS = ("bronze", "silver", "gold")

ContractLayer = Literal["bronze", "silver", "gold"]
ContractStatus = Literal["draft", "active", "deprecated"]
RuleSeverity = Literal["warn", "quarantine_row", "fail_pipeline"]
QuarantineAction = Literal["quarantine_row", "fail_pipeline"]


class BoundsSpec(BaseModel):
    """Inclusive lower/upper physical bounds for a numeric column."""

    model_config = ConfigDict(frozen=True)

    min: float | None = None
    max: float | None = None

    @model_validator(mode="after")
    def _validate_bounds_order(self) -> BoundsSpec:
        if self.min is not None and self.max is not None and self.min > self.max:
            raise ValueError(f"Invalid bounds: min ({self.min}) cannot exceed max ({self.max}).")
        return self


class ColumnSpec(BaseModel):
    """Declarative specification for a single contract column or payload field."""

    model_config = ConfigDict(frozen=True)

    name: str = Field(min_length=1)
    type: str = Field(min_length=1)
    nullable: bool = True
    allowed_values: list[Any] | None = None
    reference: str | None = None
    timezone: str | None = None
    unit: str | None = None
    bounds: BoundsSpec | None = None
    required_fields: list[str] | None = None
    expected_fields: list[str] | None = None
    description: str = ""


class ContractMetadata(BaseModel):
    """Contract identity, semantic version, layer, ownership, and lifecycle status."""

    model_config = ConfigDict(frozen=True)

    id: str = Field(min_length=1)
    version: str
    layer: ContractLayer
    dataset: str = Field(min_length=1)
    owner: str = Field(min_length=1)
    status: ContractStatus = "active"
    description: str = ""

    @field_validator("version")
    @classmethod
    def _validate_semver(cls, value: str) -> str:
        if not SEMVER_PATTERN.match(value):
            raise ValueError(f"Contract version '{value}' must follow SemVer (MAJOR.MINOR.PATCH).")
        return value


class StorageSpec(BaseModel):
    """Physical lakehouse storage and optional warehouse landing target."""

    model_config = ConfigDict(frozen=True)

    bucket: str = Field(min_length=1)
    format: str = Field(min_length=1)
    compression: str | None = None
    path_template: str = Field(min_length=1)
    warehouse_target: str | None = None


class QualityRuleSpec(BaseModel):
    """Declarative cross-column or dataset-level data quality invariant."""

    model_config = ConfigDict(frozen=True)

    name: str = Field(min_length=1)
    expression: str = Field(min_length=1)
    severity: RuleSeverity = "quarantine_row"
    description: str = ""


class SlaSpec(BaseModel):
    """Data freshness, completeness, and quarantine threshold commitments."""

    model_config = ConfigDict(frozen=True)

    freshness_hours: float = Field(gt=0)
    min_completeness_ratio: float = Field(ge=0.0, le=1.0)
    max_quarantine_ratio: float = Field(ge=0.0, le=1.0)


class QuarantineSpec(BaseModel):
    """Quarantine routing and audit policy for contract-violating records."""

    model_config = ConfigDict(frozen=True)

    bucket: str = Field(default="quarantine", min_length=1)
    path_template: str = Field(min_length=1)
    include_violation_reason: bool = True
    audit_table: str = Field(default="meta.pipeline_runs", min_length=1)
    action: QuarantineAction = "quarantine_row"


class EvolutionPolicySpec(BaseModel):
    """Schema evolution rules distinguishing non-breaking and breaking changes."""

    model_config = ConfigDict(frozen=True)

    non_breaking: list[str] = Field(default_factory=list)
    breaking: list[str] = Field(default_factory=list)
    breaking_change_process: str = ""


class DataContract(BaseModel):
    """Top-level declarative Data Contract parsed from YAML."""

    model_config = ConfigDict(frozen=True, populate_by_name=True)

    contract: ContractMetadata
    storage: StorageSpec
    primary_key: list[str] = Field(default_factory=list)
    columns: list[ColumnSpec] = Field(alias="schema")
    quality_rules: list[QualityRuleSpec] = Field(default_factory=list)
    sla: SlaSpec
    quarantine: QuarantineSpec
    evolution_policy: EvolutionPolicySpec

    @model_validator(mode="after")
    def _validate_columns_and_primary_key(self) -> DataContract:
        seen: set[str] = set()
        duplicates: list[str] = []
        for col in self.columns:
            if col.name in seen:
                duplicates.append(col.name)
            seen.add(col.name)
        if duplicates:
            dup_text = ", ".join(sorted(set(duplicates)))
            raise ValueError(f"Duplicate columns in contract '{self.contract.id}': {dup_text}")

        missing_pk = [pk for pk in self.primary_key if pk not in seen]
        if missing_pk:
            pk_text = ", ".join(missing_pk)
            raise ValueError(
                f"Primary key column(s) not declared in schema for '{self.contract.id}': {pk_text}"
            )
        return self

    @property
    def column_names(self) -> list[str]:
        """Return ordered schema column names."""
        return [col.name for col in self.columns]

    @property
    def rule_names(self) -> set[str]:
        """Return the set of quality rule identifiers."""
        return {rule.name for rule in self.quality_rules}

    def get_column(self, name: str) -> ColumnSpec | None:
        """Look up a column specification by exact name."""
        for col in self.columns:
            if col.name == name:
                return col
        return None


def resolve_contracts_dir(contracts_dir: Path | str | None = None) -> Path:
    """Resolve the contracts root directory from argument, env var, or repo default."""
    if contracts_dir is not None:
        return Path(contracts_dir)

    env_dir = os.getenv("CONTRACTS_DIR")
    if env_dir and env_dir.strip():
        return Path(env_dir.strip())

    repo_default = Path(__file__).resolve().parents[3] / "contracts"
    if repo_default.is_dir():
        return repo_default

    cwd_candidate = Path.cwd() / "contracts"
    if cwd_candidate.is_dir():
        return cwd_candidate

    return repo_default


def _normalize_layer(layer: str) -> str:
    cleaned = layer.strip().lower()
    if cleaned not in VALID_LAYERS:
        allowed = ", ".join(VALID_LAYERS)
        raise ValueError(f"Invalid contract layer '{layer}'. Expected one of: {allowed}.")
    return cleaned


def load_contract(
    layer: str,
    name: str,
    *,
    contracts_dir: Path | str | None = None,
) -> DataContract:
    """Load and validate a single YAML Data Contract by Medallion layer and dataset name."""
    normalized_layer = _normalize_layer(layer)
    cleaned_name = name.strip()
    if not cleaned_name:
        raise ValueError("Contract name must be a non-empty string.")
    filename = cleaned_name if cleaned_name.endswith(".yaml") else f"{cleaned_name}.yaml"

    root = resolve_contracts_dir(contracts_dir)
    path = root / normalized_layer / filename
    if not path.is_file():
        raise FileNotFoundError(f"Data contract file not found: {path}")

    with path.open("r", encoding="utf-8") as fh:
        raw = yaml.safe_load(fh)

    if not isinstance(raw, dict):
        raise ValueError(f"Data contract YAML at {path} must contain a top-level mapping.")

    contract = DataContract.model_validate(raw)
    if contract.contract.layer != normalized_layer:
        raise ValueError(
            f"Contract '{path}' declares layer '{contract.contract.layer}', "
            f"expected '{normalized_layer}'."
        )
    return contract


def load_all_contracts(
    *,
    layer: str | None = None,
    contracts_dir: Path | str | None = None,
) -> dict[str, DataContract]:
    """Load all YAML Data Contracts across all layers or a specific Medallion layer.

    Returns a dictionary keyed by ``"{layer}/{dataset_stem}"``.
    """
    root = resolve_contracts_dir(contracts_dir)
    layers = (_normalize_layer(layer),) if layer is not None else VALID_LAYERS

    contracts: dict[str, DataContract] = {}
    for current_layer in layers:
        layer_dir = root / current_layer
        if not layer_dir.is_dir():
            continue
        for yaml_path in sorted(layer_dir.glob("*.yaml")):
            key = f"{current_layer}/{yaml_path.stem}"
            contracts[key] = load_contract(
                current_layer,
                yaml_path.stem,
                contracts_dir=root,
            )
    return contracts
