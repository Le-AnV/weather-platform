# Delivery Milestones Documentation

This directory stores the **per-milestone technical delivery reports** for `weather-platform`. Each milestone document serves as an engineering decision log, technical specification, and verification record for a completed delivery phase.

---

## 1. Naming & Maintenance Convention

Files in this directory follow a strict, chronologically sortable, capability-oriented naming pattern:

```text
docs/milestones/<NN>-<capability-slug>.md
```

- **`<NN>`**: Zero-padded two-digit sequence number (`01`, `02`, `03`, ...) matching the platform roadmap order.
- **`<capability-slug>`**: Lowercase `kebab-case` summary of the engineering capability delivered (never vague names like `phase-1.md` or `update.md`).
- **Language**: Written in **English** for engineering clarity, portfolio/CV readability, and alignment with code, commits, and Pull Requests.
- **Update policy**: Create or finalize a milestone document as part of closing that milestone (or in a dedicated `docs(milestones): ...` commit) and update the registry table below.

---

## 2. Milestone Registry

| # | Milestone Document | Capability Focus | Status | Key PRs |
|---|---|---|---|---|
| 01 | [01-platform-foundation.md](./01-platform-foundation.md) | Enterprise repo layout, `uv` tooling, core Python package, Docker Compose stack (PostgreSQL 16, MinIO, Airflow 2.10.5), database DDL, healthcheck DAG, and governance docs | **Completed** | [#1](https://github.com/Le-AnV/weather-platform/pull/1), [#2](https://github.com/Le-AnV/weather-platform/pull/2) |
| 02 | [02-ingestion-lakehouse-backfill.md](./02-ingestion-lakehouse-backfill.md) | Multi-source Open-Meteo & Visual Crossing ingestion, YAML Data Contracts, Pandera/Polars Silver Parquet gate, Quarantine routing, idempotent `raw.*` loader, DuckDB analytics, and resumable 2-year backfill CLI | **Completed** | [#4](https://github.com/Le-AnV/weather-platform/pull/4) |
| 03 | [03-orchestration-and-dbt-marts.md](./03-orchestration-and-dbt-marts.md) | Airflow Dynamic Task Mapping & Datasets, `dbt-core` (`staging` → `intermediate` → `marts`), SCD Type 2 snapshots, analytical marts, Gold contracts, and `astronomer-cosmos` | **Implemented (Pending PR)** | — |
| 04 | `04-serving-bi-and-api.md` | BI analytics dashboards (Metabase / Superset) connected to `marts.*` and modernized REST API serving layer | Planned | — |
| 05 | `05-observability-ci-and-packaging.md` | GitHub Actions CI (`ruff`, `pytest`, `sqlfluff`, `dbt`), Elementary Data observability, alerting, benchmarks, and portfolio packaging | Planned | — |

---

## 3. Standard Milestone Document Template

Every milestone document under `docs/milestones/` must include the following sections to keep documentation consistent and maintainable:

1. **Header Metadata** — Milestone ID, status, merged PRs/commits, scope summary, and target stack.
2. **Purpose & Objectives** — Why this milestone exists and its concrete engineering goals.
3. **Problems Solved** — Explicit gap analysis mapping legacy pain points or platform risks to concrete engineering solutions.
4. **What Was Delivered** — Structured inventory of code, infrastructure, schemas, DAGs, contracts, and documentation built in this milestone.
5. **Architecture & Data Design** — Diagrams (Mermaid), storage paths, database schemas/ERDs, or pipeline contracts introduced or modified.
6. **Verification & Evidence** — Exact commands executed (`uv`, `make`, `pytest`, Docker smoke tests, `dbt`, etc.) and observed results.
7. **Key Engineering Decisions & Operational Fixes** — Trade-offs, constraints encountered, and workarounds codified into the codebase.
8. **Known Limitations & Handoff** — Deferred items and exact entry criteria for the next milestone.

---

## Related Documentation

- [Project Overview & Architecture (Vietnamese)](../project-overview.md)
- [Git Branching, Commit & PR Conventions](../conventions/git-branching.md)
- [Data Contracts Guide](../../contracts/README.md)
