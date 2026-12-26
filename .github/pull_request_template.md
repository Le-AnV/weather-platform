<!--
  PR title must follow Conventional Commits:
  <type>(<scope>): <imperative summary in lowercase, <= 72 chars>
  Example: feat(ingestion): implement open-meteo weather and air quality extractors
  Reference: docs/conventions/git-branching.md
-->

## 1. Context (Why)

<!-- Briefly describe why this change is needed, the problem being solved, or the technical goal of this PR. -->

- 

## 2. Key Changes (What)

<!-- List the main changes grouped by component (infra, core package, DAG, dbt, contracts, docs, etc.). -->

- 

## 3. How Tested

<!-- Check the verifications you ran and note the actual results (test counts, smoke tests, screenshots if applicable). -->

- [ ] `make lint` (`uv run ruff check .` & `uv run ruff format --check .`)
- [ ] `make test` (`uv run pytest -v`)
- [ ] `make validate-compose` (default & `--profile api`)
- [ ] `uv lock --check`
- [ ] Smoke test / manual verification on local stack *(if applicable — note details below)*
- [ ] `dbt parse` / `dbt test` / `sqlfluff lint` *(applicable once dbt models are introduced)*

**Verification Notes:**

- 

## 4. Data Contract / Schema / Breaking Changes Impact

<!-- Select one option and describe any migration steps or downstream impact (dbt, BI, API). -->

- [ ] **None** — no Data Contract, Database Schema, or Breaking Change impact.
- [ ] **Non-breaking change** (e.g. adding nullable columns, relaxing bounds, adding new tables or models).
- [ ] **Breaking change** *(must update `contracts/`, bump MAJOR version if applicable, use `!` / `BREAKING CHANGE:` in commit, and document the migration plan below)*.

**Migration / Impact Notes (if applicable):**

- 

## 5. Pre-Merge Checklist

- [ ] Branch name follows `<type>/<scope>-<short-kebab-description>` (no `phase-*`, `sprint-*`, or personal names).
- [ ] Commits follow **Conventional Commits** (`<type>(<scope>): <imperative summary>`) and are organized as atomic commits.
- [ ] No secrets, credentials (`.env`, API keys), or generated artifacts committed.
- [ ] Relevant documentation updated (`README.md`, `docs/`, `contracts/`) for any architecture, config, or contract change.
