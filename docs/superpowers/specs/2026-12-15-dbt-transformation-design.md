# dbt models for CMS enrollment — design

## Intent
Turn the raw `cms.medicare_advantage_enrollment_by_state_county_contract` table into two analysis-ready tables: a history of each county's enrollment by month, with month-over-month change, and a "latest" table showing the newest month. Dagster runs the dbt models after each month loads.

## Goals
- `county_enrollment_history`: one row per county and month with total enrollment and month-over-month change.
- `county_enrollment_latest`: the newest month's rows from the history table.
- A dbt project in `pipelines/transformation/`, built by Dagster as assets downstream of the CMS asset.
- Full rebuilds on every run.

## Non-goals
- Incremental models.
- Rollups other than county (state, organization, plan type).
- Documenting that CMS suppresses rows of 10 or fewer enrollees; the user doesn't want it in queries or schema.
- CI, hosted dbt docs, changes to the raw load.

## Approaches considered
1. Plain dbt run by hand: least setup, but nothing connects it to the pipeline.
2. **dbt run by Dagster with full rebuilds (chosen by the user):** `dagster-dbt` shows the models as assets after the CMS asset, and rebuilds follow each load.
3. Incremental models: skipped, because a rebuild of about 700k rows takes seconds and incremental models must handle CMS revising old months.

## Models (all in one dbt schema, `transformation`; my call)
- `stg_cms__enrollment` (view): reads the raw table; snake_case columns; `fips_code` zero-padded to 5 characters (`1001` becomes `01001`); `report_month` as a date parsed from `partition_key` (`November-2025` becomes 2025-11-01).
- `county_enrollment_history` (table): grain is `fips_code` and `report_month`. Columns: `fips_code`, `state`, `county`, `report_month`, `total_enrollment`, `previous_month`, `previous_total_enrollment`, `enrollment_change`, `enrollment_change_pct`.
  - Group by `fips_code` only. In the current data every FIPS code has one state and one county name, but one has two SSA codes, so SSA code is not part of the grain.
  - `total_enrollment` is the sum of `enrolled` across contracts.
  - `previous_*` use `lag()` over each county's months, ordered by `report_month`. **A skipped month is fine:** the comparison is against the county's previous month that has data. The first month has NULLs.
  - `enrollment_change_pct` is NULL when the previous total is 0 or missing.
- `county_enrollment_latest` (table): rows from the history table where `report_month` is the maximum across all counties. A county with no data that month is absent. Same columns.

## Project layout
- `pipelines/transformation/`: `dbt_project.yml`, `profiles.yml` and `models/` with `staging/` and `marts/`, plus a `schema.yml` that declares the raw table as a source.
- DuckDB path comes from an environment variable that defaults to `data/duckdb/cms_data.duckdb` (relative to the repo root, where Dagster runs).
- `.gitignore`: `target/`, `logs/`, `dbt_packages/`.

## Dagster integration
- Add `dagster-dbt`. **Use 0.28.x:** the latest 0.29.x forces dagster 1.13, while 0.28.x only moves dagster from 1.12.2 to 1.12.22. Both bump `dagster-pipes`.
- `@dbt_assets` for the project. The source table maps to the existing asset key `medicare_advantage_enrollment_by_state_county_contract`, so the lineage connects.
- The dbt assets are unpartitioned and the CMS asset is partitioned, so they can't share the `cms_refresh` job. The builder chooses how to trigger a rebuild after each successful load: preferably `AutomationCondition.eager()`, otherwise a run-status sensor on `cms_refresh`.
- The dbt assets belong to the existing `duckdb` pool, because dbt writes to the same single-writer database file.
- Register in `pipelines/definitions.py`; add a `DbtCliResource`.

## Tests
Keep them few. dbt tests: `fips_code` and `report_month` not null, the history grain unique, and `county_enrollment_latest` containing exactly one `report_month`. Check on a copy of the real database that total enrollment in each month matches the raw table and that month-over-month change reconciles.

## Left to the builder
Exact dbt tests syntax, dbt-duckdb version-specific config, the trigger mechanism above, whether the manifest is built at `dagster dev` time or committed, README additions.
