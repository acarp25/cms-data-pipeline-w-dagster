# dbt Transformation Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a dbt project that turns the raw CMS enrollment table into a county-by-month history table and a latest-month table, rebuilt by Dagster after each month loads.

**Architecture:** A dbt project in `pipelines/transformation/` reads the raw DuckDB table as a source and builds a staging view and two tables in the `transformation` schema. `dagster-dbt` exposes the models as assets downstream of the existing CMS asset, and an eager automation condition rebuilds them after each load, in the existing `duckdb` pool.

**Tech Stack:** dbt-core and dbt-duckdb (installed), `dagster-dbt` 0.28.x (new), DuckDB, pytest.

**Spec:** `docs/superpowers/specs/2026-12-15-dbt-transformation-design.md`

## Global Constraints

- All work happens on branch `dbt-models` in `~/src/cms-data-pipeline-w-dagster`.
- Work directly on the real `data/duckdb/cms_data.duckdb` (the user chose this). dbt only writes to the new `transformation` schema and never changes the `cms` schema.
- Do not commit until the user has seen the diff and says so. Commit messages end with `Co-Authored-By: Claude Sonnet 5.5 <noreply@anthropic.com>`.
- Raw source: schema `cms`, table `medicare_advantage_enrollment_by_state_county_contract`, columns `County`, `State`, `Contract ID`, `Organization Name`, `Organization Type`, `Plan Type`, `SSA Code` (bigint), `FIPS Code` (bigint), `Enrolled` (bigint), `partition_key` (text such as `November-2025`), `record_created_at`.
- All dbt models in the one schema `transformation`; project name `cms`; models are full rebuilds (no incremental).
- Grain of the history table is `fips_code` and `report_month`; SSA code is not part of it.
- `dagster-dbt` must be `>=0.28,<0.29`.
- `enrollment_change_pct` is a decimal fraction: 0.5 means +50%.
- No queries, schema text or column names mention the 10-enrollee suppression.
- Keep tests few; none beyond those listed here.

## Review Focus

- A county that is missing a month (24 counties are): compared with its previous available month, not NULL and not a wrong row. Task 2 unit test.
- A county's first month: change and percentage are NULL. Task 2 unit test.
- A previous total of 0: percentage is NULL and the model doesn't fail on division by zero. Task 2 unit test.
- FIPS codes stored without their leading zero (65,340 of 688,279 raw rows have 4 digits): padded to 5 characters. Task 1 data test.
- The raw table not existing yet (fresh clone) or the latest month having fewer counties: the dbt assets must wait for the CMS asset, and the latest table still builds. Task 4 verification.

---

### Task 1: dbt project and staging view

**Files:**
- Create: `pipelines/transformation/dbt_project.yml`, `pipelines/transformation/profiles.yml`, `pipelines/transformation/models/staging/schema.yml`, `pipelines/transformation/models/staging/stg_cms__enrollment.sql`, `pipelines/transformation/tests/fips_code_is_five_characters.sql`
- Modify: `.gitignore` (add `pipelines/transformation/target/`, `pipelines/transformation/logs/`, `pipelines/transformation/dbt_packages/`)

**Interfaces:**
- Produces: view `transformation.stg_cms__enrollment` with columns `fips_code` (text, 5 characters), `ssa_code`, `state`, `county`, `contract_id`, `organization_name`, `organization_type`, `plan_type`, `enrolled` (bigint), `report_month` (date, first of the month). Tasks 2 and 3 select from it with `ref('stg_cms__enrollment')`.
- Produces: the dbt profile `cms` (target `dev`, DuckDB path from `CMS_DUCKDB_PATH`, default `data/duckdb/cms_data.duckdb`, schema `transformation`).

- [ ] **Step 1: Write the project config.** `profiles.yml` reads the path with `{{ env_var('CMS_DUCKDB_PATH', 'data/duckdb/cms_data.duckdb') }}`. `dbt_project.yml` sets name `cms`, profile `cms`, and the `models/staging` folder materialized as `view`, everything else as `table`. `schema.yml` declares source `cms` with the raw table, plus `not_null` tests on `fips_code` and `report_month` for the staging model.

- [ ] **Step 2: Write the failing data test** `tests/fips_code_is_five_characters.sql`: returns the rows of `ref('stg_cms__enrollment')` where `length(fips_code) <> 5`.

- [ ] **Step 3: Run it to see it fail.** From the repo root: `.venv/bin/dbt build --project-dir pipelines/transformation --profiles-dir pipelines/transformation`. Expected: error, the model `stg_cms__enrollment` does not exist.

- [ ] **Step 4: Implement `stg_cms__enrollment.sql`.** Select from the source, renaming each column to snake_case. `fips_code` is `lpad(cast("FIPS Code" as varchar), 5, '0')`. `report_month` is `cast(strptime(partition_key, '%B-%Y') as date)`.

- [ ] **Step 5: Run the build again.** Expected: model and all three tests pass. Then confirm the row count equals the raw table's (688,279 at the time of writing) and `min(report_month)` is 2024-01-01.

- [ ] **Step 6: Show the diff and, once the user approves, commit** as `feat: add dbt project with staging view`.

### Task 2: County enrollment history

**Files:**
- Create: `pipelines/transformation/models/marts/county_enrollment_history.sql`, `pipelines/transformation/models/marts/schema.yml`, `pipelines/transformation/tests/history_grain_is_unique.sql`

**Interfaces:**
- Consumes: `ref('stg_cms__enrollment')` (Task 1).
- Produces: table `transformation.county_enrollment_history`, one row per (`fips_code`, `report_month`), columns `fips_code`, `state`, `county`, `report_month`, `total_enrollment` (sum of `enrolled`), `previous_month` (date), `previous_total_enrollment`, `enrollment_change` (`total_enrollment - previous_total_enrollment`), `enrollment_change_pct` (`enrollment_change / previous_total_enrollment` as a plain decimal, no rounding and no multiplying by 100; NULL when the previous total is 0 or missing). Task 3 selects from it.

- [ ] **Step 1: Write the failing unit test** in `marts/schema.yml`, named `history_compares_with_previous_available_month`, on model `county_enrollment_history` with `given` input `ref('stg_cms__enrollment')` (columns `fips_code`, `state`, `county`, `report_month`, `enrolled`):

  | fips_code | state | county | report_month | enrolled |
  |---|---|---|---|---|
  | 01001 | AL | Autauga | 2025-01-01 | 60 |
  | 01001 | AL | Autauga | 2025-01-01 | 40 |
  | 01001 | AL | Autauga | 2025-03-01 | 150 |
  | 02002 | AK | Bethel | 2025-01-01 | 0 |
  | 02002 | AK | Bethel | 2025-02-01 | 10 |

  Expected rows (`fips_code`, `report_month`, `total_enrollment`, `previous_month`, `previous_total_enrollment`, `enrollment_change`, `enrollment_change_pct`):
  - 01001, 2025-01-01, 100, NULL, NULL, NULL, NULL
  - 01001, 2025-03-01, 150, 2025-01-01, 100, 50, 0.5 (February is skipped)
  - 02002, 2025-01-01, 0, NULL, NULL, NULL, NULL
  - 02002, 2025-02-01, 10, 2025-01-01, 0, 10, NULL

  Also add `not_null` tests on `fips_code` and `report_month` for the model. The dbt unit tests need dbt-core 1.8 or newer; check `dbt --version` and stop to tell the user if it is older.

- [ ] **Step 2: Write the failing data test** `tests/history_grain_is_unique.sql`: returns any (`fips_code`, `report_month`) with more than one row in the history table.

- [ ] **Step 3: Run `dbt build --select county_enrollment_history`** (same command pattern as Task 1). Expected: fails because the model does not exist.

- [ ] **Step 4: Implement `county_enrollment_history.sql`.** Aggregate staging to one row per `fips_code` and `report_month` (take `state` and `county` with `any_value`, since each FIPS code has one of each), then use `lag(report_month)` and `lag(total_enrollment)` over `partition by fips_code order by report_month`.

- [ ] **Step 5: Run the build again.** Expected: the unit test, the grain test and the not-null tests pass.

- [ ] **Step 6: Reconcile against the raw table.** With `python -I` and duckdb, compare per month `sum(total_enrollment)` in `transformation.county_enrollment_history` with `sum("Enrolled")` in the raw table grouped by `partition_key`. Expected: 14 months, zero mismatches. Also confirm every county's first month has a NULL `enrollment_change`.

- [ ] **Step 7: Show the diff and, once approved, commit** as `feat: add county enrollment history model`.

### Task 3: Latest-month table

**Files:**
- Create: `pipelines/transformation/models/marts/county_enrollment_latest.sql`, `pipelines/transformation/tests/latest_has_one_month.sql`

**Interfaces:**
- Consumes: `ref('county_enrollment_history')` (Task 2).
- Produces: table `transformation.county_enrollment_latest` with the same columns as the history table, containing only rows where `report_month` equals the maximum across all counties.

- [ ] **Step 1: Write the failing test** `tests/latest_has_one_month.sql`: returns a row when `count(distinct report_month)` in the latest table is not 1.

- [ ] **Step 2: Run `dbt build --select county_enrollment_latest`.** Expected: fails because the model does not exist.

- [ ] **Step 3: Implement `county_enrollment_latest.sql`.** Select all columns from the history model where `report_month = (select max(report_month) from ...)`.

- [ ] **Step 4: Run the full `dbt build`.** Expected: every model and test passes. Confirm the latest table's `report_month` is 2025-02-01 and its row count equals the history table's rows for that month.

- [ ] **Step 5: Show the diff and, once approved, commit** as `feat: add county enrollment latest model`.

### Task 4: Run dbt from Dagster

**Files:**
- Create: `pipelines/transformation/__init__.py`, `pipelines/transformation/assets.py`, `tests/test_transformation.py`
- Modify: `pyproject.toml` and `uv.lock` (via `uv add "dagster-dbt>=0.28,<0.29"`), `pipelines/definitions.py`, `README.md`

**Interfaces:**
- Consumes: the three dbt models (Tasks 1–3); the existing asset key `medicare_advantage_enrollment_by_state_county_contract`; the `duckdb` pool from `dagster.yaml`.
- Produces in `assets.py`: `dbt_project: DbtProject` (project dir `pipelines/transformation`, calls `prepare_if_dev()`); `class CmsDbtTranslator(DagsterDbtTranslator)` mapping the dbt source `cms.medicare_advantage_enrollment_by_state_county_contract` to that asset key and giving every model `AutomationCondition.eager()`; `cms_dbt_assets` (`@dbt_assets`, runs `dbt build` and streams events, in pool `duckdb`); `dbt_resource: DbtCliResource` (project dir and profiles dir both `pipelines/transformation`). Asset keys for the models are the model names, in a group named `TRANSFORMATION`.
- `definitions.py`: add `cms_dbt_assets` to the assets, `"dbt": dbt_resource` to resources, and an `AutomationConditionSensorDefinition` with `default_status=DefaultSensorStatus.RUNNING` targeting all assets.

- [ ] **Step 1: Write the failing test** `test_dbt_models_depend_on_the_cms_asset` in `tests/test_transformation.py`. Prepare the manifest first (`dbt_project.preparer.prepare(dbt_project)`; check the exact API in the installed version), then assert that in `defs.resolve_asset_graph()` the key `stg_cms__enrollment` has parent keys exactly `{AssetKey("medicare_advantage_enrollment_by_state_county_contract")}` and that `county_enrollment_latest` is downstream of `county_enrollment_history`.

- [ ] **Step 2: Run `.venv/bin/python -m pytest tests/test_transformation.py -q`.** Expected: fails (module `pipelines.transformation.assets` not found).

- [ ] **Step 3: Add the dependency** with the `uv add` command above, then run `.venv/bin/python -m pytest -q` to confirm the 7 existing tests still pass after the dagster patch upgrade (1.12.2 to 1.12.x).

- [ ] **Step 4: Implement `assets.py` and register everything in `definitions.py`** as in the Interfaces block. Check that `@dbt_assets` in the installed version accepts `pool="duckdb"`; if it doesn't, set the op tag `{"dagster/concurrency_key": "duckdb"}` instead. If dagster-dbt changes the working directory so the relative default DuckDB path breaks, pass an absolute path through `CMS_DUCKDB_PATH` set in `assets.py`. Add `__init__.py`.

- [ ] **Step 5: Run the full pytest suite and `dagster definitions validate -m pipelines.definitions`** (set `DAGSTER_HOME` to a temp directory first). Expected: 8 tests pass and validation succeeds.

- [ ] **Step 6: Verify end to end.** Run `dagster dev` from the repo root (set `DAGSTER_HOME` to a temp directory) and launch a materialization of one new CMS partition (for example `March-2025`, whose URL is found by the asset itself) through the GraphQL API. Expected: after it succeeds, a dbt run starts without anyone launching it, runs only after the CMS run finishes, and `county_enrollment_latest` then holds `2025-03-01`. If the eager condition does not fire for an unpartitioned asset downstream of a partitioned one, replace it with a `run_status_sensor` on the `cms_refresh` job that requests the dbt assets on success, and repeat this step. This loads that month into the real database, as intended.

- [ ] **Step 7: Update `README.md`** with the dbt layer: the two output tables, how to run `dbt build` by hand (the command from Task 1), and that Dagster rebuilds them after each month loads.

- [ ] **Step 8: Show the diff and, once approved, commit** as `feat: run dbt models from Dagster after each load`.
