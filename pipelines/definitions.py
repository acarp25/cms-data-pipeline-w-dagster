import sys
from pathlib import Path

import dagster as dg
from dagster_dbt import DbtCliResource
from dagster_duckdb import DuckDBResource

from .transformation.assets import PROJECT_DIR, cms_dbt_assets, dbt_project
from .ingestion.cms import assets as cms_assets, jobs as cms_jobs, sensors as cms_sensors

all_assets = [*dg.load_assets_from_modules([cms_assets]), cms_dbt_assets]

defs = dg.Definitions(
    assets=all_assets,
    jobs=[cms_jobs.cms_refresh],
    # schedules=[every_weekday_9am],
    sensors=[
        cms_sensors.medicare_advantage_enrollment_by_state_county_contract_sensor,
        # rebuilds the dbt models after a load; the default sensor is off
        dg.AutomationConditionSensorDefinition("rebuild_dbt_models", target=dg.AssetSelection.all(), default_status=dg.DefaultSensorStatus.RUNNING),
    ],
    resources={
        "dbt": DbtCliResource(
            project_dir=dbt_project,
            profiles_dir=PROJECT_DIR,
            # the dbt installed beside this Python, so no activated venv is needed
            dbt_executable=str(Path(sys.executable).parent / "dbt"),
        ),
        "duckdb": DuckDBResource(
            database="data/duckdb/cms_data.duckdb",
        ),
    }
)