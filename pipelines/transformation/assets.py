import os
from pathlib import Path

import dagster as dg
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, DbtProject, dbt_assets
from dbt.cli.main import dbtRunner

PROJECT_DIR = Path(__file__).parent

# dagster-dbt runs dbt from the project folder, so the relative default in profiles.yml would miss
os.environ.setdefault("CMS_DUCKDB_PATH", str(PROJECT_DIR.parents[1] / "data/duckdb/cms_data.duckdb"))

dbt_project = DbtProject(project_dir=PROJECT_DIR)
dbt_project.prepare_if_dev()  # rebuilds the manifest under `dagster dev`
if not dbt_project.manifest_path.exists():
    # a fresh clone has none, and without it the whole code location fails to load
    parsed = dbtRunner().invoke(["parse", "--project-dir", str(PROJECT_DIR), "--profiles-dir", str(PROJECT_DIR)])
    if not parsed.success:
        raise RuntimeError("dbt parse failed") from parsed.exception


class CmsDbtTranslator(DagsterDbtTranslator):
    def get_asset_key(self, dbt_resource_props):
        # point the dbt source at the asset that loads it
        if dbt_resource_props["resource_type"] == "source":
            return dg.AssetKey(dbt_resource_props["name"])
        return super().get_asset_key(dbt_resource_props)

    def get_group_name(self, dbt_resource_props):
        return "TRANSFORMATION"

    def get_automation_condition(self, dbt_resource_props):
        # a CMS month that was registered but never loaded must not block rebuilds
        return dg.AutomationCondition.eager().without(~dg.AutomationCondition.any_deps_missing())


@dbt_assets(
    manifest=dbt_project.manifest_path,
    dagster_dbt_translator=CmsDbtTranslator(),
    pool="duckdb",  # dbt writes to the same single-writer database file
)
def cms_dbt_assets(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()

