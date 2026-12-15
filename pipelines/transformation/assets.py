import os
from pathlib import Path

import dagster as dg
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, DbtProject, dbt_assets

PROJECT_DIR = Path(__file__).parent

# dagster-dbt runs dbt from the project folder, so the relative default in profiles.yml would miss
os.environ.setdefault("CMS_DUCKDB_PATH", str(PROJECT_DIR.parents[1] / "data/duckdb/cms_data.duckdb"))

dbt_project = DbtProject(project_dir=PROJECT_DIR)
dbt_project.prepare_if_dev()  # builds the manifest under `dagster dev`


class CmsDbtTranslator(DagsterDbtTranslator):
    def get_asset_key(self, dbt_resource_props):
        # point the dbt source at the asset that loads it
        if dbt_resource_props["resource_type"] == "source":
            return dg.AssetKey(dbt_resource_props["name"])
        return super().get_asset_key(dbt_resource_props)

    def get_group_name(self, dbt_resource_props):
        return "TRANSFORMATION"

    def get_automation_condition(self, dbt_resource_props):
        return dg.AutomationCondition.eager()


@dbt_assets(
    manifest=dbt_project.manifest_path,
    dagster_dbt_translator=CmsDbtTranslator(),
    pool="duckdb",  # dbt writes to the same single-writer database file
)
def cms_dbt_assets(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()

