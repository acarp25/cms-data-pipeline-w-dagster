import shutil
import subprocess
import sys

import dagster as dg
import pytest
from dagster import AssetKey
from dbt.cli.main import dbtRunner

CMS_ASSET = AssetKey("medicare_advantage_enrollment_by_state_county_contract")


@pytest.fixture(scope="module")
def defs():
    # the dbt assets are built from the manifest, which is not committed
    project_dir = "pipelines/transformation"
    dbtRunner().invoke(["parse", "--project-dir", project_dir, "--profiles-dir", project_dir])
    from pipelines.definitions import defs

    return defs


def test_dbt_models_depend_on_the_cms_asset(defs):
    graph = defs.resolve_asset_graph()

    assert graph.get(AssetKey("stg_cms__enrollment")).parent_keys == {CMS_ASSET}
    assert AssetKey("county_enrollment_history") in graph.get(AssetKey("county_enrollment_latest")).parent_keys


def test_definitions_load_without_a_prebuilt_manifest():
    shutil.rmtree("pipelines/transformation/target", ignore_errors=True)

    result = subprocess.run([sys.executable, "-c", "import pipelines.definitions"], capture_output=True, text=True)

    assert result.returncode == 0, result.stderr[-500:]


def test_dbt_rebuilds_even_when_another_month_never_loaded(defs):
    cms_asset = defs.resolve_asset_graph().get(CMS_ASSET)
    assets = [cms_asset.assets_def, defs.resolve_assets_def(AssetKey("stg_cms__enrollment"))]
    with dg.DagsterInstance.ephemeral() as instance:
        instance.add_dynamic_partitions("cms_monthly_partitions", ["January-2025", "March-2025"])

        def load_january():
            instance.report_runless_asset_event(dg.AssetMaterialization(CMS_ASSET, partition="January-2025"))

        load_january()
        first = dg.evaluate_automation_conditions(defs=assets, instance=instance)
        load_january()
        second = dg.evaluate_automation_conditions(defs=assets, instance=instance, cursor=first.cursor)

    assert second.total_requested > 0
