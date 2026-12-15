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
