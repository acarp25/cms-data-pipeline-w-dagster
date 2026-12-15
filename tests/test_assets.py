from pathlib import Path

import dagster as dg
import pytest
from dagster_duckdb import DuckDBResource

from pipelines.ingestion.cms import assets

PARTITION = "November-2025"
BASE = "https://www.cms.gov/files/zip/ma-enrollment-state"
SUFFIX = "-abridged-version-exclude-rows-10-or-less-enrollees.zip"
PRIMARY_URL = f"{BASE}-county-contract-{PARTITION}{SUFFIX}"
ALTERNATE_URL = f"{BASE}/county/contract-{PARTITION}{SUFFIX}"


def materialize(tmp_path):
    with dg.DagsterInstance.ephemeral() as instance:
        instance.add_dynamic_partitions("cms_monthly_partitions", [PARTITION])
        return dg.materialize(
            [assets.medicare_advantage_enrollment_by_state_county_contract],
            partition_key=PARTITION,
            instance=instance,
            resources={"duckdb": DuckDBResource(database=str(tmp_path / "test.duckdb"))},
        )


def loaded_rows(tmp_path):
    with DuckDBResource(database=str(tmp_path / "test.duckdb")).get_connection() as conn:
        return conn.execute(
            'SELECT "Contract ID", Enrolled, partition_key '
            "FROM cms.medicare_advantage_enrollment_by_state_county_contract"
        ).fetchall()


def test_run_leaves_other_runs_files_alone(tmp_path, monkeypatch, fake_cms):
    monkeypatch.chdir(tmp_path)
    fake_cms(PRIMARY_URL)
    other_run_file = Path("data/temp/other_run.csv")
    other_run_file.parent.mkdir(parents=True)
    other_run_file.write_text("in progress")

    assert materialize(tmp_path).success
    assert other_run_file.exists()
    assert loaded_rows(tmp_path) == [("H0104", 909, PARTITION)]


def test_manual_run_without_config_finds_alternate_url(tmp_path, fake_cms):
    fake_cms(ALTERNATE_URL)

    result = materialize(tmp_path)

    materialization = result.asset_materializations_for_node(
        "medicare_advantage_enrollment_by_state_county_contract"
    )[0]
    assert materialization.metadata["url"].value == ALTERNATE_URL
    assert loaded_rows(tmp_path) == [("H0104", 909, PARTITION)]


def test_manual_run_for_unpublished_month_names_the_month(tmp_path, fake_cms):
    fake_cms()

    with pytest.raises(ValueError, match=f"No CMS file found for {PARTITION}"):
        materialize(tmp_path)
