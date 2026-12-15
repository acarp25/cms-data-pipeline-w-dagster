from pathlib import Path
from types import SimpleNamespace

import dagster as dg
from dagster_duckdb import DuckDBResource

from pipelines.ingestion.cms import assets

PARTITION = "November-2025"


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


def test_run_leaves_other_runs_files_alone(tmp_path, monkeypatch, cms_zip):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(
        assets.requests, "get",
        lambda url, **kwargs: SimpleNamespace(status_code=200, content=cms_zip),
    )
    other_run_file = Path("data/temp/other_run.csv")
    other_run_file.parent.mkdir(parents=True)
    other_run_file.write_text("in progress")

    assert materialize(tmp_path).success
    assert other_run_file.exists()
    assert loaded_rows(tmp_path) == [("H0104", 909, PARTITION)]
