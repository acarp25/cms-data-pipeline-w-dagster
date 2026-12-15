import dagster as dg
import pytest
from dagster_duckdb import DuckDBResource

from pipelines.ingestion.cms import assets

PARTITION = "November-2025"
BASE = "https://www.cms.gov/files/zip/ma-enrollment-state"
SUFFIX = "-abridged-version-exclude-rows-10-or-less-enrollees.zip"
ALTERNATE_URL = f"{BASE}/county/contract-{PARTITION}{SUFFIX}"


def materialize(tmp_path, partition=PARTITION):
    with dg.DagsterInstance.ephemeral() as instance:
        instance.add_dynamic_partitions("cms_monthly_partitions", [partition])
        return dg.materialize(
            [assets.medicare_advantage_enrollment_by_state_county_contract],
            partition_key=partition,
            instance=instance,
            resources={"duckdb": DuckDBResource(database=str(tmp_path / "test.duckdb"))},
        )


def loaded_rows(tmp_path):
    with DuckDBResource(database=str(tmp_path / "test.duckdb")).get_connection() as conn:
        return conn.execute(
            'SELECT "Contract ID", Enrolled, partition_key '
            "FROM cms.medicare_advantage_enrollment_by_state_county_contract ORDER BY ALL"
        ).fetchall()


def test_manual_run_without_config_finds_alternate_url(tmp_path, fake_cms):
    fake_cms(ALTERNATE_URL)

    result = materialize(tmp_path)

    materialization = result.asset_materializations_for_node(
        "medicare_advantage_enrollment_by_state_county_contract"
    )[0]
    assert materialization.metadata["url"].value == ALTERNATE_URL
    assert loaded_rows(tmp_path) == [("H0104", 909, PARTITION)]


HEADER = "Contract ID,SSA Code,FIPS Code,Enrolled\n"
ORIGINAL = HEADER + "H0104,1000,1001,909\nH0154,1000,1001,1451\n"
ORIGINAL_ROWS = [("H0104", 909, PARTITION), ("H0154", 1451, PARTITION)]


def load(tmp_path, fake_cms, csv, partition=PARTITION):
    url = f"{BASE}-county-contract-{partition}{SUFFIX}"
    fake_cms(url, csv=csv)
    materialize(tmp_path, partition)


def test_reload_matches_the_revised_file(tmp_path, fake_cms):
    load(tmp_path, fake_cms, ORIGINAL, "October-2025")
    load(tmp_path, fake_cms, ORIGINAL)

    load(tmp_path, fake_cms, HEADER + "H0104,1000,1001,950\n")

    assert loaded_rows(tmp_path) == [
        ("H0104", 909, "October-2025"),
        ("H0104", 950, PARTITION),
        ("H0154", 1451, "October-2025"),
    ]


@pytest.mark.parametrize(
    "bad_csv",
    [
        HEADER,  # no rows
        "Contract ID,SSA Code,FIPS Code,Enrolled,Surprise\nH0104,1000,1001,950,x\n",
        "Contract ID,SSA Code,FIPS Code\nH0104,1000,1001\n",
    ],
    ids=["empty_file", "new_column", "missing_column"],
)
def test_failed_reload_keeps_the_loaded_month(tmp_path, fake_cms, bad_csv):
    load(tmp_path, fake_cms, ORIGINAL)

    with pytest.raises(Exception):
        load(tmp_path, fake_cms, bad_csv)

    assert loaded_rows(tmp_path) == ORIGINAL_ROWS
