import dagster as dg

from pipelines.ingestion.cms import sensors
from pipelines.ingestion.cms.urls import find_url

URL = (
    "https://www.cms.gov/files/zip/ma-enrollment-state/county/"
    "contract-January-2024-abridged-version-exclude-rows-10-or-less-enrollees.zip"
)


def evaluate():
    with dg.DagsterInstance.ephemeral() as instance:
        context = dg.build_sensor_context(instance=instance)
        sensor = sensors.medicare_advantage_enrollment_by_state_county_contract_sensor
        return sensor(context), context.cursor


def test_sensor_requests_run_with_the_url_it_found(fake_cms):
    fake_cms(URL)

    result, cursor = evaluate()

    request = result.run_requests[0]
    op_config = request.run_config["ops"]["medicare_advantage_enrollment_by_state_county_contract"]
    assert (request.partition_key, op_config["config"]["url"], cursor) == ("January-2024", URL, "January-2024")


def test_sensor_skips_unpublished_month(fake_cms):
    fake_cms()

    result, cursor = evaluate()

    assert isinstance(result, dg.SkipReason)
    assert cursor is None


def test_every_published_name_pattern_is_tried(fake_cms):
    # September-2026 is published without the "-enrollees" ending
    url = (
        "https://www.cms.gov/files/zip/ma-enrollment-state-county-contract-"
        "September-2026-abridged-version-exclude-rows-10-or-less.zip"
    )
    fake_cms(url)

    assert find_url("September-2026", dg.get_dagster_logger()) == url
