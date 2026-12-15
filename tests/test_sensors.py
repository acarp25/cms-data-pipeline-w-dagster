import dagster as dg

from pipelines.ingestion.cms import sensors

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
