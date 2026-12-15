from pathlib import Path
import io, requests, zipfile
import pandas as pd

import dagster as dg 
from dagster_duckdb import DuckDBResource

from ...utils import duckdb_utils as db_utils
from .urls import find_url

#monthly medicare advantage enrollment by state/county/contract
#https://www.cms.gov/data-research/statistics-trends-and-reports/medicare-advantagepart-d-contract-and-enrollment-data/monthly-ma-enrollment-state/county/contract

#set db and schema based on folder structure, (ingestion, cms)
DATABASE, SCHEMA = Path(__file__).parent.parent.name, Path(__file__).parent.name

# using dynamic partitions over fixed monthly partitions
# it's often the case that the new month of data is added irregularly 
# for the case of the 2025 gov shutdown, data was delayed 2 months
cms_monthly_partitions = dg.DynamicPartitionsDefinition(name="cms_monthly_partitions")

class cms_config(dg.Config):
    url: str | None = None  # looked up from the partition when not given

@dg.asset(
    group_name=DATABASE.upper(),
    description="Medicare Advantage Enrollment by State, County, and Contract",
    kinds={"CMS"},
    partitions_def=cms_monthly_partitions,
    pool="duckdb",  # DuckDB allows one writer; limit set in dagster.yaml
)
def medicare_advantage_enrollment_by_state_county_contract(context: dg.AssetExecutionContext, duckdb: DuckDBResource, config: cms_config):
    partition_key = context.partition_key
    # saved run configs may still use the {partition_key} placeholder
    url = config.url.replace("{partition_key}", partition_key) if config.url else find_url(partition_key, context.log)
    if not url:
        raise ValueError(f"No CMS file found for {partition_key}")
    context.log.info(f"Downloading data from {url}")
    response = requests.get(url, timeout=60)
    if response.status_code != 200:
        context.log.error(f"Failed to download data: HTTP {response.status_code}")
        raise ValueError(f"Failed to download data: HTTP {response.status_code}")

    # read in memory so concurrent runs share no files on disk
    with zipfile.ZipFile(io.BytesIO(response.content)) as zip_ref:
        csv_names = [f for f in zip_ref.namelist() if f.endswith(".csv")]
        if not csv_names:
            raise ValueError("No CSV file found in ZIP")
        with zip_ref.open(csv_names[0]) as csv_file:
            df = pd.read_csv(csv_file)

    #add partition_key to column
    df["partition_key"] = partition_key
    df["record_created_at"] = pd.Timestamp.now()
    num_rows = len(df) 

    context.log.info(f"Loading data into {SCHEMA}.medicare_advantage_enrollment_by_state_county_contract")
    table_name = f"medicare_advantage_enrollment_by_state_county_contract"
    db_utils.replace_partition_in_duckdb(context, duckdb, df, table_name, SCHEMA, "partition_key", partition_key)

    return dg.MaterializeResult(
        metadata={
            "table": dg.MetadataValue.text(f"{SCHEMA}.{table_name}"),
            "url": dg.MetadataValue.text(url),
            "num_rows": dg.MetadataValue.int(num_rows)
        }
    )
