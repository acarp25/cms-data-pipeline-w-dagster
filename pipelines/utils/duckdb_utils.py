from pathlib import Path
import tempfile, requests, zipfile
import pandas as pd

import dagster as dg 
from dagster_duckdb import DuckDBResource

def table_exists(duckdb: DuckDBResource, table_name: str, schema: str) -> bool:
    """
    Check if a table exists in the specified schema of the DuckDB database.

    Args:
        duckdb (DuckDBResource): The DuckDB resource to use for the connection.
        table_name (str): The name of the table to check.
        schema (str): The schema where the table resides.

    Returns:
        bool: True if the table exists, False otherwise.
    """
    full_table_name = f"{schema}.{table_name}"
    with duckdb.get_connection() as conn:
        result = conn.execute(f"""
            SELECT COUNT(*) 
            FROM duckdb_tables()
            WHERE schema_name = '{schema}' 
            AND table_name = '{table_name}';
        """).fetchone()
    return result[0] > 0

def load_dataframe_to_duckdb(context: dg.AssetExecutionContext, duckdb: DuckDBResource, df: pd.DataFrame, table_name: str, schema: str, overwrite: bool = False):
    """
    Load a pandas DataFrame into a DuckDB table within the specified schema.
    If the table does not exist, it will be created. If it exists, data will be appended.

    Args:
        context (dg.AssetExecutionContext): The Dagster asset execution context.
        duckdb (DuckDBResource): The DuckDB resource to use for the connection.
        df (pd.DataFrame): The DataFrame to load into DuckDB.
        table_name (str): The name of the table to load data into.
        schema (str): The schema where the table resides.
        overwrite (bool): If True, overwrite the existing table. Default is False (append).
    """
    full_table_name = f"{schema}.{table_name}"
    exists = table_exists(duckdb, table_name, schema)
    with duckdb.get_connection() as conn:
        if not exists:
            context.log.info(f"Table {full_table_name} does not exist. Creating table.")
            conn.execute(f"CREATE SCHEMA IF NOT EXISTS {schema};")
            conn.execute(f"CREATE TABLE {full_table_name} AS SELECT * FROM df;")
            return None

        if not overwrite:
            context.log.info(f"Table {full_table_name} exists. Appending data.")
            conn.execute(f"INSERT INTO {full_table_name} SELECT * FROM df;")
        else:
            context.log.info(f"Overwriting table {full_table_name}.")
            conn.execute(f"CREATE OR REPLACE TABLE {full_table_name} as SELECT * FROM df;")
    return None

def replace_partition_in_duckdb(context: dg.AssetExecutionContext, duckdb: DuckDBResource, df: pd.DataFrame, table_name: str, schema: str, partition_column: str, partition_value: str):
    """
    Replace one partition of a DuckDB table with the contents of a DataFrame.
    If the table does not exist, it will be created.

    Args:
        context (dg.AssetExecutionContext): The Dagster asset execution context.
        duckdb (DuckDBResource): The DuckDB resource to use for the connection.
        df (pd.DataFrame): The complete new contents of the partition.
        table_name (str): The name of the table to load data into.
        schema (str): The schema where the table resides.
        partition_column (str): Column that identifies the partition.
        partition_value (str): The partition being replaced.
    """
    # an empty frame would silently wipe the partition
    if df.empty:
        raise ValueError(f"No rows to load for {partition_value}")

    full_table_name = f"{schema}.{table_name}"
    exists = table_exists(duckdb, table_name, schema)
    with duckdb.get_connection() as conn:
        if not exists:
            context.log.info(f"Table {full_table_name} does not exist. Creating table.")
            conn.execute(f"CREATE SCHEMA IF NOT EXISTS {schema};")
            conn.execute(f"CREATE TABLE {full_table_name} AS SELECT * FROM df;")
            return None

        # BY NAME would load an absent column as NULL, and the old rows would be gone
        table_columns = [row[0] for row in conn.execute(f"DESCRIBE {full_table_name}").fetchall()]
        missing = [column for column in table_columns if column not in df.columns]
        if missing:
            raise ValueError(f"New data for {partition_value} is missing columns: {missing}")

        context.log.info(f"Replacing {partition_value} in {full_table_name}.")
        # delete and insert rather than MERGE, which keeps rows a revised file dropped
        conn.begin()
        try:
            conn.execute(f'DELETE FROM {full_table_name} WHERE "{partition_column}" = ?', [partition_value])
            conn.execute(f"INSERT INTO {full_table_name} BY NAME SELECT * FROM df;")
            conn.commit()
        except Exception:
            conn.rollback()
            raise
    return None
