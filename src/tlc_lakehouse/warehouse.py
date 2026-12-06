"""DuckDB warehouse: operational metadata (meta.*) and the lake views dbt reads (lake.*)."""

from __future__ import annotations

from pathlib import Path

import duckdb
from deltalake import DeltaTable

META_DDL = """
CREATE SCHEMA IF NOT EXISTS meta;
CREATE SCHEMA IF NOT EXISTS lake;
CREATE TABLE IF NOT EXISTS meta.pipeline_runs (
    run_id VARCHAR PRIMARY KEY, command VARCHAR, partition VARCHAR, status VARCHAR,
    started_at TIMESTAMP, finished_at TIMESTAMP, duration_s DOUBLE,
    batch_id VARCHAR, rows_source BIGINT, rows_bronze BIGINT, rows_silver BIGINT,
    rows_quarantined BIGINT, bronze_version BIGINT, silver_version BIGINT, error VARCHAR
);
CREATE TABLE IF NOT EXISTS meta.partition_watermarks (
    partition VARCHAR PRIMARY KEY, batch_id VARCHAR, source_sha256 VARCHAR,
    last_success_run_id VARCHAR, bronze_version BIGINT, silver_version BIGINT,
    rows_silver BIGINT, max_pickup_at TIMESTAMP, loaded_at TIMESTAMP
);
CREATE TABLE IF NOT EXISTS meta.check_results (
    run_id VARCHAR, partition VARCHAR, check_name VARCHAR, status VARCHAR,
    expected VARCHAR, actual VARCHAR, detail VARCHAR, checked_at TIMESTAMP
);
CREATE TABLE IF NOT EXISTS meta.alerts (
    run_id VARCHAR, severity VARCHAR, check_name VARCHAR, partition VARCHAR,
    message VARCHAR, raised_at TIMESTAMP
);
"""


def connect(path: Path) -> duckdb.DuckDBPyConnection:
    path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(path))
    con.execute(META_DDL)
    return con


def _file_list(uri: str) -> str | None:
    if not DeltaTable.is_deltatable(uri):
        return None
    files = [f.replace("file://", "") for f in DeltaTable(uri).file_uris()]
    return "[" + ", ".join(f"'{f}'" for f in files) + "]" if files else None


def register_lake(
    con: duckdb.DuckDBPyConnection, silver_uri: str, quarantine_uri: str, zones_csv: Path
) -> None:
    """Point lake.* views at the CURRENT Delta snapshot (so rollbacks are respected).

    Partition columns live in the directory names (hive layout), so DuckDB can prune whole
    months from the file list before opening any file.
    """
    for name, uri, part in (
        ("silver_trips", silver_uri, "pickup_year_month"),
        ("quarantine_trips", quarantine_uri, "source_partition"),
    ):
        files = _file_list(uri)
        if files:
            con.execute(f"""
                CREATE OR REPLACE VIEW lake.{name} AS
                SELECT * FROM read_parquet({files}, hive_partitioning = true,
                                           hive_types = {{'{part}': VARCHAR}})
            """)
    con.execute(f"""
        CREATE OR REPLACE TABLE lake.zones AS
        SELECT CAST(LocationID AS INTEGER) AS location_id, Borough AS borough, Zone AS zone,
               service_zone
        FROM read_csv('{zones_csv}', header = true)
    """)
