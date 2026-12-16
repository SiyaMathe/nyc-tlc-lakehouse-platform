"""Bronze, Silver and Quarantine Delta tables.

Every write replaces exactly one partition (``write_deltalake(mode="overwrite",
predicate=...)``) in a single Delta commit, so:

* re-running a month is idempotent - the partition is swapped, never appended twice;
* a backfill of one month cannot touch any other month;
* every commit is a new table version, so any bad load can be rolled back (time travel).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
from deltalake import DeltaTable, WriterProperties, write_deltalake

from tlc_lakehouse.contracts import Contract
from tlc_lakehouse.db import fetch_one
from tlc_lakehouse.partitions import YearMonth
from tlc_lakehouse.sources import canonical_select

WRITER = WriterProperties(max_row_group_size=131_072, compression="ZSTD")


@dataclass(frozen=True)
class SilverStats:
    valid_rows: int
    quarantined_rows: int
    silver_version: int
    quarantine_version: int


def _replace_partition(uri: str, data: pa.Table, column: str, value: str) -> int:
    write_deltalake(
        uri,
        data,
        mode="overwrite",
        partition_by=[column],
        predicate=f"{column} = '{value}'",
        writer_properties=WRITER,
    )
    return DeltaTable(uri).version()


def write_bronze(
    con: duckdb.DuckDBPyConnection,
    uri: str,
    source: Path,
    ym: YearMonth,
    *,
    run_id: str,
    batch_id: str,
    source_sha256: str,
    ingested_at: datetime,
) -> tuple[int, int]:
    """Land the source file as-is (typed) with lineage columns. Returns (rows, version)."""
    table = con.sql(f"""
        SELECT src.*,
               '{ym}'            AS source_partition,
               '{source.name}'   AS source_file,
               '{source_sha256}' AS source_sha256,
               '{batch_id}'      AS batch_id,
               '{run_id}'        AS run_id,
               TIMESTAMP '{ingested_at:%Y-%m-%d %H:%M:%S}' AS ingested_at
        FROM ({canonical_select(con, source)}) src
    """).to_arrow_table()
    return table.num_rows, _replace_partition(uri, table, "source_partition", str(ym))


def read_partition(uri: str, column: str, ym: YearMonth) -> pa.Table:
    dataset = DeltaTable(uri).to_pyarrow_dataset()
    return dataset.to_table(filter=pa.compute.field(column) == str(ym))


def build_silver(
    con: duckdb.DuckDBPyConnection,
    bronze_uri: str,
    silver_uri: str,
    quarantine_uri: str,
    ym: YearMonth,
    contract: Contract,
    token_secret: str,
    quarantined_at: datetime,
) -> SilverStats:
    """Validate one Bronze partition; valid rows -> Silver, the rest -> Quarantine."""
    bronze = read_partition(bronze_uri, "source_partition", ym)  # noqa: F841 - used by DuckDB
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE _checked AS
        SELECT *, {contract.reasons_sql()} AS reasons FROM bronze
    """)
    # trip_key: deterministic per source row. trip_token: keyed hash - the only identifier
    # published to marts, so mart rows cannot be joined back to restricted Silver detail
    # without access to the secret.
    silver = (
        con.sql(
            """
        SELECT * EXCLUDE (reasons, source_file, source_sha256, source_row_number, run_id),
               left(sha256(source_sha256 || ':' || source_row_number), 32) AS trip_key,
               left(sha256($secret || '|' || left(sha256(source_sha256 || ':' || source_row_number), 32)), 32)
                   AS trip_token,
               strftime(pickup_at, '%Y-%m') AS pickup_year_month
        FROM _checked
        WHERE len(reasons) = 0
        ORDER BY pickup_at
    """,
            params={"secret": token_secret},
        )
        .to_arrow_table()
        .drop_columns(["source_partition"])
    )
    quarantine = con.sql(f"""
        SELECT * EXCLUDE (reasons), reasons,
               TIMESTAMP '{quarantined_at:%Y-%m-%d %H:%M:%S}' AS quarantined_at
        FROM _checked WHERE len(reasons) > 0
    """).to_arrow_table()
    con.execute("DROP TABLE _checked")

    silver_version = _replace_partition(silver_uri, silver, "pickup_year_month", str(ym))
    if quarantine.num_rows or DeltaTable.is_deltatable(quarantine_uri):
        quarantine_version = _replace_partition(quarantine_uri, quarantine, "source_partition", str(ym))
    else:
        quarantine_version = -1
    return SilverStats(silver.num_rows, quarantine.num_rows, silver_version, quarantine_version)


def layer_profile(con: duckdb.DuckDBPyConnection, uri: str, column: str, ym: YearMonth) -> dict[str, Any]:
    con.register("layer_profile_data", read_partition(uri, column, ym))
    try:
        row = fetch_one(
            con,
            """
            SELECT count(*), min(pickup_at), max(pickup_at), sum(total_amount), sum(fare_amount)
            FROM layer_profile_data
        """,
        )
    finally:
        con.unregister("layer_profile_data")
    return {
        "rows": row[0],
        "min_pickup": row[1],
        "max_pickup": row[2],
        "total_amount": row[3],
        "fare_amount": row[4],
    }
