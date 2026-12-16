"""Time-travel recovery: inspect history, query as of a version, roll back a bad load.

Rollback uses Delta RESTORE, which itself is a new commit: history is never rewritten, so a
rollback can be rolled forward again. After a restore the lake views are re-pointed and the
watermarks are rebuilt from what the restored Silver table actually contains, so the next
`dbt build` rebuilds exactly the affected months (their batch_ids changed back).
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

import duckdb
from deltalake import DeltaTable

from tlc_lakehouse import warehouse
from tlc_lakehouse.config import Settings
from tlc_lakehouse.db import fetch_one


def history(uri: str, limit: int = 20) -> list[dict[str, Any]]:
    return [
        {
            "version": h.get("version"),
            "timestamp": datetime.fromtimestamp(h["timestamp"] / 1000).isoformat(timespec="seconds")
            if isinstance(h.get("timestamp"), int)
            else h.get("timestamp"),
            "operation": h.get("operation"),
            "predicate": (h.get("operationParameters") or {}).get("predicate"),
        }
        for h in DeltaTable(uri).history(limit)
    ]


def count_as_of(uri: str, version: int, column: str, partition: str) -> int:
    table = DeltaTable(uri, version=version)
    data = table.to_pyarrow_dataset().to_table(columns=[column])
    con = duckdb.connect()
    con.register("data", data)
    return int(fetch_one(con, f"SELECT count(*) FROM data WHERE {column} = ?", [partition])[0])


def rollback(settings: Settings, layer: str, version: int) -> int:
    uri = settings.table_uri(layer)
    table = DeltaTable(uri)
    if not 0 <= version < table.version():
        raise ValueError(f"{layer}: version must be between 0 and {table.version() - 1}")
    table.restore(version)
    new_version = DeltaTable(uri).version()
    con = warehouse.connect(settings.warehouse_path)
    try:
        warehouse.register_lake(
            con,
            settings.table_uri("silver"),
            settings.table_uri("quarantine"),
            settings.landing_dir / "taxi_zone_lookup.csv",
        )
        rebuild_watermarks(con)
    finally:
        con.close()
    return new_version


def rebuild_watermarks(con: duckdb.DuckDBPyConnection) -> None:
    """Make watermarks agree with the current Silver snapshot."""
    con.execute("""
        CREATE OR REPLACE TEMP TABLE _actual AS
        SELECT pickup_year_month AS partition, min(batch_id) AS batch_id, count(*) AS rows_silver,
               max(pickup_at) AS max_pickup_at
        FROM lake.silver_trips GROUP BY 1
    """)
    con.execute(
        "DELETE FROM meta.partition_watermarks WHERE partition NOT IN (SELECT partition FROM _actual)"
    )
    con.execute("""
        UPDATE meta.partition_watermarks w SET batch_id = a.batch_id, rows_silver = a.rows_silver,
               max_pickup_at = a.max_pickup_at
        FROM _actual a WHERE w.partition = a.partition
    """)
