"""Small typed helpers over DuckDB's DB-API cursor."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

import duckdb


def fetch_one(
    con: duckdb.DuckDBPyConnection, sql: str, params: Sequence[object] | None = None
) -> tuple[Any, ...]:
    """Run a query that always yields exactly one row (aggregates) and return it.

    ``fetchone()`` is typed ``tuple | None`` and leaves the result open. This drains the result
    (so the connection is free for the next statement) and turns "no row" or "many rows" - a
    bug for an aggregate - into a clear error instead of a ``TypeError`` downstream.
    """
    rows = con.execute(sql, params).fetchall()
    if len(rows) != 1:
        raise RuntimeError(f"expected exactly one row, got {len(rows)}: {sql.strip()[:80]}")
    return rows[0]
