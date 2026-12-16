"""Post-load reconciliation and SLA checks.

Reconciliation proves nothing was lost or invented between layers:

    source file == Bronze                    (rows, pickup bounds, totals: exact)
    Bronze      == Silver + Quarantine       (rows and totals: exact)
    Silver      == fact_trips (per month)    (rows and totals: exact, after dbt)

SLA checks watch freshness (time since last successful load), volume (row count vs the
trailing mean of earlier months) and quality (quarantine rate).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Any

import duckdb

from tlc_lakehouse.alerts import Severity
from tlc_lakehouse.db import fetch_one

AMOUNT_TOLERANCE = Decimal("0.01")


@dataclass(frozen=True)
class CheckResult:
    name: str
    severity: Severity  # severity if failed
    passed: bool
    expected: object
    actual: object
    detail: str = ""


def _eq(name: str, expected: object, actual: object, detail: str = "") -> CheckResult:
    if isinstance(expected, Decimal | float) or isinstance(actual, Decimal | float):
        passed = (expected is None and actual is None) or (
            expected is not None
            and actual is not None
            and abs(Decimal(str(expected)) - Decimal(str(actual))) <= AMOUNT_TOLERANCE
        )
    else:
        passed = expected == actual
    return CheckResult(name, Severity.CRITICAL, passed, expected, actual, detail)


def _sum(*values: Decimal | None) -> Decimal:
    return sum((v or Decimal(0) for v in values), Decimal(0))


Profile = dict[str, Any]


def reconcile_source_to_lake(
    source: Profile, bronze: Profile, silver: Profile, quarantine: Profile
) -> list[CheckResult]:
    return [
        _eq("source_vs_bronze.rows", source["rows"], bronze["rows"]),
        _eq("source_vs_bronze.min_pickup", source["min_pickup"], bronze["min_pickup"]),
        _eq("source_vs_bronze.max_pickup", source["max_pickup"], bronze["max_pickup"]),
        _eq("source_vs_bronze.total_amount", source["total_amount"], bronze["total_amount"]),
        _eq("source_vs_bronze.fare_amount", source["fare_amount"], bronze["fare_amount"]),
        _eq("bronze_vs_silver_plus_quarantine.rows", bronze["rows"], silver["rows"] + quarantine["rows"]),
        _eq(
            "bronze_vs_silver_plus_quarantine.total_amount",
            bronze["total_amount"],
            _sum(silver["total_amount"], quarantine["total_amount"]),
        ),
    ]


def reconcile_silver_to_marts(con: duckdb.DuckDBPyConnection, partition: str) -> list[CheckResult]:
    silver = fetch_one(
        con,
        """SELECT count(*), sum(total_amount) FROM lake.silver_trips
                            WHERE pickup_year_month = ?""",
        [partition],
    )
    fact = fetch_one(
        con,
        """SELECT count(*), sum(total_amount) FROM marts.fact_trips
                          WHERE pickup_year_month = ?""",
        [partition],
    )
    return [
        _eq("silver_vs_fact.rows", silver[0], fact[0]),
        _eq("silver_vs_fact.total_amount", silver[1], fact[1]),
    ]


def quarantine_rate(valid: int, quarantined: int, limit: float) -> CheckResult:
    total = valid + quarantined
    rate = quarantined / total if total else 0.0
    return CheckResult(
        "quality.quarantine_rate",
        Severity.CRITICAL,
        rate <= limit,
        f"<= {limit:.2%}",
        f"{rate:.2%}",
        f"{quarantined:,} of {total:,} rows",
    )


def volume_anomaly(
    con: duckdb.DuckDBPyConnection, partition: str, rows: int, tolerance: float, lookback: int = 3
) -> CheckResult:
    history = [
        r[0]
        for r in con.execute(
            """
        SELECT rows_silver FROM meta.partition_watermarks
        WHERE partition < ? ORDER BY partition DESC LIMIT ?""",
            [partition, lookback],
        ).fetchall()
    ]
    if not history:
        return CheckResult("sla.volume", Severity.WARNING, True, "n/a", rows, "no earlier months to compare")
    mean = sum(history) / len(history)
    deviation = abs(rows - mean) / mean if mean else 0.0
    return CheckResult(
        "sla.volume",
        Severity.WARNING,
        deviation <= tolerance,
        f"{mean:,.0f} ± {tolerance:.0%}",
        f"{rows:,}",
        f"{deviation:.1%} from trailing {len(history)}-month mean",
    )


def freshness(con: duckdb.DuckDBPyConnection, max_hours: float, now: datetime | None = None) -> CheckResult:
    now = now or datetime.now()
    last = fetch_one(con, "SELECT max(loaded_at) FROM meta.partition_watermarks")[0]
    if last is None:
        return CheckResult("sla.freshness", Severity.CRITICAL, False, f"<= {max_hours}h", "never loaded")
    age = (now - last).total_seconds() / 3600
    return CheckResult(
        "sla.freshness",
        Severity.CRITICAL,
        age <= max_hours,
        f"<= {max_hours:g}h",
        f"{age:.1f}h",
        f"last successful load {last}",
    )


def record(
    con: duckdb.DuckDBPyConnection, run_id: str, partition: str | None, results: list[CheckResult]
) -> None:
    now = datetime.now().replace(microsecond=0)
    con.executemany(
        "INSERT INTO meta.check_results VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        [
            [
                run_id,
                partition,
                r.name,
                "pass" if r.passed else f"fail:{r.severity.name}",
                str(r.expected),
                str(r.actual),
                r.detail,
                now,
            ]
            for r in results
        ],
    )
