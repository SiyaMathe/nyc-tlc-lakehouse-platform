"""Per-partition pipeline: land -> Bronze -> Silver/Quarantine -> reconcile -> register.

A partition is the unit of everything: ingestion, backfill, replay and rollback. The run is
recorded in meta.pipeline_runs, every check in meta.check_results, and on success the
partition watermark is advanced in the same DuckDB transaction as the run record.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from datetime import datetime

import duckdb

from tlc_lakehouse import checks, lake, sources, warehouse
from tlc_lakehouse.alerts import Alert, Severity, emit
from tlc_lakehouse.config import Settings
from tlc_lakehouse.contracts import load_contract
from tlc_lakehouse.db import fetch_one
from tlc_lakehouse.keys import batch_id as make_batch_id
from tlc_lakehouse.keys import file_sha256, new_run_id
from tlc_lakehouse.partitions import YearMonth

log = logging.getLogger(__name__)


class PipelineCheckFailed(RuntimeError):
    def __init__(self, failures: list[checks.CheckResult]):
        super().__init__("; ".join(f"{f.name}: expected {f.expected}, got {f.actual}" for f in failures))
        self.failures = failures


@dataclass(frozen=True)
class PartitionResult:
    partition: str
    run_id: str
    status: str  # success | skipped | failed
    batch_id: str | None = None
    rows_silver: int = 0
    rows_quarantined: int = 0
    warnings: tuple[str, ...] = ()


def _now() -> datetime:
    return datetime.now().replace(microsecond=0)


def run_partition(
    ym: YearMonth, settings: Settings, *, force: bool = False, command: str = "ingest"
) -> PartitionResult:
    run_id, started, t0 = new_run_id(), _now(), time.monotonic()
    contract = load_contract()
    con = warehouse.connect(settings.warehouse_path)
    in_tx = False
    con.execute(
        "INSERT INTO meta.pipeline_runs (run_id, command, partition, status, started_at)"
        " VALUES (?, ?, ?, 'running', ?)",
        [run_id, command, str(ym), started],
    )
    try:
        source = sources.ensure_trips(settings.landing_dir, ym, settings.source)
        zones = sources.ensure_zones(settings.landing_dir, settings.source)
        sha = file_sha256(source)
        bid = make_batch_id(sha, contract.version)

        current = con.execute(
            "SELECT batch_id FROM meta.partition_watermarks WHERE partition = ?", [str(ym)]
        ).fetchone()
        if current and current[0] == bid and not force:
            log.info("%s unchanged (batch %s) - skipping", ym, bid)
            _finish(con, run_id, "skipped", t0, batch_id=bid)
            return PartitionResult(str(ym), run_id, "skipped", bid)

        work = duckdb.connect()  # in-memory engine for the transform; warehouse stays small
        bronze_uri, silver_uri, quarantine_uri = (
            settings.table_uri(layer) for layer in ("bronze", "silver", "quarantine")
        )
        rows_bronze, bronze_version = lake.write_bronze(
            work, bronze_uri, source, ym, run_id=run_id, batch_id=bid, source_sha256=sha, ingested_at=started
        )
        stats = lake.build_silver(
            work, bronze_uri, silver_uri, quarantine_uri, ym, contract, settings.token_secret, started
        )

        results = checks.reconcile_source_to_lake(
            sources.source_profile(work, source),
            lake.layer_profile(work, bronze_uri, "source_partition", ym),
            lake.layer_profile(work, silver_uri, "pickup_year_month", ym),
            lake.layer_profile(work, quarantine_uri, "source_partition", ym)
            if stats.quarantine_version >= 0
            else {"rows": 0, "total_amount": None},
        )
        results.append(
            checks.quarantine_rate(stats.valid_rows, stats.quarantined_rows, settings.max_quarantine_rate)
        )
        results.append(checks.volume_anomaly(con, str(ym), stats.valid_rows, settings.volume_tolerance))
        checks.record(con, run_id, str(ym), results)

        critical = [r for r in results if not r.passed and r.severity == Severity.CRITICAL]
        warnings = [r for r in results if not r.passed and r.severity == Severity.WARNING]
        for w in warnings:
            emit(
                Alert(
                    w.name,
                    Severity.WARNING,
                    f"expected {w.expected}, got {w.actual}",
                    str(ym),
                    run_id,
                    {"detail": w.detail},
                ),
                con,
                settings.alert_webhook_url,
            )
        if critical:
            raise PipelineCheckFailed(critical)

        warehouse.register_lake(con, silver_uri, quarantine_uri, zones)
        max_pickup = fetch_one(
            con, "SELECT max(pickup_at) FROM lake.silver_trips WHERE pickup_year_month = ?", [str(ym)]
        )[0]
        con.execute("BEGIN TRANSACTION")
        in_tx = True
        con.execute(
            """
            INSERT INTO meta.partition_watermarks VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (partition) DO UPDATE SET
                batch_id = excluded.batch_id, source_sha256 = excluded.source_sha256,
                last_success_run_id = excluded.last_success_run_id,
                bronze_version = excluded.bronze_version, silver_version = excluded.silver_version,
                rows_silver = excluded.rows_silver, max_pickup_at = excluded.max_pickup_at,
                loaded_at = excluded.loaded_at
        """,
            [
                str(ym),
                bid,
                sha,
                run_id,
                bronze_version,
                stats.silver_version,
                stats.valid_rows,
                max_pickup,
                _now(),
            ],
        )
        _finish(
            con,
            run_id,
            "success",
            t0,
            batch_id=bid,
            rows_bronze=rows_bronze,
            rows_silver=stats.valid_rows,
            rows_quarantined=stats.quarantined_rows,
            bronze_version=bronze_version,
            silver_version=stats.silver_version,
            rows_source=rows_bronze,
        )
        con.execute("COMMIT")
        in_tx = False
        return PartitionResult(
            str(ym),
            run_id,
            "success",
            bid,
            stats.valid_rows,
            stats.quarantined_rows,
            tuple(w.name for w in warnings),
        )
    except Exception as exc:
        if in_tx:
            con.execute("ROLLBACK")
        _finish(con, run_id, "failed", t0, error=str(exc)[:2000])
        emit(
            Alert("pipeline.partition", Severity.CRITICAL, str(exc)[:500], str(ym), run_id),
            con,
            settings.alert_webhook_url,
        )
        raise
    finally:
        con.close()


def _finish(con: duckdb.DuckDBPyConnection, run_id: str, status: str, t0: float, **fields: object) -> None:
    sets = ", ".join(f"{k} = ?" for k in fields)
    con.execute(
        f"UPDATE meta.pipeline_runs SET status = ?, finished_at = ?, duration_s = ?"
        f"{', ' + sets if sets else ''} WHERE run_id = ?",
        [status, _now(), round(time.monotonic() - t0, 2), *fields.values(), run_id],
    )


def run_range(
    partitions: list[YearMonth], settings: Settings, *, force: bool = False, command: str = "ingest"
) -> list[PartitionResult]:
    """Process months in order; stop at the first failure so later months never load on top
    of a broken one."""
    return [run_partition(ym, settings, force=force, command=command) for ym in partitions]
