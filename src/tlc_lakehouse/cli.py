"""`tlc` command line - runs the whole platform locally, no Airflow cluster needed.

Exit codes: 0 ok (warnings allowed), 3 critical check failed, 1 unexpected error.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from collections.abc import Sequence

from tlc_lakehouse import checks, recovery, warehouse
from tlc_lakehouse.alerts import Alert, Severity, emit
from tlc_lakehouse.config import Settings
from tlc_lakehouse.partitions import parse_range
from tlc_lakehouse.pipeline import PipelineCheckFailed, run_range


def _print(rows: Sequence[object]) -> None:
    for row in rows:
        print(json.dumps(row, default=str) if isinstance(row, dict) else row)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="tlc")
    sub = parser.add_subparsers(dest="command", required=True)

    for name, help_text in (
        ("ingest", "load months; unchanged months are skipped"),
        ("backfill", "re-run a historical range (same as ingest --force)"),
        ("replay", "re-run one month even if unchanged"),
    ):
        p = sub.add_parser(name, help=help_text)
        p.add_argument("partitions", help="YYYY-MM, YYYY-MM..YYYY-MM or a comma list")
        if name == "ingest":
            p.add_argument("--force", action="store_true")

    p = sub.add_parser("reconcile-marts", help="Silver vs fact_trips per month (after dbt)")
    p.add_argument("partitions")
    sub.add_parser("sla-check", help="freshness SLA on the latest successful load")
    p = sub.add_parser("history", help="Delta version history")
    p.add_argument("layer", choices=["bronze", "silver", "quarantine"])
    p = sub.add_parser("rollback", help="restore a layer to an earlier Delta version")
    p.add_argument("layer", choices=["bronze", "silver", "quarantine"])
    p.add_argument("--version", type=int, required=True)
    sub.add_parser("runs", help="recent pipeline runs")
    p = sub.add_parser("benchmark", help="scan benchmarks: naive vs partitioned vs sorted")
    p.add_argument("--repeats", type=int, default=5)
    sub.add_parser("compact", help="Delta OPTIMIZE (compaction + Z-order) and VACUUM report")
    sub.add_parser("catalog-validate", help="check the data catalog against contract and marts")

    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", stream=sys.stderr)
    settings = Settings.from_env()

    try:
        if args.command in ("ingest", "backfill", "replay"):
            force = args.command != "ingest" or args.force
            results = run_range(parse_range(args.partitions), settings, force=force, command=args.command)
            _print([r.__dict__ for r in results])
        elif args.command == "reconcile-marts":
            return _reconcile_marts(settings, args.partitions)
        elif args.command == "sla-check":
            con = warehouse.connect(settings.warehouse_path)
            result = checks.freshness(con, settings.max_hours_since_success)
            checks.record(con, "sla-check", None, [result])
            if not result.passed:
                emit(
                    Alert(result.name, result.severity, f"expected {result.expected}, got {result.actual}"),
                    con,
                    settings.alert_webhook_url,
                )
                return result.severity.exit_code
            print(f"{result.name}: ok ({result.actual} since last load)")
        elif args.command == "history":
            _print(recovery.history(settings.table_uri(args.layer)))
        elif args.command == "rollback":
            version = recovery.rollback(settings, args.layer, args.version)
            print(
                f"{args.layer} restored to v{args.version} (new commit v{version}); "
                "run `make dbt-build` to rebuild affected marts"
            )
        elif args.command == "runs":
            con = warehouse.connect(settings.warehouse_path)
            cols = [
                "run_id",
                "command",
                "partition",
                "status",
                "duration_s",
                "rows_silver",
                "rows_quarantined",
                "started_at",
            ]
            _print(
                [
                    dict(zip(cols, r, strict=True))
                    for r in con.execute(
                        f"SELECT {', '.join(cols)} FROM meta.pipeline_runs ORDER BY started_at DESC LIMIT 20"
                    ).fetchall()
                ]
            )
        elif args.command == "benchmark":
            from tlc_lakehouse import benchmark

            benchmark.run(settings, repeats=args.repeats)
        elif args.command == "compact":
            from tlc_lakehouse import maintenance

            _print([maintenance.optimize(settings.table_uri("silver"))])
        elif args.command == "catalog-validate":
            from tlc_lakehouse import catalog

            problems = catalog.validate()
            _print(problems or ["catalog ok"])
            return 3 if problems else 0
    except PipelineCheckFailed as exc:
        print(f"critical check failed: {exc}", file=sys.stderr)
        return Severity.CRITICAL.exit_code
    return 0


def _reconcile_marts(settings: Settings, spec: str) -> int:
    con = warehouse.connect(settings.warehouse_path)
    worst = 0
    for ym in parse_range(spec):
        results = checks.reconcile_silver_to_marts(con, str(ym))
        checks.record(con, "reconcile-marts", str(ym), results)
        for r in results:
            print(f"{ym} {r.name}: {'ok' if r.passed else 'FAIL'} (silver={r.expected}, fact={r.actual})")
            if not r.passed:
                emit(
                    Alert(r.name, r.severity, f"silver {r.expected} vs fact {r.actual}", str(ym)),
                    con,
                    settings.alert_webhook_url,
                )
                worst = max(worst, r.severity.exit_code)
    return worst


if __name__ == "__main__":
    sys.exit(main())
