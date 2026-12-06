"""Integration: the operational guarantees, end to end on synthetic TLC-shaped months."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import duckdb
import pytest
from deltalake import DeltaTable

from tlc_lakehouse import catalog, recovery
from tlc_lakehouse.cli import main as cli
from tlc_lakehouse.partitions import YearMonth, parse_range
from tlc_lakehouse.pipeline import PipelineCheckFailed, run_partition, run_range

from .conftest import BAD_ROWS, write_month

REPO = Path(__file__).resolve().parents[1]


def wh(settings):
    return duckdb.connect(str(settings.warehouse_path), read_only=True)


def silver_counts(settings) -> dict[str, int]:
    with wh(settings) as con:
        return dict(
            con.execute("SELECT pickup_year_month, count(*) FROM lake.silver_trips GROUP BY 1").fetchall()
        )


def tokens(settings, month: str) -> set[str]:
    with wh(settings) as con:
        return {
            r[0]
            for r in con.execute(
                "SELECT trip_token FROM lake.silver_trips WHERE pickup_year_month = ?", [month]
            ).fetchall()
        }


@pytest.fixture
def two_months(settings):
    for ym in ("2021-01", "2021-02"):
        write_month(settings.landing_dir, ym)
    run_range(parse_range("2021-01..2021-02"), settings)
    return settings


def test_ingest_lands_valid_rows_and_quarantines_the_rest(two_months):
    assert silver_counts(two_months) == {"2021-01": 400, "2021-02": 400}
    with wh(two_months) as con:
        reasons = {
            r[0]
            for r in con.execute(
                "SELECT DISTINCT unnest(reasons) FROM lake.quarantine_trips "
                "WHERE source_partition = '2021-01'"
            ).fetchall()
        }
        assert set(BAD_ROWS.values()) <= reasons
        checks = con.execute("SELECT DISTINCT status FROM meta.check_results").fetchall()
        assert checks == [("pass",)]


def test_rerun_is_an_idempotent_no_op(two_months):
    before = DeltaTable(two_months.table_uri("silver")).version()
    results = run_range(parse_range("2021-01..2021-02"), two_months)
    assert [r.status for r in results] == ["skipped", "skipped"]
    assert DeltaTable(two_months.table_uri("silver")).version() == before
    assert silver_counts(two_months) == {"2021-01": 400, "2021-02": 400}


def test_forced_replay_rewrites_one_partition_without_duplicates(two_months):
    january = tokens(two_months, "2021-01")
    run_partition(YearMonth.parse("2021-02"), two_months, force=True, command="replay")
    assert silver_counts(two_months) == {"2021-01": 400, "2021-02": 400}  # no duplicates
    assert tokens(two_months, "2021-01") == january  # neighbour untouched
    last = next(iter(DeltaTable(two_months.table_uri("silver")).history(1)))
    assert "2021-02" in last["operationParameters"]["predicate"]


def test_backfill_of_a_corrected_month_changes_only_that_month(two_months):
    january = tokens(two_months, "2021-01")
    old_batch = run_partition(YearMonth.parse("2021-02"), two_months).batch_id  # skipped, same batch
    write_month(two_months.landing_dir, "2021-02", rows=450, seed=7)  # TLC re-publishes February
    result = run_partition(YearMonth.parse("2021-02"), two_months)
    assert result.status == "success" and result.batch_id != old_batch
    assert silver_counts(two_months) == {"2021-01": 400, "2021-02": 450}
    assert tokens(two_months, "2021-01") == january


def test_quarantine_rate_breach_fails_and_keeps_the_watermark(settings):
    write_month(settings.landing_dir, "2021-03", rows=40)  # 5 bad of 45 = 11% > 5%
    with pytest.raises(PipelineCheckFailed, match="quarantine_rate"):
        run_partition(YearMonth.parse("2021-03"), settings)
    with wh(settings) as con:
        assert con.execute("SELECT count(*) FROM meta.partition_watermarks").fetchone()[0] == 0
        assert con.execute("SELECT status FROM meta.pipeline_runs").fetchone()[0] == "failed"
        assert con.execute("SELECT severity FROM meta.alerts").fetchone()[0] == "CRITICAL"


def test_cli_exit_code_is_3_on_a_critical_check(settings):
    write_month(settings.landing_dir, "2021-03", rows=40)
    assert cli(["ingest", "2021-03"]) == 3


def test_rollback_restores_a_bad_load_via_time_travel(two_months):
    good_version = DeltaTable(two_months.table_uri("silver")).version()
    write_month(two_months.landing_dir, "2021-02", rows=120, seed=99, bad=False)  # bad re-delivery
    run_partition(YearMonth.parse("2021-02"), two_months)
    assert silver_counts(two_months)["2021-02"] == 120

    assert (
        recovery.count_as_of(two_months.table_uri("silver"), good_version, "pickup_year_month", "2021-02")
        == 400
    )
    recovery.rollback(two_months, "silver", good_version)
    assert silver_counts(two_months) == {"2021-01": 400, "2021-02": 400}
    with wh(two_months) as con:
        assert (
            con.execute(
                "SELECT rows_silver FROM meta.partition_watermarks WHERE partition = '2021-02'"
            ).fetchone()[0]
            == 400
        )
    ops = [h["operation"] for h in DeltaTable(two_months.table_uri("silver")).history(1)]
    assert ops == ["RESTORE"]  # history is appended, never rewritten


def test_catalog_blocks_restricted_columns_in_marts(tmp_path):
    assert catalog.validate() == []
    marts = tmp_path / "marts"
    marts.mkdir()
    original = (REPO / "dbt/models/marts/_marts.yml").read_text()
    (marts / "_marts.yml").write_text(
        original.replace("      - name: pickup_hour", "      - name: pickup_at\n      - name: pickup_hour")
    )
    problems = catalog.validate(marts_dir=marts)
    assert any("restricted column published" in p and "pickup_at" in p for p in problems)


@pytest.mark.dbt
def test_dbt_builds_marts_incrementally_and_reconciles(two_months):
    dbt = Path(sys.executable).parent / "dbt"
    env = {"TLC_DATA_DIR": str(two_months.data_dir), "PATH": str(dbt.parent)}

    def build(*extra):
        out = subprocess.run(
            [
                str(dbt),
                "build",
                "--profiles-dir",
                ".",
                "--target-path",
                str(two_months.data_dir / "dbt_target"),
                "--log-path",
                str(two_months.data_dir / "dbt_logs"),
                *extra,
            ],
            cwd=REPO / "dbt",
            env=env,
            capture_output=True,
            text=True,
        )
        assert out.returncode == 0, out.stdout[-3000:]

    build()
    write_month(two_months.landing_dir, "2021-02", rows=450, seed=7)
    run_partition(YearMonth.parse("2021-02"), two_months)
    build()  # incremental: only February's batch changed
    with wh(two_months) as con:
        assert dict(
            con.execute("SELECT pickup_year_month, count(*) FROM marts.fact_trips GROUP BY 1").fetchall()
        ) == {"2021-01": 400, "2021-02": 450}
        assert (
            con.execute("SELECT count(*) FROM marts.fact_trips WHERE pickup_zone_sk IS NULL").fetchone()[0]
            == 0
        )
        restricted = {"pickup_at", "dropoff_at", "trip_key"}
        mart_cols = {
            r[0]
            for r in con.execute(
                "SELECT column_name FROM information_schema.columns WHERE table_schema = 'marts'"
            ).fetchall()
        }
        assert not (restricted & mart_cols)
    assert cli(["reconcile-marts", "2021-01..2021-02"]) == 0
