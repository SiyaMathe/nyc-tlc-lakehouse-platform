"""Pure units: partitions, retries, contract compilation, checks, alerts, source schemas."""

from __future__ import annotations

import http.server
import json
import random
import threading
from datetime import datetime, timedelta
from decimal import Decimal

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from tlc_lakehouse import checks
from tlc_lakehouse.alerts import Alert, Severity, emit
from tlc_lakehouse.contracts import load_contract, parse_contract
from tlc_lakehouse.partitions import YearMonth, parse_range
from tlc_lakehouse.retry import backoff_delays, retry
from tlc_lakehouse.sources import SourceSchemaError, canonical_select


# --- partitions ---------------------------------------------------------------------------
def test_parse_range_variants():
    assert [str(p) for p in parse_range("2021-11..2022-02")] == ["2021-11", "2021-12", "2022-01", "2022-02"]
    assert [str(p) for p in parse_range("2021-03, 2021-01")] == ["2021-01", "2021-03"]


@pytest.mark.parametrize("bad", ["2021-13", "21-01", "2021-03..2021-01", ""])
def test_parse_range_rejects_bad_input(bad):
    with pytest.raises(ValueError):
        parse_range(bad)


def test_month_bounds():
    ym = YearMonth.parse("2021-12")
    assert ym.start == datetime(2021, 12, 1) and ym.end == datetime(2022, 1, 1)


# --- retry with jitter --------------------------------------------------------------------
def test_backoff_delays_are_bounded_full_jitter():
    delays = backoff_delays(6, base=1.0, cap=8.0, rng=random.Random(1))
    assert len(delays) == 5
    for i, d in enumerate(delays):
        assert 0 <= d <= min(8.0, 2**i)


def test_retry_recovers_then_gives_up():
    calls, sleeps = [], []

    @retry(attempts=3, base=0.1, sleep=sleeps.append, rng=random.Random(0))
    def flaky():
        calls.append(1)
        if len(calls) < 3:
            raise OSError("transient")
        return "ok"

    assert flaky() == "ok" and len(calls) == 3 and len(sleeps) == 2

    @retry(attempts=2, base=0.1, sleep=lambda _: None)
    def always_fails():
        raise OSError("down")

    with pytest.raises(OSError):
        always_fails()


def test_retry_does_not_retry_unexpected_errors():
    calls = []

    @retry(attempts=5, sleep=lambda _: None)
    def bug():
        calls.append(1)
        raise ValueError("not transient")

    with pytest.raises(ValueError):
        bug()
    assert len(calls) == 1


# --- contract -----------------------------------------------------------------------------
def _reasons(**row):
    base = {
        "vendor_id": 1,
        "pickup_at": datetime(2021, 1, 5, 10),
        "dropoff_at": datetime(2021, 1, 5, 10, 20),
        "passenger_count": 1,
        "trip_distance": 2.0,
        "rate_code_id": 1,
        "store_and_fwd_flag": "N",
        "pu_location_id": 10,
        "do_location_id": 20,
        "payment_type": 1,
        "fare_amount": Decimal("9.50"),
        "total_amount": Decimal("14.30"),
        "source_partition": "2021-01",
    }
    base.update(row)
    schema = pa.schema(
        [
            ("vendor_id", pa.int32()),
            ("pickup_at", pa.timestamp("us")),
            ("dropoff_at", pa.timestamp("us")),
            ("passenger_count", pa.int32()),
            ("trip_distance", pa.float64()),
            ("rate_code_id", pa.int32()),
            ("store_and_fwd_flag", pa.string()),
            ("pu_location_id", pa.int32()),
            ("do_location_id", pa.int32()),
            ("payment_type", pa.int32()),
            ("fare_amount", pa.decimal128(12, 2)),
            ("total_amount", pa.decimal128(12, 2)),
            ("source_partition", pa.string()),
        ]
    )
    trips = pa.Table.from_pylist([base], schema=schema)  # noqa: F841 - read by DuckDB
    return duckdb.sql(f"SELECT {load_contract().reasons_sql()} FROM trips").fetchall()[0][0]


def test_valid_row_has_no_reasons():
    assert _reasons() == []


@pytest.mark.parametrize(
    ("override", "reason"),
    [
        ({"pickup_at": None}, "null:pickup_at"),
        ({"vendor_id": 3}, "not_accepted:vendor_id"),
        ({"passenger_count": 12}, "above_max:passenger_count"),
        ({"fare_amount": Decimal("-2.00")}, "below_min:fare_amount"),
        ({"pu_location_id": 0}, "below_min:pu_location_id"),
        ({"dropoff_at": datetime(2021, 1, 5, 9)}, "dropoff_before_pickup"),
        ({"dropoff_at": datetime(2021, 1, 7, 10)}, "duration_over_24h"),
        (
            {"pickup_at": datetime(2020, 12, 31, 23), "dropoff_at": datetime(2021, 1, 1, 0, 5)},
            "outside_source_partition",
        ),
    ],
)
def test_each_rule_yields_its_reason(override, reason):
    assert reason in _reasons(**override)


def test_null_vendor_is_allowed_as_unknown():
    assert _reasons(vendor_id=None, payment_type=None, rate_code_id=None) == []


def test_contract_parser_rejects_unknown_keys_and_duplicate_rules():
    with pytest.raises(ValueError, match="unknown rule keys"):
        parse_contract({"name": "x", "version": "1", "owner": "o", "columns": {"a": {"regex": "."}}})
    with pytest.raises(ValueError, match="unique"):
        parse_contract(
            {
                "name": "x",
                "version": "1",
                "owner": "o",
                "columns": {},
                "row_rules": [{"name": "r", "sql": "1"}, {"name": "r", "sql": "2"}],
            }
        )


# --- source schema drift --------------------------------------------------------------------
def test_canonical_select_handles_column_casing_and_missing_optional(tmp_path):
    path = tmp_path / "yellow_tripdata_2023-01.parquet"
    pq.write_table(
        pa.table(
            {
                "VendorID": [2],
                "tpep_pickup_datetime": [datetime(2023, 1, 1, 1)],
                "tpep_dropoff_datetime": [datetime(2023, 1, 1, 1, 9)],
                "trip_distance": [1.2],
                "PULocationID": [1],
                "DOLocationID": [2],
                "fare_amount": [8.0],
                "total_amount": [12.0],
                "Airport_fee": [1.25],  # capitalised in some vintages
            }
        ),
        path,
    )
    con = duckdb.connect()
    row = con.sql(
        f"SELECT vendor_id, airport_fee, congestion_surcharge FROM ({canonical_select(con, path)})"
    ).fetchall()[0]
    assert row == (2, Decimal("1.25"), None)


def test_missing_required_column_is_a_schema_error(tmp_path):
    path = tmp_path / "yellow_tripdata_2023-02.parquet"
    pq.write_table(pa.table({"VendorID": [1], "tpep_pickup_datetime": [datetime(2023, 2, 1)]}), path)
    with pytest.raises(SourceSchemaError, match="missing required"):
        canonical_select(duckdb.connect(), path)


# --- checks ---------------------------------------------------------------------------------
def test_reconciliation_detects_lost_rows_and_money():
    src = {
        "rows": 10,
        "min_pickup": 1,
        "max_pickup": 2,
        "total_amount": Decimal("100.00"),
        "fare_amount": Decimal("80.00"),
    }
    bronze = dict(src)
    silver = {"rows": 8, "total_amount": Decimal("80.00")}
    quarantine = {"rows": 1, "total_amount": Decimal("10.00")}  # one row and 10.00 went missing
    failed = {
        r.name for r in checks.reconcile_source_to_lake(src, bronze, silver, quarantine) if not r.passed
    }
    assert failed == {
        "bronze_vs_silver_plus_quarantine.rows",
        "bronze_vs_silver_plus_quarantine.total_amount",
    }


def test_quarantine_rate_threshold():
    assert checks.quarantine_rate(990, 10, 0.05).passed
    assert not checks.quarantine_rate(900, 100, 0.05).passed


def test_volume_anomaly_against_trailing_mean():
    con = duckdb.connect()
    con.execute("CREATE TABLE meta_w (partition VARCHAR, rows_silver BIGINT)")
    con.execute("CREATE SCHEMA meta; CREATE VIEW meta.partition_watermarks AS SELECT * FROM meta_w")
    con.execute("INSERT INTO meta_w VALUES ('2021-01', 1000), ('2021-02', 1100)")
    assert checks.volume_anomaly(con, "2021-03", 1200, tolerance=0.5).passed
    assert not checks.volume_anomaly(con, "2021-03", 200, tolerance=0.5).passed


def test_freshness_sla():
    con = duckdb.connect()
    con.execute("CREATE SCHEMA meta; CREATE TABLE meta.partition_watermarks (loaded_at TIMESTAMP)")
    assert not checks.freshness(con, 24).passed  # never loaded
    con.execute("INSERT INTO meta.partition_watermarks VALUES (?)", [datetime.now() - timedelta(hours=30)])
    assert not checks.freshness(con, 24).passed
    assert checks.freshness(con, 48).passed


# --- alerts ----------------------------------------------------------------------------------
def test_alert_is_logged_and_posted_to_webhook(capsys):
    received = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_POST(self):  # noqa: N802
            received.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
            self.send_response(200)
            self.end_headers()

        def log_message(self, *args):
            pass

    server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.handle_request, daemon=True).start()
    emit(
        Alert("sla.volume", Severity.WARNING, "rows dropped 80%", "2021-03", "run-1"),
        webhook_url=f"http://127.0.0.1:{server.server_port}/hook",
    )
    server.server_close()
    logged = json.loads(capsys.readouterr().err.strip().splitlines()[-1])
    assert logged["check"] == "sla.volume" and logged["severity"] == "WARNING"
    assert received and received[0]["alert"]["partition"] == "2021-03"


def test_critical_alerts_map_to_failing_exit_code():
    assert Severity.CRITICAL.exit_code == 3 and Severity.WARNING.exit_code == 0
