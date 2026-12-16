"""Source files: download to the landing zone, then read with one canonical schema.

Two interchangeable sources hold the same TLC records:

* ``official`` - monthly Parquet from the TLC CloudFront bucket (default).
* ``mirror``   - the DataTalksClub GitHub release copy as CSV.gz (2019-01 to 2021-07), useful
  where the official bucket is unreachable.

Downloads are atomic (temp file + rename) and retried with exponential backoff and jitter.
"""

from __future__ import annotations

import logging
import shutil
import urllib.request
from pathlib import Path
from typing import Any

import duckdb

from tlc_lakehouse.db import fetch_one
from tlc_lakehouse.partitions import YearMonth
from tlc_lakehouse.retry import retry

log = logging.getLogger(__name__)

URLS = {
    "official": {
        "trips": "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{ym}.parquet",
        "zones": "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv",
    },
    "mirror": {
        "trips": "https://github.com/DataTalksClub/nyc-tlc-data/releases/download/yellow/"
        "yellow_tripdata_{ym}.csv.gz",
        "zones": "https://github.com/DataTalksClub/nyc-tlc-data/releases/download/misc/taxi_zone_lookup.csv",
    },
}

# canonical name -> (DuckDB type, accepted source names, lower-cased)
CANONICAL: dict[str, tuple[str, tuple[str, ...]]] = {
    "vendor_id": ("INTEGER", ("vendorid",)),
    "pickup_at": ("TIMESTAMP", ("tpep_pickup_datetime",)),
    "dropoff_at": ("TIMESTAMP", ("tpep_dropoff_datetime",)),
    "passenger_count": ("INTEGER", ("passenger_count",)),
    "trip_distance": ("DOUBLE", ("trip_distance",)),
    "rate_code_id": ("INTEGER", ("ratecodeid",)),
    "store_and_fwd_flag": ("VARCHAR", ("store_and_fwd_flag",)),
    "pu_location_id": ("INTEGER", ("pulocationid",)),
    "do_location_id": ("INTEGER", ("dolocationid",)),
    "payment_type": ("INTEGER", ("payment_type",)),
    "fare_amount": ("DECIMAL(12,2)", ("fare_amount",)),
    "extra": ("DECIMAL(12,2)", ("extra",)),
    "mta_tax": ("DECIMAL(12,2)", ("mta_tax",)),
    "tip_amount": ("DECIMAL(12,2)", ("tip_amount",)),
    "tolls_amount": ("DECIMAL(12,2)", ("tolls_amount",)),
    "improvement_surcharge": ("DECIMAL(12,2)", ("improvement_surcharge",)),
    "total_amount": ("DECIMAL(12,2)", ("total_amount",)),
    "congestion_surcharge": ("DECIMAL(12,2)", ("congestion_surcharge",)),
    "airport_fee": ("DECIMAL(12,2)", ("airport_fee",)),
}
REQUIRED_SOURCE_COLUMNS = ("pickup_at", "dropoff_at", "pu_location_id", "do_location_id", "total_amount")


class SourceSchemaError(RuntimeError):
    """The source file lacks a column the pipeline cannot run without."""


def landing_file(landing_dir: Path, ym: YearMonth) -> Path | None:
    for suffix in (".parquet", ".csv.gz", ".csv"):
        candidate = landing_dir / f"yellow_tripdata_{ym}{suffix}"
        if candidate.exists():
            return candidate
    return None


@retry(attempts=4, base=2.0, cap=60.0, retry_on=(OSError,))
def _download(url: str, target: Path) -> None:
    tmp = target.with_suffix(target.suffix + ".part")
    request = urllib.request.Request(url, headers={"User-Agent": "tlc-lakehouse/0.1"})
    with urllib.request.urlopen(request, timeout=120) as response, tmp.open("wb") as out:
        shutil.copyfileobj(response, out)
    tmp.replace(target)


def ensure_trips(landing_dir: Path, ym: YearMonth, source: str) -> Path:
    landing_dir.mkdir(parents=True, exist_ok=True)
    existing = landing_file(landing_dir, ym)
    if existing:
        return existing
    url = URLS[source]["trips"].format(ym=ym)
    target = landing_dir / url.rsplit("/", 1)[-1]
    log.info("downloading %s", url)
    _download(url, target)
    return target


def ensure_zones(landing_dir: Path, source: str) -> Path:
    landing_dir.mkdir(parents=True, exist_ok=True)
    target = landing_dir / "taxi_zone_lookup.csv"
    if not target.exists():
        _download(URLS[source]["zones"], target)
    return target


def _reader(path: Path) -> str:
    if path.name.endswith(".parquet"):
        return f"read_parquet('{path}')"
    return f"read_csv('{path}', header=true, all_varchar=true)"


def canonical_select(con: duckdb.DuckDBPyConnection, path: Path) -> str:
    """SQL selecting the canonical, typed columns from a source file of any vintage."""
    reader = _reader(path)
    present = {row[0].lower(): row[0] for row in con.execute(f"DESCRIBE SELECT * FROM {reader}").fetchall()}
    missing = [c for c in REQUIRED_SOURCE_COLUMNS if not any(name in present for name in CANONICAL[c][1])]
    if missing:
        raise SourceSchemaError(f"{path.name}: missing required columns {missing}")
    exprs = []
    for name, (dtype, aliases) in CANONICAL.items():
        source = next((present[a] for a in aliases if a in present), None)
        if source is None:
            exprs.append(f"CAST(NULL AS {dtype}) AS {name}")
        else:
            exprs.append(f'TRY_CAST("{source}" AS {dtype}) AS {name}')
    return f"SELECT {', '.join(exprs)}, row_number() OVER () AS source_row_number FROM {reader}"


def source_profile(con: duckdb.DuckDBPyConnection, path: Path) -> dict[str, Any]:
    """Row count, timestamp bounds and money totals straight from the source file."""
    row = fetch_one(
        con,
        f"""
        SELECT count(*), min(pickup_at), max(pickup_at), sum(total_amount), sum(fare_amount)
        FROM ({canonical_select(con, path)})
    """,
    )
    return {
        "rows": row[0],
        "min_pickup": row[1],
        "max_pickup": row[2],
        "total_amount": row[3],
        "fare_amount": row[4],
    }
