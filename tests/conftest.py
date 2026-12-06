"""Synthetic TLC-shaped source files: same columns and quirks as the real CSV/Parquet files,
small enough for CI. Each month includes deliberate contract violations."""

from __future__ import annotations

import csv
import gzip
import random
from datetime import datetime, timedelta
from pathlib import Path

import pytest

from tlc_lakehouse.config import Settings

HEADER = [
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "RatecodeID",
    "store_and_fwd_flag",
    "PULocationID",
    "DOLocationID",
    "payment_type",
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
    "congestion_surcharge",
]

# Deliberately bad rows appended to every month, with the reason the contract must give.
BAD_ROWS = {
    "negative_fare": "below_min:fare_amount",
    "dropoff_first": "dropoff_before_pickup",
    "bad_zone": "above_max:pu_location_id",
    "wrong_month": "outside_source_partition",
    "huge_distance": "above_max:trip_distance",
}


def trip_row(rng: random.Random, pickup: datetime) -> list:
    duration = timedelta(minutes=rng.randint(2, 50))
    fare = round(rng.uniform(3, 60), 2)
    tip = round(fare * rng.choice([0, 0, 0.15, 0.2]), 2)
    total = round(fare + 0.5 + 0.5 + tip + 0.3 + 2.5, 2)
    return [
        rng.choice([1, 2, ""]),
        f"{pickup:%Y-%m-%d %H:%M:%S}",
        f"{pickup + duration:%Y-%m-%d %H:%M:%S}",
        rng.randint(1, 4),
        round(rng.uniform(0.3, 20), 2),
        1,
        "N",
        rng.randint(1, 263),
        rng.randint(1, 263),
        rng.choice([1, 2]),
        fare,
        0.5,
        0.5,
        tip,
        0,
        0.3,
        total,
        2.5,
    ]


def write_month(landing: Path, ym: str, rows: int = 400, seed: int = 0, bad: bool = True) -> Path:
    rng = random.Random(f"{ym}-{seed}")
    year, month = map(int, ym.split("-"))
    start = datetime(year, month, 1)
    data = [trip_row(rng, start + timedelta(minutes=rng.randint(0, 60 * 24 * 27))) for _ in range(rows)]
    if bad:
        base = trip_row(rng, start + timedelta(days=3))
        neg = list(base)
        neg[10] = -5.0
        neg[16] = -1.7  # noqa: E702
        first = list(base)
        first[2] = f"{start + timedelta(days=2):%Y-%m-%d %H:%M:%S}"  # noqa: E702
        zone = list(base)
        zone[7] = 999  # noqa: E702
        wrong = trip_row(rng, start - timedelta(days=1))
        far = list(base)
        far[4] = 9999.0  # noqa: E702
        data += [neg, first, zone, wrong, far]
    landing.mkdir(parents=True, exist_ok=True)
    path = landing / f"yellow_tripdata_{ym}.csv.gz"
    with gzip.open(path, "wt", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(HEADER)
        writer.writerows(data)
    return path


def write_zones(landing: Path) -> Path:
    landing.mkdir(parents=True, exist_ok=True)
    path = landing / "taxi_zone_lookup.csv"
    with path.open("w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["LocationID", "Borough", "Zone", "service_zone"])
        for i in range(1, 266):
            service = "Airports" if i in (1, 132, 138) else "Yellow Zone"
            writer.writerow([i, "Queens" if i % 2 else "Manhattan", f"Zone {i}", service])
    return path


@pytest.fixture
def settings(tmp_path, monkeypatch) -> Settings:
    monkeypatch.setenv("TLC_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("TLC_SOURCE", "mirror")
    monkeypatch.setenv("TLC_TOKEN_SECRET", "test-secret")
    monkeypatch.setenv("TLC_MAX_QUARANTINE_RATE", "0.05")
    s = Settings.from_env()
    write_zones(s.landing_dir)
    return s
