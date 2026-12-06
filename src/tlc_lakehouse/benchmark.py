"""Scan benchmarks on the real Silver data: how layout decides what a query has to read.

Three physical layouts of the same rows:

* naive        - one file, rows in arbitrary order (what a quick `COPY ... TO` produces)
* partitioned  - hive-partitioned by pickup_year_month, rows still unordered
* optimised    - partitioned AND sorted by pickup_at (the Silver layout)

For each query we report latency (median of N warm runs) and a deterministic scan profile
from Parquet metadata: files, row groups, rows and compressed bytes that survive partition
pruning, row-group min/max pruning and column projection. That profile is what an engine
like DuckDB, Spark, Databricks or Snowflake (micro-partitions) can skip - it is the cost
driver on pay-per-scan warehouses.
"""

from __future__ import annotations

import json
import statistics
import time
from dataclasses import asdict, dataclass
from datetime import datetime
from pathlib import Path

import duckdb
import pyarrow.parquet as pq

from tlc_lakehouse.config import Settings


@dataclass(frozen=True)
class Query:
    name: str
    description: str
    months: tuple[str, ...] | None  # partition filter (None = all)
    pickup_range: tuple[str, str] | None  # row-group stats filter on pickup_at
    columns: tuple[str, ...] | None  # None = SELECT *
    sql: str  # {src} and {part_filter} placeholders


QUERIES = (
    Query(
        "one_day_revenue",
        "Revenue for one day (14 Feb 2021), 2 columns",
        ("2021-02",),
        ("2021-02-14", "2021-02-15"),
        ("pickup_at", "total_amount"),
        "SELECT count(*), sum(total_amount) FROM {src} WHERE {part_filter} "
        "pickup_at >= '2021-02-14' AND pickup_at < '2021-02-15'",
    ),
    Query(
        "one_day_select_star",
        "Same day, SELECT * (no column pruning)",
        ("2021-02",),
        ("2021-02-14", "2021-02-15"),
        None,
        "SELECT * FROM {src} WHERE {part_filter} pickup_at >= '2021-02-14' AND pickup_at < '2021-02-15'",
    ),
    Query(
        "month_zone_revenue",
        "March revenue by pickup zone, 2 columns",
        ("2021-03",),
        None,
        ("pu_location_id", "total_amount"),
        "SELECT pu_location_id, sum(total_amount) FROM {src} WHERE {part_filter} TRUE GROUP BY 1",
    ),
)


@dataclass
class Measurement:
    layout: str
    query: str
    median_ms: float
    files: int
    row_groups: int
    row_groups_total: int
    rows_scanned: int
    mb_scanned: float


def build_layouts(con: duckdb.DuckDBPyConnection, silver_view: str, out: Path) -> dict[str, Path]:
    out.mkdir(parents=True, exist_ok=True)
    naive, partitioned, optimised = out / "naive.parquet", out / "partitioned", out / "optimised"
    shuffled = f"(SELECT * EXCLUDE (trip_key) FROM {silver_view} ORDER BY hash(trip_token))"
    if not naive.exists():
        con.execute(f"COPY {shuffled} TO '{naive}' (FORMAT parquet, COMPRESSION zstd)")
    if not partitioned.exists():
        con.execute(
            f"COPY {shuffled} TO '{partitioned}' (FORMAT parquet, COMPRESSION zstd, "
            "PARTITION_BY (pickup_year_month))"
        )
    if not optimised.exists():
        # One writer thread keeps the global sort order intact across row groups; parallel
        # writers interleave sorted runs and widen each row group's min/max range.
        con.execute("SET threads = 1")
        con.execute(
            f"COPY (SELECT * EXCLUDE (trip_key) FROM {silver_view} ORDER BY pickup_at) "
            f"TO '{optimised}' (FORMAT parquet, COMPRESSION zstd, "
            "PARTITION_BY (pickup_year_month), ROW_GROUP_SIZE 131072)"
        )
    con.execute("RESET threads")
    return {"naive": naive, "partitioned": partitioned, "optimised": optimised}


def _files(layout: Path, months: tuple[str, ...] | None) -> list[Path]:
    if layout.is_file():
        return [layout]
    files = sorted(layout.glob("pickup_year_month=*/*.parquet"))
    if months:  # partition pruning happens on the path, before any file is opened
        files = [f for f in files if f.parent.name.split("=", 1)[1] in months]
    return files


def scan_profile(layout: Path, query: Query) -> tuple[int, int, int, int, int]:
    """(files, row_groups kept, row_groups total, rows, compressed bytes) the query must read."""
    files = _files(layout, query.months)
    kept = total = rows = nbytes = 0
    low, high = (
        (datetime.fromisoformat(query.pickup_range[0]), datetime.fromisoformat(query.pickup_range[1]))
        if query.pickup_range
        else (None, None)
    )
    for path in files:
        meta = pq.ParquetFile(path).metadata
        names = [meta.schema.column(i).name for i in range(meta.num_columns)]
        wanted = names if query.columns is None else [c for c in names if c in query.columns]
        for g in range(meta.num_row_groups):
            group = meta.row_group(g)
            total += 1
            if low is not None:
                stats = group.column(names.index("pickup_at")).statistics
                if stats is not None and stats.has_min_max and (stats.max < low or stats.min >= high):
                    continue  # row-group pruning by min/max statistics
            kept += 1
            rows += group.num_rows
            nbytes += sum(group.column(names.index(c)).total_compressed_size for c in wanted)
    return len(files), kept, total, rows, nbytes


def _source(layout: Path) -> str:
    if layout.is_file():
        return f"read_parquet('{layout}')"
    return (
        f"read_parquet('{layout}/*/*.parquet', hive_partitioning = true, "
        "hive_types = {'pickup_year_month': VARCHAR})"
    )


def measure(
    con: duckdb.DuckDBPyConnection, name: str, layout: Path, query: Query, repeats: int
) -> Measurement:
    part = (
        ""
        if layout.is_file() or not query.months
        else ("pickup_year_month IN (" + ", ".join(f"'{m}'" for m in query.months) + ") AND ")
    )
    sql = query.sql.format(src=_source(layout), part_filter=part)
    con.execute(sql).fetchall()  # warm-up
    timings = []
    for _ in range(repeats):
        start = time.perf_counter()
        con.execute(sql).fetchall()
        timings.append((time.perf_counter() - start) * 1000)
    files, kept, total, rows, nbytes = scan_profile(layout, query)
    return Measurement(
        name,
        query.name,
        round(statistics.median(timings), 1),
        files,
        kept,
        total,
        rows,
        round(nbytes / 1e6, 2),
    )


def run(settings: Settings, repeats: int = 5) -> list[Measurement]:
    from tlc_lakehouse import warehouse

    wh = warehouse.connect(settings.warehouse_path)
    out = settings.data_dir / "bench"
    try:
        layouts = build_layouts(wh, "lake.silver_trips", out)
    finally:
        wh.close()
    con = duckdb.connect()
    results = [measure(con, name, path, q, repeats) for q in QUERIES for name, path in layouts.items()]
    results += compaction_benchmark(settings, repeats)
    write_report(results, Path("benchmarks"))
    return results


def compaction_benchmark(settings: Settings, repeats: int, batches: int = 200) -> list[Measurement]:
    """Small-files problem: many micro-batch appends, then OPTIMIZE (Z-order on pickup_at)."""
    import shutil

    import pyarrow.compute as pc
    from deltalake import DeltaTable, write_deltalake

    from tlc_lakehouse.maintenance import optimize

    uri = str(settings.data_dir / "bench" / "small_files_delta")
    shutil.rmtree(uri, ignore_errors=True)  # always start from the fragmented state
    con = duckdb.connect()
    silver = DeltaTable(settings.table_uri("silver")).to_pyarrow_dataset()
    march = silver.to_table(filter=pc.field("pickup_year_month") == "2021-03").drop_columns(["trip_key"])
    march = con.sql("SELECT * FROM march ORDER BY hash(trip_token)").to_arrow_table()
    size = -(-march.num_rows // batches)
    for i in range(batches):  # micro-batch appends, like a streaming sink without compaction
        write_deltalake(uri, march.slice(i * size, size), mode="append")

    query = Query(
        "one_day_delta",
        "One day in March from a Delta table",
        None,
        ("2021-03-17", "2021-03-18"),
        ("pickup_at", "total_amount"),
        "",
    )

    def measure_delta(label: str) -> Measurement:
        files = [f.replace("file://", "") for f in DeltaTable(uri).file_uris()]
        listing = "[" + ", ".join(f"'{f}'" for f in files) + "]"
        sql = (
            f"SELECT count(*), sum(total_amount) FROM read_parquet({listing}) "
            "WHERE pickup_at >= '2021-03-17' AND pickup_at < '2021-03-18'"
        )
        con.execute(sql).fetchall()
        timings = []
        for _ in range(repeats):
            start = time.perf_counter()
            con.execute(sql).fetchall()
            timings.append((time.perf_counter() - start) * 1000)
        kept = total = rows = nbytes = 0
        for f in files:
            sub = scan_profile(Path(f), query)
            kept, total, rows, nbytes = kept + sub[1], total + sub[2], rows + sub[3], nbytes + sub[4]
        return Measurement(
            label,
            query.name,
            round(statistics.median(timings), 1),
            len(files),
            kept,
            total,
            rows,
            round(nbytes / 1e6, 2),
        )

    before = measure_delta(f"delta_{batches}_small_files")
    optimize(uri, z_order=("pickup_at",))
    after = measure_delta("delta_after_optimize_zorder")
    return [before, after]


def write_report(results: list[Measurement], directory: Path) -> None:
    directory.mkdir(exist_ok=True)
    (directory / "results.json").write_text(json.dumps([asdict(r) for r in results], indent=2))
    lines = [
        "# Benchmark results",
        "",
        "Generated by `make benchmark` on the real NYC TLC Silver data (2021-01..2021-03).",
        "Latency is the median of warm runs on one machine; scan columns come from Parquet",
        "metadata and are machine-independent.",
        "",
        "| Query | Layout | Median ms | Files | Row groups read / total | Rows scanned | MB scanned |",
        "| --- | --- | ---: | ---: | ---: | ---: | ---: |",
    ]
    for r in results:
        lines.append(
            f"| {r.query} | {r.layout} | {r.median_ms:,.1f} | {r.files} | "
            f"{r.row_groups} / {r.row_groups_total} | {r.rows_scanned:,} | {r.mb_scanned:,.2f} |"
        )
    (directory / "RESULTS.md").write_text("\n".join(lines) + "\n")
