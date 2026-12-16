# nyc-tlc-lakehouse-platform

[![CI](https://github.com/SiyaMathe/nyc-tlc-lakehouse-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/SiyaMathe/nyc-tlc-lakehouse-platform/actions/workflows/ci.yml)
[![E2E on real TLC data](https://github.com/SiyaMathe/nyc-tlc-lakehouse-platform/actions/workflows/e2e-real-data.yml/badge.svg)](https://github.com/SiyaMathe/nyc-tlc-lakehouse-platform/actions/workflows/e2e-real-data.yml)
![Python](https://img.shields.io/badge/python-3.11%20%7C%203.12-blue)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-deltalake%201.x-003366)
![dbt](https://img.shields.io/badge/dbt-1.9%2B-FF694B)
![Airflow](https://img.shields.io/badge/Airflow-3.x-017CEE)

A batch lakehouse for the public **NYC TLC Yellow Taxi** trip records, built around the
questions that come up in every data engineering interview: *How do you backfill a month
without corrupting the others? How do you roll back a bad load? How do you know nothing was
lost between layers? What does the layout do to scan cost?*

Each of those is answered with code, a runbook entry and a test.

## Scale proof (real data)

Three real months (Jan–Mar 2021), run on one laptop-class machine:

| | Rows | Notes |
| --- | ---: | --- |
| Source files | **4,666,625** | 1,369,765 + 1,371,708 + 1,925,152 |
| Silver (valid) | **4,625,263** | $81,906,650.17 total fares charged |
| Quarantine | **41,362** (0.89%) | Every row kept with its reason codes |
| `fact_trips` | **4,625,263** | Reconciled to Silver: rows and revenue exact |
| `agg_zone_daily` | 21,033 | Dashboard table (≈220× fewer rows than the fact) |

- **Ingestion:** about 7–9 seconds per month (download excluded): Bronze, Silver, Quarantine and
  seven reconciliation checks.
- **`dbt build`:** 54 nodes (seeds, snapshot, models, tests) in about 12 seconds.
- **A changed-month incremental rebuild:** about 1.4 seconds; a no-change run about 0.3 seconds.

What the contract caught in real TLC data:

| Reason | Rows |
| --- | ---: |
| Negative fare (refunds and voids) | 22,717 |
| Drop-off before pickup | 18,430 |
| Trip distance over 500 miles | 118 |
| Pickup outside the file's month | 88 |
| Duration over 24 hours | 10 |

(A row can break more than one rule.)

> These figures come from the DataTalksClub GitHub mirror of the TLC files (the same records
> as CSV.gz), because the official CloudFront bucket is not reachable from the environment I
> built this in. The [E2E workflow](.github/workflows/e2e-real-data.yml) runs the same
> pipeline monthly against the official Parquet files in GitHub Actions.

## Architecture

```mermaid
flowchart LR
    TLC["TLC monthly file<br/>Parquet or CSV.gz"] -->|"download: retries + jitter<br/>sha256 → batch_id"| L[("landing")]
    L --> B[("Bronze · Delta<br/>partition = source month")]
    B -->|"data contract<br/>(vectorised SQL)"| S[("Silver · Delta<br/>partition = pickup month<br/>sorted by pickup_at")]
    B -->|"violations + reasons"| Q[("Quarantine · Delta")]
    S --> R1{{"reconcile: source = Bronze<br/>= Silver + Quarantine"}}
    S --> V["lake.* views<br/>current Delta snapshot"]
    V --> STG["dbt staging"] --> INT["dbt intermediate<br/>privacy generalisation"]
    INT --> F["fact_trips<br/>incremental partition-replace"]
    SNAP["zones_snapshot (SCD2)"] --> DZ["dim_zone"]
    DZ --> F
    SEEDS["dim_vendor · dim_rate_code<br/>dim_payment_type · dim_date"] --> F
    F --> AGG["agg_zone_daily"]
    F --> R2{{"reconcile: Silver = fact"}}
    R1 & R2 --> META[("meta.* run log, watermarks,<br/>check results, alerts")]
```

Engine choices: Delta Lake via `deltalake` (time travel, partition-scoped overwrite,
OPTIMIZE and Z-order, with no Spark cluster) for the lake, and DuckDB plus `dbt-duckdb` for
the warehouse. The same patterns map one-to-one onto Databricks (Delta, `replaceWhere`,
`RESTORE`, `OPTIMIZE ZORDER BY`) and onto Snowflake or BigQuery (micro-partitions or
partitions, clustering keys).

## Quickstart

```bash
make setup && source .venv/bin/activate      # Windows: .venv\Scripts\activate
cp .env.example .env
make run MONTHS=2024-01..2024-03              # ingest → dbt build → reconcile → SLA
make benchmark                                # writes benchmarks/RESULTS.md
make test                                     # 37 tests, no downloads needed
```

The `tlc` CLI runs everything locally, with no Airflow cluster needed:

| Command | What it does |
| --- | --- |
| `tlc ingest 2024-01..2024-03` | Load months; unchanged months are skipped |
| `tlc backfill 2023-01..2023-12` | Force re-run a historical range |
| `tlc replay 2024-02` | Force re-run one month |
| `tlc reconcile-marts 2024-02` | Silver vs `fact_trips`, exact |
| `tlc sla-check` | Freshness SLA (exit code 3 on breach) |
| `tlc history silver` / `tlc rollback silver --version N` | Time-travel recovery |
| `tlc runs` | Recent runs from the audit log |
| `tlc benchmark` / `tlc compact` | Scan benchmarks / OPTIMIZE + Z-order |
| `tlc catalog-validate` | Governance checks (runs in CI) |

---

## Runbook

### 1. Backfills, idempotent re-runs and time-travel recovery

**Run keys.** Every execution gets a random `run_id`, which ties together its logs, audit
row, checks and alerts. Every source file gets a deterministic
`batch_id = sha256(file sha256 : contract version)`. The same bytes under the same rules always
give the same `batch_id`, and that is the idempotency key.

**Partition-scoped writes.** Each layer writes with
`write_deltalake(mode="overwrite", predicate="<partition> = '2024-02'")`. That's one atomic
Delta commit replacing exactly one month. Months are never appended to.

| Scenario | What to run | What happens |
| --- | --- | --- |
| Scheduled run, month already loaded | `tlc ingest 2024-02` | `batch_id` unchanged → **skipped**, no new Delta version |
| Airflow retries a task mid-way | (automatic) | Bronze and Silver commits are partition replaces; the watermark only moves after every check passes |
| TLC re-publishes a corrected month | `tlc ingest 2024-02` | New checksum → new `batch_id` → February replaced; other months untouched (tested) |
| Contract rule changed | Bump `version` in the contract, then `tlc backfill <range>` | Every month gets a new `batch_id`, so dbt rebuilds them all |
| Rebuild marts for one month only | `cd dbt && dbt build --vars '{partitions: ["2024-02"]}'` | `fact_trips` and `agg_zone_daily` delete and re-insert February only |
| A bad load reached Silver | `tlc history silver`, then `tlc rollback silver --version N`, then `make dbt-build` | Delta `RESTORE` to version N (a new commit, so history isn't rewritten); lake views re-pointed; watermarks rebuilt from the restored data; dbt rebuilds months whose `batch_id` changed back |
| Inspect a past state | `recovery.count_as_of(uri, version, ...)` | Reads Delta version N without restoring |

> **Retention is the recovery window.** `VACUUM` with the default 168 hours keeps 7 days of
> time travel. Vacuuming more aggressively saves storage but removes rollback points; that
> trade-off is set per table in the catalog.

### 2. SLAs, retries, dependencies and alerting

**Checks run on every partition.** Results go to `meta.check_results`.

| Check | Rule | Severity on failure |
| --- | --- | --- |
| `source_vs_bronze.rows` / `min_pickup` / `max_pickup` | Exactly equal | CRITICAL |
| `source_vs_bronze.total_amount` / `fare_amount` | Equal within $0.01 | CRITICAL |
| `bronze_vs_silver_plus_quarantine.rows` / `total_amount` | Nothing lost or invented | CRITICAL |
| `quality.quarantine_rate` | ≤ 5% of the month rejected (`TLC_MAX_QUARANTINE_RATE`) | CRITICAL |
| `sla.volume` | Within ±50% of the trailing 3-month mean | WARNING |
| `silver_vs_fact.rows` / `total_amount` | After dbt, exact | CRITICAL |
| `sla.freshness` | Last successful load ≤ 840 hours ago (TLC is monthly) | CRITICAL |

**Alerting has three channels:**
- a structured JSON line on stderr;
- a row in `meta.alerts`;
- a POST to `TLC_ALERT_WEBHOOK_URL` (Slack, Teams or any JSON webhook) for WARNING and
  CRITICAL alerts.

The process exit code (`3` = critical) is what fails an Airflow task or a CI step. A failed
partition never advances its watermark, and `run_range` stops at the first failure, so a later
month never lands on top of a broken one.

**Retries:**
- **HTTP downloads:** exponential backoff with full jitter, `sleep = uniform(0, min(cap, base·2ⁿ))`.
  The jitter stops many workers retrying in lockstep against a recovering server.
- **Airflow tasks:** 3 retries, `retry_exponential_backoff=True`, capped at 30 minutes.
- **The SLA task:** 0 retries, because a breach is a signal, not a transient error.
- **The source sensor:** `mode="reschedule"`, so it frees its worker slot between hourly pokes.
- **`max_active_runs=1`:** months land in order, and DuckDB has a single writer.

DAG: `wait_for_source → ingest_partition → dbt_build → reconcile_marts → sla_check`
([`orchestration/dags/tlc_lakehouse.py`](orchestration/dags/tlc_lakehouse.py)).

### 3. Storage layout, materialisation and query/scan optimisation

**Layout:**
- **Bronze** is partitioned by the source file's month: one file, one partition, one
  replaceable unit.
- **Silver** is partitioned by `pickup_year_month` and **sorted by `pickup_at`**, ZSTD-compressed
  with 131,072-row row groups. Sorting gives every row group a tight min/max range for its time
  window, so time filters skip most of the data.
- **Trips filed in the wrong month's file** are quarantined (`outside_source_partition`), so
  every Silver partition maps to exactly one source file.

**Incremental models:**
- `fact_trips` and `agg_zone_daily` use `incremental_strategy='delete+insert'` with
  `unique_key='pickup_year_month'`, which gives partition-replace semantics.
- The `partitions_to_process` macro picks months whose upstream `batch_id` isn't in the model
  yet, or exactly the months passed in `--vars`.
- A no-change run scans no fact data. A one-month backfill touches only that month.

**Benchmarks.** These are real Silver data from `make benchmark`, also in
[`benchmarks/RESULTS.md`](benchmarks/RESULTS.md):

| Query | Layout | Median ms | Row groups read | Rows scanned | MB scanned |
| --- | --- | ---: | ---: | ---: | ---: |
| One day's revenue (2 columns) | One file, unordered | 41.9 | 38 / 38 | 4,625,263 | 32.66 |
| | Partitioned by month | 13.5 | 13 / 13 | 1,358,500 | 9.15 |
| | Partitioned and sorted | **4.1** | **1 / 11** | **131,072** | **0.45** |
| Same day, `SELECT *` | Partitioned and sorted | 284.2 | 1 / 11 | 131,072 | 4.15 |
| March revenue by zone (2 columns) | One file, unordered | 23.4 | 38 / 38 | 4,625,263 | 9.69 |
| | Partitioned by month | 10.9 | 16 / 16 | 1,909,476 | 4.00 |
| One day from Delta | 200 small files (micro-batches) | 53.9 | 200 / 200 | 1,909,476 | 20.60 |
| | After `OPTIMIZE` + Z-order(`pickup_at`) | **5.4** | **1 / 2** | 1,048,576 | **3.91** |

What the benchmarks show:
- **Partitioning and sorting together** cut bytes scanned 73× for a one-day query.
- **`SELECT *` reads 9× more bytes** than the two columns actually needed.
- **Compacting 200 small files** gives a 10× faster query.
- **One caveat found by measuring:** writing sorted data with parallel writers interleaves the
  sort order across row groups (4 of 11 groups read instead of 1). The optimised layout is
  written with a single writer thread.

Scan columns are computed from Parquet metadata (partition pruning, then row-group min/max
pruning, then column projection), so they're machine-independent. Latency is the median of
warm runs on one machine.

**Compute sizing and cost controls:**

| Lever | Here | On Databricks or Snowflake |
| --- | --- | --- |
| Right-size the engine | `memory_limit: 4GB` and `threads` in `profiles.yml` | Smallest warehouse or cluster that meets the SLA; size by data scanned per run (one month ≈ 2–3M rows ≈ X-Small or a small job cluster) |
| Pay only while running | DuckDB runs in-process; nothing idles | Warehouse `AUTO_SUSPEND = 60`; job clusters with auto-terminate, not all-purpose clusters |
| Don't rescan history | Partition-replace incrementals; `--vars` backfills | Same models; `MERGE` or `INSERT OVERWRITE` on partitions |
| Read less | Partition pruning, sorting and column projection (benchmarks above) | Clustering keys or Z-order on the filter column; ban `SELECT *` in BI models |
| Serve aggregates | `agg_zone_daily` (21k rows) for dashboards | The same pattern, or materialised views |
| Cost vs freshness | Source is monthly, so the DAG runs monthly after release; the sensor polls hourly in reschedule mode | Don't schedule hourly runs for data that changes monthly; freshness beyond the source's cadence is pure cost |

### 4. Governance: catalog, PII and reconciliation

**Data catalog.** [`catalog/catalog.yml`](catalog/catalog.yml) is machine-readable. It records,
per dataset, the owner, classification, SLA, retention, partitioning, lineage and a description,
plus column-level classification for Silver. `tlc catalog-validate` runs in CI and fails if:
- a dataset is missing an owner or classification;
- a contracted column isn't classified;
- a **restricted** column appears in any mart.

The dbt `schema.yml` files carry the same ownership, classification and SLA metadata, and
`dbt docs generate` produces the lineage graph.

**Sensitive data.** TLC trip data contains no names or card numbers. The privacy risk is
**re-identification**: an exact pickup time plus zone can single out a person's trip. So:

| Column | Class | Handling |
| --- | --- | --- |
| `trip_key` (source row lineage) | restricted | Silver only; dropped in staging |
| `pickup_at`, `dropoff_at` (exact) | restricted | Silver only; marts get `pickup_date_key` + `pickup_hour` and `duration_minutes` (generalisation) |
| `trip_token` | internal | Keyed hash `sha256(secret ‖ trip_key)`: the only identifier in marts, and it can't be joined back to Silver without the secret |
| `pu_location_id`, `do_location_id` | internal | Zone level only (TLC stopped publishing coordinates in 2016) |
| Fares, distance, codes | public | Published by TLC |

**Access and retention boundaries.** Bronze, Silver and Quarantine are for data engineering
only. Marts are for analytics. Retention per dataset is in the catalog. A dbt test and a
pytest test both assert that no restricted column exists in the `marts` schema.

**Contracts and quarantine.**
[`contracts/yellow_trips.yml`](src/tlc_lakehouse/contracts/yellow_trips.yml) defines
nullability, accepted values, ranges and row rules. It compiles into one vectorised DuckDB
expression that returns every violated rule per row. Failing rows go to Quarantine with a
`reasons` array instead of being dropped, so nothing disappears silently. Source schema drift
is handled too: a missing required column fails fast, and optional or renamed columns
(`airport_fee` vs `Airport_fee`) are mapped automatically.

**Reconciliation.** Section 2 lists the checks: the source, Bronze, Silver plus Quarantine,
and the fact table must agree on rows, pickup bounds and money totals for every month.

---

## Data model

```mermaid
erDiagram
    fact_trips }o--|| dim_date : pickup_date_key
    fact_trips }o--|| dim_zone : pickup_zone_sk
    fact_trips }o--|| dim_zone : dropoff_zone_sk
    fact_trips }o--|| dim_vendor : vendor_key
    fact_trips }o--|| dim_rate_code : rate_code_key
    fact_trips }o--|| dim_payment_type : payment_type_key
    fact_trips {
        varchar trip_token
        varchar pickup_year_month
        int pickup_hour
        double duration_minutes
        decimal total_amount
    }
    dim_zone {
        varchar zone_sk
        int location_id
        timestamp valid_from
        timestamp valid_to
        boolean is_current
    }
```

- **Grain:** one row per valid trip.
- **`dim_zone` is SCD Type 2** (dbt snapshot, check strategy). The first version is back-dated
  so every historical trip resolves, and the fact joins the zone version valid at pickup time.
- **Unknown members** (`-1`) for vendor, rate code and payment type keep 305,668
  vendor-less 2021 trips instead of dropping them.
- **`fact_trips` has an enforced dbt model contract** (column names and types).

## Tests and CI

| Suite | Covers |
| --- | --- |
| `tests/test_units.py` (28) | Partition parsing, full-jitter backoff, every contract rule, source schema drift, reconciliation maths, volume and freshness SLAs, webhook alerts |
| `tests/test_pipeline.py` (9) | Quarantine routing; **idempotent re-run is a no-op**; **forced replay doesn't duplicate**; **backfill changes only its month**; quarantine-rate breach fails and keeps the watermark; CLI exit code 3; **time-travel rollback**; catalog blocks restricted columns; **dbt end to end, incremental, reconciled** |
| `tests/test_dag.py` (2) | DAG imports under Airflow 3.3.2, task order, retry policy |
| dbt tests (54 nodes) | Unique and not-null keys, relationships on every FK, accepted values, SCD2 one-current-version and no-overlap, **fact reconciles to Silver**, **aggregate reconciles to fact** |

CI ([`ci.yml`](.github/workflows/ci.yml)) runs ruff, `mypy --strict`, `dbt parse`, catalog governance, pytest
(including the dbt build) and DAG integrity with the official Airflow constraints. The
[E2E workflow](.github/workflows/e2e-real-data.yml) runs monthly on real official Parquet.

## Interview walkthrough: key trade-offs and decisions

1. **Why partition-replace rather than row-level MERGE?** TLC delivers whole months, and a
   corrected month replaces the old one. Swapping the partition is simpler, atomic and
   naturally idempotent. MERGE would also need a stable natural key, which TLC data doesn't
   have (no trip ID). Row-level MERGE is the right tool for CDC feeds, as in my
   `sa-transactions-streaming` repo.
2. **Why a deterministic `batch_id` and a random `run_id`?** The `run_id` identifies an
   attempt, for debugging. The `batch_id` identifies the content, for idempotency. Without
   that split, a retry looks like new data.
3. **Why quarantine instead of dropping or failing?** Dropping hides problems, and failing on
   0.9% bad rows blocks 99.1% good data. Quarantine keeps the feed flowing, keeps the evidence,
   and the rate threshold still stops a genuinely broken file.
4. **Why does a trip filed in the wrong month go to quarantine?** It keeps "one source file =
   one Silver partition", which is what makes replays safe. Moving it to its true month would
   let one file's replay silently change another month.
5. **Why reconcile money as well as rows?** Row counts can match while a type cast truncates
   cents. Summing `total_amount` as DECIMAL catches that. Floats would make the check noisy.
6. **Delta and DuckDB locally rather than Spark?** Same table format and guarantees (ACID,
   time travel, OPTIMIZE), and the whole platform runs on a laptop and in free CI. At larger
   volume, the Silver build moves to Spark on Databricks with the same layout and contract.
7. **What would change at 100× scale?** Spark or Databricks for Bronze and Silver; dbt on
   Databricks SQL or Snowflake; clustering on `pickup_at`; Airflow on Kubernetes or a managed
   service; alert routing to on-call. The partition model, contract, reconciliation and
   runbook all stay the same.
8. **Why no class hierarchies?** Pure functions and frozen dataclasses fit a batch pipeline;
   interfaces belong where implementations genuinely vary. See [docs/DESIGN.md](docs/DESIGN.md).
9. **What's deliberately not here?** Streaming (the source is monthly), row-level CDC, a
   managed catalog like Unity Catalog or DataHub (the YAML catalog shows the same metadata
   contract), and secret management beyond environment variables.

## Project structure

```
├── src/tlc_lakehouse/
│   ├── sources.py        download (retries + jitter), canonical schema across file vintages
│   ├── contracts/        YAML data contract → vectorised SQL reason codes
│   ├── lake.py           Bronze / Silver / Quarantine partition-replace writes (Delta)
│   ├── pipeline.py       per-partition run: skip-if-unchanged, checks, watermark, audit
│   ├── checks.py         reconciliation, quarantine rate, volume and freshness SLAs
│   ├── alerts.py         JSON log + meta.alerts + webhook; exit codes
│   ├── recovery.py       history, as-of reads, RESTORE rollback, watermark rebuild
│   ├── warehouse.py      DuckDB meta.* tables and lake.* views over Delta snapshots
│   ├── db.py             typed single-row query helper
│   ├── benchmark.py      layout benchmarks with Parquet-metadata scan profiles
│   ├── maintenance.py    OPTIMIZE / Z-order / VACUUM
│   ├── catalog.py        governance validation
│   └── cli.py            `tlc` command
├── dbt/                  staging → intermediate → marts, SCD2 snapshot, seeds, tests
├── orchestration/dags/   Airflow 3 DAG
├── catalog/catalog.yml   machine-readable catalog
├── benchmarks/           RESULTS.md, results.json
├── tests/                unit, integration, dbt end-to-end, DAG
├── docs/DESIGN.md        why the code is mostly functional; where interfaces would go
└── .github/workflows/    ci.yml, e2e-real-data.yml
```

## Data source and licence

Trip data: [NYC Taxi & Limousine Commission, TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
(public). Code: MIT.
