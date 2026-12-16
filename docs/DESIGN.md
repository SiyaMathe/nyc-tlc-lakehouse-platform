# Design note: why this codebase is mostly functional

**Pure functions and frozen dataclasses for a batch pipeline. Interfaces only where
implementations actually vary.**

## The shape of the problem

A batch lakehouse run does one thing per month: read a file, then compute Bronze, Silver and
Quarantine. It reconciles them and swaps one partition. Every step is a transformation from
inputs to outputs. Nothing here needs objects that hold changing state over time. So the code
follows the data:

| Building block | Used for | Examples |
| --- | --- | --- |
| **Frozen dataclasses** | Values passed between steps. They are immutable, hashable and compared by value | `YearMonth`, `Settings`, `Contract`, `CheckResult`, `Alert`, `SilverStats`, `PartitionResult` |
| **Pure functions** | Rules and computations. Same inputs give the same output, and they can be tested without I/O | `partitions.parse_range`, `keys.batch_id`, `checks.reconcile_source_to_lake`, `checks.quarantine_rate`, `contracts` → SQL |
| **Thin I/O functions** | The edges: downloads, Delta writes, DuckDB queries, webhooks | `sources.ensure_trips`, `lake.build_silver`, `warehouse.register_lake`, `alerts.emit` |
| **One orchestrating function** | Order of steps, the transaction and the watermark | `pipeline.run_partition` |

## Why this works well here

- **Idempotency is easier to reason about.** `batch_id` is a pure function of (file hash,
  contract version). A run either changes nothing or replaces exactly one partition, and
  no hidden object state can affect that outcome.
- **Immutability prevents a whole class of bugs.** A `CheckResult` or `Settings` can't
  change after it is created, so a check can't quietly edit the config another step reads.
- **Tests stay cheap.** Most of the unit suite calls pure functions with literal values and
  needs no fixtures or mocks. Only the edges need a temporary lake.
- **Dependencies point one way.** `cli` → `pipeline` → (`sources`, `lake`, `checks`,
  `warehouse`, `alerts`) → (`partitions`, `contracts`, `db`). Low-level modules never import
  the orchestration layer.

## Where variation is handled, and why there are no class hierarchies

- **Data sources** (`official` Parquet vs `mirror` CSV.gz) differ only in URL and file
  format. A lookup table (`sources.URLS`) and one canonical-schema reader handle this. A
  `Source` base class with two subclasses would add a type per *configuration value*, not
  per *behaviour*.
- **Data quality rules** live in YAML (`contracts/`) and compile to SQL. Adding a rule is a
  data change, not a new class.
- **Retry** is a higher-order function (`retry.retry`), the functional form of a decorator
  or strategy.

Interfaces (`typing.Protocol` or an ABC) belong where implementations genuinely differ in
behaviour and several of them exist at once. Examples are payment providers, storage
backends or pricing engines in a retail system. Here they would be the next step if, for
example, the alert sink became pluggable (log, Slack, PagerDuty) or the engine changed per
environment (DuckDB locally, Spark in production). Until then, a function with a clear
signature *is* the interface.

## Type safety

The package is checked with **`mypy --strict`** (`make typecheck`, and on every CI run).
Strict mode turns these conventions into enforced contracts. Every function has a complete
signature, generics are parameterised (`dict[str, Any]`, not `dict`), and `None` must be
handled explicitly. One example: DuckDB's `fetchone()` returns `tuple | None`, so aggregate
queries go through `db.fetch_one`. It guarantees exactly one row and fails with a clear
error if that's not true. The only exception is `pyarrow`, which ships no type
information.
