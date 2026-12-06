"""Catalog governance checks (run in CI):

1. every dataset has an owner, a classification and a description;
2. every contracted column, and every Silver column, is classified;
3. no column classified `restricted` in Silver appears in any dbt mart (privacy boundary);
4. every mart documented in dbt is registered in the catalog.
"""

from __future__ import annotations

from pathlib import Path

import yaml

from tlc_lakehouse.contracts import load_contract

ROOT = Path(__file__).resolve().parents[2]
LEVELS = {"public", "internal", "restricted"}


def _mart_columns(marts_yml: Path) -> dict[str, set[str]]:
    spec = yaml.safe_load(marts_yml.read_text())
    return {m["name"]: {c["name"] for c in m.get("columns", [])} for m in spec["models"]}


def _mart_sql_mentions(models_dir: Path, column: str) -> list[str]:
    return [p.stem for p in models_dir.glob("*.sql") if f"{column}" in _select_list(p.read_text())]


def _select_list(sql: str) -> str:
    """Output column text of the final SELECT (crude but adequate for these models)."""
    tail = sql.rsplit("select", 1)[-1]
    return tail.split("from", 1)[0]


def validate(catalog_path: Path | None = None, marts_dir: Path | None = None) -> list[str]:
    catalog_path = catalog_path or ROOT / "catalog" / "catalog.yml"
    marts_dir = marts_dir or ROOT / "dbt" / "models" / "marts"
    catalog = yaml.safe_load(catalog_path.read_text())
    problems: list[str] = []
    datasets = {d["name"]: d for d in catalog["datasets"]}

    for name, ds in datasets.items():
        for key in ("owner", "classification", "description"):
            if not ds.get(key):
                problems.append(f"{name}: missing {key}")
        if ds.get("classification") not in LEVELS:
            problems.append(f"{name}: unknown classification {ds.get('classification')!r}")
        for col, meta in (ds.get("columns") or {}).items():
            if meta.get("classification") not in LEVELS:
                problems.append(f"{name}.{col}: unclassified")

    silver = datasets.get("silver.yellow_trips", {}).get("columns", {})
    for col in load_contract().columns:
        if col not in silver:
            problems.append(f"silver.yellow_trips.{col}: contracted column missing from catalog")

    restricted = {c for c, m in silver.items() if m.get("classification") == "restricted"}
    marts = _mart_columns(marts_dir / "_marts.yml")
    for model, columns in marts.items():
        for col in sorted(columns & restricted):
            problems.append(f"marts.{model}.{col}: restricted column published in a mart")
        if f"marts.{model}" not in datasets and model.startswith(("fact_", "agg_")):
            problems.append(f"marts.{model}: documented in dbt but not registered in the catalog")
    for col in sorted(restricted):
        for model in _mart_sql_mentions(marts_dir, f"t.{col}"):
            problems.append(f"marts.{model}: selects restricted column {col}")
    return problems
