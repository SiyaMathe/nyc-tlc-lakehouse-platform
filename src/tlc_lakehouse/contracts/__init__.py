"""Data contracts compiled to vectorised DuckDB SQL: one pass yields every violated rule."""

from __future__ import annotations

from dataclasses import dataclass
from functools import cache
from importlib import resources
from typing import Any

import yaml


@dataclass(frozen=True)
class Contract:
    name: str
    version: str
    owner: str
    columns: dict[str, dict[str, Any]]
    row_rules: tuple[tuple[str, str], ...]

    def reason_expressions(self) -> list[str]:
        """One SQL expression per rule: the reason code when violated, else NULL."""
        exprs: list[str] = []
        for column, rule in self.columns.items():
            if not rule.get("nullable", True):
                exprs.append(f"CASE WHEN {column} IS NULL THEN 'null:{column}' END")
            if "accepted" in rule:
                values = ", ".join(_literal(v) for v in rule["accepted"])
                exprs.append(f"CASE WHEN {column} NOT IN ({values}) THEN 'not_accepted:{column}' END")
            if "min" in rule:
                exprs.append(f"CASE WHEN {column} < {rule['min']} THEN 'below_min:{column}' END")
            if "max" in rule:
                exprs.append(f"CASE WHEN {column} > {rule['max']} THEN 'above_max:{column}' END")
        for name, sql in self.row_rules:
            exprs.append(f"CASE WHEN {sql} THEN '{name}' END")
        return exprs

    def reasons_sql(self) -> str:
        """A VARCHAR[] of violated rule codes (empty list = valid row)."""
        return f"list_filter([{', '.join(self.reason_expressions())}], lambda x: x IS NOT NULL)"


def _literal(value: Any) -> str:
    return f"'{value}'" if isinstance(value, str) else str(value)


def parse_contract(spec: dict[str, Any]) -> Contract:
    for column, rule in spec["columns"].items():
        unknown = set(rule) - {"nullable", "accepted", "min", "max"}
        if unknown:
            raise ValueError(f"{column}: unknown rule keys {sorted(unknown)}")
    rules = tuple((r["name"], r["sql"]) for r in spec.get("row_rules", []))
    names = [n for n, _ in rules]
    if len(names) != len(set(names)):
        raise ValueError("row rule names must be unique")
    return Contract(spec["name"], str(spec["version"]), spec["owner"], spec["columns"], rules)


@cache
def load_contract(name: str = "yellow_trips") -> Contract:
    text = resources.files(__package__).joinpath(f"{name}.yml").read_text(encoding="utf-8")
    return parse_contract(yaml.safe_load(text))
