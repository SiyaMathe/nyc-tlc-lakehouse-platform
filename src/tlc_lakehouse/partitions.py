"""Monthly partitions: the unit of ingestion, backfill, replay and rollback."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime

_PATTERN = re.compile(r"^(\d{4})-(\d{2})$")


@dataclass(frozen=True, order=True)
class YearMonth:
    year: int
    month: int

    def __post_init__(self) -> None:
        if not 1 <= self.month <= 12:
            raise ValueError(f"month must be 1-12, got {self.month}")
        if not 2009 <= self.year <= 2100:
            raise ValueError(f"year out of range: {self.year}")

    @classmethod
    def parse(cls, text: str) -> YearMonth:
        match = _PATTERN.match(text.strip())
        if not match:
            raise ValueError(f"expected YYYY-MM, got {text!r}")
        return cls(int(match.group(1)), int(match.group(2)))

    def __str__(self) -> str:
        return f"{self.year:04d}-{self.month:02d}"

    def next(self) -> YearMonth:
        return YearMonth(self.year + (self.month == 12), self.month % 12 + 1)

    @property
    def start(self) -> datetime:
        return datetime(self.year, self.month, 1)

    @property
    def end(self) -> datetime:
        """Exclusive upper bound."""
        return self.next().start


def parse_range(spec: str) -> list[YearMonth]:
    """Parse '2021-01', '2021-01..2021-03' or '2021-01,2021-03' into sorted partitions."""
    months: set[YearMonth] = set()
    for part in spec.split(","):
        part = part.strip()
        if ".." in part:
            first, last = (YearMonth.parse(p) for p in part.split("..", 1))
            if last < first:
                raise ValueError(f"range end before start: {part}")
            current = first
            while current <= last:
                months.add(current)
                current = current.next()
        elif part:
            months.add(YearMonth.parse(part))
    if not months:
        raise ValueError("no partitions given")
    return sorted(months)
