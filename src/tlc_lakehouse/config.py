"""Runtime settings from environment variables (see .env.example)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    data_dir: Path
    source: str  # "official" (TLC CloudFront Parquet) or "mirror" (GitHub CSV.gz copy)
    token_secret: str
    alert_webhook_url: str | None
    max_quarantine_rate: float  # fail the partition above this share of rejected rows
    volume_tolerance: float  # warn when a partition deviates more than this from the trailing mean
    max_hours_since_success: float  # pipeline freshness SLA

    @property
    def landing_dir(self) -> Path:
        return self.data_dir / "landing"

    @property
    def lake_dir(self) -> Path:
        return self.data_dir / "lake"

    @property
    def warehouse_path(self) -> Path:
        return self.data_dir / "warehouse.duckdb"

    def table_uri(self, layer: str) -> str:
        return str(self.lake_dir / layer / "yellow_trips")

    @classmethod
    def from_env(cls) -> Settings:
        return cls(
            data_dir=Path(os.environ.get("TLC_DATA_DIR", "data")).resolve(),
            source=os.environ.get("TLC_SOURCE", "official"),
            token_secret=os.environ.get("TLC_TOKEN_SECRET", "local-dev-only-secret"),
            alert_webhook_url=os.environ.get("TLC_ALERT_WEBHOOK_URL") or None,
            max_quarantine_rate=float(os.environ.get("TLC_MAX_QUARANTINE_RATE", "0.05")),
            volume_tolerance=float(os.environ.get("TLC_VOLUME_TOLERANCE", "0.5")),
            max_hours_since_success=float(os.environ.get("TLC_MAX_HOURS_SINCE_SUCCESS", "840")),
        )
