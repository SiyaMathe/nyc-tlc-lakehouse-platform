"""Structured alerting: JSON log line + meta.alerts row + optional webhook (Slack/Teams/etc).

The process exit code is the last alert channel: orchestrators and CI fail on non-zero.
"""

from __future__ import annotations

import json
import logging
import sys
import urllib.request
from dataclasses import asdict, dataclass, field
from datetime import datetime
from enum import IntEnum
from typing import Any

import duckdb

from tlc_lakehouse.retry import retry

log = logging.getLogger(__name__)


class Severity(IntEnum):
    INFO = 0
    WARNING = 1
    CRITICAL = 2

    @property
    def exit_code(self) -> int:
        return {Severity.INFO: 0, Severity.WARNING: 0, Severity.CRITICAL: 3}[self]


@dataclass(frozen=True)
class Alert:
    check: str
    severity: Severity
    message: str
    partition: str | None = None
    run_id: str | None = None
    details: dict[str, Any] = field(default_factory=dict)
    raised_at: datetime = field(default_factory=lambda: datetime.now().replace(microsecond=0))

    def to_json(self) -> str:
        data = asdict(self) | {"severity": self.severity.name, "raised_at": self.raised_at.isoformat()}
        return json.dumps(data, default=str)


@retry(attempts=3, base=1.0, cap=10.0, retry_on=(OSError,))
def _post(url: str, body: bytes) -> None:
    request = urllib.request.Request(
        url, data=body, method="POST", headers={"Content-Type": "application/json"}
    )
    with urllib.request.urlopen(request, timeout=10):
        pass


def emit(alert: Alert, con: duckdb.DuckDBPyConnection | None = None, webhook_url: str | None = None) -> None:
    line = alert.to_json()
    print(line, file=sys.stderr)
    if con is not None:
        con.execute(
            "INSERT INTO meta.alerts VALUES (?, ?, ?, ?, ?, ?)",
            [alert.run_id, alert.severity.name, alert.check, alert.partition, alert.message, alert.raised_at],
        )
    if webhook_url and alert.severity >= Severity.WARNING:
        try:
            _post(
                webhook_url,
                json.dumps(
                    {
                        "text": f"[{alert.severity.name}] {alert.check}: {alert.message}",
                        "alert": json.loads(line),
                    }
                ).encode(),
            )
        except OSError:  # alerting must never mask the original failure
            log.exception("webhook delivery failed for %s", alert.check)
