"""Run keys.

* ``run_id`` - unique per execution attempt (UUID). Ties logs, audit rows and alerts together.
* ``batch_id`` - deterministic: same source bytes + same contract version -> same batch_id.
  It is the idempotency key: an unchanged partition is skipped, and dbt rebuilds a partition
  only when its batch_id changed.
"""

from __future__ import annotations

import hashlib
import uuid
from pathlib import Path


def new_run_id() -> str:
    return uuid.uuid4().hex


def file_sha256(path: Path, chunk: int = 1 << 20) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while block := handle.read(chunk):
            digest.update(block)
    return digest.hexdigest()


def batch_id(source_sha256: str, contract_version: str) -> str:
    return hashlib.sha256(f"{source_sha256}:{contract_version}".encode()).hexdigest()[:16]
