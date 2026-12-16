"""Table maintenance: compaction / Z-order and vacuum.

* OPTIMIZE rewrites many small files into fewer large ones (fewer file opens, better
  compression, tighter min/max statistics).
* Z-order (here on pickup_at) clusters rows so time-range filters skip most row groups.
* VACUUM deletes files no longer referenced by any version inside the retention window.
  Retention IS the time-travel window: vacuuming too aggressively removes the ability to
  roll back, so the default keeps 7 days (168 hours).
"""

from __future__ import annotations

from typing import Any

from deltalake import DeltaTable


def optimize(
    uri: str, z_order: tuple[str, ...] = ("pickup_at",), target_size: int = 128 * 1024 * 1024
) -> dict[str, Any]:
    table = DeltaTable(uri)
    files_before = len(table.file_uris())
    if z_order:
        metrics = table.optimize.z_order(list(z_order), target_size=target_size)
    else:
        metrics = table.optimize.compact(target_size=target_size)
    files_after = len(DeltaTable(uri).file_uris())
    return {
        "table": uri,
        "files_before": files_before,
        "files_after": files_after,
        "files_added": metrics.get("numFilesAdded"),
        "files_removed": metrics.get("numFilesRemoved"),
    }


def vacuum_report(uri: str, retention_hours: int = 168) -> list[str]:
    """Dry run: which files a vacuum would delete."""
    return DeltaTable(uri).vacuum(
        retention_hours=retention_hours, dry_run=True, enforce_retention_duration=True
    )
