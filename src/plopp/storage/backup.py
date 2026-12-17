"""Daily compressed backup utility for closed UTC partitions and SQLite metadata."""

from __future__ import annotations

import asyncio
import datetime as dt
import os
import sqlite3
import tarfile
from pathlib import Path

import structlog

from plopp.storage.compaction import (
    CompactionAlreadyRunningError,
    compact_closed_partitions,
)

log = structlog.get_logger(__name__)


def _snapshot_sqlite(src_path: Path, dst_path: Path) -> bool:
    """Create a WAL-consistent online SQLite snapshot if src_path exists."""
    if not src_path.exists():
        return False
    src_conn = sqlite3.connect(str(src_path))
    dst_conn = sqlite3.connect(str(dst_path))
    try:
        src_conn.backup(dst_conn)
        return True
    finally:
        dst_conn.close()
        src_conn.close()


def seconds_until_next_utc(*, hour: int = 0, minute: int = 5, now_utc: dt.datetime | None = None) -> float:
    """Seconds until the next occurrence of (hour, minute) UTC."""
    now = now_utc or dt.datetime.now(dt.UTC)
    candidate = now.replace(hour=hour, minute=minute, second=0, microsecond=0)
    if candidate <= now:
        candidate += dt.timedelta(days=1)
    return max(1.0, (candidate - now).total_seconds())


def prune_old_backups(backup_dir: Path, keep_last: int = 14) -> list[Path]:
    """Delete oldest plopp-backup-*.tar.gz archives beyond keep_last (if keep_last > 0)."""
    if keep_last <= 0 or not backup_dir.exists():
        return []
    archives = sorted(backup_dir.glob("plopp-backup-*.tar.gz"))
    if len(archives) <= keep_last:
        return []
    removed: list[Path] = []
    for old_path in archives[: len(archives) - keep_last]:
        old_path.unlink(missing_ok=True)
        removed.append(old_path)
    return removed


def create_backup(
    *,
    raw_dir: Path,
    metadata_db_path: Path,
    backup_dir: Path,
    experiments_db_path: Path | None = None,
    target_date: str | None = None,
    keep_last: int | None = None,
    compact_before_backup: bool = True,
) -> Path:
    """Create a .tar.gz backup of closed UTC partitions + consistent SQLite backups.

    Never modifies or deletes raw Parquet data rows. Uses POSIX forward slashes in tar headers.
    """
    if compact_before_backup and raw_dir.exists():
        try:
            compact_closed_partitions(raw_dir, target_date=target_date)
        except (CompactionAlreadyRunningError, OSError, ValueError, RuntimeError) as exc:
            log.warning("pre_backup_compaction_skipped", error=str(exc))

    backup_dir.mkdir(parents=True, exist_ok=True)
    today_utc = dt.datetime.now(dt.UTC).strftime("%Y-%m-%d")
    stamp = target_date or today_utc
    archive_path = backup_dir / f"plopp-backup-{stamp}.tar.gz"
    tmp_archive = backup_dir / f".plopp-backup-{stamp}.tar.gz.tmp"
    db_snapshot_path = backup_dir / f".metadata-snapshot-{stamp}.sqlite"
    exp_snapshot_path = backup_dir / f".experiments-snapshot-{stamp}.sqlite"

    try:
        has_meta = _snapshot_sqlite(metadata_db_path, db_snapshot_path)
        has_exp = _snapshot_sqlite(experiments_db_path, exp_snapshot_path) if experiments_db_path else False

        with tarfile.open(tmp_archive, "w:gz") as tar:
            if has_meta and db_snapshot_path.exists():
                tar.add(db_snapshot_path, arcname="metadata.sqlite")
            if has_exp and exp_snapshot_path.exists():
                tar.add(exp_snapshot_path, arcname="research_out/experiments.sqlite")

            if raw_dir.exists():
                for date_dir in sorted(raw_dir.glob("source=*/table=*/date=*")):
                    if not date_dir.is_dir():
                        continue
                    part_date = date_dir.name.split("=", 1)[-1]
                    if target_date is not None:
                        if part_date != target_date:
                            continue
                    elif part_date >= today_utc:
                        continue

                    rel = date_dir.relative_to(raw_dir)
                    for pq_file in sorted(date_dir.glob("*.parquet")):
                        arc_posix = (Path("raw") / rel / pq_file.name).as_posix()
                        tar.add(pq_file, arcname=arc_posix)

        os.replace(tmp_archive, archive_path)
        if keep_last is not None:
            prune_old_backups(backup_dir, keep_last=keep_last)
        log.info("backup_created", archive=str(archive_path))
        return archive_path
    finally:
        db_snapshot_path.unlink(missing_ok=True)
        exp_snapshot_path.unlink(missing_ok=True)
        tmp_archive.unlink(missing_ok=True)


async def run_daily_backup_loop(
    *,
    raw_dir: Path,
    metadata_db_path: Path,
    backup_dir: Path,
    experiments_db_path: Path | None = None,
    utc_hour: int = 0,
    utc_minute: int = 5,
    keep_last: int = 14,
    stop_event: asyncio.Event | None = None,
    run_immediately: bool = False,
) -> None:
    """Run daily scheduled backups in a thread without blocking the caller event loop."""
    stopper = stop_event or asyncio.Event()
    if run_immediately and not stopper.is_set():
        await asyncio.to_thread(
            create_backup,
            raw_dir=raw_dir,
            metadata_db_path=metadata_db_path,
            backup_dir=backup_dir,
            experiments_db_path=experiments_db_path,
            keep_last=keep_last,
        )

    while not stopper.is_set():
        delay = seconds_until_next_utc(hour=utc_hour, minute=utc_minute)
        try:
            await asyncio.wait_for(stopper.wait(), timeout=delay)
            break
        except TimeoutError:
            pass
        try:
            await asyncio.to_thread(
                create_backup,
                raw_dir=raw_dir,
                metadata_db_path=metadata_db_path,
                backup_dir=backup_dir,
                experiments_db_path=experiments_db_path,
                keep_last=keep_last,
            )
        except (OSError, sqlite3.Error, tarfile.TarError, ValueError, RuntimeError) as exc:
            log.error("scheduled_backup_failed", error=str(exc))
