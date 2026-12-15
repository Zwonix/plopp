"""Daily compressed backup utility for closed UTC partitions and SQLite metadata."""

from __future__ import annotations

import datetime as dt
import os
import sqlite3
import tarfile
from pathlib import Path

import structlog

log = structlog.get_logger(__name__)


def create_backup(
    *,
    raw_dir: Path,
    metadata_db_path: Path,
    backup_dir: Path,
    target_date: str | None = None,
) -> Path:
    """Create a .tar.gz backup of closed UTC date partitions + consistent SQLite backup.

    Never modifies or deletes raw Parquet files.
    """
    backup_dir.mkdir(parents=True, exist_ok=True)
    today_utc = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d")
    stamp = target_date or today_utc
    archive_path = backup_dir / f"plopp-backup-{stamp}.tar.gz"
    tmp_archive = backup_dir / f".plopp-backup-{stamp}.tar.gz.tmp"
    db_snapshot_path = backup_dir / f".metadata-snapshot-{stamp}.sqlite"

    try:
        if metadata_db_path.exists():
            src_conn = sqlite3.connect(str(metadata_db_path))
            dst_conn = sqlite3.connect(str(db_snapshot_path))
            try:
                src_conn.backup(dst_conn)
            finally:
                dst_conn.close()
                src_conn.close()

        with tarfile.open(tmp_archive, "w:gz") as tar:
            if db_snapshot_path.exists():
                tar.add(db_snapshot_path, arcname="metadata.sqlite")

            if raw_dir.exists():
                for date_dir in raw_dir.glob("source=*/table=*/date=*"):
                    if not date_dir.is_dir():
                        continue
                    part_date = date_dir.name.split("=", 1)[-1]
                    # If target_date is specified, archive that exact date;
                    # otherwise archive all closed partitions strictly before today_utc.
                    if target_date is not None:
                        if part_date != target_date:
                            continue
                    elif part_date >= today_utc:
                        continue

                    rel = date_dir.relative_to(raw_dir)
                    for pq_file in sorted(date_dir.glob("*.parquet")):
                        tar.add(pq_file, arcname=str(Path("raw") / rel / pq_file.name))

        os.replace(tmp_archive, archive_path)
        log.info("backup_created", archive=str(archive_path))
        return archive_path
    finally:
        if db_snapshot_path.exists():
            db_snapshot_path.unlink(missing_ok=True)
        if tmp_archive.exists():
            tmp_archive.unlink(missing_ok=True)
