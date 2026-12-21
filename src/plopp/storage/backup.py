"""Daily compressed backup utility for closed UTC partitions and SQLite metadata."""

from __future__ import annotations

import asyncio
import datetime as dt
import ntpath
import os
import shutil
import sqlite3
import tarfile
import tempfile
import zlib
from dataclasses import dataclass
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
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


@dataclass(frozen=True, slots=True)
class RestoreCheckResult:
    """Outcome of extracting and verifying a Plopp backup archive in isolation."""

    archive_path: Path
    ok: bool
    extracted_files: int = 0
    metadata_present: bool = False
    sqlite_integrity: str = "missing"
    sqlite_integrity_ok: bool | None = None
    markets_count: int = 0
    parquet_files_checked: int = 0
    parquet_files_ok: int = 0
    parquet_files_corrupted: int = 0
    parquet_rows_verified: int = 0
    errors: tuple[str, ...] = ()


def find_latest_backup(backup_dir: Path) -> Path | None:
    """Return the newest plopp backup archive in backup_dir, or None."""
    if not backup_dir.exists() or not backup_dir.is_dir():
        return None
    candidates = list(backup_dir.glob("plopp-backup-*.tar.gz")) + list(
        backup_dir.glob("plopp_backup_*.tar.gz")
    )
    if not candidates:
        return None
    unique = {p.resolve(): p for p in candidates}.values()
    return max(unique, key=lambda p: (p.name.replace("_", "-"), p.stat().st_mtime))


def _safe_extract_tar(tar: tarfile.TarFile, dest_dir: Path) -> int:
    """Validate all tar members against traversal/links before extracting into dest_dir."""
    dest_resolved = dest_dir.resolve()
    members = tar.getmembers()
    plan: list[tuple[tarfile.TarInfo, Path]] = []

    for member in members:
        raw_name = member.name
        norm_name = raw_name.replace("\\", "/")
        if not norm_name or norm_name.startswith("/") or ntpath.splitdrive(raw_name)[0]:
            raise ValueError(f"Unsafe tar member path: {raw_name!r}")
        parts = [p for p in norm_name.split("/") if p not in ("", ".")]
        if ".." in parts:
            raise ValueError(f"Unsafe tar member traversal: {raw_name!r}")
        if not (member.isdir() or member.isreg()):
            raise ValueError(f"Unsafe tar member type: {raw_name!r}")
        if member.isreg() and not parts:
            raise ValueError(f"Invalid tar file member name: {raw_name!r}")
        target = (dest_resolved / Path(*parts)).resolve() if parts else dest_resolved
        if target != dest_resolved and not target.is_relative_to(dest_resolved):
            raise ValueError(f"Tar member escapes destination: {raw_name!r}")
        plan.append((member, target))

    extracted_files = 0
    for member, target in plan:
        if member.isdir():
            target.mkdir(parents=True, exist_ok=True)
            continue
        target.parent.mkdir(parents=True, exist_ok=True)
        src = tar.extractfile(member)
        if src is None:
            raise ValueError(f"Could not read tar member payload: {member.name!r}")
        with src, target.open("wb") as dst:
            shutil.copyfileobj(src, dst)
        extracted_files += 1

    return extracted_files


def _verify_sqlite_metadata(meta_path: Path) -> tuple[bool, str, int]:
    """Run PRAGMA integrity_check and return markets table row count if present."""
    if meta_path.stat().st_size == 0:
        return False, "empty (0-byte) sqlite file", 0
    conn = sqlite3.connect(str(meta_path))
    try:
        rows = conn.execute("PRAGMA integrity_check").fetchall()
        if rows != [("ok",)]:
            detail = "; ".join(str(r[0]) for r in rows) if rows else "empty integrity_check result"
            return False, detail, 0

        has_markets = (
            conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='markets'"
            ).fetchone()
            is not None
        )
        if not has_markets:
            return True, "ok", 0

        cnt_row = conn.execute("SELECT COUNT(*) FROM markets").fetchone()
        markets_count = int(cnt_row[0]) if cnt_row is not None else 0
        return True, "ok", markets_count
    except sqlite3.Error as exc:
        return False, str(exc), 0
    finally:
        conn.close()


def verify_backup_archive(archive_path: Path, check_parquet: bool = True) -> RestoreCheckResult:
    """Safely extract a .tar.gz backup into a TemporaryDirectory and verify SQLite + Parquet."""
    if not archive_path.exists() or not archive_path.is_file():
        return RestoreCheckResult(
            archive_path=archive_path,
            ok=False,
            errors=(f"Archive not found: {archive_path}",),
        )

    errors: list[str] = []
    with tempfile.TemporaryDirectory(prefix="plopp-restore-") as tmp_dir:
        tmp_root = Path(tmp_dir)
        try:
            with tarfile.open(archive_path, "r:gz") as tar:
                extracted_files = _safe_extract_tar(tar, tmp_root)
        except (tarfile.TarError, EOFError, OSError, zlib.error, ValueError) as exc:
            return RestoreCheckResult(
                archive_path=archive_path,
                ok=False,
                errors=(f"Archive extraction failed: {exc}",),
            )

        meta_path = tmp_root / "metadata.sqlite"
        if not meta_path.is_file():
            found_meta = sorted(p for p in tmp_root.rglob("metadata.sqlite") if p.is_file())
            if found_meta:
                meta_path = found_meta[0]

        metadata_present = meta_path.is_file()
        sqlite_integrity = "missing"
        sqlite_integrity_ok: bool | None = None
        markets_count = 0

        if metadata_present:
            sqlite_ok, sqlite_integrity, markets_count = _verify_sqlite_metadata(meta_path)
            sqlite_integrity_ok = sqlite_ok
            if not sqlite_ok:
                errors.append(f"SQLite metadata.sqlite check failed: {sqlite_integrity}")

        pq_checked = 0
        pq_ok = 0
        pq_corrupted = 0
        pq_rows = 0

        if check_parquet:
            parquet_files = sorted(p for p in tmp_root.rglob("*.parquet") if p.is_file())
            pq_checked = len(parquet_files)
            for pq_path in parquet_files:
                try:
                    table = pq.read_table(pq_path)
                    pq_rows += int(table.num_rows)
                    pq_ok += 1
                except (pa.ArrowException, OSError, ValueError, RuntimeError) as exc:
                    pq_corrupted += 1
                    rel = pq_path.relative_to(tmp_root).as_posix()
                    errors.append(f"Corrupted Parquet file {rel}: {exc}")

        return RestoreCheckResult(
            archive_path=archive_path,
            ok=len(errors) == 0,
            extracted_files=extracted_files,
            metadata_present=metadata_present,
            sqlite_integrity=sqlite_integrity,
            sqlite_integrity_ok=sqlite_integrity_ok,
            markets_count=markets_count,
            parquet_files_checked=pq_checked,
            parquet_files_ok=pq_ok,
            parquet_files_corrupted=pq_corrupted,
            parquet_rows_verified=pq_rows,
            errors=tuple(errors),
        )
