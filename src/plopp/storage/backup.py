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


class InsufficientDiskSpaceError(OSError):
    """Raised before creating a backup when free disk space is below the safety threshold."""


def _cleanup_sqlite_paths(db_path: Path) -> None:
    for suffix in ("", "-wal", "-shm", "-journal"):
        Path(f"{db_path}{suffix}").unlink(missing_ok=True)


def _sqlite_size_with_wal(db_path: Path | None) -> int:
    if db_path is None or not db_path.exists():
        return 0
    total = 0
    for suffix in ("", "-wal"):
        p = Path(f"{db_path}{suffix}")
        if p.is_file():
            try:
                total += int(p.stat().st_size)
            except OSError:
                pass
    return total


def _snapshot_sqlite(src_path: Path, dst_path: Path) -> bool:
    """Create a WAL-consistent online SQLite snapshot if src_path exists."""
    if not src_path.exists() or not src_path.is_file():
        return False
    _cleanup_sqlite_paths(dst_path)
    src_conn = sqlite3.connect(str(src_path), timeout=15.0)
    dst_conn: sqlite3.Connection | None = None
    try:
        src_conn.execute("PRAGMA busy_timeout=5000")
        dst_conn = sqlite3.connect(str(dst_path), timeout=15.0)
        dst_conn.execute("PRAGMA journal_mode=DELETE")
        src_conn.backup(dst_conn, pages=256, sleep=0.05)
        dst_conn.commit()
        return True
    except Exception:
        if dst_conn is not None:
            try:
                dst_conn.close()
            except sqlite3.Error:
                pass
            dst_conn = None
        _cleanup_sqlite_paths(dst_path)
        raise
    finally:
        if dst_conn is not None:
            try:
                dst_conn.close()
            except sqlite3.Error:
                pass
        try:
            src_conn.close()
        except sqlite3.Error:
            pass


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
    archives = sorted(
        (p for p in backup_dir.glob("plopp-backup-*.tar.gz") if p.is_file()),
        key=lambda p: p.name,
    )
    if len(archives) <= keep_last:
        return []
    removed: list[Path] = []
    for old_path in archives[: len(archives) - keep_last]:
        try:
            old_path.unlink(missing_ok=True)
            removed.append(old_path)
        except OSError as exc:
            log.warning("backup_prune_unlink_failed", path=str(old_path), error=str(exc))
    return removed


def _collect_parquet_inputs(
    raw_dir: Path, *, target_date: str | None, today_utc: str
) -> tuple[list[tuple[Path, Path, str]], int]:
    """Collect (date_dir, pq_file, arc_posix) entries and total byte size."""
    entries: list[tuple[Path, Path, str]] = []
    total_bytes = 0
    if not raw_dir.exists():
        return entries, total_bytes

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
            if not pq_file.is_file():
                continue
            try:
                total_bytes += int(pq_file.stat().st_size)
            except OSError:
                continue
            arc_posix = (Path("raw") / rel / pq_file.name).as_posix()
            entries.append((date_dir, pq_file, arc_posix))
    return entries, total_bytes


def _check_disk_space_preflight(
    backup_dir: Path,
    *,
    parquet_bytes: int,
    sqlite_bytes: int,
    min_free_bytes: int = 0,
) -> None:
    """Abort before creating snapshots/tarballs if backup_dir lacks safe free space."""
    total_input = parquet_bytes + sqlite_bytes
    estimated_tar = int(parquet_bytes * 1.05 + sqlite_bytes * 1.1) + 65_536
    auto_headroom = min(64 * 1024 * 1024, max(256 * 1024, total_input // 10))
    required_bytes = sqlite_bytes + estimated_tar + max(int(min_free_bytes), auto_headroom)
    free_bytes = int(shutil.disk_usage(backup_dir).free)
    if free_bytes < required_bytes:
        log.error(
            "backup_aborted_insufficient_disk_space",
            backup_dir=str(backup_dir),
            free_bytes=free_bytes,
            required_bytes=required_bytes,
            parquet_bytes=parquet_bytes,
            sqlite_bytes=sqlite_bytes,
        )
        raise InsufficientDiskSpaceError(
            f"Insufficient free disk space in {backup_dir}: "
            f"free={free_bytes} bytes < required={required_bytes} bytes"
        )


def create_backup(
    *,
    raw_dir: Path,
    metadata_db_path: Path,
    backup_dir: Path,
    experiments_db_path: Path | None = None,
    target_date: str | None = None,
    keep_last: int | None = None,
    compact_before_backup: bool = True,
    min_free_bytes: int = 0,
) -> Path:
    """Create a .tar.gz backup of closed UTC partitions + consistent SQLite backups.

    Never modifies or deletes raw Parquet data rows. Uses POSIX forward slashes in tar headers.
    """
    now_utc = dt.datetime.now(dt.UTC)
    today_utc = now_utc.strftime("%Y-%m-%d")

    if compact_before_backup and raw_dir.exists():
        try:
            compact_closed_partitions(
                raw_dir,
                target_date=target_date,
                now_utc=now_utc,
                lock_timeout_seconds=10.0,
            )
        except (CompactionAlreadyRunningError, OSError, ValueError, RuntimeError, pa.ArrowException) as exc:
            log.warning("pre_backup_compaction_skipped", error=str(exc))

    backup_dir.mkdir(parents=True, exist_ok=True)
    stamp = target_date or today_utc
    archive_path = backup_dir / f"plopp-backup-{stamp}.tar.gz"
    tmp_archive = backup_dir / f".plopp-backup-{stamp}.tar.gz.tmp"
    db_snapshot_path = backup_dir / f".metadata-snapshot-{stamp}.sqlite"
    exp_snapshot_path = backup_dir / f".experiments-snapshot-{stamp}.sqlite"

    parquet_entries, parquet_bytes = _collect_parquet_inputs(
        raw_dir, target_date=target_date, today_utc=today_utc
    )
    sqlite_bytes = _sqlite_size_with_wal(metadata_db_path) + _sqlite_size_with_wal(
        experiments_db_path
    )
    _check_disk_space_preflight(
        backup_dir,
        parquet_bytes=parquet_bytes,
        sqlite_bytes=sqlite_bytes,
        min_free_bytes=min_free_bytes,
    )

    try:
        has_meta = _snapshot_sqlite(metadata_db_path, db_snapshot_path)
        has_exp = (
            _snapshot_sqlite(experiments_db_path, exp_snapshot_path)
            if experiments_db_path is not None
            else False
        )

        added_arcnames: set[str] = set()
        with tarfile.open(tmp_archive, "w:gz") as tar:
            if has_meta and db_snapshot_path.exists():
                tar.add(db_snapshot_path, arcname="metadata.sqlite", recursive=False)
            if has_exp and exp_snapshot_path.exists():
                tar.add(
                    exp_snapshot_path,
                    arcname="research_out/experiments.sqlite",
                    recursive=False,
                )

            rescanned_dirs: set[Path] = set()
            for date_dir, pq_file, arc_posix in parquet_entries:
                if arc_posix in added_arcnames:
                    continue
                try:
                    tar.add(pq_file, arcname=arc_posix, recursive=False)
                    added_arcnames.add(arc_posix)
                except FileNotFoundError:
                    # Handle concurrent compaction replacing part-* with compact-* cleanly
                    if date_dir in rescanned_dirs or not date_dir.exists():
                        log.warning("backup_parquet_file_vanished", path=str(pq_file))
                        continue
                    rescanned_dirs.add(date_dir)
                    rel = date_dir.relative_to(raw_dir)
                    for fresh_pq in sorted(date_dir.glob("*.parquet")):
                        if not fresh_pq.is_file():
                            continue
                        fresh_arc = (Path("raw") / rel / fresh_pq.name).as_posix()
                        if fresh_arc in added_arcnames:
                            continue
                        try:
                            tar.add(fresh_pq, arcname=fresh_arc, recursive=False)
                            added_arcnames.add(fresh_arc)
                        except FileNotFoundError:
                            log.warning("backup_parquet_file_vanished", path=str(fresh_pq))

        os.replace(tmp_archive, archive_path)
        if keep_last is not None:
            prune_old_backups(backup_dir, keep_last=keep_last)
        log.info("backup_created", archive=str(archive_path))
        return archive_path
    finally:
        _cleanup_sqlite_paths(db_snapshot_path)
        _cleanup_sqlite_paths(exp_snapshot_path)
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
        if stopper.is_set():
            break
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
    experiments_present: bool = False
    experiments_integrity: str = "missing"
    experiments_integrity_ok: bool | None = None


def find_latest_backup(backup_dir: Path) -> Path | None:
    """Return the newest plopp backup archive in backup_dir, or None."""
    if not backup_dir.exists() or not backup_dir.is_dir():
        return None
    candidates = [
        p
        for p in (
            list(backup_dir.glob("plopp-backup-*.tar.gz"))
            + list(backup_dir.glob("plopp_backup_*.tar.gz"))
        )
        if p.is_file()
    ]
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
        if member.issym() or member.islnk():
            raise ValueError(f"Unsafe tar link member (symlink/hardlink): {raw_name!r}")
        if not (member.isdir() or member.isreg()):
            raise ValueError(f"Unsafe tar member type: {raw_name!r}")
        if member.size < 0:
            raise ValueError(f"Invalid negative tar member size: {raw_name!r}")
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


def _verify_sqlite_file(db_path: Path, *, count_table: str | None = None) -> tuple[bool, str, int]:
    """Run PRAGMA integrity_check on a SQLite file and optionally return row count of count_table."""
    if db_path.stat().st_size == 0:
        return False, "empty (0-byte) sqlite file", 0
    conn = sqlite3.connect(str(db_path))
    try:
        rows = conn.execute("PRAGMA integrity_check").fetchall()
        if rows != [("ok",)]:
            detail = "; ".join(str(r[0]) for r in rows) if rows else "empty integrity_check result"
            return False, detail, 0

        if not count_table:
            return True, "ok", 0

        has_table = (
            conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
                (count_table,),
            ).fetchone()
            is not None
        )
        if not has_table:
            return True, "ok", 0

        cnt_row = conn.execute(f"SELECT COUNT(*) FROM {count_table}").fetchone()
        cnt_val = int(cnt_row[0]) if cnt_row is not None else 0
        return True, "ok", cnt_val
    except sqlite3.Error as exc:
        return False, str(exc), 0
    finally:
        conn.close()


def _verify_sqlite_metadata(meta_path: Path) -> tuple[bool, str, int]:
    """Run PRAGMA integrity_check and return markets table row count if present."""
    return _verify_sqlite_file(meta_path, count_table="markets")


def _verify_parquet_file_streaming(pq_path: Path) -> int:
    """Verify every row group and batch of pq_path in bounded memory; return total verified rows."""
    with pq.ParquetFile(pq_path, page_checksum_verification=True) as pf:
        meta = pf.metadata
        expected_rows = int(meta.num_rows)
        num_rgs = int(pf.num_row_groups)
        if expected_rows > 0 and num_rgs == 0:
            raise ValueError(
                f"Parquet metadata claims {expected_rows} rows but file has 0 row groups"
            )

        total_uncomp = sum(
            max(0, int(meta.row_group(i).total_byte_size)) for i in range(num_rgs)
        )
        avg_row_bytes = max(32, total_uncomp // max(1, expected_rows))
        batch_rows = max(256, min(32_768, (8 * 1024 * 1024) // avg_row_bytes))

        file_rows = 0
        for rg_idx in range(num_rgs):
            rg_expected = int(meta.row_group(rg_idx).num_rows)
            rg_actual = 0
            for batch in pf.iter_batches(batch_size=batch_rows, row_groups=[rg_idx]):
                rg_actual += int(batch.num_rows)
            if rg_actual != rg_expected:
                raise ValueError(
                    f"Row group {rg_idx} truncated: expected {rg_expected} rows, got {rg_actual}"
                )
            file_rows += rg_actual

        if file_rows != expected_rows:
            raise ValueError(
                f"Parquet row count mismatch: footer={expected_rows}, verified={file_rows}"
            )
        return file_rows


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

        exp_path = tmp_root / "research_out" / "experiments.sqlite"
        if not exp_path.is_file():
            found_exp = sorted(p for p in tmp_root.rglob("experiments.sqlite") if p.is_file())
            if found_exp:
                exp_path = found_exp[0]

        experiments_present = exp_path.is_file()
        experiments_integrity = "missing"
        experiments_integrity_ok: bool | None = None
        if experiments_present:
            exp_ok, experiments_integrity, _ = _verify_sqlite_file(exp_path)
            experiments_integrity_ok = exp_ok
            if not exp_ok:
                errors.append(f"SQLite experiments.sqlite check failed: {experiments_integrity}")

        pq_checked = 0
        pq_ok = 0
        pq_corrupted = 0
        pq_rows = 0

        parquet_files = sorted(p for p in tmp_root.rglob("*.parquet") if p.is_file())
        if check_parquet:
            pq_checked = len(parquet_files)
            for pq_path in parquet_files:
                try:
                    pq_rows += _verify_parquet_file_streaming(pq_path)
                    pq_ok += 1
                except (pa.ArrowException, OSError, ValueError, RuntimeError) as exc:
                    pq_corrupted += 1
                    rel = pq_path.relative_to(tmp_root).as_posix()
                    errors.append(f"Corrupted Parquet file {rel}: {exc}")

        if extracted_files == 0 or (
            not metadata_present and not experiments_present and not parquet_files
        ):
            errors.append(
                "Backup archive is empty (no metadata.sqlite, experiments.sqlite, or Parquet files found)"
            )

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
            experiments_present=experiments_present,
            experiments_integrity=experiments_integrity,
            experiments_integrity_ok=experiments_integrity_ok,
        )
