"""Crash-safe lossless streaming Parquet compaction for closed UTC days and past intraday hours."""

from __future__ import annotations

import asyncio
import datetime as dt
import os
import re
import sys
import time
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Self

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import structlog

from plopp.storage.schemas import SCHEMAS

log = structlog.get_logger(__name__)

_MASK64 = (1 << 64) - 1
_DAY_PREFIX = "compact-"
_HOUR_PREFIX = "hour-"
_PART_HOUR_RE = re.compile(r"^part-(\d{4})(\d{2})(\d{2})T(\d{2})(\d{2})(\d{2})Z-")
_COMPACT_HOUR_RE = re.compile(r"^hour-(\d{4}-\d{2}-\d{2})T(\d{2})-")
_COMPACTOR_TMP_PREFIXES = (".compact-", "compact-", ".hour-", "hour-")
_HIGH_CARDINALITY_COLS = frozenset({"book_hash", "payload_json"})
_DEFAULT_MAX_BUFFER_BYTES = 32 * 1024 * 1024
_DEFAULT_STREAM_TARGET_BYTES = 4 * 1024 * 1024


class CompactionAlreadyRunningError(RuntimeError):
    """Raised when a second compaction pass tries to lock the same data directory."""


def _is_pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    if sys.platform == "win32":
        import ctypes

        kernel32 = ctypes.windll.kernel32
        process_query_limited_info = 0x1000
        handle = kernel32.OpenProcess(process_query_limited_info, False, pid)
        if not handle:
            err = ctypes.get_last_error()
            # ERROR_ACCESS_DENIED (5) means process exists; ERROR_INVALID_PARAMETER (87) means dead
            return err == 5
        try:
            still_active = 259
            exit_code = ctypes.c_ulong(0)
            if kernel32.GetExitCodeProcess(handle, ctypes.byref(exit_code)):
                return exit_code.value == still_active
            return True
        finally:
            kernel32.CloseHandle(handle)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
    return True


def _parse_lock_metadata(text: str) -> tuple[int | None, float | None]:
    pid: int | None = None
    started: float | None = None
    for part in text.split():
        if part.startswith("pid="):
            try:
                pid = int(part.split("=", 1)[1])
            except ValueError:
                pass
        elif part.startswith("started="):
            try:
                started = float(part.split("=", 1)[1])
            except ValueError:
                pass
    return pid, started


class CompactionLock:
    """Exclusive OS-level non-blocking file lock preventing concurrent compactions."""

    def __init__(
        self,
        lock_path: Path,
        *,
        timeout_seconds: float = 0.0,
        stale_seconds: float | None = None,
    ) -> None:
        self._path = lock_path
        self._timeout_seconds = max(0.0, float(timeout_seconds))
        self._stale_seconds = stale_seconds
        self._fd: int | None = None

    @staticmethod
    def _try_lock_fd(fd: int) -> None:
        if sys.platform == "win32":
            import msvcrt

            if os.fstat(fd).st_size == 0:
                os.write(fd, b" ")
            os.lseek(fd, 0, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)

    def _read_owner_text(self, fd: int) -> str:
        for offset in (0, 1):
            try:
                os.lseek(fd, offset, os.SEEK_SET)
                raw = os.read(fd, 256).decode(errors="replace").strip()
                if raw:
                    return raw
            except OSError:
                continue
        return ""

    def acquire(self) -> None:
        self._path.parent.mkdir(parents=True, exist_ok=True)
        deadline = time.monotonic() + self._timeout_seconds

        while True:
            fd = os.open(str(self._path), os.O_RDWR | os.O_CREAT, 0o600)
            try:
                self._try_lock_fd(fd)
                break
            except OSError as exc:
                owner = self._read_owner_text(fd)
                pid, started = _parse_lock_metadata(owner)
                is_stale = False
                if self._stale_seconds is not None and pid is not None and not _is_pid_alive(pid):
                    age_s = (
                        time.time() - started
                        if started is not None
                        else max(0.0, time.time() - os.fstat(fd).st_mtime)
                    )
                    is_stale = age_s >= self._stale_seconds
                os.close(fd)

                if is_stale:
                    log.warning("compaction_stale_lock_detected", path=str(self._path), owner=owner)
                    try:
                        self._path.unlink(missing_ok=True)
                        continue
                    except OSError:
                        pass

                if time.monotonic() < deadline:
                    time.sleep(min(0.05, max(0.005, deadline - time.monotonic())))
                    continue

                detail = f" ({owner})" if owner else ""
                raise CompactionAlreadyRunningError(
                    f"Another Plopp compaction is already holding lock {self._path}{detail}"
                ) from exc

        try:
            # Leading space keeps byte 0 reserved for Windows msvcrt mandatory byte-0 locking
            payload = f" pid={os.getpid()} started={time.time():.3f}\n".encode()
            os.lseek(fd, 0, os.SEEK_SET)
            os.write(fd, payload)
            os.ftruncate(fd, len(payload))
        except OSError:
            pass
        self._fd = fd

    def release(self) -> None:
        fd = self._fd
        if fd is None:
            return
        self._fd = None
        try:
            if sys.platform == "win32":
                import msvcrt

                os.lseek(fd, 0, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
            else:
                import fcntl

                fcntl.flock(fd, fcntl.LOCK_UN)
        except OSError:
            pass
        try:
            os.close(fd)
        except OSError:
            pass

    def __enter__(self) -> Self:
        self.acquire()
        return self

    def __exit__(self, *_: object) -> None:
        self.release()


@dataclass(frozen=True, slots=True)
class PartitionDigest:
    """Exact row count and timestamp digest used to prove 100% lossless compaction."""

    rows: int
    ts_count: int
    min_ts_ns: int | None
    max_ts_ns: int | None
    sum_ts_mod64: int


@dataclass(slots=True)
class CompactionResult:
    """Per-partition or per-hour outcome of a compaction pass."""

    source: str
    table: str
    date: str
    files_before: int
    files_after: int
    bytes_before: int
    bytes_after: int
    rows: int
    status: str  # "compacted" | "dry_run" | "skipped"
    reason: str = ""


def _to_utc(now_utc: dt.datetime | None) -> dt.datetime:
    if now_utc is None:
        return dt.datetime.now(dt.UTC)
    if now_utc.tzinfo is None:
        return now_utc.replace(tzinfo=dt.UTC)
    return now_utc.astimezone(dt.UTC)


def _is_compactor_tmp(name: str) -> bool:
    return name.endswith((".compact.tmp", ".old.bak")) or (
        name.endswith(".parquet.tmp") and name.startswith(_COMPACTOR_TMP_PREFIXES)
    )


def _is_writer_tmp(name: str) -> bool:
    return name.endswith(".parquet.tmp") and not _is_compactor_tmp(name)


def _cleanup_compactor_tmps(date_dir: Path) -> None:
    try:
        for entry in os.scandir(date_dir):
            if entry.is_file(follow_symlinks=False) and _is_compactor_tmp(entry.name):
                try:
                    Path(entry.path).unlink(missing_ok=True)
                except OSError:
                    pass
    except OSError:
        pass


def _adaptive_stream_batch_rows(
    pf: pq.ParquetFile,
    *,
    max_rows: int,
    target_bytes: int = _DEFAULT_STREAM_TARGET_BYTES,
) -> int:
    meta = pf.metadata
    num_rows = int(meta.num_rows)
    if num_rows <= 0 or meta.num_row_groups <= 0:
        return max(1, min(max_rows, 16_384))
    total_uncomp = sum(
        max(0, int(meta.row_group(i).total_byte_size)) for i in range(meta.num_row_groups)
    )
    avg_row_bytes = max(32, total_uncomp // max(1, num_rows))
    rows_for_budget = max(256, target_bytes // avg_row_bytes)
    return max(256, min(max_rows, rows_for_budget))


def _digest_column(col: pa.ChunkedArray | pa.Array) -> tuple[int, int | None, int | None, int]:
    """Return (non_null_count, min, max, sum mod 2^64) for an int64 timestamp column."""
    if len(col) == 0:
        return 0, None, None, 0
    arr = col.drop_null().to_numpy(zero_copy_only=False)
    if len(arr) == 0:
        return 0, None, None, 0
    u64 = arr.astype(np.uint64, copy=False)
    mod_sum = int(np.add.reduce(u64, dtype=np.uint64))
    return len(arr), int(arr.min()), int(arr.max()), mod_sum & _MASK64


def _merge_digest(
    total_rows: int,
    total_ts: int,
    cur_min: int | None,
    cur_max: int | None,
    cur_sum: int,
    batch_rows: int,
    ts_col: pa.ChunkedArray | pa.Array | None,
) -> tuple[int, int, int | None, int | None, int]:
    total_rows += batch_rows
    if ts_col is None:
        return total_rows, total_ts, cur_min, cur_max, cur_sum
    n_ts, b_min, b_max, b_sum = _digest_column(ts_col)
    total_ts += n_ts
    if b_min is not None:
        cur_min = b_min if cur_min is None or b_min < cur_min else cur_min
    if b_max is not None:
        cur_max = b_max if cur_max is None or b_max > cur_max else cur_max
    cur_sum = (cur_sum + b_sum) & _MASK64
    return total_rows, total_ts, cur_min, cur_max, cur_sum


def _verify_parquet_files(paths: list[Path], *, ts_column: str = "recv_ts_ns") -> PartitionDigest:
    """Re-read freshly written Parquet parts row-group by row-group to verify integrity & digest."""
    rows = 0
    ts_cnt = 0
    min_ts: int | None = None
    max_ts: int | None = None
    sum_mod = 0

    for fp in paths:
        with pq.ParquetFile(fp, page_checksum_verification=True) as pf:
            meta = pf.metadata
            expected_rows = int(meta.num_rows)
            num_rgs = int(pf.num_row_groups)
            if expected_rows > 0 and num_rgs == 0:
                raise RuntimeError(
                    f"Parquet metadata claims {expected_rows} rows but file has 0 row groups: {fp}"
                )

            schema_names = pf.schema_arrow.names
            ts_idx = schema_names.index(ts_column) if ts_column in schema_names else None
            batch_rows = _adaptive_stream_batch_rows(pf, max_rows=32_768)

            file_rows = 0
            for rg_idx in range(num_rgs):
                rg_expected = int(meta.row_group(rg_idx).num_rows)
                rg_actual = 0
                for batch in pf.iter_batches(batch_size=batch_rows, row_groups=[rg_idx]):
                    rg_actual += batch.num_rows
                    ts_arr = batch.column(ts_idx) if ts_idx is not None else None
                    rows, ts_cnt, min_ts, max_ts, sum_mod = _merge_digest(
                        rows, ts_cnt, min_ts, max_ts, sum_mod, batch.num_rows, ts_arr
                    )
                if rg_actual != rg_expected:
                    raise RuntimeError(
                        f"Row group {rg_idx} truncated in {fp}: expected={rg_expected}, actual={rg_actual}"
                    )
                file_rows += rg_actual

            if file_rows != expected_rows:
                raise RuntimeError(
                    f"Parquet row count mismatch in {fp}: expected={expected_rows}, actual={file_rows}"
                )

    return PartitionDigest(
        rows=rows,
        ts_count=ts_cnt,
        min_ts_ns=min_ts,
        max_ts_ns=max_ts,
        sum_ts_mod64=sum_mod,
    )


def _parse_filename_ts_ns(name: str) -> int:
    m = _PART_HOUR_RE.match(name)
    if m:
        parsed = dt.datetime(
            int(m.group(1)),
            int(m.group(2)),
            int(m.group(3)),
            int(m.group(4)),
            int(m.group(5)),
            int(m.group(6)),
            tzinfo=dt.UTC,
        )
        return int(parsed.timestamp()) * 1_000_000_000
    m2 = _COMPACT_HOUR_RE.match(name)
    if m2:
        parsed = dt.datetime.fromisoformat(f"{m2.group(1)}T{m2.group(2)}:00:00+00:00")
        return int(parsed.timestamp()) * 1_000_000_000
    return sys.maxsize


def _file_sort_key_and_bounds(path: Path) -> tuple[int, int, str]:
    """Read only Parquet footer stats to order mixed hour-*/part-* files chronologically."""
    try:
        with pq.ParquetFile(path) as pf:
            meta = pf.metadata
            names = pf.schema_arrow.names
            if "recv_ts_ns" in names and meta.num_row_groups > 0:
                col_idx = names.index("recv_ts_ns")
                f_min: int | None = None
                f_max: int | None = None
                for rg_i in range(meta.num_row_groups):
                    stats = meta.row_group(rg_i).column(col_idx).statistics
                    if stats is not None and stats.has_min_max:
                        c_min = int(stats.min)
                        c_max = int(stats.max)
                        f_min = c_min if f_min is None or c_min < f_min else f_min
                        f_max = c_max if f_max is None or c_max > f_max else f_max
                if f_min is not None and f_max is not None:
                    return (f_min, f_max, path.name)
    except (pa.ArrowException, OSError, ValueError):
        pass
    fallback = _parse_filename_ts_ns(path.name)
    return (fallback, fallback, path.name)


def _align_batch_to_schema(
    batch: pa.RecordBatch, target_schema: pa.Schema, src_fp: Path
) -> list[pa.RecordBatch]:
    if batch.schema.equals(target_schema):
        return [batch]
    if set(batch.schema.names) != set(target_schema.names):
        raise ValueError(
            f"Schema mismatch in {src_fp}: {batch.schema.names} != {target_schema.names}"
        )
    tbl = pa.Table.from_batches([batch]).select(target_schema.names).cast(target_schema)
    return tbl.to_batches()


def _compact_file_group(
    *,
    source: str,
    table: str,
    scope_label: str,
    date_dir: Path,
    output_prefix: str,
    input_files: list[Path],
    bytes_before: int,
    chunk_rows: int,
    row_group_size: int,
    max_rows_per_file: int,
    compression_level: int = 3,
    dry_run: bool,
    max_buffer_bytes: int = _DEFAULT_MAX_BUFFER_BYTES,
) -> CompactionResult:
    """Losslessly compact Parquet files in date_dir via bounded-RAM streaming."""
    if dry_run:
        est_rows = sum(int(pq.read_metadata(fp).num_rows) for fp in input_files)
        est_files_after = (
            max(1, (est_rows + max_rows_per_file - 1) // max_rows_per_file)
            if max_rows_per_file > 0
            else 1
        )
        return CompactionResult(
            source=source,
            table=table,
            date=scope_label,
            files_before=len(input_files),
            files_after=est_files_after,
            bytes_before=bytes_before,
            bytes_after=bytes_before,
            rows=est_rows,
            status="dry_run",
        )

    for old_tmp in date_dir.glob(f".{output_prefix}-*.parquet.tmp"):
        old_tmp.unlink(missing_ok=True)

    ordered_files = sorted(input_files, key=_file_sort_key_and_bounds)

    target_schema = SCHEMAS.get(table)
    if target_schema is None:
        target_schema = pq.read_schema(ordered_files[0])

    dict_cols = [
        field.name
        for field in target_schema
        if pa.types.is_string(field.type) and field.name not in _HIGH_CARDINALITY_COLS
    ]

    tmp_outputs: list[Path] = []
    writer: pq.ParquetWriter | None = None
    part_idx = 0
    rows_in_cur_file = 0

    buf_batches: list[pa.RecordBatch] = []
    buf_rows = 0
    buf_bytes = 0

    in_rows = 0
    in_ts_cnt = 0
    in_min_ts: int | None = None
    in_max_ts: int | None = None
    in_sum_mod = 0
    has_recv_ts = "recv_ts_ns" in target_schema.names
    ts_col_idx = target_schema.names.index("recv_ts_ns") if has_recv_ts else None

    pool = pa.default_memory_pool()
    release_unused = getattr(pool, "release_unused", None)

    def _open_next_writer() -> pq.ParquetWriter:
        nonlocal part_idx, rows_in_cur_file
        tmp_fp = date_dir / f".{output_prefix}-{part_idx:04d}.parquet.tmp"
        tmp_outputs.append(tmp_fp)
        part_idx += 1
        rows_in_cur_file = 0
        return pq.ParquetWriter(
            tmp_fp,
            target_schema,
            compression="zstd",
            compression_level=compression_level,
            use_dictionary=dict_cols or False,
            write_statistics=True,
            write_page_checksum=True,
        )

    def _flush_buffer() -> None:
        nonlocal writer, rows_in_cur_file, buf_rows, buf_bytes
        if not buf_batches:
            return
        merged = pa.Table.from_batches(buf_batches, schema=target_schema)
        buf_batches.clear()
        buf_rows = 0
        buf_bytes = 0

        if merged.num_rows == 0:
            return

        if has_recv_ts and merged.num_rows > 1:
            ts_np = merged["recv_ts_ns"].to_numpy(zero_copy_only=False)
            if not bool(np.all(ts_np[:-1] <= ts_np[1:])):
                merged = merged.sort_by("recv_ts_ns")

        offset = 0
        while offset < merged.num_rows:
            if writer is None or rows_in_cur_file >= max_rows_per_file:
                if writer is not None:
                    writer.close()
                writer = _open_next_writer()
            capacity = max_rows_per_file - rows_in_cur_file
            take = min(capacity, merged.num_rows - offset)
            slice_tbl = (
                merged if (offset == 0 and take == merged.num_rows) else merged.slice(offset, take)
            )
            writer.write_table(slice_tbl, row_group_size=row_group_size)
            rows_in_cur_file += take
            offset += take

        del merged
        if callable(release_unused):
            release_unused()

    backup_moves: list[tuple[Path, Path]] = []
    placed_finals: list[Path] = []

    try:
        for src_fp in ordered_files:
            with pq.ParquetFile(src_fp, page_checksum_verification=True) as pf:
                stream_rows = _adaptive_stream_batch_rows(pf, max_rows=max(1, chunk_rows))
                for raw_batch in pf.iter_batches(batch_size=stream_rows):
                    for batch in _align_batch_to_schema(raw_batch, target_schema, src_fp):
                        ts_arr = batch.column(ts_col_idx) if ts_col_idx is not None else None
                        in_rows, in_ts_cnt, in_min_ts, in_max_ts, in_sum_mod = _merge_digest(
                            in_rows,
                            in_ts_cnt,
                            in_min_ts,
                            in_max_ts,
                            in_sum_mod,
                            batch.num_rows,
                            ts_arr,
                        )
                        buf_batches.append(batch)
                        buf_rows += batch.num_rows
                        buf_bytes += int(batch.nbytes)
                        if buf_rows >= chunk_rows or buf_bytes >= max_buffer_bytes:
                            _flush_buffer()

        _flush_buffer()
        if writer is None:
            writer = _open_next_writer()
        writer.close()
        writer = None
        if callable(release_unused):
            release_unused()

        expected = PartitionDigest(
            rows=in_rows,
            ts_count=in_ts_cnt,
            min_ts_ns=in_min_ts,
            max_ts_ns=in_max_ts,
            sum_ts_mod64=in_sum_mod,
        )
        actual = _verify_parquet_files(tmp_outputs)
        if actual != expected:
            raise RuntimeError(
                f"Lossless compaction verification failed for {source}.{table}@{scope_label}: "
                f"expected={expected}, actual={actual}"
            )

        # Transactional swap: stage colliding existing targets into .old.bak so failure rolls back cleanly
        final_targets = [date_dir / f"{output_prefix}-{idx:04d}.parquet" for idx in range(len(tmp_outputs))]
        for final_fp in final_targets:
            if final_fp.exists():
                bak_fp = date_dir / f".{final_fp.name}.old.bak"
                bak_fp.unlink(missing_ok=True)
                os.replace(final_fp, bak_fp)
                backup_moves.append((bak_fp, final_fp))

        bytes_after = 0
        for tmp_fp, final_fp in zip(tmp_outputs, final_targets, strict=True):
            os.replace(tmp_fp, final_fp)
            placed_finals.append(final_fp)
            bytes_after += final_fp.stat().st_size

        final_set = {p.resolve() for p in placed_finals}
        for old_fp in ordered_files:
            if old_fp.exists() and old_fp.resolve() not in final_set:
                old_fp.unlink()
        for bak_fp, _orig_fp in backup_moves:
            bak_fp.unlink(missing_ok=True)

        log.info(
            "partition_compacted",
            source=source,
            table=table,
            date=scope_label,
            files_before=len(ordered_files),
            files_after=len(placed_finals),
            bytes_before=bytes_before,
            bytes_after=bytes_after,
            rows=actual.rows,
        )
        return CompactionResult(
            source=source,
            table=table,
            date=scope_label,
            files_before=len(ordered_files),
            files_after=len(placed_finals),
            bytes_before=bytes_before,
            bytes_after=bytes_after,
            rows=actual.rows,
            status="compacted",
        )
    except Exception:
        if writer is not None:
            try:
                writer.close()
            except (OSError, pa.ArrowException, ValueError, RuntimeError) as close_exc:
                log.warning("compaction_writer_close_failed", error=str(close_exc))
        if backup_moves:
            for placed_fp in placed_finals:
                placed_fp.unlink(missing_ok=True)
            for bak_fp, orig_fp in backup_moves:
                if bak_fp.exists():
                    try:
                        os.replace(bak_fp, orig_fp)
                    except OSError as restore_exc:
                        log.error(
                            "compaction_rollback_restore_failed",
                            bak=str(bak_fp),
                            orig=str(orig_fp),
                            error=str(restore_exc),
                        )
        for tmp_fp in tmp_outputs:
            tmp_fp.unlink(missing_ok=True)
        raise


def _check_partition_eligibility(
    *,
    date_dir: Path,
    part_date: str,
    today_utc: str,
    target_date: str | None,
    min_age_seconds: float,
    allow_today: bool,
    force: bool,
    now_s: float,
) -> tuple[list[Path], int, str]:
    """Validate safety preconditions and return (input_files, bytes_before, skip_reason)."""
    if target_date is not None and part_date != target_date:
        return [], 0, "date_filter"
    if not allow_today and part_date >= today_utc:
        return [], 0, "active_today"

    pq_files: list[Path] = []
    bytes_before = 0
    newest_mtime = 0.0
    has_active_writer_tmp = False

    for entry in os.scandir(date_dir):
        if not entry.is_file(follow_symlinks=False):
            continue
        if _is_writer_tmp(entry.name):
            st_tmp = entry.stat(follow_symlinks=False)
            if (now_s - st_tmp.st_mtime) < max(min_age_seconds, 60.0):
                has_active_writer_tmp = True
            continue
        if entry.name.endswith(".parquet"):
            st = entry.stat(follow_symlinks=False)
            pq_files.append(Path(entry.path))
            bytes_before += st.st_size
            newest_mtime = max(newest_mtime, st.st_mtime)

    if not pq_files:
        return [], 0, "empty"

    if has_active_writer_tmp:
        return pq_files, bytes_before, "too_recent"

    pq_files.sort(key=lambda p: p.name)
    if not force:
        if all(p.name.startswith(_DAY_PREFIX) for p in pq_files):
            return pq_files, bytes_before, "already_compacted"
        if len(pq_files) <= 1:
            return pq_files, bytes_before, "single_file"

    if min_age_seconds > 0.0 and (now_s - newest_mtime) < min_age_seconds:
        return pq_files, bytes_before, "too_recent"

    return pq_files, bytes_before, ""


def _parse_hour_bucket(filename: str) -> str | None:
    """Return 'YYYY-MM-DDTHH' bucket key if filename follows part- or hour- naming."""
    m = _PART_HOUR_RE.match(filename)
    if m:
        return f"{m.group(1)}-{m.group(2)}-{m.group(3)}T{m.group(4)}"
    m2 = _COMPACT_HOUR_RE.match(filename)
    if m2:
        return f"{m2.group(1)}T{m2.group(2)}"
    return None


def compact_closed_partitions(
    raw_dir: Path,
    *,
    target_date: str | None = None,
    min_age_seconds: float = 120.0,
    chunk_rows: int = 250_000,
    row_group_size: int = 100_000,
    max_rows_per_file: int = 4_000_000,
    compression_level: int = 3,
    allow_today: bool = False,
    force: bool = False,
    dry_run: bool = False,
    now_utc: dt.datetime | None = None,
    max_buffer_bytes: int = _DEFAULT_MAX_BUFFER_BYTES,
    lock_timeout_seconds: float = 0.0,
) -> list[CompactionResult]:
    """Compact small Parquet files in closed UTC date partitions with strict verification."""
    if not raw_dir.exists():
        return []

    now_dt = _to_utc(now_utc)
    today_utc = now_dt.strftime("%Y-%m-%d")
    now_s = time.time() if now_utc is None else now_dt.timestamp()
    results: list[CompactionResult] = []

    with CompactionLock(raw_dir.parent / ".compact.lock", timeout_seconds=lock_timeout_seconds):
        for date_dir in sorted(raw_dir.glob("source=*/table=*/date=*")):
            if not date_dir.is_dir():
                continue
            if not dry_run:
                _cleanup_compactor_tmps(date_dir)
            part_date = date_dir.name.split("=", 1)[-1]
            table = date_dir.parent.name.split("=", 1)[-1]
            source = date_dir.parent.parent.name.split("=", 1)[-1]

            input_files, bytes_before, skip_reason = _check_partition_eligibility(
                date_dir=date_dir,
                part_date=part_date,
                today_utc=today_utc,
                target_date=target_date,
                min_age_seconds=min_age_seconds,
                allow_today=allow_today,
                force=force,
                now_s=now_s,
            )
            if skip_reason:
                results.append(
                    CompactionResult(
                        source=source,
                        table=table,
                        date=part_date,
                        files_before=len(input_files),
                        files_after=len(input_files),
                        bytes_before=bytes_before,
                        bytes_after=bytes_before,
                        rows=0,
                        status="skipped",
                        reason=skip_reason,
                    )
                )
                continue

            results.append(
                _compact_file_group(
                    source=source,
                    table=table,
                    scope_label=part_date,
                    date_dir=date_dir,
                    output_prefix=f"{_DAY_PREFIX}{part_date}",
                    input_files=input_files,
                    bytes_before=bytes_before,
                    chunk_rows=chunk_rows,
                    row_group_size=row_group_size,
                    max_rows_per_file=max_rows_per_file,
                    compression_level=compression_level,
                    dry_run=dry_run,
                    max_buffer_bytes=max_buffer_bytes,
                )
            )

    return results


def compact_closed_hours(
    raw_dir: Path,
    *,
    target_date: str | None = None,
    min_age_seconds: float = 300.0,
    chunk_rows: int = 250_000,
    row_group_size: int = 100_000,
    max_rows_per_file: int = 4_000_000,
    compression_level: int = 3,
    force: bool = False,
    dry_run: bool = False,
    now_utc: dt.datetime | None = None,
    max_buffer_bytes: int = _DEFAULT_MAX_BUFFER_BYTES,
    lock_timeout_seconds: float = 0.0,
) -> list[CompactionResult]:
    """Losslessly compact finished past UTC hours inside active date directories.

    Leaves the current UTC hour and all files newer than min_age_seconds untouched
    so live recording and the dashboard's low-latency tail remain unaffected.
    """
    if not raw_dir.exists():
        return []

    now_dt = _to_utc(now_utc)
    today_utc = now_dt.strftime("%Y-%m-%d")
    current_hour_key = now_dt.strftime("%Y-%m-%dT%H")
    now_s = time.time() if now_utc is None else now_dt.timestamp()
    results: list[CompactionResult] = []

    with CompactionLock(raw_dir.parent / ".compact.lock", timeout_seconds=lock_timeout_seconds):
        for date_dir in sorted(raw_dir.glob("source=*/table=*/date=*")):
            if not date_dir.is_dir():
                continue
            part_date = date_dir.name.split("=", 1)[-1]
            if target_date is not None and part_date != target_date:
                continue
            if part_date < today_utc:
                # Closed previous UTC days are compacted as single daily partitions
                continue
            if not dry_run:
                _cleanup_compactor_tmps(date_dir)

            table = date_dir.parent.name.split("=", 1)[-1]
            source = date_dir.parent.parent.name.split("=", 1)[-1]

            buckets: dict[str, list[tuple[Path, int, float]]] = defaultdict(list)
            active_tmp_hours: set[str] = set()
            has_unscoped_active_tmp = False

            for entry in os.scandir(date_dir):
                if not entry.is_file(follow_symlinks=False):
                    continue
                if _is_writer_tmp(entry.name):
                    st_tmp = entry.stat(follow_symlinks=False)
                    if (now_s - st_tmp.st_mtime) < max(min_age_seconds, 60.0):
                        tmp_hr = _parse_hour_bucket(entry.name.lstrip("."))
                        if tmp_hr is not None:
                            active_tmp_hours.add(tmp_hr)
                        else:
                            has_unscoped_active_tmp = True
                    continue
                if not entry.name.endswith(".parquet"):
                    continue
                hour_key = _parse_hour_bucket(entry.name)
                if hour_key is None:
                    continue
                st = entry.stat(follow_symlinks=False)
                buckets[hour_key].append((Path(entry.path), st.st_size, st.st_mtime))

            for hour_key in sorted(buckets):
                items = sorted(buckets[hour_key], key=lambda it: it[0].name)
                files = [it[0] for it in items]
                bytes_before = sum(it[1] for it in items)
                newest_mtime = max(it[2] for it in items)

                if hour_key >= current_hour_key:
                    results.append(
                        CompactionResult(
                            source=source,
                            table=table,
                            date=hour_key,
                            files_before=len(files),
                            files_after=len(files),
                            bytes_before=bytes_before,
                            bytes_after=bytes_before,
                            rows=0,
                            status="skipped",
                            reason="active_hour",
                        )
                    )
                    continue

                if not force:
                    if all(p.name.startswith(_HOUR_PREFIX) for p in files):
                        results.append(
                            CompactionResult(
                                source=source,
                                table=table,
                                date=hour_key,
                                files_before=len(files),
                                files_after=len(files),
                                bytes_before=bytes_before,
                                bytes_after=bytes_before,
                                rows=0,
                                status="skipped",
                                reason="already_compacted",
                            )
                        )
                        continue
                    if len(files) <= 1:
                        results.append(
                            CompactionResult(
                                source=source,
                                table=table,
                                date=hour_key,
                                files_before=len(files),
                                files_after=len(files),
                                bytes_before=bytes_before,
                                bytes_after=bytes_before,
                                rows=0,
                                status="skipped",
                                reason="single_file",
                            )
                        )
                        continue

                if (
                    has_unscoped_active_tmp
                    or hour_key in active_tmp_hours
                    or (min_age_seconds > 0.0 and (now_s - newest_mtime) < min_age_seconds)
                ):
                    results.append(
                        CompactionResult(
                            source=source,
                            table=table,
                            date=hour_key,
                            files_before=len(files),
                            files_after=len(files),
                            bytes_before=bytes_before,
                            bytes_after=bytes_before,
                            rows=0,
                            status="skipped",
                            reason="too_recent",
                        )
                    )
                    continue

                results.append(
                    _compact_file_group(
                        source=source,
                        table=table,
                        scope_label=hour_key,
                        date_dir=date_dir,
                        output_prefix=f"{_HOUR_PREFIX}{hour_key}",
                        input_files=files,
                        bytes_before=bytes_before,
                        chunk_rows=chunk_rows,
                        row_group_size=row_group_size,
                        max_rows_per_file=max_rows_per_file,
                        compression_level=compression_level,
                        dry_run=dry_run,
                        max_buffer_bytes=max_buffer_bytes,
                    )
                )

    return results


async def run_compaction_loop(
    raw_dir: Path,
    *,
    interval_seconds: float = 1800.0,
    include_hours: bool = True,
    stop_event: asyncio.Event | None = None,
    run_immediately: bool = True,
) -> None:
    """Periodically compact finished past UTC days and completed hours of today."""
    stopper = stop_event or asyncio.Event()

    def _run_once() -> tuple[int, int]:
        day_res = compact_closed_partitions(raw_dir)
        hour_res = compact_closed_hours(raw_dir) if include_hours else []
        n_day = sum(1 for r in day_res if r.status == "compacted")
        n_hr = sum(1 for r in hour_res if r.status == "compacted")
        return n_day, n_hr

    if run_immediately and not stopper.is_set():
        try:
            n_day, n_hr = await asyncio.to_thread(_run_once)
            log.info("compaction_pass_done", compacted_days=n_day, compacted_hours=n_hr)
        except CompactionAlreadyRunningError as exc:
            log.warning("compaction_pass_skipped_locked", error=str(exc))
        except (OSError, ValueError, RuntimeError, pa.ArrowException) as exc:
            log.error("compaction_pass_failed", error=str(exc))

    while not stopper.is_set():
        try:
            await asyncio.wait_for(stopper.wait(), timeout=max(30.0, interval_seconds))
            break
        except TimeoutError:
            pass
        if stopper.is_set():
            break
        try:
            n_day, n_hr = await asyncio.to_thread(_run_once)
            log.info("compaction_pass_done", compacted_days=n_day, compacted_hours=n_hr)
        except CompactionAlreadyRunningError as exc:
            log.warning("compaction_pass_skipped_locked", error=str(exc))
        except (OSError, ValueError, RuntimeError, pa.ArrowException) as exc:
            log.error("compaction_pass_failed", error=str(exc))
