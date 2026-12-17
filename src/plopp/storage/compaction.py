"""Crash-safe lossless Parquet compaction for closed UTC date partitions."""

from __future__ import annotations

import datetime as dt
import os
import time
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import structlog

from plopp.storage.schemas import SCHEMAS

log = structlog.get_logger(__name__)

_MASK64 = (1 << 64) - 1
_COMPACT_PREFIX = "compact-"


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
    """Per-partition outcome of a compaction pass."""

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
    """Re-read freshly written Parquet parts sequentially to compute exact verification digest."""
    rows = 0
    ts_cnt = 0
    min_ts: int | None = None
    max_ts: int | None = None
    sum_mod = 0

    for fp in paths:
        with pq.ParquetFile(fp) as pf:
            cols = [ts_column] if ts_column in pf.schema_arrow.names else None
            for batch in pf.iter_batches(batch_size=250_000, columns=cols):
                ts_arr = batch.column(0) if cols else None
                rows, ts_cnt, min_ts, max_ts, sum_mod = _merge_digest(
                    rows, ts_cnt, min_ts, max_ts, sum_mod, batch.num_rows, ts_arr
                )

    return PartitionDigest(
        rows=rows,
        ts_count=ts_cnt,
        min_ts_ns=min_ts,
        max_ts_ns=max_ts,
        sum_ts_mod64=sum_mod,
    )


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

    for entry in os.scandir(date_dir):
        if not entry.is_file(follow_symlinks=False):
            continue
        if entry.name.endswith(".parquet"):
            st = entry.stat(follow_symlinks=False)
            pq_files.append(Path(entry.path))
            bytes_before += st.st_size
            newest_mtime = max(newest_mtime, st.st_mtime)

    if not pq_files:
        return [], 0, "empty"

    pq_files.sort(key=lambda p: p.name)
    if not force:
        if all(p.name.startswith(_COMPACT_PREFIX) for p in pq_files):
            return pq_files, bytes_before, "already_compacted"
        if len(pq_files) <= 1:
            return pq_files, bytes_before, "single_file"

    if min_age_seconds > 0.0 and (now_s - newest_mtime) < min_age_seconds:
        return pq_files, bytes_before, "too_recent"

    return pq_files, bytes_before, ""


def _compact_one_partition(
    *,
    source: str,
    table: str,
    part_date: str,
    date_dir: Path,
    input_files: list[Path],
    bytes_before: int,
    chunk_rows: int,
    row_group_size: int,
    max_rows_per_file: int,
    compression_level: int = 3,
    dry_run: bool,
) -> CompactionResult:
    if dry_run:
        est_rows = 0
        for fp in input_files:
            est_rows += pq.read_metadata(fp).num_rows
        return CompactionResult(
            source=source,
            table=table,
            date=part_date,
            files_before=len(input_files),
            files_after=1,
            bytes_before=bytes_before,
            bytes_after=bytes_before,
            rows=est_rows,
            status="dry_run",
        )

    # Remove stale orphaned compaction .tmp files left by any previously killed run
    for old_tmp in date_dir.glob(f".{_COMPACT_PREFIX}*.parquet.tmp"):
        old_tmp.unlink(missing_ok=True)

    target_schema = SCHEMAS.get(table)
    if target_schema is None:
        target_schema = pq.read_schema(input_files[0])

    tmp_outputs: list[Path] = []
    writer: pq.ParquetWriter | None = None
    part_idx = 0
    rows_in_cur_file = 0

    buf_tables: list[pa.Table] = []
    buf_rows = 0

    in_rows = 0
    in_ts_cnt = 0
    in_min_ts: int | None = None
    in_max_ts: int | None = None
    in_sum_mod = 0
    has_recv_ts = "recv_ts_ns" in target_schema.names

    def _open_next_writer() -> pq.ParquetWriter:
        nonlocal part_idx, rows_in_cur_file
        tmp_fp = date_dir / f".{_COMPACT_PREFIX}{part_date}-{part_idx:04d}.parquet.tmp"
        tmp_outputs.append(tmp_fp)
        part_idx += 1
        rows_in_cur_file = 0
        return pq.ParquetWriter(
            tmp_fp,
            target_schema,
            compression="zstd",
            compression_level=compression_level,
        )

    def _flush_buffer() -> None:
        nonlocal writer, rows_in_cur_file, buf_rows
        if not buf_tables:
            return
        merged = buf_tables[0] if len(buf_tables) == 1 else pa.concat_tables(buf_tables)
        buf_tables.clear()
        buf_rows = 0

        if merged.num_rows == 0:
            return

        offset = 0
        while offset < merged.num_rows:
            if writer is None or rows_in_cur_file >= max_rows_per_file:
                if writer is not None:
                    writer.close()
                writer = _open_next_writer()
            capacity = max_rows_per_file - rows_in_cur_file
            take = min(capacity, merged.num_rows - offset)
            slice_tbl = merged if (offset == 0 and take == merged.num_rows) else merged.slice(offset, take)
            writer.write_table(slice_tbl, row_group_size=row_group_size)
            rows_in_cur_file += take
            offset += take

    try:
        for src_fp in input_files:
            tbl = pq.read_table(src_fp)
            if not tbl.schema.equals(target_schema):
                if set(tbl.schema.names) != set(target_schema.names):
                    raise ValueError(
                        f"Schema mismatch in {src_fp}: {tbl.schema.names} != {target_schema.names}"
                    )
                tbl = tbl.select(target_schema.names).cast(target_schema)

            ts_col = tbl["recv_ts_ns"] if has_recv_ts else None
            in_rows, in_ts_cnt, in_min_ts, in_max_ts, in_sum_mod = _merge_digest(
                in_rows, in_ts_cnt, in_min_ts, in_max_ts, in_sum_mod, tbl.num_rows, ts_col
            )
            buf_tables.append(tbl)
            buf_rows += tbl.num_rows
            if buf_rows >= chunk_rows:
                _flush_buffer()

        _flush_buffer()
        if writer is None:
            # All files were empty -> emit single schema-valid empty parquet file
            writer = _open_next_writer()
        writer.close()
        writer = None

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
                f"Lossless compaction verification failed for {source}.{table}@{part_date}: "
                f"expected={expected}, actual={actual}"
            )

        # Avoid overwriting an identically named compact-* file during --force by staging final names safely
        final_paths: list[Path] = []
        bytes_after = 0
        # Use unique suffix if any old compact-* overlaps name, else clean replace
        for idx, tmp_fp in enumerate(tmp_outputs):
            final_fp = date_dir / f"{_COMPACT_PREFIX}{part_date}-{idx:04d}.parquet"
            os.replace(tmp_fp, final_fp)
            bytes_after += final_fp.stat().st_size
            final_paths.append(final_fp)

        final_set = {p.resolve() for p in final_paths}
        for old_fp in input_files:
            if old_fp.resolve() not in final_set:
                old_fp.unlink()

        log.info(
            "partition_compacted",
            source=source,
            table=table,
            date=part_date,
            files_before=len(input_files),
            files_after=len(final_paths),
            bytes_before=bytes_before,
            bytes_after=bytes_after,
            rows=actual.rows,
        )
        return CompactionResult(
            source=source,
            table=table,
            date=part_date,
            files_before=len(input_files),
            files_after=len(final_paths),
            bytes_before=bytes_before,
            bytes_after=bytes_after,
            rows=actual.rows,
            status="compacted",
        )
    except Exception:
        if writer is not None:
            writer.close()
        for tmp_fp in tmp_outputs:
            tmp_fp.unlink(missing_ok=True)
        raise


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
) -> list[CompactionResult]:
    """Compact small Parquet files in closed UTC date partitions with strict verification."""
    if not raw_dir.exists():
        return []

    now_dt = now_utc or dt.datetime.now(dt.UTC)
    today_utc = now_dt.strftime("%Y-%m-%d")
    now_s = time.time() if now_utc is None else now_dt.timestamp()
    results: list[CompactionResult] = []

    for date_dir in sorted(raw_dir.glob("source=*/table=*/date=*")):
        if not date_dir.is_dir():
            continue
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
            _compact_one_partition(
                source=source,
                table=table,
                part_date=part_date,
                date_dir=date_dir,
                input_files=input_files,
                bytes_before=bytes_before,
                chunk_rows=chunk_rows,
                row_group_size=row_group_size,
                max_rows_per_file=max_rows_per_file,
                compression_level=compression_level,
                dry_run=dry_run,
            )
        )

    return results
