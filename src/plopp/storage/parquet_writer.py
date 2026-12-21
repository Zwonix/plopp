"""Bounded async queue + batched atomic append-only Parquet writer."""

from __future__ import annotations

import asyncio
import datetime as dt
import os
import sqlite3
import threading
import time
import uuid
from collections import defaultdict
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pyarrow.parquet as pq
import structlog

from plopp.config import StorageConfig
from plopp.storage.schemas import SCHEMAS
from plopp.telemetry.clock import now_ns

if TYPE_CHECKING:
    from plopp.storage.metadata_db import MetadataDB

log = structlog.get_logger(__name__)

_UNIX_EPOCH_DATE = dt.date(1970, 1, 1)
_NS_PER_DAY = 86_400_000_000_000
_HIGH_CARDINALITY_COLS = frozenset({"book_hash", "payload_json"})
_COMPACTOR_TMP_PREFIXES = (".compact-", "compact-", ".hour-", "hour-")


class ParquetBatchWriter:
    """Writes typed market-data rows to date/source/table partitioned Parquet files.

    Guarantees:
    - Strictly append-only: each flush writes a new unique part-*.parquet via .tmp + os.replace().
    - Explicit PyArrow schemas prevent cross-batch schema drift.
    - Bounded asyncio.Queue provides backpressure visibility; if full or on write failure,
      logs explicitly, tracks dropped_rows, and emits a gap marker without crashing.
    """

    def __init__(
        self,
        raw_dir: Path,
        config: StorageConfig,
        run_id: str | None = None,
        db: MetadataDB | None = None,
    ) -> None:
        self._raw_dir = raw_dir
        self._cfg = config
        self._run_id = (run_id or uuid.uuid4().hex)[:8]
        self._db = db
        self._queue: asyncio.Queue[tuple[str, str, dict[str, Any]]] = asyncio.Queue(
            maxsize=config.queue_maxsize
        )
        self._buffers: dict[tuple[str, str, str], list[dict[str, Any]]] = defaultdict(list)
        self._part_counter = 0
        self._counter_lock = threading.Lock()
        self._stop_event = asyncio.Event()
        self._task: asyncio.Task[None] | None = None
        self._total_written = 0
        self._total_files = 0
        self._dropped_rows = 0
        self._write_errors = 0
        self._high_water_warned = False
        self._cached_day: int | None = None
        self._cached_date_str: str = ""
        self._last_overflow_gap_mono: float = -1e9
        self._overflow_dropped_window: int = 0
        self._overflow_last_source: str = "system"
        self._overflow_last_table: str = "unknown"
        self._bg_gap_tasks: set[asyncio.Task[Any]] = set()

    @property
    def task(self) -> asyncio.Task[None] | None:
        return self._task

    @property
    def queue_size(self) -> int:
        return self._queue.qsize()

    @property
    def total_written(self) -> int:
        return self._total_written

    @property
    def total_files(self) -> int:
        return self._total_files

    @property
    def dropped_rows(self) -> int:
        return self._dropped_rows

    @property
    def write_errors(self) -> int:
        return self._write_errors

    def _cleanup_orphan_tmp_files(self) -> int:
        """Remove leftover writer *.parquet.tmp orphans without touching compactor temps."""
        if not self._raw_dir.exists():
            return 0
        removed = 0
        for root, _dirs, files in os.walk(self._raw_dir):
            for fname in files:
                if not fname.endswith(".parquet.tmp"):
                    continue
                if fname.startswith(_COMPACTOR_TMP_PREFIXES):
                    continue
                orphan_path = Path(root) / fname
                try:
                    orphan_path.unlink(missing_ok=True)
                    removed += 1
                except OSError as exc:
                    log.warning(
                        "parquet_orphan_tmp_cleanup_failed",
                        path=str(orphan_path),
                        error=str(exc),
                    )
        if removed > 0:
            log.warning("parquet_orphan_tmp_cleaned", count=removed, raw_dir=str(self._raw_dir))
        return removed

    def start(self) -> None:
        if self._task is None:
            self._raw_dir.mkdir(parents=True, exist_ok=True)
            self._cleanup_orphan_tmp_files()
            self._task = asyncio.create_task(self._run_loop(), name="parquet-batch-writer")

    def _schedule_db_gap_event(self, gap_row: dict[str, Any]) -> None:
        if self._db is None:
            return
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return

        t = asyncio.create_task(self._db.insert_gap_event(gap_row))
        self._bg_gap_tasks.add(t)

        def _on_done(done_task: asyncio.Task[Any]) -> None:
            self._bg_gap_tasks.discard(done_task)
            if not done_task.cancelled():
                exc = done_task.exception()
                if exc is not None:
                    log.warning("parquet_gap_db_insert_failed", error=str(exc))

        t.add_done_callback(_on_done)

    def _record_gap_marker(
        self,
        *,
        source: str,
        table: str,
        reason: str,
        details: str,
        buffer_parquet: bool = True,
        schedule_db: bool = True,
    ) -> dict[str, Any]:
        g_ts_ns, g_mono_ns = now_ns()
        gap_row: dict[str, Any] = {
            "recv_ts_ns": g_ts_ns,
            "monotonic_ns": g_mono_ns,
            "feed": source,
            "stream": table,
            "reason": reason,
            "expected_seq": None,
            "actual_seq": None,
            "gap_duration_ms": None,
            "details": details,
        }
        if buffer_parquet:
            date_str = self._date_from_ns_cached(g_ts_ns)
            self._buffers[("system", "system_gap_events", date_str)].append(gap_row)
        if schedule_db:
            self._schedule_db_gap_event(gap_row)
        return gap_row

    def _flush_overflow_summary_if_any(self) -> None:
        if self._overflow_dropped_window <= 0:
            return
        dropped_cnt = self._overflow_dropped_window
        self._overflow_dropped_window = 0
        self._last_overflow_gap_mono = time.monotonic()
        self._record_gap_marker(
            source=self._overflow_last_source,
            table=self._overflow_last_table,
            reason="parquet_queue_full",
            details=(
                f"dropped={dropped_cnt} total_dropped={self._dropped_rows} "
                f"queue_maxsize={self._cfg.queue_maxsize}"
            ),
            buffer_parquet=True,
        )

    def enqueue_nowait(self, source: str, table: str, row: dict[str, Any]) -> bool:
        """Non-blocking enqueue for hot WebSocket loops. Returns False only on queue overflow."""
        if table not in SCHEMAS:
            raise KeyError(f"Unknown Parquet table schema: {table}")
        qsize = self._queue.qsize()
        if qsize >= int(self._cfg.queue_maxsize * 0.8) and not self._high_water_warned:
            self._high_water_warned = True
            log.warning(
                "parquet_queue_high_water",
                queue_size=qsize,
                maxsize=self._cfg.queue_maxsize,
            )
        elif qsize < int(self._cfg.queue_maxsize * 0.5):
            self._high_water_warned = False

        try:
            self._queue.put_nowait((source, table, row))
            return True
        except asyncio.QueueFull:
            self._dropped_rows += 1
            self._overflow_dropped_window += 1
            self._overflow_last_source = source
            self._overflow_last_table = table
            now_m = time.monotonic()
            if (now_m - self._last_overflow_gap_mono) >= 5.0:
                dropped_cnt = self._overflow_dropped_window
                self._overflow_dropped_window = 0
                self._last_overflow_gap_mono = now_m
                self._record_gap_marker(
                    source=source,
                    table=table,
                    reason="parquet_queue_full",
                    details=(
                        f"dropped={dropped_cnt} total_dropped={self._dropped_rows} "
                        f"queue_maxsize={self._cfg.queue_maxsize}"
                    ),
                    buffer_parquet=True,
                )
                log.error(
                    "parquet_queue_full_row_dropped",
                    source=source,
                    table=table,
                    dropped_window=dropped_cnt,
                    dropped_total=self._dropped_rows,
                )
            return False

    async def enqueue(self, source: str, table: str, row: dict[str, Any]) -> None:
        """Async enqueue with backpressure wait."""
        if table not in SCHEMAS:
            raise KeyError(f"Unknown Parquet table schema: {table}")
        await self._queue.put((source, table, row))

    @staticmethod
    def _date_from_ns(recv_ts_ns: int) -> str:
        """Exact integer UTC YYYY-MM-DD from epoch nanoseconds (safe across midnight & <1970)."""
        day_idx = recv_ts_ns // _NS_PER_DAY
        return (_UNIX_EPOCH_DATE + dt.timedelta(days=day_idx)).isoformat()

    def _date_from_ns_cached(self, recv_ts_ns: int) -> str:
        day_idx = recv_ts_ns // _NS_PER_DAY
        if day_idx != self._cached_day:
            self._cached_date_str = (_UNIX_EPOCH_DATE + dt.timedelta(days=day_idx)).isoformat()
            self._cached_day = day_idx
        return self._cached_date_str

    def _buffer_row(self, source: str, table: str, row: dict[str, Any]) -> list[tuple[str, str, str]]:
        date_str = self._date_from_ns_cached(int(row["recv_ts_ns"]))
        key = (source, table, date_str)
        buf = self._buffers[key]
        buf.append(row)
        if len(buf) >= self._cfg.batch_size:
            return [key]
        return []

    def _write_partition_batch(self, key: tuple[str, str, str], rows: list[dict[str, Any]]) -> None:
        if not rows:
            return
        source, table, date_str = key
        schema = SCHEMAS[table]
        part_dir = self._raw_dir / f"source={source}" / f"table={table}" / f"date={date_str}"
        part_dir.mkdir(parents=True, exist_ok=True)

        with self._counter_lock:
            self._part_counter += 1
            part_num = self._part_counter

        utc_compact = dt.datetime.now(dt.UTC).strftime("%Y%m%dT%H%M%SZ")
        filename = f"part-{utc_compact}-{self._run_id}-{part_num:06d}.parquet"
        final_path = part_dir / filename
        tmp_path = part_dir / f".{filename}.tmp"

        pa_table = pa.Table.from_pylist(rows, schema=schema)
        dict_cols = [
            field.name
            for field in schema
            if pa.types.is_string(field.type) and field.name not in _HIGH_CARDINALITY_COLS
        ]
        comp = self._cfg.compression
        comp_level = 3 if str(comp).lower() == "zstd" else None

        try:
            pq.write_table(
                pa_table,
                tmp_path,
                compression=comp,
                compression_level=comp_level,
                row_group_size=min(len(rows), 100_000),
                data_page_size=65_536,
                use_dictionary=dict_cols or False,
                write_statistics=True,
                write_page_checksum=True,
            )
            os.replace(tmp_path, final_path)
        except Exception:
            tmp_path.unlink(missing_ok=True)
            raise

        with self._counter_lock:
            self._total_written += len(rows)
            self._total_files += 1

    async def flush_key(self, key: tuple[str, str, str]) -> None:
        rows = self._buffers.pop(key, [])
        if not rows:
            return
        try:
            await asyncio.to_thread(self._write_partition_batch, key, rows)
        except (OSError, pa.ArrowException, ValueError, TypeError) as exc:
            self._dropped_rows += len(rows)
            self._write_errors += 1
            source, table, date_str = key
            log.error(
                "parquet_write_failed_rows_dropped",
                source=source,
                table=table,
                date=date_str,
                dropped_batch=len(rows),
                dropped_total=self._dropped_rows,
                error=str(exc),
            )
            is_stopping = self._stop_event.is_set()
            should_buf_pq = table != "system_gap_events" and not is_stopping
            gap_row = self._record_gap_marker(
                source=source,
                table=table,
                reason="parquet_write_error",
                details=(
                    f"dropped={len(rows)} total_dropped={self._dropped_rows} "
                    f"date={date_str} error={exc}"
                ),
                buffer_parquet=should_buf_pq,
                schedule_db=not is_stopping,
            )
            if is_stopping and self._db is not None:
                # During shutdown, ensure the gap event is persisted directly before closing
                try:
                    await self._db.insert_gap_event(gap_row)
                except (sqlite3.Error, OSError, RuntimeError, ValueError) as db_exc:
                    log.warning("parquet_gap_db_insert_failed", error=str(db_exc))

    async def flush_all(self) -> None:
        keys = list(self._buffers.keys())
        for key in keys:
            await self.flush_key(key)

    async def _run_loop(self) -> None:
        last_flush = time.monotonic()
        stop_task = asyncio.create_task(self._stop_event.wait(), name="parquet-writer-stop")
        try:
            while not self._stop_event.is_set() or not self._queue.empty():
                if self._stop_event.is_set() or not self._queue.empty():
                    ready: list[tuple[str, str, str]] = []
                    drained = 0
                    while drained < self._cfg.batch_size and not self._queue.empty():
                        s2, t2, r2 = self._queue.get_nowait()
                        self._queue.task_done()
                        ready.extend(self._buffer_row(s2, t2, r2))
                        drained += 1
                    for key in set(ready):
                        await self.flush_key(key)
                    if not self._stop_event.is_set() and (
                        (time.monotonic() - last_flush) >= self._cfg.flush_interval_seconds
                    ):
                        await self.flush_all()
                        last_flush = time.monotonic()
                    continue

                timeout = max(0.05, self._cfg.flush_interval_seconds - (time.monotonic() - last_flush))
                get_task = asyncio.create_task(self._queue.get())
                _done, _pending = await asyncio.wait(
                    {get_task, stop_task},
                    timeout=timeout,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if not get_task.done():
                    get_task.cancel()
                    await asyncio.gather(get_task, return_exceptions=True)
                elif not get_task.cancelled():
                    source, table, row = get_task.result()
                    self._queue.task_done()
                    ready = self._buffer_row(source, table, row)
                    drained = 0
                    while drained < self._cfg.batch_size and not self._queue.empty():
                        s2, t2, r2 = self._queue.get_nowait()
                        self._queue.task_done()
                        ready.extend(self._buffer_row(s2, t2, r2))
                        drained += 1
                    for key in set(ready):
                        await self.flush_key(key)

                if (time.monotonic() - last_flush) >= self._cfg.flush_interval_seconds:
                    await self.flush_all()
                    last_flush = time.monotonic()

            await self.flush_all()
        finally:
            if not stop_task.done():
                stop_task.cancel()
                await asyncio.gather(stop_task, return_exceptions=True)

    async def close(self) -> None:
        self._stop_event.set()
        if self._task is not None:
            await self._task
            self._task = None
        self._flush_overflow_summary_if_any()
        if self._bg_gap_tasks:
            await asyncio.gather(*list(self._bg_gap_tasks), return_exceptions=True)
        await self.flush_all()
        if self._bg_gap_tasks:
            await asyncio.gather(*list(self._bg_gap_tasks), return_exceptions=True)
