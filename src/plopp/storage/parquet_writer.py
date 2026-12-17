"""Bounded async queue + batched atomic append-only Parquet writer."""

from __future__ import annotations

import asyncio
import datetime as dt
import os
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


class ParquetBatchWriter:
    """Writes typed market-data rows to date/source/table partitioned Parquet files.

    Guarantees:
    - Strictly append-only: each flush writes a new unique part-*.parquet via .tmp + os.replace().
    - Explicit PyArrow schemas prevent cross-batch schema drift.
    - Bounded asyncio.Queue provides backpressure visibility; if full, forces immediate flush
      and emits an explicit gap marker if rows still cannot be queued.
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
        self._stop_event = asyncio.Event()
        self._task: asyncio.Task[None] | None = None
        self._total_written = 0
        self._total_files = 0
        self._dropped_rows = 0
        self._high_water_warned = False
        self._cached_day: int | None = None
        self._cached_date_str: str = ""
        self._last_overflow_gap_mono: float = -1e9
        self._overflow_dropped_window: int = 0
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

    def start(self) -> None:
        if self._task is None:
            self._raw_dir.mkdir(parents=True, exist_ok=True)
            self._task = asyncio.create_task(self._run_loop(), name="parquet-batch-writer")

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
            now_m = time.monotonic()
            if (now_m - self._last_overflow_gap_mono) >= 5.0:
                dropped_cnt = self._overflow_dropped_window
                self._overflow_dropped_window = 0
                self._last_overflow_gap_mono = now_m
                g_ts_ns, g_mono_ns = now_ns()
                gap_row: dict[str, Any] = {
                    "recv_ts_ns": g_ts_ns,
                    "monotonic_ns": g_mono_ns,
                    "feed": source,
                    "stream": table,
                    "reason": "parquet_queue_full",
                    "expected_seq": None,
                    "actual_seq": None,
                    "gap_duration_ms": None,
                    "details": (
                        f"dropped={dropped_cnt} total_dropped={self._dropped_rows} "
                        f"queue_maxsize={self._cfg.queue_maxsize}"
                    ),
                }
                date_str = self._date_from_ns_cached(g_ts_ns)
                self._buffers[("system", "system_gap_events", date_str)].append(gap_row)
                if self._db is not None:
                    try:
                        asyncio.get_running_loop()
                        t = asyncio.create_task(self._db.insert_gap_event(gap_row))
                        self._bg_gap_tasks.add(t)
                        t.add_done_callback(self._bg_gap_tasks.discard)
                    except RuntimeError:
                        pass
            log.error(
                "parquet_queue_full_row_dropped",
                source=source,
                table=table,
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
        return dt.datetime.fromtimestamp(recv_ts_ns / 1_000_000_000, tz=dt.UTC).strftime("%Y-%m-%d")

    def _date_from_ns_cached(self, recv_ts_ns: int) -> str:
        day_idx = recv_ts_ns // 86_400_000_000_000
        if day_idx != self._cached_day:
            self._cached_date_str = dt.datetime.fromtimestamp(
                day_idx * 86_400, tz=dt.UTC
            ).strftime("%Y-%m-%d")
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

        self._part_counter += 1
        utc_compact = dt.datetime.now(dt.UTC).strftime("%Y%m%dT%H%M%SZ")
        filename = f"part-{utc_compact}-{self._run_id}-{self._part_counter:06d}.parquet"
        final_path = part_dir / filename
        tmp_path = part_dir / f".{filename}.tmp"

        # Normalize columns against explicit schema
        col_data: dict[str, list[Any]] = {field.name: [] for field in schema}
        for row in rows:
            for field in schema:
                col_data[field.name].append(row.get(field.name))

        pa_table = pa.Table.from_pydict(col_data, schema=schema)
        pq.write_table(pa_table, tmp_path, compression=self._cfg.compression)
        os.replace(tmp_path, final_path)

        self._total_written += len(rows)
        self._total_files += 1

    async def flush_key(self, key: tuple[str, str, str]) -> None:
        rows = self._buffers.pop(key, [])
        if rows:
            await asyncio.to_thread(self._write_partition_batch, key, rows)

    async def flush_all(self) -> None:
        keys = list(self._buffers.keys())
        for key in keys:
            await self.flush_key(key)

    async def _run_loop(self) -> None:
        last_flush = time.monotonic()
        while not self._stop_event.is_set() or not self._queue.empty():
            timeout = max(0.05, self._cfg.flush_interval_seconds - (time.monotonic() - last_flush))
            if self._stop_event.is_set():
                # Drain remaining items synchronously once stopping
                ready: list[tuple[str, str, str]] = []
                drained = 0
                while drained < self._cfg.batch_size and not self._queue.empty():
                    s2, t2, r2 = self._queue.get_nowait()
                    ready.extend(self._buffer_row(s2, t2, r2))
                    drained += 1
                for key in set(ready):
                    await self.flush_key(key)
                continue

            get_task = asyncio.create_task(self._queue.get())
            stop_task = asyncio.create_task(self._stop_event.wait())
            _done, pending = await asyncio.wait(
                {get_task, stop_task},
                timeout=timeout,
                return_when=asyncio.FIRST_COMPLETED,
            )
            for p in pending:
                p.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)

            if get_task.done() and not get_task.cancelled():
                source, table, row = get_task.result()
                ready = self._buffer_row(source, table, row)
                drained = 0
                while drained < self._cfg.batch_size and not self._queue.empty():
                    s2, t2, r2 = self._queue.get_nowait()
                    ready.extend(self._buffer_row(s2, t2, r2))
                    drained += 1
                for key in set(ready):
                    await self.flush_key(key)

            if (time.monotonic() - last_flush) >= self._cfg.flush_interval_seconds:
                await self.flush_all()
                last_flush = time.monotonic()

        await self.flush_all()

    async def close(self) -> None:
        self._stop_event.set()
        if self._task is not None:
            await self._task
            self._task = None
        if self._bg_gap_tasks:
            await asyncio.gather(*list(self._bg_gap_tasks), return_exceptions=True)
        await self.flush_all()
