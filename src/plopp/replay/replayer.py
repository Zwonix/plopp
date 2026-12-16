"""Multi-source chronological replay tool streaming recorded Parquet data in original timing."""

from __future__ import annotations

import asyncio
import heapq
import itertools
from collections.abc import AsyncIterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq


@dataclass(slots=True)
class ReplayEvent:
    recv_ts_ns: int
    source: str
    table: str
    is_gap_marker: bool
    record: dict[str, Any]


class MarketDataReplayer:
    """Streams recorded Parquet events merged chronologically by `recv_ts_ns`.

    Explicitly yields `system_gap_events` with `is_gap_marker=True` and never
    interpolates missing periods.
    """

    def __init__(
        self,
        raw_dir: Path,
        *,
        date_filter: str | None = None,
        sources: set[str] | None = None,
        tables: set[str] | None = None,
    ) -> None:
        self._raw_dir = raw_dir
        self._date_filter = date_filter
        self._sources = sources
        self._tables = tables

    def _discover_table_streams(self) -> list[tuple[str, str, list[Path]]]:
        streams: list[tuple[str, str, list[Path]]] = []
        if not self._raw_dir.exists():
            return streams

        for table_dir in sorted(self._raw_dir.glob("source=*/table=*")):
            if not table_dir.is_dir():
                continue
            source = table_dir.parent.name.split("=", 1)[-1]
            table = table_dir.name.split("=", 1)[-1]
            if self._sources is not None and source not in self._sources:
                continue
            if self._tables is not None and table not in self._tables:
                continue

            files: list[Path] = []
            for date_dir in sorted(table_dir.glob("date=*")):
                part_date = date_dir.name.split("=", 1)[-1]
                if self._date_filter is not None and part_date != self._date_filter:
                    continue
                files.extend(sorted(date_dir.glob("*.parquet")))

            if files:
                streams.append((source, table, files))
        return streams

    @staticmethod
    def _iter_table_records(source: str, table: str, files: list[Path], batch_size: int = 2048):
        is_gap = table == "system_gap_events"
        tie = itertools.count()
        buf: list[tuple[int, int, dict[str, Any]]] = []
        # Bounded reordering window handles minor out-of-order writes across batches while
        # bounding Python heap RAM on large Parquet files.
        reorder_window = max(batch_size * 2, 4096)

        for fpath in files:
            with pq.ParquetFile(fpath) as pf:
                for batch in pf.iter_batches(batch_size=batch_size):
                    for row in batch.to_pylist():
                        heapq.heappush(buf, (int(row["recv_ts_ns"]), next(tie), row))
                        while len(buf) > reorder_window:
                            ts_ns, _, out_row = heapq.heappop(buf)
                            yield ReplayEvent(
                                recv_ts_ns=ts_ns,
                                source=source,
                                table=table,
                                is_gap_marker=is_gap,
                                record=out_row,
                            )

        while buf:
            ts_ns, _, out_row = heapq.heappop(buf)
            yield ReplayEvent(
                recv_ts_ns=ts_ns,
                source=source,
                table=table,
                is_gap_marker=is_gap,
                record=out_row,
            )

    async def stream(self, *, speed: float = 1.0, limit: int | None = None) -> AsyncIterator[ReplayEvent]:
        """Yield ReplayEvent items in exact chronological recv_ts_ns order.

        Args:
            speed: 1.0 = original real-time pacing, 10.0 = 10x faster, 0.0 = unthrottled.
            limit: optional max events to yield.
        """
        streams = self._discover_table_streams()
        if not streams:
            return

        heap: list[tuple[int, int, ReplayEvent, Any]] = []
        tie = itertools.count()

        for source, table, files in streams:
            it = self._iter_table_records(source, table, files)
            first = next(it, None)
            if first is not None:
                heapq.heappush(heap, (first.recv_ts_ns, next(tie), first, it))

        prev_ts_ns: int | None = None
        emitted = 0

        while heap:
            ts_ns, _, event, it = heapq.heappop(heap)
            if speed > 0.0 and prev_ts_ns is not None and ts_ns > prev_ts_ns:
                delta_s = (ts_ns - prev_ts_ns) / 1_000_000_000.0 / speed
                if delta_s > 0:
                    await asyncio.sleep(min(delta_s, 5.0))
            prev_ts_ns = ts_ns

            yield event
            emitted += 1
            if limit is not None and emitted >= limit:
                return

            nxt = next(it, None)
            if nxt is not None:
                heapq.heappush(heap, (nxt.recv_ts_ns, next(tie), nxt, it))
