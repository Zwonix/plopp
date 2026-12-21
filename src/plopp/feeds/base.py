"""Shared feed base classes, exponential backoff, stats, and gap-event helpers."""

from __future__ import annotations

import datetime as dt
import math
import random
import time
from dataclasses import dataclass, field
from email.utils import parsedate_to_datetime
from typing import Any

from plopp.storage.metadata_db import MetadataDB
from plopp.storage.parquet_writer import ParquetBatchWriter
from plopp.telemetry.clock import now_ns


@dataclass(slots=True)
class FeedStats:
    feed: str
    connected: bool = False
    connect_count: int = 0
    total_messages: int = 0
    gap_count: int = 0
    last_msg_ts_ns: int | None = None
    last_data_msg_ts_ns: int | None = None
    last_keepalive_ts_ns: int | None = None
    last_exchange_ts_ms: int | None = None
    disconnected_since_mono: float | None = field(default_factory=time.monotonic)
    connected_since_mono: float | None = None
    accumulated_uptime_s: float = 0.0
    started_mono: float = field(default_factory=time.monotonic)

    def mark_connected(self) -> float | None:
        """Mark feed connected; returns downtime duration in ms if previously disconnected."""
        now_m = time.monotonic()
        downtime_ms: float | None = None
        if not self.connected and self.disconnected_since_mono is not None and self.connect_count > 0:
            downtime_ms = (now_m - self.disconnected_since_mono) * 1000.0
        self.connected = True
        self.connect_count += 1
        self.connected_since_mono = now_m
        self.disconnected_since_mono = None
        return downtime_ms

    def mark_disconnected(self) -> None:
        now_m = time.monotonic()
        if self.connected and self.connected_since_mono is not None:
            self.accumulated_uptime_s += max(0.0, now_m - self.connected_since_mono)
        self.connected = False
        self.connected_since_mono = None
        if self.disconnected_since_mono is None:
            self.disconnected_since_mono = now_m

    def current_uptime_seconds(self) -> float:
        total = self.accumulated_uptime_s
        if self.connected and self.connected_since_mono is not None:
            total += max(0.0, time.monotonic() - self.connected_since_mono)
        return total

    def current_outage_seconds(self) -> float:
        if self.connected or self.disconnected_since_mono is None:
            return 0.0
        return max(0.0, time.monotonic() - self.disconnected_since_mono)

    def disconnect_gap_ms(self, now_ts_ns: int, connected_at_mono: float | None = None, floor_ms: float | None = None) -> float | None:
        """Compute duration in ms since last received message (for timeout/disconnect gap rows)."""
        elapsed_ms: float | None = None
        if self.last_msg_ts_ns is not None and now_ts_ns >= self.last_msg_ts_ns:
            elapsed_ms = (now_ts_ns - self.last_msg_ts_ns) / 1_000_000.0
        elif connected_at_mono is not None:
            elapsed_ms = max(0.0, (time.monotonic() - connected_at_mono) * 1000.0)
        if elapsed_ms is None:
            return round(floor_ms, 2) if floor_ms is not None else None
        if floor_ms is not None:
            elapsed_ms = max(elapsed_ms, floor_ms)
        return round(elapsed_ms, 2)


class ExponentialBackoff:
    """Jittered exponential backoff helper."""

    def __init__(self, min_delay: float = 1.0, max_delay: float = 60.0) -> None:
        self._min = max(0.0, float(min_delay))
        self._max = max(self._min, float(max_delay))
        self._attempt = 0

    @property
    def attempt(self) -> int:
        return self._attempt

    def reset(self) -> None:
        self._attempt = 0

    def next_delay(self) -> float:
        raw = min(self._max, self._min * (2 ** self._attempt))
        self._attempt = min(self._attempt + 1, 16)
        # Full jitter in [0.5 * raw, 1.0 * raw]
        return raw * (0.5 + 0.5 * random.random())


def parse_retry_after(
    header_val: str | None,
    *,
    default_seconds: float = 1.0,
    max_seconds: float = 60.0,
) -> float:
    """Parse an HTTP Retry-After header (numeric seconds or IMF-fixdate) with safe bounds."""
    if not header_val:
        return min(max_seconds, max(0.0, default_seconds))
    raw = header_val.strip()
    if not raw:
        return min(max_seconds, max(0.0, default_seconds))
    try:
        secs = float(raw)
        if math.isfinite(secs):
            return min(max_seconds, max(0.0, secs))
    except ValueError:
        pass
    try:
        parsed_dt = parsedate_to_datetime(raw)
        if parsed_dt.tzinfo is None:
            parsed_dt = parsed_dt.replace(tzinfo=dt.UTC)
        delta = (parsed_dt - dt.datetime.now(dt.UTC)).total_seconds()
        if math.isfinite(delta):
            return min(max_seconds, max(0.0, delta))
    except (TypeError, ValueError, OverflowError):
        pass
    return min(max_seconds, max(0.0, default_seconds))


def is_transient_http_status(status: int) -> bool:
    """Return True for HTTP statuses eligible for retry/backoff (429/418/408/425/5xx)."""
    return status in (408, 418, 425, 429) or 500 <= status <= 599


def parse_finite_float(val: Any, *, field_name: str = "value") -> float:
    """Parse float and reject NaN/Inf values."""
    out = float(val)
    if not math.isfinite(out):
        raise ValueError(f"Non-finite float for {field_name}: {val!r}")
    return out


def parse_optional_finite_float(val: Any, *, field_name: str = "value") -> float | None:
    """Parse optional float, returning None for None/blank strings and rejecting NaN/Inf."""
    if val is None:
        return None
    if isinstance(val, str) and not val.strip():
        return None
    return parse_finite_float(val, field_name=field_name)


async def record_gap_event(
    writer: ParquetBatchWriter,
    db: MetadataDB,
    *,
    feed: str,
    stream: str,
    reason: str,
    expected_seq: int | None = None,
    actual_seq: int | None = None,
    gap_duration_ms: float | None = None,
    details: str = "",
) -> None:
    """Persist an explicit gap marker to both Parquet and SQLite."""
    ts_ns, mono_ns = now_ns()
    row: dict[str, Any] = {
        "recv_ts_ns": ts_ns,
        "monotonic_ns": mono_ns,
        "feed": feed,
        "stream": stream,
        "reason": reason,
        "expected_seq": expected_seq,
        "actual_seq": actual_seq,
        "gap_duration_ms": gap_duration_ms,
        "details": details,
    }
    writer.enqueue_nowait("system", "system_gap_events", row)
    await db.insert_gap_event(row)
