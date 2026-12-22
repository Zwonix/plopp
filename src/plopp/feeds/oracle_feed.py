"""Read-only Polymarket RTDS Chainlink oracle collector, proxy fallback, and 60s TWAP engine."""

from __future__ import annotations

import asyncio
import datetime as dt
import json
import math
import os
import re
import statistics
import threading
import time
import uuid
from collections import defaultdict, deque
from pathlib import Path
from typing import TYPE_CHECKING, Any

import aiohttp
import pyarrow as pa
import pyarrow.parquet as pq
import structlog
from pydantic import BaseModel, Field, field_validator

from plopp.feeds.base import (
    ExponentialBackoff,
    FeedStats,
    is_transient_http_status,
    parse_finite_float,
    parse_retry_after,
    record_gap_event,
)
from plopp.storage.metadata_db import MetadataDB
from plopp.storage.parquet_writer import ParquetBatchWriter
from plopp.storage.schemas import SCHEMAS
from plopp.telemetry.clock import now_ns

if TYPE_CHECKING:
    from plopp.dashboard.live_state import LiveStateHub

log = structlog.get_logger(__name__)

_UNIX_EPOCH_DATE = dt.date(1970, 1, 1)
_NS_PER_DAY = 86_400_000_000_000
_ASSET_CLEAN_RE = re.compile(r"[^A-Z0-9]")

ORACLE_SCHEMAS: dict[str, pa.Schema] = {
    "oracle_ticks": pa.schema(
        [
            pa.field("recv_ts_ns", pa.int64(), nullable=False),
            pa.field("monotonic_ns", pa.int64(), nullable=False),
            pa.field("exchange_ts_ms", pa.int64(), nullable=True),
            pa.field("local_seq", pa.int64(), nullable=False),
            pa.field("asset", pa.string(), nullable=False),
            pa.field("source", pa.string(), nullable=False),
            pa.field("feed_kind", pa.string(), nullable=False),
            pa.field("is_proxy", pa.bool_(), nullable=False),
            pa.field("spot_price", pa.float64(), nullable=False),
            pa.field("twap_60s", pa.float64(), nullable=False),
            pa.field("cadence_ms", pa.float64(), nullable=True),
        ]
    ),
}


def _validate_url(value: str, schemes: tuple[str, ...], field_name: str) -> str:
    cleaned = value.strip()
    if not cleaned:
        raise ValueError(f"{field_name} must not be empty")
    lower = cleaned.lower()
    if not any(lower.startswith(s) for s in schemes):
        raise ValueError(f"{field_name} must start with {schemes}, got {value!r}")
    return cleaned


def _validate_pos_float(value: float, field_name: str) -> float:
    if not math.isfinite(value) or value <= 0.0:
        raise ValueError(f"{field_name} must be finite and > 0, got {value!r}")
    return float(value)


class OracleFeedConfig(BaseModel):
    """Configuration for Polymarket RTDS Chainlink oracle feed and public spot proxy fallback."""

    rtds_ws_url: str = "wss://ws-live-data.polymarket.com"
    topics: list[str] = Field(
        default_factory=lambda: ["crypto_prices_chainlink", "crypto_prices"],
        min_length=1,
    )
    assets: list[str] = Field(default_factory=lambda: ["BTC", "ETH"], min_length=1)
    twap_window_seconds: float = Field(default=60.0, gt=0.0)
    staleness_threshold_seconds: float = Field(default=15.0, gt=0.0)
    cadence_gap_threshold_seconds: float = Field(default=10.0, gt=0.0)
    heartbeat_timeout_seconds: float = Field(default=20.0, gt=0.0)
    ping_interval_seconds: float = Field(default=5.0, gt=0.0)
    proxy_fallback_enabled: bool = True
    proxy_poll_interval_seconds: float = Field(default=2.0, gt=0.0)
    proxy_activate_after_stale_seconds: float = Field(default=10.0, gt=0.0)
    rest_timeout_seconds: float = Field(default=5.0, gt=0.0)
    coinbase_rest_url: str = "https://api.coinbase.com"
    kraken_rest_url: str = "https://api.kraken.com"
    binance_rest_url: str = "https://api.binance.com"
    proxy_sources: list[str] = Field(
        default_factory=lambda: ["coinbase", "kraken", "binance"],
        min_length=1,
    )
    fallback_batch_size: int = Field(default=200, ge=1)
    fallback_compression: str = "zstd"

    @field_validator("rtds_ws_url")
    @classmethod
    def _val_ws_url(cls, v: str) -> str:
        return _validate_url(v, ("ws://", "wss://"), "rtds_ws_url")

    @field_validator("coinbase_rest_url", "kraken_rest_url", "binance_rest_url")
    @classmethod
    def _val_http_urls(cls, v: str, info: Any) -> str:
        return _validate_url(v, ("http://", "https://"), info.field_name)

    @field_validator(
        "twap_window_seconds",
        "staleness_threshold_seconds",
        "cadence_gap_threshold_seconds",
        "heartbeat_timeout_seconds",
        "ping_interval_seconds",
        "proxy_poll_interval_seconds",
        "proxy_activate_after_stale_seconds",
        "rest_timeout_seconds",
    )
    @classmethod
    def _val_pos(cls, v: float, info: Any) -> float:
        return _validate_pos_float(v, info.field_name)

    @field_validator("assets")
    @classmethod
    def _val_assets(cls, v: list[str]) -> list[str]:
        out: list[str] = []
        for item in v:
            norm = normalize_oracle_asset(item)
            if not norm:
                raise ValueError(f"Invalid oracle asset: {item!r}")
            if norm not in out:
                out.append(norm)
        if not out:
            raise ValueError("assets must contain at least one valid asset")
        return out

    @field_validator("topics", "proxy_sources")
    @classmethod
    def _val_non_empty_list(cls, v: list[str], info: Any) -> list[str]:
        cleaned = [s.strip() for s in v if s and s.strip()]
        if not cleaned:
            raise ValueError(f"{info.field_name} must contain at least one non-empty entry")
        return cleaned


def normalize_oracle_asset(symbol: Any) -> str | None:
    """Normalize symbol variants ('btc/usd', 'BTCUSDT', 'XBT-USD', 'ETH') to canonical asset."""
    if not isinstance(symbol, str):
        return None
    raw = symbol.strip().upper()
    if not raw:
        return None
    # Handle slash/dash delimited symbols like 'btc/usd' or 'ETH-USDT' first
    for sep in ("/", "-", "_"):
        if sep in raw:
            base = raw.split(sep, 1)[0].strip()
            return "BTC" if base == "XBT" else (base or None)
    clean = _ASSET_CLEAN_RE.sub("", raw)
    if not clean:
        return None
    for quote in ("USDT", "USDC", "USD", "PERP"):
        if clean.endswith(quote) and len(clean) > len(quote):
            clean = clean[: -len(quote)]
            break
    if clean == "XBT":
        return "BTC"
    return clean or None


def _parse_optional_ts_ms(val: Any) -> int | None:
    if val is None or val == "":
        return None
    if isinstance(val, bool):
        raise TypeError(f"Invalid boolean timestamp: {val!r}")
    if isinstance(val, (int, float)):
        f_val = float(val)
        if not math.isfinite(f_val) or f_val <= 0.0:
            return None
        # Convert epoch seconds -> ms if obviously in seconds (< 1e11)
        if f_val < 100_000_000_000:
            return round(f_val * 1000.0)
        return round(f_val)
    if isinstance(val, str):
        s = val.strip()
        if not s:
            return None
        try:
            num = float(s)
        except ValueError:
            iso = s[:-1] + "+00:00" if s.endswith("Z") else s
            parsed = dt.datetime.fromisoformat(iso)
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=dt.UTC)
            return round(parsed.timestamp() * 1000.0)
        if not math.isfinite(num) or num <= 0.0:
            return None
        return round(num * 1000.0) if num < 100_000_000_000 else round(num)
    raise TypeError(f"Unsupported timestamp type: {type(val).__name__}")


def _classify_rtds_topic(topic: str) -> tuple[str, str, bool]:
    t_norm = topic.strip().lower()
    if t_norm == "crypto_prices_chainlink" or "chainlink" in t_norm:
        return ("polymarket_rtds_chainlink", "chainlink", False)
    if t_norm == "crypto_prices":
        return ("polymarket_rtds_crypto_prices", "rtds_spot", True)
    return (f"polymarket_rtds:{t_norm or 'unknown'}", "rtds_other", True)


def parse_rtds_messages(raw_text: str) -> list[dict[str, Any]]:
    """Parse Polymarket RTDS WS frame(s) into normalized oracle tick dicts.

    Returns an empty list for control/ack frames without market prices.
    Raises JSON/Type/Value errors for malformed payloads.
    """
    parsed = json.loads(raw_text)
    if isinstance(parsed, dict):
        frames = [parsed]
    elif isinstance(parsed, list):
        frames = [item for item in parsed if isinstance(item, dict)]
        if len(frames) != len(parsed):
            raise TypeError("Expected dict items in RTDS JSON array")
    else:
        raise TypeError(f"Expected RTDS JSON object or list, got {type(parsed).__name__}")

    ticks: list[dict[str, Any]] = []
    for frame in frames:
        topic_raw = frame.get("topic")
        payload = frame.get("payload")

        # Control / subscription ack frames have no topic or empty payload without price fields
        if not topic_raw and payload is None and "symbol" not in frame and "asset" not in frame:
            continue

        topic = str(topic_raw or "")
        source, feed_kind, is_proxy = _classify_rtds_topic(topic)
        outer_ts_ms = _parse_optional_ts_ms(frame.get("timestamp"))

        if payload is None:
            candidates = [frame]
        elif isinstance(payload, dict):
            data_arr = payload.get("data")
            if isinstance(data_arr, list):
                sym = payload.get("symbol") or payload.get("asset") or frame.get("symbol")
                candidates = []
                for pt in data_arr:
                    if not isinstance(pt, dict):
                        raise TypeError(f"Expected dict in RTDS payload.data, got {type(pt).__name__}")
                    merged = dict(pt)
                    if "symbol" not in merged and sym is not None:
                        merged["symbol"] = sym
                    candidates.append(merged)
            else:
                candidates = [payload]
        elif isinstance(payload, list):
            candidates = []
            for pt in payload:
                if not isinstance(pt, dict):
                    raise TypeError(f"Expected dict in RTDS payload list, got {type(pt).__name__}")
                candidates.append(pt)
        else:
            raise TypeError(f"Unexpected RTDS payload type: {type(payload).__name__}")

        for item in candidates:
            raw_sym = item.get("symbol") or item.get("asset") or frame.get("symbol")
            asset = normalize_oracle_asset(raw_sym)
            raw_px = (
                item.get("value")
                if item.get("value") is not None
                else (
                    item.get("price")
                    if item.get("price") is not None
                    else item.get("spot_price")
                )
            )
            if asset is None and raw_px is None:
                continue
            if asset is None:
                raise ValueError(f"Missing or invalid symbol in RTDS payload: {raw_sym!r}")
            price = parse_finite_float(raw_px, field_name="spot_price")
            if price <= 0.0:
                raise ValueError(f"Non-positive oracle spot_price: {price!r}")
            ex_ts_ms = _parse_optional_ts_ms(item.get("timestamp"))
            if ex_ts_ms is None:
                ex_ts_ms = outer_ts_ms
            ticks.append(
                {
                    "asset": asset,
                    "source": source,
                    "feed_kind": feed_kind,
                    "is_proxy": is_proxy,
                    "spot_price": price,
                    "exchange_ts_ms": ex_ts_ms,
                }
            )
    return ticks


class RollingTWAP:
    """Rolling time-weighted average price (piecewise-constant step function) over `window_seconds`."""

    def __init__(self, window_seconds: float = 60.0, *, max_samples: int = 20_000) -> None:
        if not math.isfinite(window_seconds) or window_seconds <= 0.0:
            raise ValueError(f"window_seconds must be > 0, got {window_seconds!r}")
        self._window_ns = round(window_seconds * 1_000_000_000)
        self._max_samples = max(16, int(max_samples))
        self._samples: deque[tuple[int, float]] = deque()

    @property
    def sample_count(self) -> int:
        return len(self._samples)

    def _prune(self, ref_ts_ns: int) -> None:
        cutoff = ref_ts_ns - self._window_ns
        # Retain at most one anchor sample at or before `cutoff` to know the active left-edge price
        while len(self._samples) >= 2 and self._samples[1][0] <= cutoff:
            self._samples.popleft()
        while len(self._samples) > self._max_samples:
            self._samples.popleft()

    def update(self, ts_ns: int, price: float) -> float:
        """Record a finite positive price at `ts_ns` and return updated rolling TWAP."""
        px = parse_finite_float(price, field_name="twap_price")
        if px <= 0.0:
            raise ValueError(f"TWAP price must be > 0, got {px!r}")
        if self._samples:
            last_ts, _ = self._samples[-1]
            if ts_ns < last_ts:
                # Preserve monotonic time ordering; return current TWAP without regressing clock
                val = self.twap_at(last_ts)
                return px if val is None else val
            if ts_ns == last_ts:
                self._samples[-1] = (ts_ns, px)
            else:
                self._samples.append((ts_ns, px))
        else:
            self._samples.append((ts_ns, px))
        self._prune(self._samples[-1][0])
        val = self.twap_at(self._samples[-1][0])
        return px if val is None else val

    def twap_at(self, eval_ts_ns: int) -> float | None:
        """Evaluate rolling TWAP over [eval_ts_ns - window, eval_ts_ns]."""
        n = len(self._samples)
        if n == 0:
            return None
        if n == 1:
            return self._samples[0][1]

        win_start = eval_ts_ns - self._window_ns
        first_ts = self._samples[0][0]
        if eval_ts_ns <= first_ts:
            return self._samples[0][1]

        area = 0.0
        total_dt = 0
        for idx in range(n):
            t_i, p_i = self._samples[idx]
            t_next = self._samples[idx + 1][0] if idx + 1 < n else eval_ts_ns
            seg_lo = max(t_i, win_start)
            seg_hi = min(t_next, eval_ts_ns)
            if seg_hi > seg_lo:
                dt_ns = seg_hi - seg_lo
                area += p_i * float(dt_ns)
                total_dt += dt_ns

        if total_dt <= 0:
            return self._samples[-1][1]
        return area / float(total_dt)


class _LocalOracleParquetSink:
    """Self-contained atomic Parquet writer fallback when `oracle_ticks` is not in SCHEMAS."""

    def __init__(
        self,
        raw_dir: Path,
        *,
        compression: str = "zstd",
        batch_size: int = 200,
    ) -> None:
        self._raw_dir = raw_dir
        self._compression = compression
        self._batch_size = max(1, int(batch_size))
        self._run_id = uuid.uuid4().hex[:8]
        self._part_counter = 0
        self._counter_lock = threading.Lock()
        self._buffers: dict[tuple[str, str, str], list[dict[str, Any]]] = defaultdict(list)
        self.total_written = 0

    @staticmethod
    def _date_from_ns(recv_ts_ns: int) -> str:
        day_idx = recv_ts_ns // _NS_PER_DAY
        return (_UNIX_EPOCH_DATE + dt.timedelta(days=day_idx)).isoformat()

    def enqueue_row(self, source: str, table: str, row: dict[str, Any]) -> bool:
        date_str = self._date_from_ns(int(row["recv_ts_ns"]))
        key = (source, table, date_str)
        buf = self._buffers[key]
        buf.append(row)
        return len(buf) >= self._batch_size

    def _write_batch(self, key: tuple[str, str, str], rows: list[dict[str, Any]]) -> None:
        if not rows:
            return
        source, table, date_str = key
        schema = ORACLE_SCHEMAS[table]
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
        comp_level = 3 if self._compression.lower() == "zstd" else None
        try:
            pq.write_table(
                pa_table,
                tmp_path,
                compression=self._compression,
                compression_level=comp_level,
                row_group_size=min(len(rows), 100_000),
                data_page_size=65_536,
                write_statistics=True,
                write_page_checksum=True,
            )
            os.replace(tmp_path, final_path)
        except Exception:
            tmp_path.unlink(missing_ok=True)
            raise
        with self._counter_lock:
            self.total_written += len(rows)

    async def flush_key(self, key: tuple[str, str, str]) -> None:
        rows = self._buffers.pop(key, [])
        if rows:
            await asyncio.to_thread(self._write_batch, key, rows)

    async def flush_all(self) -> None:
        for key in list(self._buffers.keys()):
            await self.flush_key(key)


class ResolutionOracleFeed:
    """Streams Polymarket RTDS Chainlink/spot ticks with 60s TWAP, staleness detection & proxy fallback."""

    def __init__(
        self,
        *,
        config: OracleFeedConfig,
        session: aiohttp.ClientSession,
        db: MetadataDB,
        writer: ParquetBatchWriter | Any | None = None,
        raw_dir: Path | None = None,
        live_state: LiveStateHub | None = None,
        healthy_reset_seconds: float = 60.0,
    ) -> None:
        self._cfg = config
        self._session = session
        self._db = db
        self._writer = writer
        self._live_state = live_state
        self._healthy_reset_seconds = max(0.0, float(healthy_reset_seconds))
        self.stats = FeedStats(feed="resolution_oracle")

        inferred_raw = raw_dir or getattr(writer, "_raw_dir", None)
        inferred_comp = getattr(getattr(writer, "_cfg", None), "compression", config.fallback_compression)
        self._local_sink: _LocalOracleParquetSink | None = (
            _LocalOracleParquetSink(
                inferred_raw,
                compression=str(inferred_comp),
                batch_size=config.fallback_batch_size,
            )
            if inferred_raw is not None
            else None
        )

        self._allowed_assets = set(config.assets)
        self._stop_event = asyncio.Event()
        self._seq = 0
        self.malformed_frames = 0

        self._twaps: dict[tuple[str, str], RollingTWAP] = {}
        self._last_state: dict[tuple[str, str], dict[str, Any]] = {}
        self._latest_by_asset: dict[str, dict[str, Any]] = {}
        self._latest_chainlink_by_asset: dict[str, dict[str, Any]] = {}
        self._stale_flagged: set[str] = set()
        self._proxy_active: set[str] = set()
        self._started_mono_ns = time.monotonic_ns()

    def stop(self) -> None:
        self._stop_event.set()

    def get_latest_tick(self, asset: str, *, include_proxy: bool = True) -> dict[str, Any] | None:
        norm = normalize_oracle_asset(asset) or asset.upper()
        if not include_proxy:
            row = self._latest_chainlink_by_asset.get(norm)
            return dict(row) if row is not None else None
        cl_row = self._latest_chainlink_by_asset.get(norm)
        any_row = self._latest_by_asset.get(norm)
        if cl_row is not None and any_row is not None:
            if int(cl_row["recv_ts_ns"]) >= int(any_row["recv_ts_ns"]):
                return dict(cl_row)
            return dict(any_row)
        chosen = cl_row or any_row
        return dict(chosen) if chosen is not None else None

    def get_twap_60s(self, asset: str, *, prefer_direct: bool = True) -> float | None:
        norm = normalize_oracle_asset(asset) or asset.upper()
        if prefer_direct:
            cl_twap = self._twaps.get((norm, "chainlink"))
            if cl_twap is not None and cl_twap.sample_count > 0:
                latest_cl = self._latest_chainlink_by_asset.get(norm)
                if latest_cl is not None:
                    return float(latest_cl["twap_60s"])
        latest = self._latest_by_asset.get(norm)
        return float(latest["twap_60s"]) if latest is not None else None

    async def _sleep_interruptible(self, seconds: float) -> bool:
        if seconds <= 0.0:
            return self._stop_event.is_set()
        try:
            await asyncio.wait_for(self._stop_event.wait(), timeout=seconds)
            return True
        except TimeoutError:
            return self._stop_event.is_set()

    async def _record_gap(
        self,
        *,
        stream: str,
        reason: str,
        gap_duration_ms: float | None = None,
        details: str = "",
        count_gap: bool = True,
    ) -> None:
        if count_gap:
            self.stats.gap_count += 1
        if self._writer is not None:
            await record_gap_event(
                self._writer,
                self._db,
                feed="oracle",
                stream=stream,
                reason=reason,
                gap_duration_ms=gap_duration_ms,
                details=details,
            )
        else:
            ts_ns, _ = now_ns()
            await self._db.insert_gap_event(
                {
                    "recv_ts_ns": ts_ns,
                    "feed": "oracle",
                    "stream": stream,
                    "reason": reason,
                    "expected_seq": None,
                    "actual_seq": None,
                    "gap_duration_ms": gap_duration_ms,
                    "details": details,
                }
            )

    async def _emit_oracle_row(self, row: dict[str, Any]) -> None:
        if self._writer is not None and (
            not isinstance(self._writer, ParquetBatchWriter) or "oracle_ticks" in SCHEMAS
        ):
            self._writer.enqueue_nowait("oracle", "oracle_ticks", row)
            return
        if self._local_sink is not None:
            should_flush = self._local_sink.enqueue_row("oracle", "oracle_ticks", row)
            if should_flush:
                await self._local_sink.flush_all()

    async def flush(self) -> None:
        """Flush any buffered local Parquet rows to disk."""
        if self._local_sink is not None:
            await self._local_sink.flush_all()

    async def _ingest_tick(
        self,
        *,
        asset: str,
        source: str,
        feed_kind: str,
        is_proxy: bool,
        spot_price: float,
        exchange_ts_ms: int | None,
        recv_ts_ns: int,
        mono_ns: int,
    ) -> dict[str, Any]:
        key = (asset, feed_kind)
        prev = self._last_state.get(key)

        cadence_ms: float | None = None
        if prev is not None:
            recv_dt_ms = max(0.0, (recv_ts_ns - int(prev["recv_ts_ns"])) / 1_000_000.0)
            prev_ex = prev.get("exchange_ts_ms")
            if prev_ex is not None and exchange_ts_ms is not None and exchange_ts_ms >= int(prev_ex):
                ex_dt_ms = float(exchange_ts_ms - int(prev_ex))
                if ex_dt_ms > 0.0 and recv_dt_ms < 50.0:
                    cadence_ms = ex_dt_ms
                else:
                    cadence_ms = max(recv_dt_ms, ex_dt_ms)
            else:
                cadence_ms = recv_dt_ms

        twap_tracker = self._twaps.get(key)
        if twap_tracker is None:
            twap_tracker = RollingTWAP(self._cfg.twap_window_seconds)
            self._twaps[key] = twap_tracker
        twap_ts_ns = (
            int(exchange_ts_ms) * 1_000_000
            if (exchange_ts_ms is not None and exchange_ts_ms > 0)
            else recv_ts_ns
        )
        twap_60s = twap_tracker.update(twap_ts_ns, spot_price)

        # Detect cadence gap
        cadence_limit_ms = self._cfg.cadence_gap_threshold_seconds * 1000.0
        if cadence_ms is not None and cadence_ms > cadence_limit_ms:
            await self._record_gap(
                stream=f"{asset}:{feed_kind}",
                reason="cadence_gap",
                gap_duration_ms=round(cadence_ms, 2),
                details=f"source={source} cadence_ms={cadence_ms:.2f}",
            )

        # Detect frozen upstream exchange timestamp on direct Chainlink feed
        same_ex_since_mono = mono_ns
        stale_ts_alerted = False
        if (
            prev is not None
            and prev.get("exchange_ts_ms") is not None
            and exchange_ts_ms is not None
            and int(prev["exchange_ts_ms"]) == int(exchange_ts_ms)
        ):
            same_ex_since_mono = int(prev["same_ex_since_mono_ns"])
            stale_ts_alerted = bool(prev.get("stale_ts_alerted", False))
            frozen_ms = max(0.0, (mono_ns - same_ex_since_mono) / 1_000_000.0)
            if (
                not is_proxy
                and not stale_ts_alerted
                and frozen_ms > self._cfg.staleness_threshold_seconds * 1000.0
            ):
                stale_ts_alerted = True
                await self._record_gap(
                    stream=f"{asset}:{feed_kind}",
                    reason="oracle_stale_timestamp",
                    gap_duration_ms=round(frozen_ms, 2),
                    details=f"unchanged exchange_ts_ms={exchange_ts_ms}",
                )

        self._seq += 1
        row: dict[str, Any] = {
            "recv_ts_ns": recv_ts_ns,
            "monotonic_ns": mono_ns,
            "exchange_ts_ms": exchange_ts_ms,
            "local_seq": self._seq,
            "asset": asset,
            "source": source,
            "feed_kind": feed_kind,
            "is_proxy": bool(is_proxy),
            "spot_price": float(spot_price),
            "twap_60s": float(twap_60s),
            "cadence_ms": round(cadence_ms, 3) if cadence_ms is not None else None,
        }

        self._last_state[key] = {
            "recv_ts_ns": recv_ts_ns,
            "mono_ns": mono_ns,
            "exchange_ts_ms": exchange_ts_ms,
            "same_ex_since_mono_ns": same_ex_since_mono,
            "stale_ts_alerted": stale_ts_alerted,
        }
        self._latest_by_asset[asset] = row
        if not is_proxy:
            self._latest_chainlink_by_asset[asset] = row
            self._stale_flagged.discard(asset)
            self._proxy_active.discard(asset)

        self.stats.last_msg_ts_ns = recv_ts_ns
        self.stats.last_data_msg_ts_ns = recv_ts_ns
        if exchange_ts_ms is not None:
            self.stats.last_exchange_ts_ms = exchange_ts_ms
        self.stats.total_messages += 1

        await self._emit_oracle_row(row)
        return row

    async def handle_message(
        self,
        raw_text: str,
        recv_ts_ns: int | None = None,
        mono_ns: int | None = None,
    ) -> list[dict[str, Any]]:
        """Parse and ingest an RTDS WebSocket message frame."""
        if recv_ts_ns is None or mono_ns is None:
            cur_wall, cur_mono = now_ns()
            recv_ts_ns = cur_wall if recv_ts_ns is None else recv_ts_ns
            mono_ns = cur_mono if mono_ns is None else mono_ns

        try:
            parsed_ticks = parse_rtds_messages(raw_text)
        except (json.JSONDecodeError, KeyError, TypeError, ValueError, AttributeError) as exc:
            self.malformed_frames += 1
            log.warning("oracle_malformed_ws_frame", error=str(exc))
            return []

        emitted: list[dict[str, Any]] = []
        for tick in parsed_ticks:
            if tick["asset"] not in self._allowed_assets:
                continue
            row = await self._ingest_tick(
                asset=tick["asset"],
                source=tick["source"],
                feed_kind=tick["feed_kind"],
                is_proxy=tick["is_proxy"],
                spot_price=tick["spot_price"],
                exchange_ts_ms=tick["exchange_ts_ms"],
                recv_ts_ns=recv_ts_ns,
                mono_ns=mono_ns,
            )
            emitted.append(row)
        return emitted

    async def check_staleness(self, *, now_mono_ns: int | None = None) -> list[str]:
        """Detect stale direct Chainlink oracle per asset and record gap events to MetadataDB."""
        cur_mono_ns = time.monotonic_ns() if now_mono_ns is None else int(now_mono_ns)
        threshold_ns = int(self._cfg.staleness_threshold_seconds * 1_000_000_000)
        stale_assets: list[str] = []

        for asset in self._cfg.assets:
            cl_state = self._last_state.get((asset, "chainlink"))
            ref_mono_ns = int(cl_state["mono_ns"]) if cl_state is not None else self._started_mono_ns
            elapsed_ns = cur_mono_ns - ref_mono_ns
            if elapsed_ns > threshold_ns:
                stale_assets.append(asset)
                if asset not in self._stale_flagged:
                    self._stale_flagged.add(asset)
                    gap_ms = round(elapsed_ns / 1_000_000.0, 2)
                    await self._record_gap(
                        stream=f"{asset}:chainlink",
                        reason="oracle_stale",
                        gap_duration_ms=gap_ms,
                        details=f"no direct Chainlink tick for {elapsed_ns / 1e9:.2f}s",
                    )
                    log.warning("oracle_chainlink_stale", asset=asset, gap_duration_ms=gap_ms)
        return stale_assets

    async def _fetch_proxy_quote(self, source: str, asset: str) -> float | None:
        timeout = aiohttp.ClientTimeout(total=self._cfg.rest_timeout_seconds)
        if source == "coinbase":
            url = f"{self._cfg.coinbase_rest_url.rstrip('/')}/v2/prices/{asset}-USD/spot"
            try:
                async with self._session.get(url, timeout=timeout) as resp:
                    if resp.status != 200:
                        return None
                    payload = await resp.json()
                    amount = (payload.get("data") or {}).get("amount") if isinstance(payload, dict) else None
                    px = parse_finite_float(amount, field_name="coinbase_spot")
                    return px if px > 0.0 else None
            except (aiohttp.ClientError, OSError, TimeoutError, ValueError, TypeError, KeyError):
                return None

        if source == "kraken":
            pair = "XBTUSD" if asset == "BTC" else f"{asset}USD"
            url = f"{self._cfg.kraken_rest_url.rstrip('/')}/0/public/Ticker"
            try:
                async with self._session.get(url, params={"pair": pair}, timeout=timeout) as resp:
                    if resp.status != 200:
                        return None
                    payload = await resp.json()
                    res = payload.get("result") if isinstance(payload, dict) else None
                    if not isinstance(res, dict) or not res:
                        return None
                    first_val = next(iter(res.values()))
                    c_arr = first_val.get("c") if isinstance(first_val, dict) else None
                    if not isinstance(c_arr, list) or not c_arr:
                        return None
                    px = parse_finite_float(c_arr[0], field_name="kraken_spot")
                    return px if px > 0.0 else None
            except (aiohttp.ClientError, OSError, TimeoutError, ValueError, TypeError, KeyError):
                return None

        if source == "binance":
            url = f"{self._cfg.binance_rest_url.rstrip('/')}/api/v3/ticker/price"
            try:
                async with self._session.get(url, params={"symbol": f"{asset}USDT"}, timeout=timeout) as resp:
                    if resp.status != 200:
                        return None
                    payload = await resp.json()
                    raw_px = payload.get("price") if isinstance(payload, dict) else None
                    px = parse_finite_float(raw_px, field_name="binance_spot")
                    return px if px > 0.0 else None
            except (aiohttp.ClientError, OSError, TimeoutError, ValueError, TypeError, KeyError):
                return None

        return None

    async def poll_proxy_once(self, *, assets: list[str] | None = None) -> list[dict[str, Any]]:
        """Query public unauthenticated spot-composite REST endpoints and emit is_proxy=True ticks."""
        target_assets = assets if assets is not None else list(self._cfg.assets)
        emitted: list[dict[str, Any]] = []

        for asset in target_assets:
            quotes_raw = await asyncio.gather(
                *(self._fetch_proxy_quote(src, asset) for src in self._cfg.proxy_sources)
            )
            valid = [q for q in quotes_raw if q is not None and math.isfinite(q) and q > 0.0]
            if not valid:
                continue
            composite = float(statistics.median(valid))
            recv_ts_ns, mono_ns = now_ns()
            if asset not in self._proxy_active:
                self._proxy_active.add(asset)
                await self._record_gap(
                    stream=f"{asset}:proxy_fallback",
                    reason="oracle_proxy_fallback",
                    details=f"activated composite REST proxy across {len(valid)} venue(s)",
                    count_gap=False,
                )
            row = await self._ingest_tick(
                asset=asset,
                source="spot_composite",
                feed_kind="rest_proxy",
                is_proxy=True,
                spot_price=composite,
                exchange_ts_ms=recv_ts_ns // 1_000_000,
                recv_ts_ns=recv_ts_ns,
                mono_ns=mono_ns,
            )
            emitted.append(row)
        await self.flush()
        return emitted

    async def _ping_loop(self, ws: aiohttp.ClientWebSocketResponse) -> None:
        while not self._stop_event.is_set() and not ws.closed:
            if await self._sleep_interruptible(self._cfg.ping_interval_seconds):
                break
            if ws.closed:
                break
            try:
                await ws.send_str("PING")
            except (aiohttp.ClientError, OSError, ConnectionError, RuntimeError):
                break

    async def _watchdog_loop(self) -> None:
        activate_ns = int(self._cfg.proxy_activate_after_stale_seconds * 1_000_000_000)
        last_proxy_poll_mono = 0.0
        while not self._stop_event.is_set():
            cur_mono_ns = time.monotonic_ns()
            await self.check_staleness(now_mono_ns=cur_mono_ns)

            if self._cfg.proxy_fallback_enabled:
                need_proxy: list[str] = []
                for asset in self._cfg.assets:
                    cl_state = self._last_state.get((asset, "chainlink"))
                    ref_ns = int(cl_state["mono_ns"]) if cl_state is not None else self._started_mono_ns
                    if not self.stats.connected or (cur_mono_ns - ref_ns) >= activate_ns:
                        need_proxy.append(asset)
                now_m = time.monotonic()
                if need_proxy and (now_m - last_proxy_poll_mono) >= self._cfg.proxy_poll_interval_seconds:
                    last_proxy_poll_mono = now_m
                    await self.poll_proxy_once(assets=need_proxy)

            step_s = min(1.0, self._cfg.proxy_poll_interval_seconds, self._cfg.staleness_threshold_seconds / 2.0)
            if await self._sleep_interruptible(max(0.05, step_s)):
                break

    async def run(self) -> None:
        """Connect to Polymarket RTDS WS with reconnect backoff, TWAP, staleness & proxy fallback."""
        self._started_mono_ns = time.monotonic_ns()
        backoff = ExponentialBackoff(min_delay=1.0, max_delay=60.0)
        watchdog_task = asyncio.create_task(self._watchdog_loop(), name="oracle-staleness-watchdog")

        try:
            while not self._stop_event.is_set():
                ping_task: asyncio.Task[None] | None = None
                try:
                    async with self._session.ws_connect(
                        self._cfg.rtds_ws_url,
                        heartbeat=None,
                        max_msg_size=4 * 1024 * 1024,
                    ) as ws:
                        subs = [{"topic": topic, "type": "*"} for topic in self._cfg.topics]
                        await ws.send_json({"action": "subscribe", "subscriptions": subs})
                        downtime_ms = self.stats.mark_connected()
                        if downtime_ms is not None:
                            await self._record_gap(
                                stream="ws",
                                reason="ws_reconnected",
                                gap_duration_ms=downtime_ms,
                                details=f"topics={','.join(self._cfg.topics)}",
                                count_gap=False,
                            )
                        log.info("oracle_rtds_connected", topics=self._cfg.topics)
                        ping_task = asyncio.create_task(self._ping_loop(ws), name="oracle-ws-ping")
                        connected_at = time.monotonic()

                        while not self._stop_event.is_set():
                            try:
                                msg = await ws.receive(timeout=self._cfg.heartbeat_timeout_seconds)
                            except TimeoutError:
                                t_ns, _ = now_ns()
                                gap_ms = self.stats.disconnect_gap_ms(
                                    t_ns,
                                    connected_at_mono=connected_at,
                                    floor_ms=self._cfg.heartbeat_timeout_seconds * 1000.0,
                                )
                                await self._record_gap(
                                    stream="ws",
                                    reason="heartbeat_timeout",
                                    gap_duration_ms=gap_ms,
                                    details=f"no frames for {self._cfg.heartbeat_timeout_seconds}s",
                                )
                                break

                            if msg.type == aiohttp.WSMsgType.TEXT:
                                recv_ts_ns, mono_ns = now_ns()
                                stripped = msg.data.strip()
                                if stripped.upper() in ("PONG", "PING", ""):
                                    self.stats.last_keepalive_ts_ns = recv_ts_ns
                                    continue
                                rows = await self.handle_message(msg.data, recv_ts_ns, mono_ns)
                                if rows and (time.monotonic() - connected_at) >= self._healthy_reset_seconds:
                                    backoff.reset()
                            elif msg.type in (
                                aiohttp.WSMsgType.CLOSE,
                                aiohttp.WSMsgType.CLOSED,
                                aiohttp.WSMsgType.ERROR,
                            ):
                                t_ns, _ = now_ns()
                                gap_ms = self.stats.disconnect_gap_ms(t_ns, connected_at_mono=connected_at)
                                await self._record_gap(
                                    stream="ws",
                                    reason="ws_closed",
                                    gap_duration_ms=gap_ms,
                                    details=f"msg_type={msg.type.name}",
                                )
                                break
                except asyncio.CancelledError:
                    raise
                except (
                    aiohttp.ClientError,
                    OSError,
                    TimeoutError,
                    ValueError,
                    TypeError,
                    RuntimeError,
                ) as exc:
                    t_ns, _ = now_ns()
                    gap_ms = self.stats.disconnect_gap_ms(t_ns)
                    await self._record_gap(
                        stream="ws",
                        reason="ws_exception",
                        gap_duration_ms=gap_ms,
                        details=str(exc),
                    )
                    log.warning("oracle_rtds_ws_error", error=str(exc), gap_duration_ms=gap_ms)
                finally:
                    if ping_task is not None:
                        ping_task.cancel()
                        try:
                            await ping_task
                        except asyncio.CancelledError:
                            pass
                    self.stats.mark_disconnected()

                if not self._stop_event.is_set():
                    delay = backoff.next_delay()
                    await self._sleep_interruptible(delay)
        finally:
            watchdog_task.cancel()
            try:
                await watchdog_task
            except asyncio.CancelledError:
                pass
            await self.flush()


__all__ = [
    "ORACLE_SCHEMAS",
    "OracleFeedConfig",
    "ResolutionOracleFeed",
    "RollingTWAP",
    "is_transient_http_status",
    "normalize_oracle_asset",
    "parse_retry_after",
    "parse_rtds_messages",
]
