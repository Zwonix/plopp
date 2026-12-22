"""Coinbase Exchange public spot WebSocket & REST L2 collector."""

from __future__ import annotations

import asyncio
import datetime as dt
import json
import math
import re
import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

import aiohttp
import pyarrow as pa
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
from plopp.orderbook import L2OrderBook
from plopp.storage.metadata_db import MetadataDB
from plopp.storage.parquet_writer import ParquetBatchWriter
from plopp.storage.schemas import LEVEL_LIST, SCHEMAS
from plopp.telemetry.clock import now_ns

if TYPE_CHECKING:
    from plopp.dashboard.live_state import LiveStateHub

log = structlog.get_logger(__name__)

_UNIX_EPOCH_ORDINAL = dt.date(1970, 1, 1).toordinal()
_ISO_TS_RE = re.compile(
    r"^(\d{4})-(\d{2})-(\d{2})[Tt ](\d{2}):(\d{2}):(\d{2})"
    r"(?:\.(\d+))?(?:([Zz])|([+-])(\d{2}):?(\d{2})?)?$"
)
_BID_SIDES = frozenset(("BUY", "BID", "BIDS"))
_ASK_SIDES = frozenset(("SELL", "ASK", "ASKS"))

COINBASE_SCHEMAS: dict[str, pa.Schema] = {
    "coinbase_book_snapshots": pa.schema(
        [
            pa.field("recv_ts_ns", pa.int64(), nullable=False),
            pa.field("monotonic_ns", pa.int64(), nullable=False),
            pa.field("exchange_ts_ms", pa.int64(), nullable=True),
            pa.field("local_seq", pa.int64(), nullable=False),
            pa.field("symbol", pa.string(), nullable=False),
            pa.field("source_kind", pa.string(), nullable=False),
            pa.field("bids", LEVEL_LIST, nullable=False),
            pa.field("asks", LEVEL_LIST, nullable=False),
            pa.field("best_bid", pa.float64(), nullable=True),
            pa.field("best_ask", pa.float64(), nullable=True),
            pa.field("mid_price", pa.float64(), nullable=True),
            pa.field("spread", pa.float64(), nullable=True),
        ]
    ),
    "coinbase_trades": pa.schema(
        [
            pa.field("recv_ts_ns", pa.int64(), nullable=False),
            pa.field("monotonic_ns", pa.int64(), nullable=False),
            pa.field("exchange_ts_ms", pa.int64(), nullable=True),
            pa.field("local_seq", pa.int64(), nullable=False),
            pa.field("symbol", pa.string(), nullable=False),
            pa.field("trade_id", pa.int64(), nullable=False),
            pa.field("sequence", pa.int64(), nullable=True),
            pa.field("side", pa.string(), nullable=False),
            pa.field("price", pa.float64(), nullable=False),
            pa.field("size", pa.float64(), nullable=False),
        ]
    ),
}


def register_coinbase_schemas() -> None:
    """Register Coinbase PyArrow schemas into the shared schema registry if absent."""
    for table_name, schema in COINBASE_SCHEMAS.items():
        SCHEMAS.setdefault(table_name, schema)


register_coinbase_schemas()


def parse_iso_to_ns(ts_str: str) -> int:
    """Parse an ISO-8601 timestamp into UTC epoch nanoseconds via pure integer math."""
    if not isinstance(ts_str, str):
        raise TypeError(f"Expected ISO timestamp string, got {type(ts_str).__name__}")
    cleaned = ts_str.strip()
    match = _ISO_TS_RE.fullmatch(cleaned)
    if match is None:
        raise ValueError(f"Invalid ISO-8601 timestamp: {ts_str!r}")

    year = int(match.group(1))
    month = int(match.group(2))
    day = int(match.group(3))
    hour = int(match.group(4))
    minute = int(match.group(5))
    second = int(match.group(6))
    frac_raw = match.group(7) or ""
    tz_sign = match.group(9)
    tz_hh = match.group(10)
    tz_mm = match.group(11)

    # Validate calendar date and wall-clock bounds cleanly using integer-backed stdlib types.
    ordinal = dt.date(year, month, day).toordinal()
    dt.time(hour, minute, second)

    tz_offset_sec = 0
    if tz_sign is not None:
        off_h = int(tz_hh)
        off_m = int(tz_mm) if tz_mm is not None else 0
        if off_h > 23 or off_m > 59:
            raise ValueError(f"Invalid ISO-8601 timezone offset in {ts_str!r}")
        tz_offset_sec = (off_h * 3600 + off_m * 60) * (1 if tz_sign == "+" else -1)

    days_since_epoch = ordinal - _UNIX_EPOCH_ORDINAL
    epoch_sec = days_since_epoch * 86_400 + hour * 3_600 + minute * 60 + second - tz_offset_sec
    frac_ns = int((frac_raw + "000000000")[:9])
    return epoch_sec * 1_000_000_000 + frac_ns


def parse_iso_to_ms(ts_str: str) -> int:
    """Parse an ISO-8601 timestamp into UTC epoch milliseconds via pure integer math."""
    return parse_iso_to_ns(ts_str) // 1_000_000


def _parse_optional_iso_ms(val: Any) -> int | None:
    if val is None:
        return None
    if isinstance(val, str) and not val.strip():
        return None
    return parse_iso_to_ms(val)


def _parse_exact_int(val: Any, *, field_name: str) -> int:
    if isinstance(val, bool):
        raise TypeError(f"Expected integer for {field_name}, got bool")
    if isinstance(val, int):
        return val
    if isinstance(val, str):
        s = val.strip()
        if not s:
            raise ValueError(f"Empty integer string for {field_name}")
        return int(s)
    raise TypeError(f"Expected integer for {field_name}, got {type(val).__name__}")


def _validate_url(value: str, schemes: tuple[str, ...], field_name: str) -> str:
    cleaned = value.strip()
    if not cleaned:
        raise ValueError(f"{field_name} must not be empty")
    lower = cleaned.lower()
    if not any(lower.startswith(s) for s in schemes):
        allowed = ", ".join(schemes)
        raise ValueError(f"{field_name} must start with one of ({allowed}), got {value!r}")
    return cleaned


def _validate_positive_finite(value: float, field_name: str) -> float:
    if not math.isfinite(value) or value <= 0.0:
        raise ValueError(f"{field_name} must be finite and > 0, got {value!r}")
    return value


def parse_coinbase_levels(raw: Any, field_name: str) -> list[tuple[float, float]]:
    """Parse Coinbase WS snapshot `[price, size]` or REST `[price, size, num_orders]` levels."""
    if raw is None:
        return []
    if not isinstance(raw, list):
        raise TypeError(f"Expected list for {field_name}, got {type(raw).__name__}")
    out: list[tuple[float, float]] = []
    for lvl in raw:
        if not isinstance(lvl, (list, tuple)) or len(lvl) < 2:
            raise ValueError(f"Malformed {field_name} level: {lvl!r}")
        price = parse_finite_float(lvl[0], field_name=f"{field_name}.price")
        size = parse_finite_float(lvl[1], field_name=f"{field_name}.size")
        if price < 0.0 or size < 0.0:
            raise ValueError(f"Negative {field_name} level: price={price!r}, size={size!r}")
        out.append((price, size))
    return out


def parse_coinbase_l2update(data: dict[str, Any]) -> dict[str, Any]:
    """Validate and normalize a Coinbase Exchange WS `l2update` frame."""
    if not isinstance(data, dict):
        raise TypeError(f"Expected dict for l2update, got {type(data).__name__}")
    product_id = str(data["product_id"]).strip().upper()
    if not product_id:
        raise ValueError("Missing product_id in Coinbase l2update")

    raw_changes = data["changes"]
    if not isinstance(raw_changes, list):
        raise TypeError(f"Expected list for changes, got {type(raw_changes).__name__}")

    changes: list[tuple[str, float, float]] = []
    for item in raw_changes:
        if not isinstance(item, (list, tuple)) or len(item) < 3:
            raise ValueError(f"Malformed Coinbase l2update change: {item!r}")
        side_raw = str(item[0]).strip().upper()
        if side_raw in _BID_SIDES:
            side = "BUY"
        elif side_raw in _ASK_SIDES:
            side = "SELL"
        else:
            raise ValueError(f"Invalid Coinbase l2update side: {item[0]!r}")
        price = parse_finite_float(item[1], field_name="l2update.price")
        size = parse_finite_float(item[2], field_name="l2update.size")
        if price < 0.0 or size < 0.0:
            raise ValueError(f"Negative Coinbase l2update level: price={price!r}, size={size!r}")
        changes.append((side, price, size))

    return {
        "symbol": product_id,
        "exchange_ts_ms": _parse_optional_iso_ms(data.get("time")),
        "changes": changes,
    }


def parse_coinbase_match(data: dict[str, Any]) -> dict[str, Any]:
    """Validate and normalize a Coinbase Exchange WS `match` or `last_match` frame."""
    if not isinstance(data, dict):
        raise TypeError(f"Expected dict for match, got {type(data).__name__}")
    product_id = str(data["product_id"]).strip().upper()
    if not product_id:
        raise ValueError("Missing product_id in Coinbase match")

    trade_id = _parse_exact_int(data["trade_id"], field_name="trade_id")
    seq_raw = data.get("sequence")
    sequence = _parse_exact_int(seq_raw, field_name="sequence") if seq_raw is not None else None
    price = parse_finite_float(data["price"], field_name="price")
    size = parse_finite_float(data["size"], field_name="size")
    if price <= 0.0 or size < 0.0:
        raise ValueError(f"Invalid Coinbase trade price/size: price={price!r}, size={size!r}")

    side_raw = str(data["side"]).strip().upper()
    if side_raw in _BID_SIDES:
        side = "BUY"
    elif side_raw in _ASK_SIDES:
        side = "SELL"
    else:
        raise ValueError(f"Invalid Coinbase match side: {data['side']!r}")

    return {
        "symbol": product_id,
        "trade_id": trade_id,
        "sequence": sequence,
        "exchange_ts_ms": _parse_optional_iso_ms(data.get("time")),
        "side": side,
        "price": price,
        "size": size,
    }


class CoinbaseSpotConfig(BaseModel):
    """Configuration for the public read-only Coinbase Exchange spot collector."""

    ws_url: str = "wss://ws-feed.exchange.coinbase.com"
    rest_base_url: str = "https://api.exchange.coinbase.com"
    products: list[str] = Field(default_factory=lambda: ["BTC-USD", "ETH-USD"], min_length=1)
    channels: list[str] = Field(default_factory=lambda: ["level2_batch", "matches"], min_length=1)
    top_n_levels: int = Field(default=20, ge=1)
    snapshot_emit_interval_seconds: float = Field(default=5.0, gt=0.0)
    heartbeat_timeout_seconds: float = Field(default=15.0, gt=0.0)
    data_stall_timeout_seconds: float = Field(default=30.0, gt=0.0)
    rest_timeout_seconds: float = Field(default=10.0, gt=0.0)
    rest_fallback_delay_seconds: float = Field(default=2.0, gt=0.0)
    snapshot_on_update: bool = True

    @field_validator("ws_url")
    @classmethod
    def _validate_ws_url(cls, v: str) -> str:
        return _validate_url(v, ("ws://", "wss://"), "ws_url")

    @field_validator("rest_base_url")
    @classmethod
    def _validate_rest_url(cls, v: str) -> str:
        return _validate_url(v, ("http://", "https://"), "rest_base_url")

    @field_validator("products")
    @classmethod
    def _validate_products(cls, v: list[str]) -> list[str]:
        out: list[str] = []
        seen: set[str] = set()
        for raw in v:
            norm = raw.strip().upper()
            if not norm:
                raise ValueError("products must not contain empty entries")
            if norm not in seen:
                seen.add(norm)
                out.append(norm)
        if not out:
            raise ValueError("products must contain at least one product ID")
        return out

    @field_validator("channels")
    @classmethod
    def _validate_channels(cls, v: list[str]) -> list[str]:
        out: list[str] = []
        seen: set[str] = set()
        for raw in v:
            norm = raw.strip()
            if not norm:
                raise ValueError("channels must not contain empty entries")
            if norm not in seen:
                seen.add(norm)
                out.append(norm)
        if not out:
            raise ValueError("channels must contain at least one channel")
        return out

    @field_validator(
        "snapshot_emit_interval_seconds",
        "heartbeat_timeout_seconds",
        "data_stall_timeout_seconds",
        "rest_timeout_seconds",
        "rest_fallback_delay_seconds",
    )
    @classmethod
    def _validate_positive_floats(cls, v: float, info: Any) -> float:
        return _validate_positive_finite(v, info.field_name)


@dataclass(slots=True)
class _CoinbaseProductState:
    symbol: str
    book: L2OrderBook = field(default_factory=L2OrderBook)
    synced: bool = False
    last_trade_id: int | None = None
    last_exchange_ts_ms: int | None = None
    resync_in_progress: bool = False
    next_resync_allowed_mono: float = 0.0
    resync_backoff: ExponentialBackoff = field(
        default_factory=lambda: ExponentialBackoff(min_delay=2.0, max_delay=60.0)
    )
    last_resync_fail_gap_mono: float = -1e9


class CoinbaseSpotFeed:
    """Streams Coinbase Exchange public L2 order book + matches with REST fallback."""

    def __init__(
        self,
        *,
        config: CoinbaseSpotConfig | None = None,
        session: aiohttp.ClientSession,
        db: MetadataDB,
        writer: ParquetBatchWriter,
        live_state: LiveStateHub | None = None,
        healthy_reset_seconds: float = 60.0,
    ) -> None:
        register_coinbase_schemas()
        self._cfg = config or CoinbaseSpotConfig()
        self._session = session
        self._db = db
        self._writer = writer
        self._live_state = live_state
        self._healthy_reset_seconds = max(0.0, float(healthy_reset_seconds))
        self.stats = FeedStats(feed="coinbase_spot")

        self._states: dict[str, _CoinbaseProductState] = {
            prod: _CoinbaseProductState(symbol=prod) for prod in self._cfg.products
        }
        self._books: dict[str, L2OrderBook] = {
            prod: st.book for prod, st in self._states.items()
        }
        self._stop_event = asyncio.Event()
        self._seq_snap = 0
        self._seq_trade = 0
        self._conn_generation = 0
        self._resync_tasks: dict[str, asyncio.Task[None]] = {}
        self._fallback_task: asyncio.Task[None] | None = None
        self.malformed_frames = 0

    @property
    def books(self) -> dict[str, L2OrderBook]:
        return self._books

    def is_synced(self, product_id: str) -> bool:
        st = self._states.get(product_id.strip().upper())
        return st.synced if st is not None else False

    def stop(self) -> None:
        self._stop_event.set()

    def _subscribe_payload(self) -> dict[str, Any]:
        return {
            "type": "subscribe",
            "product_ids": list(self._cfg.products),
            "channels": list(self._cfg.channels),
        }

    async def _sleep_interruptible(self, seconds: float) -> bool:
        if seconds <= 0.0:
            return self._stop_event.is_set()
        try:
            await asyncio.wait_for(self._stop_event.wait(), timeout=seconds)
            return True
        except TimeoutError:
            return self._stop_event.is_set()

    def _emit_book_snapshot(
        self,
        state: _CoinbaseProductState,
        *,
        recv_ts_ns: int,
        mono_ns: int,
        exchange_ts_ms: int | None,
        source_kind: str,
    ) -> None:
        top_bids, top_asks = state.book.top_n(self._cfg.top_n_levels)
        self._seq_snap += 1
        self._writer.enqueue_nowait(
            "coinbase",
            "coinbase_book_snapshots",
            {
                "recv_ts_ns": recv_ts_ns,
                "monotonic_ns": mono_ns,
                "exchange_ts_ms": exchange_ts_ms,
                "local_seq": self._seq_snap,
                "symbol": state.symbol,
                "source_kind": source_kind,
                "bids": top_bids,
                "asks": top_asks,
                "best_bid": state.book.best_bid(),
                "best_ask": state.book.best_ask(),
                "mid_price": state.book.mid_price(),
                "spread": state.book.spread(),
            },
        )

    def _schedule_rest_fallback(self, product_id: str, *, reason: str) -> None:
        if self._stop_event.is_set():
            return
        state = self._states.get(product_id)
        if state is None or state.resync_in_progress:
            return
        if time.monotonic() < state.next_resync_allowed_mono:
            return
        existing = self._resync_tasks.get(product_id)
        if existing is not None and not existing.done():
            return
        gen = self._conn_generation

        async def _runner() -> None:
            if self._conn_generation != gen or self._stop_event.is_set():
                return
            await self.fetch_rest_snapshot(product_id, reason=reason, expected_generation=gen)

        self._resync_tasks[product_id] = asyncio.create_task(
            _runner(), name=f"coinbase-rest-sync-{product_id}"
        )

    def _schedule_initial_fallback(self) -> None:
        if self._stop_event.is_set():
            return
        gen = self._conn_generation

        async def _wait_and_check() -> None:
            if await self._sleep_interruptible(self._cfg.rest_fallback_delay_seconds):
                return
            if self._conn_generation != gen or self._stop_event.is_set():
                return
            for prod, st in self._states.items():
                if not st.synced:
                    self._schedule_rest_fallback(prod, reason="initial_fallback")

        self._fallback_task = asyncio.create_task(_wait_and_check(), name="coinbase-initial-fallback")

    async def _cancel_background_sync_tasks(self) -> None:
        tasks: list[asyncio.Task[None]] = []
        if self._fallback_task is not None and not self._fallback_task.done():
            self._fallback_task.cancel()
            tasks.append(self._fallback_task)
        self._fallback_task = None

        for task in self._resync_tasks.values():
            if not task.done():
                task.cancel()
                tasks.append(task)
        self._resync_tasks.clear()

        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        for st in self._states.values():
            st.resync_in_progress = False

    async def fetch_rest_snapshot(
        self,
        product_id: str,
        *,
        reason: str = "rest_fallback",
        expected_generation: int | None = None,
    ) -> bool:
        """Fetch Coinbase Exchange REST `/products/{product_id}/book?level=2` and sync L2OrderBook."""
        norm_product = product_id.strip().upper()
        state = self._states.get(norm_product)
        if state is None or state.resync_in_progress:
            return False

        gen = self._conn_generation if expected_generation is None else expected_generation
        if gen != self._conn_generation or self._stop_event.is_set():
            return False

        state.resync_in_progress = True
        url = f"{self._cfg.rest_base_url.rstrip('/')}/products/{norm_product}/book"
        try:
            for attempt in range(1, 6):
                if self._stop_event.is_set() or self._conn_generation != gen:
                    return False
                try:
                    async with self._session.get(
                        url,
                        params={"level": 2},
                        timeout=aiohttp.ClientTimeout(total=self._cfg.rest_timeout_seconds),
                    ) as resp:
                        if resp.status != 200:
                            delay = (
                                parse_retry_after(
                                    resp.headers.get("Retry-After"),
                                    default_seconds=0.5 * attempt,
                                    max_seconds=30.0,
                                )
                                if is_transient_http_status(resp.status)
                                else 0.5 * attempt
                            )
                            log.warning(
                                "coinbase_rest_book_non_200",
                                symbol=norm_product,
                                status=resp.status,
                                attempt=attempt,
                                delay_s=round(delay, 2),
                            )
                            if resp.status == 429 and delay > 10.0:
                                state.next_resync_allowed_mono = time.monotonic() + delay
                                return False
                            if await self._sleep_interruptible(delay):
                                return False
                            continue
                        payload = await resp.json()
                except (aiohttp.ClientError, OSError, TimeoutError, json.JSONDecodeError, ValueError, TypeError) as exc:
                    log.warning("coinbase_rest_book_error", symbol=norm_product, error=str(exc), attempt=attempt)
                    if await self._sleep_interruptible(0.5 * attempt):
                        return False
                    continue

                if self._conn_generation != gen or self._stop_event.is_set():
                    return False
                if reason == "initial_fallback" and state.synced:
                    return True
                if not isinstance(payload, dict):
                    log.warning("coinbase_rest_book_unexpected_shape", symbol=norm_product, attempt=attempt)
                    if await self._sleep_interruptible(0.5 * attempt):
                        return False
                    continue

                try:
                    bids = parse_coinbase_levels(payload.get("bids"), "bids")
                    asks = parse_coinbase_levels(payload.get("asks"), "asks")
                    ex_ts_ms = _parse_optional_iso_ms(payload.get("time"))
                except (KeyError, TypeError, ValueError) as exc:
                    log.warning("coinbase_rest_book_parse_error", symbol=norm_product, error=str(exc), attempt=attempt)
                    if await self._sleep_interruptible(0.5 * attempt):
                        return False
                    continue

                recv_ts_ns, mono_ns = now_ns()
                state.book.apply_snapshot(bids, asks)
                if state.book.is_crossed():
                    state.synced = False
                    log.warning("coinbase_rest_book_crossed", symbol=norm_product, attempt=attempt)
                    if await self._sleep_interruptible(0.25 * attempt):
                        return False
                    continue

                state.synced = True
                state.last_exchange_ts_ms = ex_ts_ms
                state.resync_backoff.reset()
                state.next_resync_allowed_mono = 0.0
                if ex_ts_ms is not None:
                    self.stats.last_exchange_ts_ms = ex_ts_ms

                source_kind = f"rest_snapshot:{reason}" if reason != "rest_fallback" else "rest_snapshot"
                self._emit_book_snapshot(
                    state,
                    recv_ts_ns=recv_ts_ns,
                    mono_ns=mono_ns,
                    exchange_ts_ms=ex_ts_ms,
                    source_kind=source_kind,
                )
                log.info("coinbase_rest_book_synced", symbol=norm_product, reason=reason)
                return True

            cooldown_s = state.resync_backoff.next_delay()
            state.next_resync_allowed_mono = time.monotonic() + cooldown_s
            now_m = time.monotonic()
            if (now_m - state.last_resync_fail_gap_mono) >= 10.0:
                state.last_resync_fail_gap_mono = now_m
                self.stats.gap_count += 1
                await record_gap_event(
                    self._writer,
                    self._db,
                    feed="coinbase_spot",
                    stream=f"rest:{norm_product}",
                    reason="resync_failed",
                    details=f"failed to sync REST book after 5 attempts ({reason}); backoff={cooldown_s:.1f}s",
                )
            return False
        finally:
            state.resync_in_progress = False

    async def _handle_snapshot(self, data: dict[str, Any], recv_ts_ns: int, mono_ns: int) -> bool:
        product_id = str(data["product_id"]).strip().upper()
        state = self._states.get(product_id)
        if state is None:
            return False
        bids = parse_coinbase_levels(data.get("bids"), "bids")
        asks = parse_coinbase_levels(data.get("asks"), "asks")
        ex_ts_ms = _parse_optional_iso_ms(data.get("time"))

        state.book.apply_snapshot(bids, asks)
        if state.book.is_crossed():
            state.synced = False
            self.stats.gap_count += 1
            await record_gap_event(
                self._writer,
                self._db,
                feed="coinbase_spot",
                stream=f"l2:{product_id}",
                reason="crossed_book",
                details=f"snapshot crossed bid={state.book.best_bid()} ask={state.book.best_ask()}",
            )
            self._schedule_rest_fallback(product_id, reason="crossed_book")
            return False

        state.synced = True
        state.last_exchange_ts_ms = ex_ts_ms
        if ex_ts_ms is not None:
            self.stats.last_exchange_ts_ms = ex_ts_ms
        self._emit_book_snapshot(
            state,
            recv_ts_ns=recv_ts_ns,
            mono_ns=mono_ns,
            exchange_ts_ms=ex_ts_ms,
            source_kind="ws_snapshot",
        )
        return True

    async def _handle_l2update(self, data: dict[str, Any], recv_ts_ns: int, mono_ns: int) -> bool:
        parsed = parse_coinbase_l2update(data)
        product_id = parsed["symbol"]
        state = self._states.get(product_id)
        if state is None:
            return False

        ex_ts_ms = parsed["exchange_ts_ms"]
        if ex_ts_ms is not None:
            self.stats.last_exchange_ts_ms = ex_ts_ms
            state.last_exchange_ts_ms = ex_ts_ms

        if not state.synced:
            self._schedule_rest_fallback(product_id, reason="unsynced_l2update")
            return False

        for side, price, size in parsed["changes"]:
            state.book.apply_level(side, price, size)

        if state.book.is_crossed():
            state.synced = False
            self.stats.gap_count += 1
            await record_gap_event(
                self._writer,
                self._db,
                feed="coinbase_spot",
                stream=f"l2:{product_id}",
                reason="crossed_book",
                details=f"l2update crossed bid={state.book.best_bid()} ask={state.book.best_ask()}",
            )
            if self._live_state is not None:
                self._live_state.push_event(
                    ts_ms=int(recv_ts_ns // 1_000_000),
                    source="coinbase_spot",
                    kind="crossed_book",
                    summary=f"{product_id} crossed book",
                    severity="WARN",
                )
            self._schedule_rest_fallback(product_id, reason="crossed_book")
            return False

        if self._cfg.snapshot_on_update:
            self._emit_book_snapshot(
                state,
                recv_ts_ns=recv_ts_ns,
                mono_ns=mono_ns,
                exchange_ts_ms=ex_ts_ms,
                source_kind="ws_l2update",
            )
        return True

    async def _handle_match(self, data: dict[str, Any], recv_ts_ns: int, mono_ns: int) -> bool:
        parsed = parse_coinbase_match(data)
        product_id = parsed["symbol"]
        state = self._states.get(product_id)
        if state is None:
            return False

        ex_ts_ms = parsed["exchange_ts_ms"]
        if ex_ts_ms is not None:
            self.stats.last_exchange_ts_ms = ex_ts_ms

        trade_id = parsed["trade_id"]
        if (
            data.get("type") == "match"
            and state.last_trade_id is not None
            and trade_id > state.last_trade_id + 1
        ):
            self.stats.gap_count += 1
            await record_gap_event(
                self._writer,
                self._db,
                feed="coinbase_spot",
                stream=f"matches:{product_id}",
                reason="trade_id_gap",
                expected_seq=state.last_trade_id + 1,
                actual_seq=trade_id,
                details=f"symbol={product_id}",
            )
        state.last_trade_id = (
            trade_id if state.last_trade_id is None else max(state.last_trade_id, trade_id)
        )

        self._seq_trade += 1
        self._writer.enqueue_nowait(
            "coinbase",
            "coinbase_trades",
            {
                "recv_ts_ns": recv_ts_ns,
                "monotonic_ns": mono_ns,
                "exchange_ts_ms": ex_ts_ms,
                "local_seq": self._seq_trade,
                "symbol": product_id,
                "trade_id": trade_id,
                "sequence": parsed["sequence"],
                "side": parsed["side"],
                "price": parsed["price"],
                "size": parsed["size"],
            },
        )
        if self._live_state is not None:
            self._live_state.push_trade(
                ts_ms=ex_ts_ms or int(recv_ts_ns // 1_000_000),
                source="coinbase",
                market=product_id,
                side=parsed["side"],
                price=parsed["price"],
                size=parsed["size"],
            )
        return True

    async def _handle_message(
        self, raw_text: str, recv_ts_ns: int, mono_ns: int
    ) -> tuple[bool, bool]:
        """Process one Coinbase WS frame; returns `(is_data_msg, is_keepalive)`."""
        data = json.loads(raw_text)
        if not isinstance(data, dict):
            raise TypeError(f"Expected JSON object frame, got {type(data).__name__}")
        msg_type_raw = data.get("type")
        if not isinstance(msg_type_raw, str) or not msg_type_raw:
            raise ValueError(f"Missing Coinbase message type in frame: {data!r}")

        if msg_type_raw == "snapshot":
            return await self._handle_snapshot(data, recv_ts_ns, mono_ns), False
        if msg_type_raw == "l2update":
            return await self._handle_l2update(data, recv_ts_ns, mono_ns), False
        if msg_type_raw in ("match", "last_match"):
            return await self._handle_match(data, recv_ts_ns, mono_ns), False
        if msg_type_raw == "heartbeat":
            ex_ts_ms = _parse_optional_iso_ms(data.get("time"))
            if ex_ts_ms is not None:
                self.stats.last_exchange_ts_ms = ex_ts_ms
            return False, True
        if msg_type_raw == "error":
            self.stats.gap_count += 1
            err_msg = str(data.get("message") or data.get("reason") or "coinbase_ws_error")
            await record_gap_event(
                self._writer,
                self._db,
                feed="coinbase_spot",
                stream="ws",
                reason="ws_error",
                details=err_msg,
            )
            log.warning("coinbase_ws_error_frame", details=err_msg)
            return False, False
        if msg_type_raw == "subscriptions":
            return False, False
        return False, False

    def _emit_periodic_snapshots(self) -> None:
        for state in self._states.values():
            if not state.synced:
                continue
            recv_ts_ns, mono_ns = now_ns()
            self._emit_book_snapshot(
                state,
                recv_ts_ns=recv_ts_ns,
                mono_ns=mono_ns,
                exchange_ts_ms=state.last_exchange_ts_ms,
                source_kind="periodic_top_n",
            )

    async def _periodic_snapshot_loop(self) -> None:
        while not self._stop_event.is_set():
            if await self._sleep_interruptible(self._cfg.snapshot_emit_interval_seconds):
                break
            self._emit_periodic_snapshots()

    def _reset_session_states(self) -> None:
        for state in self._states.values():
            state.synced = False
            state.last_trade_id = None
            state.last_exchange_ts_ms = None
            state.resync_in_progress = False
            state.next_resync_allowed_mono = 0.0
            state.resync_backoff.reset()
            state.book.apply_snapshot((), ())

    async def run(self) -> None:
        backoff = ExponentialBackoff(min_delay=1.0, max_delay=60.0)
        snap_task = asyncio.create_task(self._periodic_snapshot_loop(), name="coinbase-periodic-snap")

        try:
            while not self._stop_event.is_set():
                try:
                    self._conn_generation += 1
                    self._reset_session_states()
                    async with self._session.ws_connect(
                        self._cfg.ws_url,
                        heartbeat=20.0,
                        max_msg_size=16 * 1024 * 1024,
                    ) as ws:
                        await ws.send_json(self._subscribe_payload())
                        downtime_ms = self.stats.mark_connected()
                        if downtime_ms is not None:
                            await record_gap_event(
                                self._writer,
                                self._db,
                                feed="coinbase_spot",
                                stream="ws",
                                reason="ws_reconnected",
                                gap_duration_ms=downtime_ms,
                                details=f"products={','.join(self._cfg.products)}",
                            )
                            if self._live_state is not None:
                                self._live_state.push_event(
                                    ts_ms=int(time.time() * 1000),
                                    source="coinbase_spot",
                                    kind="ws_reconnected",
                                    summary=f"Reconnected after {downtime_ms:.0f}ms",
                                    severity="INFO",
                                )
                        log.info("coinbase_spot_connected", products=self._cfg.products)
                        self._schedule_initial_fallback()
                        connected_at = time.monotonic()
                        last_data_mono = connected_at

                        while not self._stop_event.is_set():
                            recv_timeout = min(
                                self._cfg.heartbeat_timeout_seconds,
                                self._cfg.data_stall_timeout_seconds,
                            )
                            try:
                                msg = await ws.receive(timeout=recv_timeout)
                            except TimeoutError:
                                self.stats.gap_count += 1
                                t_ns, _ = now_ns()
                                gap_ms = self.stats.disconnect_gap_ms(
                                    t_ns,
                                    connected_at_mono=connected_at,
                                    floor_ms=recv_timeout * 1000.0,
                                )
                                await record_gap_event(
                                    self._writer,
                                    self._db,
                                    feed="coinbase_spot",
                                    stream="ws",
                                    reason="heartbeat_timeout",
                                    gap_duration_ms=gap_ms,
                                    details=f"no frames for {recv_timeout}s",
                                )
                                log.warning("coinbase_spot_heartbeat_timeout", gap_duration_ms=gap_ms)
                                break

                            if msg.type == aiohttp.WSMsgType.TEXT:
                                recv_ts_ns, mono_ns = now_ns()
                                try:
                                    is_data, is_keepalive = await self._handle_message(
                                        msg.data, recv_ts_ns, mono_ns
                                    )
                                except (json.JSONDecodeError, KeyError, TypeError, ValueError, AttributeError) as exc:
                                    self.malformed_frames += 1
                                    log.warning("coinbase_malformed_ws_frame", error=str(exc))
                                    continue

                                if is_keepalive:
                                    self.stats.last_keepalive_ts_ns = recv_ts_ns
                                    idle_s = time.monotonic() - last_data_mono
                                    if idle_s > self._cfg.data_stall_timeout_seconds:
                                        self.stats.gap_count += 1
                                        await record_gap_event(
                                            self._writer,
                                            self._db,
                                            feed="coinbase_spot",
                                            stream="ws",
                                            reason="data_stall_timeout",
                                            gap_duration_ms=round(idle_s * 1000.0, 2),
                                            details=f"keepalives_only_for_{idle_s:.1f}s",
                                        )
                                        log.warning("coinbase_spot_data_stall_timeout", idle_s=round(idle_s, 1))
                                        break
                                    continue

                                if not is_data:
                                    continue

                                last_data_mono = time.monotonic()
                                self.stats.last_msg_ts_ns = recv_ts_ns
                                self.stats.last_data_msg_ts_ns = recv_ts_ns
                                self.stats.total_messages += 1
                                if (time.monotonic() - connected_at) >= self._healthy_reset_seconds:
                                    backoff.reset()

                            elif msg.type in (
                                aiohttp.WSMsgType.CLOSE,
                                aiohttp.WSMsgType.CLOSED,
                                aiohttp.WSMsgType.ERROR,
                            ):
                                self.stats.gap_count += 1
                                t_ns, _ = now_ns()
                                gap_ms = self.stats.disconnect_gap_ms(t_ns, connected_at_mono=connected_at)
                                await record_gap_event(
                                    self._writer,
                                    self._db,
                                    feed="coinbase_spot",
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
                    json.JSONDecodeError,
                    ValueError,
                    KeyError,
                    TypeError,
                    RuntimeError,
                ) as exc:
                    self.stats.gap_count += 1
                    t_ns, _ = now_ns()
                    gap_ms = self.stats.disconnect_gap_ms(t_ns)
                    await record_gap_event(
                        self._writer,
                        self._db,
                        feed="coinbase_spot",
                        stream="ws",
                        reason="ws_exception",
                        gap_duration_ms=gap_ms,
                        details=str(exc),
                    )
                    log.warning("coinbase_spot_ws_error", error=str(exc), gap_duration_ms=gap_ms)
                finally:
                    self._conn_generation += 1
                    await self._cancel_background_sync_tasks()
                    self.stats.mark_disconnected()

                if not self._stop_event.is_set():
                    delay = backoff.next_delay()
                    await self._sleep_interruptible(delay)
        finally:
            await self._cancel_background_sync_tasks()
            snap_task.cancel()
            try:
                await snap_task
            except asyncio.CancelledError:
                pass
