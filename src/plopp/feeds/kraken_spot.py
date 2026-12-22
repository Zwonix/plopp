"""Kraken public WebSocket v2 spot collector (`book` + `trade`) with CRC32 checksum verification."""

from __future__ import annotations

import asyncio
import datetime as dt
import json
import math
import re
import time
import zlib
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from typing import TYPE_CHECKING, Any

import aiohttp
import pyarrow as pa
import structlog
from pydantic import BaseModel, Field, field_validator

from plopp.feeds.base import (
    ExponentialBackoff,
    FeedStats,
    parse_finite_float,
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
_VALID_BOOK_DEPTHS = frozenset((10, 25, 100, 500, 1000))
_BID_SIDES = frozenset(("BUY", "BID", "BIDS"))
_ASK_SIDES = frozenset(("SELL", "ASK", "ASKS"))
_KRAKEN_BTC_ALIASES = frozenset(("XBT", "XXBT"))

KRAKEN_SCHEMAS: dict[str, pa.Schema] = {
    "kraken_book_snapshots": pa.schema(
        [
            pa.field("recv_ts_ns", pa.int64(), nullable=False),
            pa.field("monotonic_ns", pa.int64(), nullable=False),
            pa.field("exchange_ts_ms", pa.int64(), nullable=True),
            pa.field("local_seq", pa.int64(), nullable=False),
            pa.field("symbol", pa.string(), nullable=False),
            pa.field("source_kind", pa.string(), nullable=False),
            pa.field("checksum", pa.int64(), nullable=True),
            pa.field("bids", LEVEL_LIST, nullable=False),
            pa.field("asks", LEVEL_LIST, nullable=False),
            pa.field("best_bid", pa.float64(), nullable=True),
            pa.field("best_ask", pa.float64(), nullable=True),
            pa.field("mid_price", pa.float64(), nullable=True),
            pa.field("spread", pa.float64(), nullable=True),
        ]
    ),
    "kraken_trades": pa.schema(
        [
            pa.field("recv_ts_ns", pa.int64(), nullable=False),
            pa.field("monotonic_ns", pa.int64(), nullable=False),
            pa.field("exchange_ts_ms", pa.int64(), nullable=True),
            pa.field("local_seq", pa.int64(), nullable=False),
            pa.field("symbol", pa.string(), nullable=False),
            pa.field("trade_id", pa.int64(), nullable=False),
            pa.field("side", pa.string(), nullable=False),
            pa.field("ord_type", pa.string(), nullable=True),
            pa.field("price", pa.float64(), nullable=False),
            pa.field("size", pa.float64(), nullable=False),
        ]
    ),
}


def register_kraken_schemas() -> None:
    """Register Kraken PyArrow schemas into the shared schema registry if absent."""
    for table_name, schema in KRAKEN_SCHEMAS.items():
        SCHEMAS.setdefault(table_name, schema)


register_kraken_schemas()


def parse_iso_to_ns(ts_str: str) -> int:
    """Parse an RFC3339 / ISO-8601 timestamp into UTC epoch nanoseconds via pure integer math."""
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
    """Parse an RFC3339 / ISO-8601 timestamp into UTC epoch milliseconds via pure integer math."""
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
    if isinstance(val, Decimal):
        if not val.is_finite() or val != val.to_integral_value():
            raise ValueError(f"Expected exact integer for {field_name}, got {val!r}")
        return int(val)
    if isinstance(val, str):
        s = val.strip()
        if not s:
            raise ValueError(f"Empty integer string for {field_name}")
        return int(s)
    raise TypeError(f"Expected integer for {field_name}, got {type(val).__name__}")


def _to_decimal(val: Any, *, field_name: str) -> Decimal:
    if isinstance(val, bool):
        raise TypeError(f"Expected numeric value for {field_name}, got bool")
    if isinstance(val, Decimal):
        out = val
    elif isinstance(val, int):
        out = Decimal(val)
    elif isinstance(val, float):
        if not math.isfinite(val):
            raise ValueError(f"Non-finite float for {field_name}: {val!r}")
        out = Decimal(str(val))
    elif isinstance(val, str):
        s = val.strip()
        if not s:
            raise ValueError(f"Empty numeric string for {field_name}")
        try:
            out = Decimal(s)
        except InvalidOperation as exc:
            raise ValueError(f"Invalid decimal for {field_name}: {val!r}") from exc
    else:
        raise TypeError(f"Unsupported numeric type for {field_name}: {type(val).__name__}")
    if not out.is_finite():
        raise ValueError(f"Non-finite decimal for {field_name}: {val!r}")
    return out


def normalize_kraken_symbol(symbol: str) -> str:
    """Normalize Kraken symbols cleanly (e.g. `XBT/USD` -> `BTC/USD`, `XXBTZUSD` -> `BTC/USD`)."""
    if not isinstance(symbol, str):
        raise TypeError(f"Expected symbol string, got {type(symbol).__name__}")
    cleaned = symbol.strip().upper()
    if not cleaned:
        raise ValueError("Kraken symbol must not be empty")
    if "/" in cleaned:
        base, quote = cleaned.split("/", 1)
        base = "BTC" if base in _KRAKEN_BTC_ALIASES else base
        quote = "BTC" if quote in _KRAKEN_BTC_ALIASES else quote
        quote = "USD" if quote == "ZUSD" else quote
        return f"{base}/{quote}"
    if "-" in cleaned:
        base, quote = cleaned.split("-", 1)
        base = "BTC" if base in _KRAKEN_BTC_ALIASES else base
        quote = "BTC" if quote in _KRAKEN_BTC_ALIASES else quote
        quote = "USD" if quote == "ZUSD" else quote
        return f"{base}/{quote}"
    if cleaned in ("XXBTZUSD", "XBTZUSD", "XBTUSD"):
        return "BTC/USD"
    if cleaned in ("XETHZUSD", "ETHZUSD", "ETHUSD"):
        return "ETH/USD"
    return cleaned.replace("XXBT", "BTC").replace("XBT", "BTC")


def _format_checksum_number(val: Decimal | str | float) -> str:
    dec = _to_decimal(val, field_name="checksum_level")
    # Fixed-point formatting preserves server trailing zeros and avoids scientific notation.
    return format(dec, "f").replace(".", "").lstrip("0")


def _extract_checksum_levels(
    levels: Mapping[Any, Any] | Iterable[Any],
    *,
    reverse: bool,
) -> list[tuple[Decimal, Decimal]]:
    pairs: list[tuple[Decimal, Decimal]] = []
    if isinstance(levels, Mapping):
        for price_raw, qty_raw in levels.items():
            p_dec = _to_decimal(price_raw, field_name="price")
            q_dec = _to_decimal(qty_raw, field_name="qty")
            if p_dec < 0 or q_dec < 0:
                raise ValueError(f"Negative order book level: price={p_dec}, qty={q_dec}")
            if q_dec > 0:
                pairs.append((p_dec, q_dec))
    else:
        for item in levels:
            if isinstance(item, Mapping):
                p_raw = item["price"]
                q_raw = item["qty"] if "qty" in item else item["size"]
            elif isinstance(item, (list, tuple)) and len(item) >= 2:
                p_raw, q_raw = item[0], item[1]
            else:
                raise ValueError(f"Malformed Kraken book level for checksum: {item!r}")
            p_dec = _to_decimal(p_raw, field_name="price")
            q_dec = _to_decimal(q_raw, field_name="qty")
            if p_dec < 0 or q_dec < 0:
                raise ValueError(f"Negative order book level: price={p_dec}, qty={q_dec}")
            if q_dec > 0:
                pairs.append((p_dec, q_dec))

    pairs.sort(key=lambda pair: pair[0], reverse=reverse)
    return pairs[:10]


def compute_kraken_checksum(
    bids: Mapping[Any, Any] | Iterable[Any],
    asks: Mapping[Any, Any] | Iterable[Any],
) -> int:
    """Compute Kraken WS v2 CRC32 checksum over top-10 asks (asc) + top-10 bids (desc)."""
    top_asks = _extract_checksum_levels(asks, reverse=False)
    top_bids = _extract_checksum_levels(bids, reverse=True)
    parts: list[str] = []
    for price_dec, qty_dec in top_asks:
        parts.append(_format_checksum_number(price_dec))
        parts.append(_format_checksum_number(qty_dec))
    for price_dec, qty_dec in top_bids:
        parts.append(_format_checksum_number(price_dec))
        parts.append(_format_checksum_number(qty_dec))
    payload = "".join(parts).encode("ascii")
    return zlib.crc32(payload) & 0xFFFFFFFF


def verify_kraken_checksum(
    bids: Mapping[Any, Any] | Iterable[Any],
    asks: Mapping[Any, Any] | Iterable[Any],
    checksum: int | Decimal | str,
) -> bool:
    """Verify Kraken WS v2 CRC32 order book checksum against top-10 asks + top-10 bids."""
    expected = _parse_exact_int(checksum, field_name="checksum")
    computed = compute_kraken_checksum(bids, asks)
    return computed == expected


def parse_kraken_book_levels(
    raw: Any, field_name: str
) -> list[tuple[Decimal, Decimal, float, float]]:
    """Parse Kraken WS v2 `book` levels (`[{price, qty}, ...]`) preserving Decimal precision."""
    if raw is None:
        return []
    if not isinstance(raw, list):
        raise TypeError(f"Expected list for {field_name}, got {type(raw).__name__}")
    out: list[tuple[Decimal, Decimal, float, float]] = []
    for item in raw:
        if not isinstance(item, dict):
            raise TypeError(f"Expected dict for {field_name} level, got {type(item).__name__}")
        p_dec = _to_decimal(item["price"], field_name=f"{field_name}.price")
        q_raw = item["qty"] if "qty" in item else item["size"]
        q_dec = _to_decimal(q_raw, field_name=f"{field_name}.qty")
        p_flt = parse_finite_float(p_dec, field_name=f"{field_name}.price")
        q_flt = parse_finite_float(q_dec, field_name=f"{field_name}.qty")
        if p_dec < 0 or q_dec < 0 or p_flt < 0.0 or q_flt < 0.0:
            raise ValueError(f"Negative {field_name} level: price={p_dec!r}, qty={q_dec!r}")
        out.append((p_dec, q_dec, p_flt, q_flt))
    return out


def parse_kraken_trade_item(item: dict[str, Any]) -> dict[str, Any]:
    """Validate and normalize a Kraken WS v2 `trade` data item."""
    if not isinstance(item, dict):
        raise TypeError(f"Expected dict for trade item, got {type(item).__name__}")
    symbol = normalize_kraken_symbol(str(item["symbol"]))
    trade_id = _parse_exact_int(item["trade_id"], field_name="trade_id")
    price = parse_finite_float(item["price"], field_name="price")
    size = parse_finite_float(item["qty"], field_name="qty")
    if price <= 0.0 or size < 0.0:
        raise ValueError(f"Invalid Kraken trade price/qty: price={price!r}, qty={size!r}")

    side_raw = str(item["side"]).strip().upper()
    if side_raw in _BID_SIDES:
        side = "BUY"
    elif side_raw in _ASK_SIDES:
        side = "SELL"
    else:
        raise ValueError(f"Invalid Kraken trade side: {item['side']!r}")

    ord_type_raw = item.get("ord_type")
    ord_type = str(ord_type_raw).strip() if ord_type_raw is not None else None
    ex_ts_ms = _parse_optional_iso_ms(item.get("timestamp"))
    return {
        "symbol": symbol,
        "trade_id": trade_id,
        "exchange_ts_ms": ex_ts_ms,
        "side": side,
        "ord_type": ord_type,
        "price": price,
        "size": size,
    }


def _validate_ws_url(value: str) -> str:
    cleaned = value.strip()
    if not cleaned:
        raise ValueError("ws_url must not be empty")
    lower = cleaned.lower()
    if not lower.startswith(("ws://", "wss://")):
        raise ValueError(f"ws_url must start with ws:// or wss://, got {value!r}")
    return cleaned


def _validate_positive_finite(value: float, field_name: str) -> float:
    if not math.isfinite(value) or value <= 0.0:
        raise ValueError(f"{field_name} must be finite and > 0, got {value!r}")
    return value


class KrakenSpotConfig(BaseModel):
    """Configuration for the public read-only Kraken WebSocket v2 spot collector."""

    ws_url: str = "wss://ws.kraken.com/v2"
    symbols: list[str] = Field(default_factory=lambda: ["BTC/USD", "ETH/USD"], min_length=1)
    book_depth: int = 25
    top_n_levels: int = Field(default=20, ge=1)
    snapshot_emit_interval_seconds: float = Field(default=5.0, gt=0.0)
    ping_interval_seconds: float = Field(default=10.0, gt=0.0)
    heartbeat_timeout_seconds: float = Field(default=20.0, gt=0.0)
    data_stall_timeout_seconds: float = Field(default=30.0, gt=0.0)
    snapshot_on_update: bool = True

    @field_validator("ws_url")
    @classmethod
    def _check_ws_url(cls, v: str) -> str:
        return _validate_ws_url(v)

    @field_validator("symbols")
    @classmethod
    def _check_symbols(cls, v: list[str]) -> list[str]:
        out: list[str] = []
        seen: set[str] = set()
        for raw in v:
            norm = normalize_kraken_symbol(raw)
            if norm not in seen:
                seen.add(norm)
                out.append(norm)
        if not out:
            raise ValueError("symbols must contain at least one trading pair")
        return out

    @field_validator("book_depth")
    @classmethod
    def _check_depth(cls, v: int) -> int:
        if v not in _VALID_BOOK_DEPTHS:
            allowed = sorted(_VALID_BOOK_DEPTHS)
            raise ValueError(f"book_depth must be one of {allowed}, got {v!r}")
        return v

    @field_validator(
        "snapshot_emit_interval_seconds",
        "ping_interval_seconds",
        "heartbeat_timeout_seconds",
        "data_stall_timeout_seconds",
    )
    @classmethod
    def _check_positive_floats(cls, v: float, info: Any) -> float:
        return _validate_positive_finite(v, info.field_name)


@dataclass(slots=True)
class _KrakenBookState:
    symbol: str
    book: L2OrderBook = field(default_factory=L2OrderBook)
    raw_bids: dict[Decimal, Decimal] = field(default_factory=dict)
    raw_asks: dict[Decimal, Decimal] = field(default_factory=dict)
    synced: bool = False
    resyncing: bool = False
    last_checksum: int | None = None
    last_trade_id: int | None = None
    last_exchange_ts_ms: int | None = None


class KrakenSpotFeed:
    """Streams Kraken WS v2 `book` and `trade` channels with CRC32 checksum resync."""

    def __init__(
        self,
        *,
        config: KrakenSpotConfig | None = None,
        session: aiohttp.ClientSession,
        db: MetadataDB,
        writer: ParquetBatchWriter,
        live_state: LiveStateHub | None = None,
        healthy_reset_seconds: float = 60.0,
    ) -> None:
        register_kraken_schemas()
        self._cfg = config or KrakenSpotConfig()
        self._session = session
        self._db = db
        self._writer = writer
        self._live_state = live_state
        self._healthy_reset_seconds = max(0.0, float(healthy_reset_seconds))
        self.stats = FeedStats(feed="kraken_spot")

        self._states: dict[str, _KrakenBookState] = {
            sym: _KrakenBookState(symbol=sym) for sym in self._cfg.symbols
        }
        self._books: dict[str, L2OrderBook] = {
            sym: st.book for sym, st in self._states.items()
        }
        self._stop_event = asyncio.Event()
        self._ws: aiohttp.ClientWebSocketResponse | None = None
        self._req_counter = 0
        self._seq_snap = 0
        self._seq_trade = 0
        self.malformed_frames = 0
        self.checksum_mismatches = 0
        self.resync_requests_sent = 0

    @property
    def books(self) -> dict[str, L2OrderBook]:
        return self._books

    def is_synced(self, symbol: str) -> bool:
        st = self._states.get(normalize_kraken_symbol(symbol))
        return st.synced if st is not None else False

    def stop(self) -> None:
        self._stop_event.set()

    def _next_req_id(self) -> int:
        self._req_counter += 1
        return self._req_counter

    async def _sleep_interruptible(self, seconds: float) -> bool:
        if seconds <= 0.0:
            return self._stop_event.is_set()
        try:
            await asyncio.wait_for(self._stop_event.wait(), timeout=seconds)
            return True
        except TimeoutError:
            return self._stop_event.is_set()

    async def _send_subscriptions(self, ws: aiohttp.ClientWebSocketResponse) -> None:
        symbols = list(self._cfg.symbols)
        await ws.send_json(
            {
                "method": "subscribe",
                "params": {
                    "channel": "book",
                    "symbol": symbols,
                    "depth": self._cfg.book_depth,
                    "snapshot": True,
                },
                "req_id": self._next_req_id(),
            }
        )
        await ws.send_json(
            {
                "method": "subscribe",
                "params": {
                    "channel": "trade",
                    "symbol": symbols,
                    "snapshot": False,
                },
                "req_id": self._next_req_id(),
            }
        )

    async def _resync_symbol(self, symbol: str, *, reason: str) -> None:
        """Trigger unsubscribe + resubscribe book resync on active WS connection."""
        state = self._states.get(symbol)
        if state is None:
            return
        state.synced = False
        state.resyncing = True
        ws = self._ws
        if ws is None or ws.closed:
            return
        try:
            await ws.send_json(
                {
                    "method": "unsubscribe",
                    "params": {
                        "channel": "book",
                        "symbol": [symbol],
                        "depth": self._cfg.book_depth,
                    },
                    "req_id": self._next_req_id(),
                }
            )
            await ws.send_json(
                {
                    "method": "subscribe",
                    "params": {
                        "channel": "book",
                        "symbol": [symbol],
                        "depth": self._cfg.book_depth,
                        "snapshot": True,
                    },
                    "req_id": self._next_req_id(),
                }
            )
            self.resync_requests_sent += 1
            log.info("kraken_book_resync_requested", symbol=symbol, reason=reason)
        except (aiohttp.ClientError, ConnectionError, OSError, RuntimeError) as exc:
            log.warning("kraken_book_resync_send_failed", symbol=symbol, error=str(exc))
            if not ws.closed:
                try:
                    await ws.close()
                except (aiohttp.ClientError, OSError, RuntimeError):
                    pass

    def _emit_book_snapshot(
        self,
        state: _KrakenBookState,
        *,
        recv_ts_ns: int,
        mono_ns: int,
        exchange_ts_ms: int | None,
        source_kind: str,
        checksum: int | None,
    ) -> None:
        top_bids, top_asks = state.book.top_n(self._cfg.top_n_levels)
        self._seq_snap += 1
        self._writer.enqueue_nowait(
            "kraken",
            "kraken_book_snapshots",
            {
                "recv_ts_ns": recv_ts_ns,
                "monotonic_ns": mono_ns,
                "exchange_ts_ms": exchange_ts_ms,
                "local_seq": self._seq_snap,
                "symbol": state.symbol,
                "source_kind": source_kind,
                "checksum": checksum,
                "bids": top_bids,
                "asks": top_asks,
                "best_bid": state.book.best_bid(),
                "best_ask": state.book.best_ask(),
                "mid_price": state.book.mid_price(),
                "spread": state.book.spread(),
            },
        )

    async def _record_checksum_mismatch(
        self,
        *,
        symbol: str,
        msg_type: str,
        reported: int,
        computed: int,
        recv_ts_ns: int,
    ) -> None:
        self.checksum_mismatches += 1
        self.stats.gap_count += 1
        await record_gap_event(
            self._writer,
            self._db,
            feed="kraken_spot",
            stream=f"book:{symbol}",
            reason="checksum_mismatch",
            expected_seq=reported,
            actual_seq=computed,
            details=f"type={msg_type} symbol={symbol} reported={reported} computed={computed}",
        )
        log.warning(
            "kraken_book_checksum_mismatch",
            symbol=symbol,
            msg_type=msg_type,
            reported=reported,
            computed=computed,
        )
        if self._live_state is not None:
            self._live_state.push_event(
                ts_ms=int(recv_ts_ns // 1_000_000),
                source="kraken_spot",
                kind="checksum_mismatch",
                summary=f"{symbol} checksum mismatch ({reported} != {computed})",
                severity="WARN",
            )
        await self._resync_symbol(symbol, reason="checksum_mismatch")

    async def _handle_book_entry(
        self,
        entry: dict[str, Any],
        *,
        msg_type: str,
        recv_ts_ns: int,
        mono_ns: int,
    ) -> bool:
        if not isinstance(entry, dict):
            raise TypeError(f"Expected dict for book entry, got {type(entry).__name__}")
        symbol = normalize_kraken_symbol(str(entry["symbol"]))
        state = self._states.get(symbol)
        if state is None:
            return False

        bids_parsed = parse_kraken_book_levels(entry.get("bids"), "bids")
        asks_parsed = parse_kraken_book_levels(entry.get("asks"), "asks")
        ex_ts_ms = _parse_optional_iso_ms(entry.get("timestamp"))
        checksum_raw = entry.get("checksum")
        checksum = (
            _parse_exact_int(checksum_raw, field_name="checksum")
            if checksum_raw is not None
            else None
        )

        if ex_ts_ms is not None:
            self.stats.last_exchange_ts_ms = ex_ts_ms

        if msg_type == "snapshot":
            new_raw_bids = {p_dec: q_dec for p_dec, q_dec, _, _ in bids_parsed if q_dec > 0}
            new_raw_asks = {p_dec: q_dec for p_dec, q_dec, _, _ in asks_parsed if q_dec > 0}
            if checksum is not None:
                computed = compute_kraken_checksum(new_raw_bids, new_raw_asks)
                if computed != checksum:
                    state.synced = False
                    state.raw_bids.clear()
                    state.raw_asks.clear()
                    state.book.apply_snapshot((), ())
                    await self._record_checksum_mismatch(
                        symbol=symbol,
                        msg_type="snapshot",
                        reported=checksum,
                        computed=computed,
                        recv_ts_ns=recv_ts_ns,
                    )
                    return False

            state.book.apply_snapshot(
                ((p_flt, q_flt) for _, _, p_flt, q_flt in bids_parsed),
                ((p_flt, q_flt) for _, _, p_flt, q_flt in asks_parsed),
            )
            if state.book.is_crossed():
                state.synced = False
                state.raw_bids.clear()
                state.raw_asks.clear()
                state.book.apply_snapshot((), ())
                self.stats.gap_count += 1
                await record_gap_event(
                    self._writer,
                    self._db,
                    feed="kraken_spot",
                    stream=f"book:{symbol}",
                    reason="crossed_book",
                    details=f"snapshot crossed symbol={symbol}",
                )
                await self._resync_symbol(symbol, reason="crossed_book")
                return False

            state.raw_bids = new_raw_bids
            state.raw_asks = new_raw_asks
            state.synced = True
            state.resyncing = False
            state.last_checksum = checksum
            state.last_exchange_ts_ms = ex_ts_ms
            self._emit_book_snapshot(
                state,
                recv_ts_ns=recv_ts_ns,
                mono_ns=mono_ns,
                exchange_ts_ms=ex_ts_ms,
                source_kind="ws_snapshot",
                checksum=checksum,
            )
            return True

        if msg_type == "update":
            if not state.synced:
                return False

            undo: list[tuple[str, Decimal, Decimal | None, float, float | None]] = []
            try:
                for side_name, levels, raw_map, book_map in (
                    ("BUY", bids_parsed, state.raw_bids, state.book.bids),
                    ("SELL", asks_parsed, state.raw_asks, state.book.asks),
                ):
                    for p_dec, q_dec, p_flt, q_flt in levels:
                        undo.append((side_name, p_dec, raw_map.get(p_dec), p_flt, book_map.get(p_flt)))
                        if q_dec <= 0 or q_flt <= 0.0:
                            raw_map.pop(p_dec, None)
                            state.book.apply_level(side_name, p_flt, 0.0)
                        else:
                            raw_map[p_dec] = q_dec
                            state.book.apply_level(side_name, p_flt, q_flt)
            except Exception:
                self._rollback_update(state, undo)
                raise

            if checksum is not None:
                computed = compute_kraken_checksum(state.raw_bids, state.raw_asks)
                if computed != checksum:
                    self._rollback_update(state, undo)
                    state.synced = False
                    await self._record_checksum_mismatch(
                        symbol=symbol,
                        msg_type="update",
                        reported=checksum,
                        computed=computed,
                        recv_ts_ns=recv_ts_ns,
                    )
                    return False

            if state.book.is_crossed():
                self._rollback_update(state, undo)
                state.synced = False
                self.stats.gap_count += 1
                await record_gap_event(
                    self._writer,
                    self._db,
                    feed="kraken_spot",
                    stream=f"book:{symbol}",
                    reason="crossed_book",
                    details=f"update crossed symbol={symbol}",
                )
                await self._resync_symbol(symbol, reason="crossed_book")
                return False

            state.last_checksum = checksum
            state.last_exchange_ts_ms = ex_ts_ms
            if self._cfg.snapshot_on_update:
                self._emit_book_snapshot(
                    state,
                    recv_ts_ns=recv_ts_ns,
                    mono_ns=mono_ns,
                    exchange_ts_ms=ex_ts_ms,
                    source_kind="ws_update",
                    checksum=checksum,
                )
            return True

        raise ValueError(f"Unsupported Kraken book message type: {msg_type!r}")

    @staticmethod
    def _rollback_update(
        state: _KrakenBookState,
        undo: list[tuple[str, Decimal, Decimal | None, float, float | None]],
    ) -> None:
        for side_name, p_dec, old_dec_qty, p_flt, old_flt_qty in reversed(undo):
            raw_map = state.raw_bids if side_name == "BUY" else state.raw_asks
            if old_dec_qty is None:
                raw_map.pop(p_dec, None)
            else:
                raw_map[p_dec] = old_dec_qty
            state.book.apply_level(side_name, p_flt, 0.0 if old_flt_qty is None else old_flt_qty)

    async def _handle_trade_entries(
        self,
        entries: list[Any],
        *,
        msg_type: str,
        recv_ts_ns: int,
        mono_ns: int,
    ) -> bool:
        parsed_items: list[dict[str, Any]] = []
        for raw_item in entries:
            parsed = parse_kraken_trade_item(raw_item)
            if parsed["symbol"] in self._states:
                parsed_items.append(parsed)

        any_emitted = False
        for parsed in parsed_items:
            symbol = parsed["symbol"]
            state = self._states[symbol]
            ex_ts_ms = parsed["exchange_ts_ms"]
            if ex_ts_ms is not None:
                self.stats.last_exchange_ts_ms = ex_ts_ms

            trade_id = parsed["trade_id"]
            if (
                msg_type == "update"
                and state.last_trade_id is not None
                and trade_id > state.last_trade_id + 1
            ):
                self.stats.gap_count += 1
                await record_gap_event(
                    self._writer,
                    self._db,
                    feed="kraken_spot",
                    stream=f"trade:{symbol}",
                    reason="trade_id_gap",
                    expected_seq=state.last_trade_id + 1,
                    actual_seq=trade_id,
                    details=f"symbol={symbol}",
                )
            state.last_trade_id = (
                trade_id if state.last_trade_id is None else max(state.last_trade_id, trade_id)
            )

            self._seq_trade += 1
            self._writer.enqueue_nowait(
                "kraken",
                "kraken_trades",
                {
                    "recv_ts_ns": recv_ts_ns,
                    "monotonic_ns": mono_ns,
                    "exchange_ts_ms": ex_ts_ms,
                    "local_seq": self._seq_trade,
                    "symbol": symbol,
                    "trade_id": trade_id,
                    "side": parsed["side"],
                    "ord_type": parsed["ord_type"],
                    "price": parsed["price"],
                    "size": parsed["size"],
                },
            )
            if self._live_state is not None:
                self._live_state.push_trade(
                    ts_ms=ex_ts_ms or int(recv_ts_ns // 1_000_000),
                    source="kraken",
                    market=symbol,
                    side=parsed["side"],
                    price=parsed["price"],
                    size=parsed["size"],
                )
            any_emitted = True
        return any_emitted

    async def _handle_message(
        self, raw_text: str, recv_ts_ns: int, mono_ns: int
    ) -> tuple[bool, bool]:
        """Process one Kraken WS v2 frame; returns `(is_data_msg, is_keepalive)`."""
        # Decode JSON numbers as Decimal so trailing zeros in Kraken prices/qtys stay intact for CRC32.
        payload = json.loads(raw_text, parse_float=Decimal, parse_int=Decimal)
        if not isinstance(payload, dict):
            raise TypeError(f"Expected JSON object frame, got {type(payload).__name__}")

        method = payload.get("method")
        if isinstance(method, str):
            if method == "pong":
                return False, True
            if method in ("subscribe", "unsubscribe"):
                if payload.get("success") is False:
                    err_msg = str(payload.get("error") or "kraken_subscribe_failed")
                    self.stats.gap_count += 1
                    await record_gap_event(
                        self._writer,
                        self._db,
                        feed="kraken_spot",
                        stream="ws",
                        reason="ws_error",
                        details=err_msg,
                    )
                    log.warning("kraken_ws_method_error", method=method, error=err_msg)
                return False, False
            return False, False

        channel = payload.get("channel")
        if not isinstance(channel, str) or not channel:
            raise ValueError(f"Missing Kraken channel/method in frame: {payload!r}")

        if channel == "heartbeat":
            return False, True
        if channel == "status":
            return False, False

        msg_type = payload.get("type")
        if not isinstance(msg_type, str) or not msg_type:
            raise ValueError(f"Missing Kraken message type for channel={channel!r}")

        raw_data = payload.get("data")
        if not isinstance(raw_data, list):
            raise TypeError(f"Expected list for data in channel={channel!r}, got {type(raw_data).__name__}")

        if channel == "book":
            any_ok = False
            for entry in raw_data:
                if await self._handle_book_entry(
                    entry, msg_type=msg_type, recv_ts_ns=recv_ts_ns, mono_ns=mono_ns
                ):
                    any_ok = True
            return any_ok, False

        if channel == "trade":
            if msg_type not in ("snapshot", "update"):
                raise ValueError(f"Unsupported Kraken trade message type: {msg_type!r}")
            ok = await self._handle_trade_entries(
                raw_data, msg_type=msg_type, recv_ts_ns=recv_ts_ns, mono_ns=mono_ns
            )
            return ok, False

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
                checksum=state.last_checksum,
            )

    async def _periodic_snapshot_loop(self) -> None:
        while not self._stop_event.is_set():
            if await self._sleep_interruptible(self._cfg.snapshot_emit_interval_seconds):
                break
            self._emit_periodic_snapshots()

    async def _ping_loop(self, ws: aiohttp.ClientWebSocketResponse) -> None:
        while not self._stop_event.is_set() and not ws.closed:
            if await self._sleep_interruptible(self._cfg.ping_interval_seconds):
                break
            if ws.closed:
                break
            try:
                await ws.send_json({"method": "ping", "req_id": self._next_req_id()})
            except (aiohttp.ClientError, OSError, ConnectionError, RuntimeError):
                break

    def _reset_session_states(self) -> None:
        for state in self._states.values():
            state.synced = False
            state.resyncing = False
            state.last_checksum = None
            state.last_trade_id = None
            state.last_exchange_ts_ms = None
            state.raw_bids.clear()
            state.raw_asks.clear()
            state.book.apply_snapshot((), ())

    async def run(self) -> None:
        backoff = ExponentialBackoff(min_delay=1.0, max_delay=60.0)
        snap_task = asyncio.create_task(self._periodic_snapshot_loop(), name="kraken-periodic-snap")

        try:
            while not self._stop_event.is_set():
                ping_task: asyncio.Task[None] | None = None
                try:
                    self._reset_session_states()
                    async with self._session.ws_connect(
                        self._cfg.ws_url,
                        heartbeat=None,
                        max_msg_size=16 * 1024 * 1024,
                    ) as ws:
                        self._ws = ws
                        await self._send_subscriptions(ws)
                        downtime_ms = self.stats.mark_connected()
                        if downtime_ms is not None:
                            await record_gap_event(
                                self._writer,
                                self._db,
                                feed="kraken_spot",
                                stream="ws",
                                reason="ws_reconnected",
                                gap_duration_ms=downtime_ms,
                                details=f"symbols={','.join(self._cfg.symbols)}",
                            )
                            if self._live_state is not None:
                                self._live_state.push_event(
                                    ts_ms=int(time.time() * 1000),
                                    source="kraken_spot",
                                    kind="ws_reconnected",
                                    summary=f"Reconnected after {downtime_ms:.0f}ms",
                                    severity="INFO",
                                )
                        log.info(
                            "kraken_spot_connected",
                            symbols=self._cfg.symbols,
                            depth=self._cfg.book_depth,
                        )
                        ping_task = asyncio.create_task(self._ping_loop(ws), name="kraken-ws-ping")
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
                                    feed="kraken_spot",
                                    stream="ws",
                                    reason="heartbeat_timeout",
                                    gap_duration_ms=gap_ms,
                                    details=f"no frames for {recv_timeout}s",
                                )
                                log.warning("kraken_spot_heartbeat_timeout", gap_duration_ms=gap_ms)
                                break

                            if msg.type == aiohttp.WSMsgType.TEXT:
                                recv_ts_ns, mono_ns = now_ns()
                                try:
                                    is_data, is_keepalive = await self._handle_message(
                                        msg.data, recv_ts_ns, mono_ns
                                    )
                                except (json.JSONDecodeError, KeyError, TypeError, ValueError, AttributeError) as exc:
                                    self.malformed_frames += 1
                                    log.warning("kraken_malformed_ws_frame", error=str(exc))
                                    continue

                                if is_keepalive:
                                    self.stats.last_keepalive_ts_ns = recv_ts_ns
                                    idle_s = time.monotonic() - last_data_mono
                                    if idle_s > self._cfg.data_stall_timeout_seconds:
                                        self.stats.gap_count += 1
                                        await record_gap_event(
                                            self._writer,
                                            self._db,
                                            feed="kraken_spot",
                                            stream="ws",
                                            reason="data_stall_timeout",
                                            gap_duration_ms=round(idle_s * 1000.0, 2),
                                            details=f"keepalives_only_for_{idle_s:.1f}s",
                                        )
                                        log.warning("kraken_spot_data_stall_timeout", idle_s=round(idle_s, 1))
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
                                    feed="kraken_spot",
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
                        feed="kraken_spot",
                        stream="ws",
                        reason="ws_exception",
                        gap_duration_ms=gap_ms,
                        details=str(exc),
                    )
                    log.warning("kraken_spot_ws_error", error=str(exc), gap_duration_ms=gap_ms)
                finally:
                    self._ws = None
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
            snap_task.cancel()
            try:
                await snap_task
            except asyncio.CancelledError:
                pass
