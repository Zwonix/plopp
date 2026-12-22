"""Binance Spot WebSocket collector (@depth@100ms + @aggTrade) with REST sync & gap recovery."""

from __future__ import annotations

import asyncio
import json
import math
import time
from typing import TYPE_CHECKING, Any

import aiohttp
import structlog

from plopp.config import BinanceConfig, effective_symbols
from plopp.feeds.base import (
    ExponentialBackoff,
    FeedStats,
    is_transient_http_status,
    parse_finite_float,
    parse_retry_after,
    record_gap_event,
)
from plopp.orderbook import BinanceOrderBook
from plopp.storage.metadata_db import MetadataDB
from plopp.storage.parquet_writer import ParquetBatchWriter
from plopp.telemetry.clock import now_ns

if TYPE_CHECKING:
    from plopp.dashboard.live_state import LiveStateHub

log = structlog.get_logger(__name__)


def _parse_depth_levels(raw: Any, field_name: str) -> list[tuple[float, float]]:
    if raw is None:
        return []
    if not isinstance(raw, list):
        raise TypeError(f"Expected list for {field_name}, got {type(raw).__name__}")
    out: list[tuple[float, float]] = []
    for lvl in raw:
        if not isinstance(lvl, (list, tuple)) or len(lvl) < 2:
            raise ValueError(f"Malformed {field_name} level: {lvl!r}")
        p = parse_finite_float(lvl[0], field_name=f"{field_name}.price")
        s = parse_finite_float(lvl[1], field_name=f"{field_name}.size")
        if p < 0.0 or s < 0.0:
            raise ValueError(f"Negative {field_name} level: price={p!r}, size={s!r}")
        out.append((p, s))
    return out


def parse_binance_depth_update(data: dict[str, Any]) -> dict[str, Any]:
    """Normalize Binance depthUpdate payload fields."""
    if not isinstance(data, dict):
        raise TypeError(f"Expected dict for depthUpdate, got {type(data).__name__}")
    first_u = int(data["U"])
    final_u = int(data["u"])
    if final_u < first_u:
        raise ValueError(f"Invalid Binance depthUpdate range: U={first_u}, u={final_u}")
    bid_pairs = _parse_depth_levels(data.get("b"), "b")
    ask_pairs = _parse_depth_levels(data.get("a"), "a")
    return {
        "symbol": str(data["s"]),
        "exchange_ts_ms": int(data["E"]),
        "first_update_id": first_u,
        "final_update_id": final_u,
        "bids": [{"price": p, "size": s} for p, s in bid_pairs],
        "asks": [{"price": p, "size": s} for p, s in ask_pairs],
        "_bid_pairs": bid_pairs,
        "_ask_pairs": ask_pairs,
        "raw": data,
    }


def parse_binance_agg_trade(data: dict[str, Any]) -> dict[str, Any]:
    """Normalize Binance aggTrade (or trade) payload fields."""
    if not isinstance(data, dict):
        raise TypeError(f"Expected dict for aggTrade, got {type(data).__name__}")
    price = parse_finite_float(data["p"], field_name="price")
    quantity = parse_finite_float(data["q"], field_name="quantity")
    if price <= 0.0 or quantity < 0.0 or not math.isfinite(price):
        raise ValueError(f"Invalid trade price/quantity: price={price!r}, quantity={quantity!r}")
    if data.get("e") == "trade" and "a" not in data:
        trade_id = int(data["t"])
        agg_id = trade_id
        first_id = trade_id
        last_id = trade_id
    else:
        agg_id = int(data["a"])
        first_id = int(data["f"])
        last_id = int(data["l"])
    return {
        "symbol": str(data["s"]),
        "exchange_ts_ms": int(data["E"]),
        "trade_ts_ms": int(data["T"]),
        "agg_trade_id": agg_id,
        "first_trade_id": first_id,
        "last_trade_id": last_id,
        "price": price,
        "quantity": quantity,
        "is_buyer_maker": bool(data["m"]),
    }


class BinanceSpotFeed:
    """Streams Binance Spot L2 depth@100ms + aggTrade with isolated per-symbol REST sync & gap recovery."""

    def __init__(
        self,
        *,
        config: BinanceConfig,
        session: aiohttp.ClientSession,
        db: MetadataDB,
        writer: ParquetBatchWriter,
        live_state: LiveStateHub | None = None,
        healthy_reset_seconds: float = 60.0,
    ) -> None:
        self._cfg = config
        self._session = session
        self._db = db
        self._writer = writer
        self._live_state = live_state
        self._healthy_reset_seconds = max(0.0, float(healthy_reset_seconds))
        self.stats = FeedStats(feed="binance_spot")

        self._symbols = effective_symbols(config)
        self._primary_symbol = self._symbols[0]
        self._books: dict[str, BinanceOrderBook] = {
            sym: BinanceOrderBook(sym) for sym in self._symbols
        }
        self._book = self._books[self._primary_symbol]
        self._last_agg_trade_ids: dict[str, int | None] = {sym: None for sym in self._symbols}
        self._stop_event = asyncio.Event()
        self._seq_depth = 0
        self._seq_trade = 0
        self._seq_snap = 0
        self._resync_in_progress_by_sym: dict[str, bool] = {sym: False for sym in self._symbols}
        self._resync_tasks_by_sym: dict[str, asyncio.Task[None] | None] = {
            sym: None for sym in self._symbols
        }
        self._conn_generation = 0
        self._resync_backoffs_by_sym: dict[str, ExponentialBackoff] = {
            sym: ExponentialBackoff(min_delay=2.0, max_delay=60.0) for sym in self._symbols
        }
        self._next_resync_allowed_mono_by_sym: dict[str, float] = {
            sym: 0.0 for sym in self._symbols
        }
        self._last_resync_fail_gap_mono_by_sym: dict[str, float] = {
            sym: -1e9 for sym in self._symbols
        }
        self.malformed_frames = 0

    @property
    def orderbook(self) -> BinanceOrderBook:
        return self._books[self._primary_symbol]

    @property
    def orderbooks(self) -> dict[str, BinanceOrderBook]:
        return dict(self._books)

    @property
    def symbols(self) -> list[str]:
        return list(self._symbols)

    @property
    def _resync_backoff(self) -> ExponentialBackoff:
        return self._resync_backoffs_by_sym[self._primary_symbol]

    @_resync_backoff.setter
    def _resync_backoff(self, val: ExponentialBackoff) -> None:
        self._resync_backoffs_by_sym[self._primary_symbol] = val

    @property
    def _next_resync_allowed_mono(self) -> float:
        return self._next_resync_allowed_mono_by_sym[self._primary_symbol]

    @_next_resync_allowed_mono.setter
    def _next_resync_allowed_mono(self, val: float) -> None:
        self._next_resync_allowed_mono_by_sym[self._primary_symbol] = val

    @property
    def _resync_task(self) -> asyncio.Task[None] | None:
        return self._resync_tasks_by_sym[self._primary_symbol]

    @_resync_task.setter
    def _resync_task(self, val: asyncio.Task[None] | None) -> None:
        self._resync_tasks_by_sym[self._primary_symbol] = val

    @property
    def _resync_in_progress(self) -> bool:
        return self._resync_in_progress_by_sym[self._primary_symbol]

    @_resync_in_progress.setter
    def _resync_in_progress(self, val: bool) -> None:
        self._resync_in_progress_by_sym[self._primary_symbol] = val

    @property
    def _last_agg_trade_id(self) -> int | None:
        return self._last_agg_trade_ids[self._primary_symbol]

    @_last_agg_trade_id.setter
    def _last_agg_trade_id(self, val: int | None) -> None:
        self._last_agg_trade_ids[self._primary_symbol] = val

    def stop(self) -> None:
        self._stop_event.set()

    def _ws_url(self) -> str:
        streams = "/".join(
            f"{sym.lower()}@depth@100ms/{sym.lower()}@aggTrade" for sym in self._symbols
        )
        return f"{self._cfg.ws_base_url.rstrip('/')}/stream?streams={streams}"

    async def _sleep_interruptible(self, seconds: float) -> bool:
        if seconds <= 0.0:
            return self._stop_event.is_set()
        try:
            await asyncio.wait_for(self._stop_event.wait(), timeout=seconds)
            return True
        except TimeoutError:
            return self._stop_event.is_set()

    def _schedule_resync(
        self,
        *,
        reason: str,
        delay_s: float = 0.0,
        symbol: str | None = None,
    ) -> None:
        if self._stop_event.is_set():
            return
        sym = (symbol or self._primary_symbol).upper()
        if sym not in self._books:
            return
        existing = self._resync_tasks_by_sym.get(sym)
        if existing is not None and not existing.done():
            return
        gen = self._conn_generation

        async def _runner() -> None:
            if delay_s > 0.0 and await self._sleep_interruptible(delay_s):
                return
            if self._conn_generation != gen or self._stop_event.is_set():
                return
            await self._fetch_and_sync_snapshot(
                reason=reason, expected_generation=gen, symbol=sym
            )

        self._resync_tasks_by_sym[sym] = asyncio.create_task(
            _runner(), name=f"binance-resync-{sym.lower()}-{reason}"
        )

    async def _cancel_resync_task(self) -> None:
        tasks: list[asyncio.Task[None]] = []
        for sym in list(self._resync_tasks_by_sym):
            task = self._resync_tasks_by_sym.get(sym)
            self._resync_tasks_by_sym[sym] = None
            self._resync_in_progress_by_sym[sym] = False
            if task is not None and not task.done():
                task.cancel()
                tasks.append(task)
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _fetch_and_sync_snapshot(
        self,
        reason: str,
        expected_generation: int | None = None,
        symbol: str | None = None,
    ) -> None:
        sym = (symbol or self._primary_symbol).upper()
        if sym not in self._books:
            return
        if self._resync_in_progress_by_sym.get(sym, False):
            return
        gen = self._conn_generation if expected_generation is None else expected_generation
        if gen != self._conn_generation or self._stop_event.is_set():
            return
        book = self._books[sym]
        backoff = self._resync_backoffs_by_sym[sym]
        self._resync_in_progress_by_sym[sym] = True
        try:
            url = f"{self._cfg.rest_base_url.rstrip('/')}/api/v3/depth"
            for attempt in range(1, 6):
                if self._stop_event.is_set() or self._conn_generation != gen:
                    return
                try:
                    async with self._session.get(
                        url,
                        params={"symbol": sym, "limit": self._cfg.depth_limit},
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
                                "binance_rest_depth_non_200",
                                symbol=sym,
                                status=resp.status,
                                attempt=attempt,
                                delay_s=round(delay, 2),
                            )
                            if resp.status in (429, 418) and delay > 10.0:
                                self._next_resync_allowed_mono_by_sym[sym] = (
                                    time.monotonic() + delay
                                )
                                return
                            if await self._sleep_interruptible(delay):
                                return
                            continue
                        payload = await resp.json()
                except (aiohttp.ClientError, OSError, TimeoutError, json.JSONDecodeError, ValueError, TypeError) as exc:
                    log.warning("binance_rest_depth_error", symbol=sym, error=str(exc), attempt=attempt)
                    if await self._sleep_interruptible(0.5 * attempt):
                        return
                    continue

                if self._conn_generation != gen or self._stop_event.is_set():
                    return
                if not isinstance(payload, dict) or "lastUpdateId" not in payload:
                    log.warning("binance_rest_depth_malformed_payload", symbol=sym, attempt=attempt)
                    if await self._sleep_interruptible(0.5 * attempt):
                        return
                    continue

                try:
                    last_uid = int(payload["lastUpdateId"])
                    bids = _parse_depth_levels(payload.get("bids"), "bids")
                    asks = _parse_depth_levels(payload.get("asks"), "asks")
                except (KeyError, TypeError, ValueError) as exc:
                    log.warning("binance_rest_depth_parse_error", symbol=sym, error=str(exc), attempt=attempt)
                    if await self._sleep_interruptible(0.5 * attempt):
                        return
                    continue

                recv_ts_ns, mono_ns = now_ns()
                status = book.apply_rest_snapshot(
                    last_update_id=last_uid,
                    bids=bids,
                    asks=asks,
                    only_if_newer=True,
                )
                if status == "synced":
                    backoff.reset()
                    self._next_resync_allowed_mono_by_sym[sym] = 0.0
                    top_bids, top_asks = book.book.top_n(self._cfg.top_n_levels)
                    self._seq_snap += 1
                    self._writer.enqueue_nowait(
                        "binance",
                        "binance_book_snapshots",
                        {
                            "recv_ts_ns": recv_ts_ns,
                            "monotonic_ns": mono_ns,
                            "exchange_ts_ms": None,
                            "local_seq": self._seq_snap,
                            "symbol": sym,
                            "last_update_id": book.last_update_id,
                            "source_kind": f"rest_sync:{reason}" if reason != "initial" else "rest_sync",
                            "bids": top_bids,
                            "asks": top_asks,
                            "best_bid": book.book.best_bid(),
                            "best_ask": book.book.best_ask(),
                            "mid_price": book.book.mid_price(),
                            "spread": book.book.spread(),
                        },
                    )
                    log.info(
                        "binance_book_synced",
                        symbol=sym,
                        last_update_id=book.last_update_id,
                        reason=reason,
                    )
                    return

                log.warning("binance_snapshot_retry", symbol=sym, status=status, attempt=attempt)
                if status == "buffer_gap":
                    book.reset()
                if await self._sleep_interruptible(0.25 * attempt):
                    return

            # Failed to sync after retries -> back off before allowing next resync attempt
            cooldown_s = backoff.next_delay()
            self._next_resync_allowed_mono_by_sym[sym] = time.monotonic() + cooldown_s
            now_m = time.monotonic()
            if (now_m - self._last_resync_fail_gap_mono_by_sym[sym]) >= 10.0:
                self._last_resync_fail_gap_mono_by_sym[sym] = now_m
                self.stats.gap_count += 1
                await record_gap_event(
                    self._writer,
                    self._db,
                    feed="binance_spot",
                    stream="depth",
                    reason="resync_failed",
                    details=(
                        f"symbol={sym} failed to sync REST snapshot after 5 attempts "
                        f"({reason}); backoff={cooldown_s:.1f}s"
                    ),
                )
        finally:
            self._resync_in_progress_by_sym[sym] = False

    def _emit_periodic_snapshot(self) -> None:
        for sym in self._symbols:
            book = self._books[sym]
            if not book.synced:
                continue
            recv_ts_ns, mono_ns = now_ns()
            top_bids, top_asks = book.book.top_n(self._cfg.top_n_levels)
            self._seq_snap += 1
            self._writer.enqueue_nowait(
                "binance",
                "binance_book_snapshots",
                {
                    "recv_ts_ns": recv_ts_ns,
                    "monotonic_ns": mono_ns,
                    "exchange_ts_ms": None,
                    "local_seq": self._seq_snap,
                    "symbol": sym,
                    "last_update_id": book.last_update_id,
                    "source_kind": "periodic_top_n",
                    "bids": top_bids,
                    "asks": top_asks,
                    "best_bid": book.book.best_bid(),
                    "best_ask": book.book.best_ask(),
                    "mid_price": book.book.mid_price(),
                    "spread": book.book.spread(),
                },
            )

    async def _handle_message(self, raw_text: str, recv_ts_ns: int, mono_ns: int) -> bool:
        wrapper = json.loads(raw_text)
        if not isinstance(wrapper, dict):
            raise TypeError(f"Expected JSON object frame, got {type(wrapper).__name__}")
        stream = str(wrapper.get("stream") or "")
        raw_data = wrapper.get("data")
        data = wrapper if raw_data is None else raw_data
        if not isinstance(data, dict):
            raise TypeError(f"Expected dict payload in stream={stream!r}, got {type(data).__name__}")

        if "@depth" in stream or data.get("e") == "depthUpdate":
            parsed = parse_binance_depth_update(data)
            sym = parsed["symbol"].upper()
            book = self._books.get(sym)
            if book is None:
                return False
            self.stats.last_exchange_ts_ms = parsed["exchange_ts_ms"]
            self._seq_depth += 1
            self._writer.enqueue_nowait(
                "binance",
                "binance_book_deltas",
                {
                    "recv_ts_ns": recv_ts_ns,
                    "monotonic_ns": mono_ns,
                    "exchange_ts_ms": parsed["exchange_ts_ms"],
                    "local_seq": self._seq_depth,
                    "symbol": parsed["symbol"],
                    "first_update_id": parsed["first_update_id"],
                    "final_update_id": parsed["final_update_id"],
                    "bids": parsed["bids"],
                    "asks": parsed["asks"],
                },
            )

            gap = book.apply_depth_update(
                data,
                parsed_bids=parsed["_bid_pairs"],
                parsed_asks=parsed["_ask_pairs"],
            )
            if gap is not None:
                self.stats.gap_count += 1
                await record_gap_event(
                    self._writer,
                    self._db,
                    feed="binance_spot",
                    stream="depth",
                    reason="sequence_gap",
                    expected_seq=gap.expected,
                    actual_seq=gap.actual,
                    details=f"symbol={parsed['symbol']}",
                )
                log.warning(
                    "binance_depth_sequence_gap",
                    symbol=sym,
                    expected=gap.expected,
                    actual=gap.actual,
                )
                if self._live_state is not None:
                    self._live_state.push_event(
                        ts_ms=int(recv_ts_ns // 1_000_000),
                        source="binance_spot",
                        kind="sequence_gap",
                        summary=f"{parsed['symbol']} expected={gap.expected} actual={gap.actual}",
                        severity="WARN",
                    )
                self._schedule_resync(reason="sequence_gap", symbol=sym)
            else:
                resync_task = self._resync_tasks_by_sym.get(sym)
                if (
                    not book.synced
                    and not self._resync_in_progress_by_sym.get(sym, False)
                    and (resync_task is None or resync_task.done())
                    and time.monotonic() >= self._next_resync_allowed_mono_by_sym.get(sym, 0.0)
                ):
                    if book.buffer_overflows > 0:
                        book.reset()
                    self._schedule_resync(reason="unsynced_recovery", symbol=sym)
            return True

        elif "@aggTrade" in stream or data.get("e") == "aggTrade" or "@trade" in stream or data.get("e") == "trade":
            parsed = parse_binance_agg_trade(data)
            sym = parsed["symbol"].upper()
            if sym not in self._books:
                return False
            self.stats.last_exchange_ts_ms = parsed["exchange_ts_ms"]
            agg_id = parsed["agg_trade_id"]
            prev_agg_id = self._last_agg_trade_ids.get(sym)
            if prev_agg_id is not None and agg_id > prev_agg_id + 1:
                self.stats.gap_count += 1
                await record_gap_event(
                    self._writer,
                    self._db,
                    feed="binance_spot",
                    stream="aggTrade",
                    reason="trade_id_gap",
                    expected_seq=prev_agg_id + 1,
                    actual_seq=agg_id,
                    details=f"symbol={parsed['symbol']}",
                )
            self._last_agg_trade_ids[sym] = (
                agg_id if prev_agg_id is None else max(prev_agg_id, agg_id)
            )

            self._seq_trade += 1
            self._writer.enqueue_nowait(
                "binance",
                "binance_trades",
                {
                    "recv_ts_ns": recv_ts_ns,
                    "monotonic_ns": mono_ns,
                    "exchange_ts_ms": parsed["exchange_ts_ms"],
                    "trade_ts_ms": parsed["trade_ts_ms"],
                    "local_seq": self._seq_trade,
                    "symbol": parsed["symbol"],
                    "agg_trade_id": agg_id,
                    "first_trade_id": parsed["first_trade_id"],
                    "last_trade_id": parsed["last_trade_id"],
                    "price": parsed["price"],
                    "quantity": parsed["quantity"],
                    "is_buyer_maker": parsed["is_buyer_maker"],
                },
            )
            if self._live_state is not None:
                self._live_state.push_trade(
                    ts_ms=parsed["trade_ts_ms"] or int(recv_ts_ns // 1_000_000),
                    source="binance",
                    market=parsed["symbol"],
                    side="SELL" if parsed["is_buyer_maker"] else "BUY",
                    price=parsed["price"],
                    size=parsed["quantity"],
                )
            return True

        return False

    async def _periodic_snapshot_loop(self) -> None:
        while not self._stop_event.is_set():
            if await self._sleep_interruptible(self._cfg.snapshot_emit_interval_seconds):
                break
            self._emit_periodic_snapshot()

    async def run(self) -> None:
        backoff = ExponentialBackoff(min_delay=1.0, max_delay=60.0)
        snap_task = asyncio.create_task(self._periodic_snapshot_loop(), name="binance-periodic-snap")
        symbol_label = (
            self._cfg.symbol if len(self._symbols) == 1 else ",".join(self._symbols)
        )

        try:
            while not self._stop_event.is_set():
                try:
                    self._conn_generation += 1
                    for sym in self._symbols:
                        self._books[sym].reset()
                        self._last_agg_trade_ids[sym] = None
                        self._resync_backoffs_by_sym[sym].reset()
                        self._next_resync_allowed_mono_by_sym[sym] = 0.0
                    async with self._session.ws_connect(
                        self._ws_url(),
                        heartbeat=20.0,
                        max_msg_size=16 * 1024 * 1024,
                    ) as ws:
                        downtime_ms = self.stats.mark_connected()
                        if downtime_ms is not None:
                            await record_gap_event(
                                self._writer,
                                self._db,
                                feed="binance_spot",
                                stream="ws",
                                reason="ws_reconnected",
                                gap_duration_ms=downtime_ms,
                                details=f"symbol={symbol_label}",
                            )
                            if self._live_state is not None:
                                self._live_state.push_event(
                                    ts_ms=int(time.time() * 1000),
                                    source="binance_spot",
                                    kind="ws_reconnected",
                                    summary=f"Reconnected after {downtime_ms:.0f}ms",
                                    severity="INFO",
                                )
                        log.info("binance_spot_connected", symbol=symbol_label)
                        # Wait ~150ms so initial WS depth events enter buffer before REST snapshot
                        for idx, sym in enumerate(self._symbols):
                            self._schedule_resync(
                                reason="initial",
                                delay_s=0.15 + (0.02 * idx),
                                symbol=sym,
                            )
                        connected_at = time.monotonic()

                        while not self._stop_event.is_set():
                            try:
                                msg = await ws.receive(timeout=self._cfg.heartbeat_timeout_seconds)
                            except TimeoutError:
                                self.stats.gap_count += 1
                                t_ns, _ = now_ns()
                                gap_ms = self.stats.disconnect_gap_ms(
                                    t_ns,
                                    connected_at_mono=connected_at,
                                    floor_ms=self._cfg.heartbeat_timeout_seconds * 1000.0,
                                )
                                await record_gap_event(
                                    self._writer,
                                    self._db,
                                    feed="binance_spot",
                                    stream="ws",
                                    reason="heartbeat_timeout",
                                    gap_duration_ms=gap_ms,
                                    details=f"no frames for {self._cfg.heartbeat_timeout_seconds}s",
                                )
                                log.warning("binance_spot_heartbeat_timeout", gap_duration_ms=gap_ms)
                                break

                            if msg.type == aiohttp.WSMsgType.TEXT:
                                recv_ts_ns, mono_ns = now_ns()
                                try:
                                    is_data = await self._handle_message(msg.data, recv_ts_ns, mono_ns)
                                except (json.JSONDecodeError, KeyError, TypeError, ValueError, AttributeError) as exc:
                                    self.malformed_frames += 1
                                    log.warning("binance_malformed_ws_frame", error=str(exc))
                                    continue
                                if not is_data:
                                    continue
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
                                    feed="binance_spot",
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
                        feed="binance_spot",
                        stream="ws",
                        reason="ws_exception",
                        gap_duration_ms=gap_ms,
                        details=str(exc),
                    )
                    log.warning("binance_spot_ws_error", error=str(exc), gap_duration_ms=gap_ms)
                finally:
                    self._conn_generation += 1
                    await self._cancel_resync_task()
                    self.stats.mark_disconnected()

                if not self._stop_event.is_set():
                    delay = backoff.next_delay()
                    await self._sleep_interruptible(delay)
        finally:
            await self._cancel_resync_task()
            snap_task.cancel()
            try:
                await snap_task
            except asyncio.CancelledError:
                pass
