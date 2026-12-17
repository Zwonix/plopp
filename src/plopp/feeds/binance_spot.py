"""Binance Spot WebSocket collector (@depth@100ms + @aggTrade) with REST sync & gap recovery."""

from __future__ import annotations

import asyncio
import json
import time
from typing import TYPE_CHECKING, Any

import aiohttp
import structlog

from plopp.config import BinanceConfig
from plopp.feeds.base import ExponentialBackoff, FeedStats, record_gap_event
from plopp.orderbook import BinanceOrderBook
from plopp.storage.metadata_db import MetadataDB
from plopp.storage.parquet_writer import ParquetBatchWriter
from plopp.telemetry.clock import now_ns

if TYPE_CHECKING:
    from plopp.dashboard.live_state import LiveStateHub

log = structlog.get_logger(__name__)


def parse_binance_depth_update(data: dict[str, Any]) -> dict[str, Any]:
    """Normalize Binance depthUpdate payload fields."""
    return {
        "symbol": str(data["s"]),
        "exchange_ts_ms": int(data["E"]),
        "first_update_id": int(data["U"]),
        "final_update_id": int(data["u"]),
        "bids": [{"price": float(p), "size": float(s)} for p, s in data.get("b", [])],
        "asks": [{"price": float(p), "size": float(s)} for p, s in data.get("a", [])],
        "raw": data,
    }


def parse_binance_agg_trade(data: dict[str, Any]) -> dict[str, Any]:
    """Normalize Binance aggTrade payload fields."""
    return {
        "symbol": str(data["s"]),
        "exchange_ts_ms": int(data["E"]),
        "trade_ts_ms": int(data["T"]),
        "agg_trade_id": int(data["a"]),
        "first_trade_id": int(data["f"]),
        "last_trade_id": int(data["l"]),
        "price": float(data["p"]),
        "quantity": float(data["q"]),
        "is_buyer_maker": bool(data["m"]),
    }


class BinanceSpotFeed:
    """Streams Binance BTCUSDT L2 depth@100ms + aggTrade with strict sequence verification."""

    def __init__(
        self,
        *,
        config: BinanceConfig,
        session: aiohttp.ClientSession,
        db: MetadataDB,
        writer: ParquetBatchWriter,
        live_state: LiveStateHub | None = None,
    ) -> None:
        self._cfg = config
        self._session = session
        self._db = db
        self._writer = writer
        self._live_state = live_state
        self.stats = FeedStats(feed="binance_spot")

        self._book = BinanceOrderBook(config.symbol)
        self._last_agg_trade_id: int | None = None
        self._stop_event = asyncio.Event()
        self._seq_depth = 0
        self._seq_trade = 0
        self._seq_snap = 0
        self._resync_in_progress = False
        self.malformed_frames = 0

    @property
    def orderbook(self) -> BinanceOrderBook:
        return self._book

    def stop(self) -> None:
        self._stop_event.set()

    def _ws_url(self) -> str:
        sym = self._cfg.symbol.lower()
        return f"{self._cfg.ws_base_url.rstrip('/')}/stream?streams={sym}@depth@100ms/{sym}@aggTrade"

    async def _fetch_and_sync_snapshot(self, reason: str) -> None:
        if self._resync_in_progress:
            return
        self._resync_in_progress = True
        try:
            url = f"{self._cfg.rest_base_url.rstrip('/')}/api/v3/depth"
            for attempt in range(1, 6):
                if self._stop_event.is_set():
                    return
                try:
                    async with self._session.get(
                        url,
                        params={"symbol": self._cfg.symbol.upper(), "limit": self._cfg.depth_limit},
                        timeout=aiohttp.ClientTimeout(total=self._cfg.rest_timeout_seconds),
                    ) as resp:
                        if resp.status != 200:
                            log.warning("binance_rest_depth_non_200", status=resp.status, attempt=attempt)
                            await asyncio.sleep(0.5 * attempt)
                            continue
                        payload = await resp.json()
                except (aiohttp.ClientError, OSError, TimeoutError, json.JSONDecodeError, ValueError) as exc:
                    log.warning("binance_rest_depth_error", error=str(exc), attempt=attempt)
                    await asyncio.sleep(0.5 * attempt)
                    continue

                recv_ts_ns, mono_ns = now_ns()
                last_uid = int(payload["lastUpdateId"])
                bids = [(float(p), float(s)) for p, s in payload.get("bids", [])]
                asks = [(float(p), float(s)) for p, s in payload.get("asks", [])]
                status = self._book.apply_rest_snapshot(
                    last_update_id=last_uid, bids=bids, asks=asks
                )
                if status == "synced":
                    top_bids, top_asks = self._book.book.top_n(self._cfg.top_n_levels)
                    self._seq_snap += 1
                    self._writer.enqueue_nowait(
                        "binance",
                        "binance_book_snapshots",
                        {
                            "recv_ts_ns": recv_ts_ns,
                            "monotonic_ns": mono_ns,
                            "exchange_ts_ms": None,
                            "local_seq": self._seq_snap,
                            "symbol": self._cfg.symbol.upper(),
                            "last_update_id": self._book.last_update_id,
                            "source_kind": f"rest_sync:{reason}" if reason != "initial" else "rest_sync",
                            "bids": top_bids,
                            "asks": top_asks,
                            "best_bid": self._book.book.best_bid(),
                            "best_ask": self._book.book.best_ask(),
                            "mid_price": self._book.book.mid_price(),
                            "spread": self._book.book.spread(),
                        },
                    )
                    log.info(
                        "binance_book_synced",
                        symbol=self._cfg.symbol,
                        last_update_id=self._book.last_update_id,
                        reason=reason,
                    )
                    return

                log.warning("binance_snapshot_retry", status=status, attempt=attempt)
                if status == "buffer_gap":
                    self._book.reset()
                await asyncio.sleep(0.25 * attempt)

            # Failed to sync after retries
            self.stats.gap_count += 1
            await record_gap_event(
                self._writer,
                self._db,
                feed="binance_spot",
                stream="depth",
                reason="resync_failed",
                details=f"failed to sync REST snapshot after 5 attempts ({reason})",
            )
        finally:
            self._resync_in_progress = False

    def _emit_periodic_snapshot(self) -> None:
        if not self._book.synced:
            return
        recv_ts_ns, mono_ns = now_ns()
        top_bids, top_asks = self._book.book.top_n(self._cfg.top_n_levels)
        self._seq_snap += 1
        self._writer.enqueue_nowait(
            "binance",
            "binance_book_snapshots",
            {
                "recv_ts_ns": recv_ts_ns,
                "monotonic_ns": mono_ns,
                "exchange_ts_ms": None,
                "local_seq": self._seq_snap,
                "symbol": self._cfg.symbol.upper(),
                "last_update_id": self._book.last_update_id,
                "source_kind": "periodic_top_n",
                "bids": top_bids,
                "asks": top_asks,
                "best_bid": self._book.book.best_bid(),
                "best_ask": self._book.book.best_ask(),
                "mid_price": self._book.book.mid_price(),
                "spread": self._book.book.spread(),
            },
        )

    async def _handle_message(self, raw_text: str, recv_ts_ns: int, mono_ns: int) -> None:
        wrapper = json.loads(raw_text)
        stream = wrapper.get("stream", "")
        data = wrapper.get("data") or wrapper

        if "@depth" in stream or data.get("e") == "depthUpdate":
            parsed = parse_binance_depth_update(data)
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

            gap = self._book.apply_depth_update(data)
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
                asyncio.create_task(self._fetch_and_sync_snapshot(reason="sequence_gap"))

        elif "@aggTrade" in stream or data.get("e") == "aggTrade":
            parsed = parse_binance_agg_trade(data)
            self.stats.last_exchange_ts_ms = parsed["exchange_ts_ms"]
            agg_id = parsed["agg_trade_id"]
            if self._last_agg_trade_id is not None and agg_id > self._last_agg_trade_id + 1:
                self.stats.gap_count += 1
                await record_gap_event(
                    self._writer,
                    self._db,
                    feed="binance_spot",
                    stream="aggTrade",
                    reason="trade_id_gap",
                    expected_seq=self._last_agg_trade_id + 1,
                    actual_seq=agg_id,
                    details=f"symbol={parsed['symbol']}",
                )
            self._last_agg_trade_id = agg_id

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

    async def _periodic_snapshot_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                await asyncio.wait_for(
                    self._stop_event.wait(), timeout=self._cfg.snapshot_emit_interval_seconds
                )
                break
            except TimeoutError:
                pass
            self._emit_periodic_snapshot()

    async def run(self) -> None:
        backoff = ExponentialBackoff(min_delay=1.0, max_delay=60.0)
        snap_task = asyncio.create_task(self._periodic_snapshot_loop(), name="binance-periodic-snap")

        try:
            while not self._stop_event.is_set():
                sync_task: asyncio.Task[None] | None = None
                try:
                    self._book.reset()
                    self._last_agg_trade_id = None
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
                                details=f"symbol={self._cfg.symbol}",
                            )
                            if self._live_state is not None:
                                self._live_state.push_event(
                                    ts_ms=int(time.time() * 1000),
                                    source="binance_spot",
                                    kind="ws_reconnected",
                                    summary=f"Reconnected after {downtime_ms:.0f}ms",
                                    severity="INFO",
                                )
                        log.info("binance_spot_connected", symbol=self._cfg.symbol)
                        # Wait ~150ms so initial WS depth events enter buffer before REST snapshot
                        async def _delayed_sync() -> None:
                            await asyncio.sleep(0.15)
                            await self._fetch_and_sync_snapshot(reason="initial")

                        sync_task = asyncio.create_task(_delayed_sync(), name="binance-initial-sync")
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
                                    await self._handle_message(msg.data, recv_ts_ns, mono_ns)
                                except (json.JSONDecodeError, KeyError, TypeError, ValueError) as exc:
                                    self.malformed_frames += 1
                                    log.warning("binance_malformed_ws_frame", error=str(exc))
                                    continue
                                self.stats.last_msg_ts_ns = recv_ts_ns
                                self.stats.last_data_msg_ts_ns = recv_ts_ns
                                self.stats.total_messages += 1
                                if (time.monotonic() - connected_at) > 60.0:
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
                    if sync_task is not None and not sync_task.done():
                        sync_task.cancel()
                        try:
                            await sync_task
                        except asyncio.CancelledError:
                            pass
                    self.stats.mark_disconnected()

                if not self._stop_event.is_set():
                    delay = backoff.next_delay()
                    try:
                        await asyncio.wait_for(self._stop_event.wait(), timeout=delay)
                    except TimeoutError:
                        pass
        finally:
            snap_task.cancel()
            try:
                await snap_task
            except asyncio.CancelledError:
                pass
