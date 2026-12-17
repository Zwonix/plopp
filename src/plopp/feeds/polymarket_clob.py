"""Polymarket CLOB WebSocket market channel collector + REST book resync."""

from __future__ import annotations

import asyncio
import json
import time
from typing import TYPE_CHECKING, Any

import aiohttp
import structlog

from plopp.config import PolymarketConfig
from plopp.feeds.base import ExponentialBackoff, FeedStats, record_gap_event
from plopp.feeds.polymarket_discovery import ActiveTokenMeta
from plopp.orderbook import PolymarketBook
from plopp.storage.metadata_db import MetadataDB
from plopp.storage.parquet_writer import ParquetBatchWriter
from plopp.telemetry.clock import now_ns

if TYPE_CHECKING:
    from plopp.dashboard.live_state import LiveStateHub

log = structlog.get_logger(__name__)


def normalize_ws_payload(raw_text: str) -> list[dict[str, Any]]:
    """Parse CLOB WS text payload which may be a JSON dict or a list of dicts."""
    parsed = json.loads(raw_text)
    if isinstance(parsed, list):
        return [item for item in parsed if isinstance(item, dict)]
    if isinstance(parsed, dict):
        return [parsed]
    return []


def _parse_float_opt(val: Any) -> float | None:
    if val is None or val == "":
        return None
    return float(val)


def _parse_int_opt(val: Any) -> int | None:
    if val is None or val == "":
        return None
    return int(val)


class PolymarketClobFeed:
    """Streams live Polymarket L2 books, deltas, trades, and lifecycle events."""

    def __init__(
        self,
        *,
        config: PolymarketConfig,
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
        self.stats = FeedStats(feed="polymarket_clob")

        self._tokens: dict[str, ActiveTokenMeta] = {}
        self._books: dict[str, PolymarketBook] = {}
        self._tokens_event = asyncio.Event()
        self._stop_event = asyncio.Event()
        self._ws: aiohttp.ClientWebSocketResponse | None = None
        self._subscribed_ids: set[str] = set()
        self._seq = 0
        self.malformed_frames = 0
        self._resync_queue: asyncio.Queue[tuple[str, str]] = asyncio.Queue(maxsize=512)
        self._pending_resyncs: set[str] = set()
        self._asset_locks: dict[str, asyncio.Lock] = {}

    @property
    def books(self) -> dict[str, PolymarketBook]:
        return self._books

    @property
    def tokens(self) -> dict[str, ActiveTokenMeta]:
        return self._tokens

    def stop(self) -> None:
        self._stop_event.set()
        self._tokens_event.set()

    async def update_tokens(self, tokens: dict[str, ActiveTokenMeta]) -> None:
        """Called by PolymarketDiscovery when the active token set rolls over."""
        old_ids = set(self._tokens.keys())
        new_ids = set(tokens.keys())
        self._tokens = tokens

        for tid in new_ids - old_ids:
            if tid not in self._books:
                self._books[tid] = PolymarketBook(tid, tick_size=tokens[tid].tick_size)
        for tid in old_ids - new_ids:
            self._books.pop(tid, None)
            self._asset_locks.pop(tid, None)
            self._pending_resyncs.discard(tid)

        if self._ws is not None and not self._ws.closed:
            to_add = sorted(new_ids - self._subscribed_ids)
            to_remove = sorted(self._subscribed_ids - new_ids)
            if to_remove:
                try:
                    await self._ws.send_json({"assets_ids": to_remove, "operation": "unsubscribe"})
                    self._subscribed_ids -= set(to_remove)
                except (aiohttp.ClientError, ConnectionError, RuntimeError) as exc:
                    log.warning("clob_unsubscribe_error", error=str(exc))
            if to_add:
                try:
                    await self._ws.send_json({"assets_ids": to_add, "operation": "subscribe"})
                    self._subscribed_ids |= set(to_add)
                    for tid in to_add:
                        self._enqueue_resync(tid, reason="new_token_subscribe")
                except (aiohttp.ClientError, ConnectionError, RuntimeError) as exc:
                    log.warning("clob_subscribe_error", error=str(exc))

        self._tokens_event.set()

    def _enqueue_resync(self, asset_id: str, reason: str) -> None:
        """Schedule a REST book resync in the background without blocking the WS loop."""
        if asset_id not in self._tokens or asset_id in self._pending_resyncs:
            return
        try:
            self._resync_queue.put_nowait((asset_id, reason))
            self._pending_resyncs.add(asset_id)
        except asyncio.QueueFull:
            log.warning("clob_resync_queue_full", asset_id=asset_id, reason=reason)

    async def _resync_worker_loop(self) -> None:
        """Background worker consuming non-blocking REST resync requests."""
        while not self._stop_event.is_set():
            try:
                asset_id, reason = await asyncio.wait_for(self._resync_queue.get(), timeout=1.0)
            except TimeoutError:
                continue
            self._pending_resyncs.discard(asset_id)
            try:
                await self._resync_book_rest(asset_id, reason=reason)
            except asyncio.CancelledError:
                raise
            except (
                aiohttp.ClientError,
                OSError,
                TimeoutError,
                ValueError,
                KeyError,
                TypeError,
                RuntimeError,
            ) as exc:
                log.warning("clob_resync_worker_error", asset_id=asset_id, reason=reason, error=str(exc))
            finally:
                self._resync_queue.task_done()

    async def _resync_book_rest(self, asset_id: str, reason: str) -> None:
        lock = self._asset_locks.setdefault(asset_id, asyncio.Lock())
        async with lock:
            meta = self._tokens.get(asset_id)
            if meta is None:
                return
            url = f"{self._cfg.clob_base_url.rstrip('/')}/book"
            try:
                async with self._session.get(
                    url,
                    params={"token_id": asset_id},
                    timeout=aiohttp.ClientTimeout(total=self._cfg.rest_timeout_seconds),
                ) as resp:
                    if resp.status != 200:
                        log.warning("clob_rest_book_non_200", asset_id=asset_id, status=resp.status)
                        return
                    payload = await resp.json()
            except (
                aiohttp.ClientError,
                OSError,
                TimeoutError,
                json.JSONDecodeError,
                ValueError,
                TypeError,
            ) as exc:
                log.warning("clob_rest_book_error", asset_id=asset_id, error=str(exc))
                return

            recv_ts_ns, mono_ns = now_ns()
            bids = [(float(x["price"]), float(x["size"])) for x in payload.get("bids", [])]
            asks = [(float(x["price"]), float(x["size"])) for x in payload.get("asks", [])]
            ex_ts = _parse_int_opt(payload.get("timestamp"))
            book_hash = payload.get("hash")

            # Re-fetch meta after await in case token expired during HTTP call
            meta = self._tokens.get(asset_id)
            if meta is None:
                return
            pbook = self._books.setdefault(asset_id, PolymarketBook(asset_id, meta.tick_size))
            applied = pbook.apply_book_snapshot(
                bids=bids,
                asks=asks,
                book_hash=book_hash,
                exchange_ts_ms=ex_ts,
                only_if_newer=(reason == "periodic"),
            )
            if not applied:
                log.debug(
                    "clob_rest_stale_snapshot_skipped",
                    asset_id=asset_id,
                    rest_ts_ms=ex_ts,
                    book_ts_ms=pbook.last_exchange_ts_ms,
                )
                return
            sorted_bids, sorted_asks = pbook.book.top_n(None)
            self._seq += 1
            self._writer.enqueue_nowait(
                "polymarket",
                "polymarket_book_snapshots",
                {
                    "recv_ts_ns": recv_ts_ns,
                    "monotonic_ns": mono_ns,
                    "exchange_ts_ms": ex_ts,
                    "local_seq": self._seq,
                    "market_slug": meta.market_slug,
                    "condition_id": meta.condition_id,
                    "asset_id": asset_id,
                    "outcome": meta.outcome,
                    "source_kind": f"rest_snapshot:{reason}" if reason != "initial" else "rest_snapshot",
                    "book_hash": book_hash,
                    "bids": sorted_bids,
                    "asks": sorted_asks,
                    "best_bid": pbook.book.best_bid(),
                    "best_ask": pbook.book.best_ask(),
                    "mid_price": pbook.book.mid_price(),
                    "spread": pbook.book.spread(),
                    "tick_size": pbook.tick_size,
                },
            )

    async def _handle_event(self, ev: dict[str, Any], recv_ts_ns: int, mono_ns: int) -> None:
        event_type = ev.get("event_type")
        ex_ts = _parse_int_opt(ev.get("timestamp"))
        if ex_ts is not None:
            self.stats.last_exchange_ts_ms = ex_ts

        if event_type == "book":
            asset_id = str(ev.get("asset_id", ""))
            meta = self._tokens.get(asset_id)
            if meta is None:
                return
            bids = [(float(x["price"]), float(x["size"])) for x in ev.get("bids", [])]
            asks = [(float(x["price"]), float(x["size"])) for x in ev.get("asks", [])]
            book_hash = ev.get("hash")
            pbook = self._books.setdefault(asset_id, PolymarketBook(asset_id, meta.tick_size))
            pbook.apply_book_snapshot(
                bids=bids, asks=asks, book_hash=book_hash, exchange_ts_ms=ex_ts
            )
            sorted_bids, sorted_asks = pbook.book.top_n(None)
            self._seq += 1
            self._writer.enqueue_nowait(
                "polymarket",
                "polymarket_book_snapshots",
                {
                    "recv_ts_ns": recv_ts_ns,
                    "monotonic_ns": mono_ns,
                    "exchange_ts_ms": ex_ts,
                    "local_seq": self._seq,
                    "market_slug": meta.market_slug,
                    "condition_id": meta.condition_id,
                    "asset_id": asset_id,
                    "outcome": meta.outcome,
                    "source_kind": "ws_book",
                    "book_hash": book_hash,
                    "bids": sorted_bids,
                    "asks": sorted_asks,
                    "best_bid": pbook.book.best_bid(),
                    "best_ask": pbook.book.best_ask(),
                    "mid_price": pbook.book.mid_price(),
                    "spread": pbook.book.spread(),
                    "tick_size": pbook.tick_size,
                },
            )

        elif event_type == "price_change":
            batch_top: dict[str, tuple[float | None, float | None]] = {}
            unsynced_seen: set[str] = set()
            for item in ev.get("price_changes", []):
                asset_id = str(item.get("asset_id", ""))
                meta = self._tokens.get(asset_id)
                if meta is None:
                    continue
                price = float(item["price"])
                size = float(item["size"])
                side = str(item.get("side", ""))
                r_bb = _parse_float_opt(item.get("best_bid"))
                r_ba = _parse_float_opt(item.get("best_ask"))
                # Polymarket sometimes emits best_bid="0" / best_ask="1" when side is empty; only validate >0 and <1
                check_bb = r_bb if (r_bb is not None and 0.0 < r_bb < 1.0) else None
                check_ba = r_ba if (r_ba is not None and 0.0 < r_ba < 1.0) else None

                self._seq += 1
                self._writer.enqueue_nowait(
                    "polymarket",
                    "polymarket_book_deltas",
                    {
                        "recv_ts_ns": recv_ts_ns,
                        "monotonic_ns": mono_ns,
                        "exchange_ts_ms": ex_ts,
                        "local_seq": self._seq,
                        "market_slug": meta.market_slug,
                        "condition_id": meta.condition_id,
                        "asset_id": asset_id,
                        "outcome": meta.outcome,
                        "side": side,
                        "price": price,
                        "size": size,
                        "best_bid": r_bb,
                        "best_ask": r_ba,
                        "book_hash": item.get("hash"),
                        "epoch": item.get("epoch"),
                    },
                )

                pbook = self._books.setdefault(asset_id, PolymarketBook(asset_id, meta.tick_size))
                err = pbook.apply_price_change(
                    side=side,
                    price=price,
                    size=size,
                    reported_best_bid=check_bb,
                    reported_best_ask=check_ba,
                    book_hash=item.get("hash"),
                    exchange_ts_ms=ex_ts,
                    validate_top=False,
                )
                if err == "unsynced_book":
                    unsynced_seen.add(asset_id)
                else:
                    prev_bb, prev_ba = batch_top.get(asset_id, (None, None))
                    batch_top[asset_id] = (
                        check_bb if check_bb is not None else prev_bb,
                        check_ba if check_ba is not None else prev_ba,
                    )

            for asset_id in sorted(unsynced_seen):
                pbook = self._books[asset_id]
                # Only emit integrity gap if this token had previously been synced and no resync is already queued
                if (pbook.last_hash is not None or pbook.last_exchange_ts_ms is not None) and asset_id not in self._pending_resyncs:
                    meta = self._tokens[asset_id]
                    self.stats.gap_count += 1
                    await record_gap_event(
                        self._writer,
                        self._db,
                        feed="polymarket_clob",
                        stream=asset_id,
                        reason="book_integrity_mismatch",
                        details=f"{meta.market_slug}: unsynced_book",
                    )
                self._enqueue_resync(
                    asset_id,
                    reason="integrity_mismatch" if pbook.last_exchange_ts_ms is not None else "initial",
                )

            for asset_id, (rep_bb, rep_ba) in batch_top.items():
                pbook = self._books[asset_id]
                meta = self._tokens[asset_id]
                err = pbook.validate_top_of_book(
                    reported_best_bid=rep_bb,
                    reported_best_ask=rep_ba,
                )
                if err is not None:
                    self.stats.gap_count += 1
                    await record_gap_event(
                        self._writer,
                        self._db,
                        feed="polymarket_clob",
                        stream=asset_id,
                        reason="book_integrity_mismatch",
                        details=f"{meta.market_slug}: {err}",
                    )
                    if self._live_state is not None:
                        self._live_state.push_event(
                            ts_ms=int(recv_ts_ns // 1_000_000),
                            source="polymarket_clob",
                            kind="book_integrity_mismatch",
                            summary=f"{meta.market_slug}: {err}",
                            severity="WARN",
                        )
                    self._enqueue_resync(asset_id, reason="integrity_mismatch")

        elif event_type == "last_trade_price":
            asset_id = str(ev.get("asset_id", ""))
            meta = self._tokens.get(asset_id)
            if meta is None:
                return
            trade_price = float(ev["price"])
            trade_size = float(ev["size"])
            trade_side = str(ev.get("side", ""))
            self._seq += 1
            self._writer.enqueue_nowait(
                "polymarket",
                "polymarket_trades",
                {
                    "recv_ts_ns": recv_ts_ns,
                    "monotonic_ns": mono_ns,
                    "exchange_ts_ms": ex_ts,
                    "local_seq": self._seq,
                    "market_slug": meta.market_slug,
                    "condition_id": meta.condition_id,
                    "asset_id": asset_id,
                    "outcome": meta.outcome,
                    "side": trade_side,
                    "price": trade_price,
                    "size": trade_size,
                    "fee_rate_bps": _parse_float_opt(ev.get("fee_rate_bps")),
                },
            )
            if self._live_state is not None:
                self._live_state.push_trade(
                    ts_ms=ex_ts or int(recv_ts_ns // 1_000_000),
                    source="polymarket",
                    market=f"{meta.market_slug} ({meta.outcome})",
                    side=trade_side,
                    price=trade_price,
                    size=trade_size,
                )

        elif event_type == "best_bid_ask":
            asset_id = str(ev.get("asset_id", ""))
            meta = self._tokens.get(asset_id)
            if meta is None:
                return
            self._seq += 1
            self._writer.enqueue_nowait(
                "polymarket",
                "polymarket_best_bid_ask",
                {
                    "recv_ts_ns": recv_ts_ns,
                    "monotonic_ns": mono_ns,
                    "exchange_ts_ms": ex_ts,
                    "local_seq": self._seq,
                    "market_slug": meta.market_slug,
                    "condition_id": meta.condition_id,
                    "asset_id": asset_id,
                    "outcome": meta.outcome,
                    "best_bid": _parse_float_opt(ev.get("best_bid")),
                    "best_ask": _parse_float_opt(ev.get("best_ask")),
                    "spread": _parse_float_opt(ev.get("spread")),
                },
            )

        elif event_type == "tick_size_change":
            asset_id = str(ev.get("asset_id", ""))
            meta = self._tokens.get(asset_id)
            if meta is None:
                return
            new_tick = float(ev["new_tick_size"])
            if asset_id in self._books:
                self._books[asset_id].tick_size = new_tick
            meta.tick_size = new_tick
            self._seq += 1
            self._writer.enqueue_nowait(
                "polymarket",
                "polymarket_tick_size_changes",
                {
                    "recv_ts_ns": recv_ts_ns,
                    "monotonic_ns": mono_ns,
                    "exchange_ts_ms": ex_ts,
                    "local_seq": self._seq,
                    "market_slug": meta.market_slug,
                    "condition_id": meta.condition_id,
                    "asset_id": asset_id,
                    "outcome": meta.outcome,
                    "old_tick_size": _parse_float_opt(ev.get("old_tick_size")),
                    "new_tick_size": new_tick,
                    "side": str(ev.get("side", "")),
                },
            )

        elif event_type in ("market_resolved", "new_market"):
            self._seq += 1
            self._writer.enqueue_nowait(
                "polymarket",
                "polymarket_lifecycle",
                {
                    "recv_ts_ns": recv_ts_ns,
                    "monotonic_ns": mono_ns,
                    "exchange_ts_ms": ex_ts,
                    "local_seq": self._seq,
                    "event_type": str(event_type),
                    "market_slug": str(ev.get("slug") or ""),
                    "condition_id": str(ev.get("market") or ev.get("condition_id") or ""),
                    "payload_json": json.dumps(ev),
                },
            )

    async def _ping_loop(self, ws: aiohttp.ClientWebSocketResponse) -> None:
        while not self._stop_event.is_set() and not ws.closed:
            await asyncio.sleep(self._cfg.ping_interval_seconds)
            if ws.closed:
                break
            await ws.send_str("PING")

    async def _periodic_resync_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                await asyncio.wait_for(
                    self._stop_event.wait(), timeout=self._cfg.book_resync_interval_seconds
                )
                break
            except TimeoutError:
                pass
            for tid in list(self._tokens.keys()):
                self._enqueue_resync(tid, reason="periodic")

    async def run(self) -> None:
        backoff = ExponentialBackoff(min_delay=1.0, max_delay=60.0)
        resync_task = asyncio.create_task(self._periodic_resync_loop(), name="poly-periodic-resync")
        worker_tasks = [
            asyncio.create_task(self._resync_worker_loop(), name=f"poly-resync-worker-{i}")
            for i in range(4)
        ]

        try:
            while not self._stop_event.is_set():
                if not self._tokens:
                    self._tokens_event.clear()
                    try:
                        await asyncio.wait_for(self._tokens_event.wait(), timeout=2.0)
                    except TimeoutError:
                        pass
                    continue

                ping_task: asyncio.Task[None] | None = None
                try:
                    async with self._session.ws_connect(
                        self._cfg.clob_ws_url,
                        heartbeat=None,
                        max_msg_size=16 * 1024 * 1024,
                    ) as ws:
                        self._ws = ws
                        sub_ids = sorted(self._tokens.keys())
                        await ws.send_json(
                            {
                                "assets_ids": sub_ids,
                                "type": "market",
                                "custom_feature_enabled": True,
                            }
                        )
                        self._subscribed_ids = set(sub_ids)
                        downtime_ms = self.stats.mark_connected()
                        if downtime_ms is not None:
                            await record_gap_event(
                                self._writer,
                                self._db,
                                feed="polymarket_clob",
                                stream="ws",
                                reason="ws_reconnected",
                                gap_duration_ms=downtime_ms,
                                details=f"subscribed={len(sub_ids)}",
                            )
                            if self._live_state is not None:
                                self._live_state.push_event(
                                    ts_ms=int(time.time() * 1000),
                                    source="polymarket_clob",
                                    kind="ws_reconnected",
                                    summary=f"Reconnected after {downtime_ms:.0f}ms",
                                    severity="INFO",
                                )
                        log.info("polymarket_clob_connected", tokens=len(sub_ids))

                        for tid in sub_ids:
                            self._enqueue_resync(tid, reason="initial")

                        ping_task = asyncio.create_task(self._ping_loop(ws), name="poly-ws-ping")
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
                                    t_ns, connected_at_mono=connected_at, floor_ms=recv_timeout * 1000.0
                                )
                                await record_gap_event(
                                    self._writer,
                                    self._db,
                                    feed="polymarket_clob",
                                    stream="ws",
                                    reason="heartbeat_timeout",
                                    gap_duration_ms=gap_ms,
                                    details=f"no frames for {recv_timeout}s",
                                )
                                log.warning("polymarket_clob_heartbeat_timeout", gap_duration_ms=gap_ms)
                                break

                            if msg.type == aiohttp.WSMsgType.TEXT:
                                recv_ts_ns, mono_ns = now_ns()
                                if msg.data in ("PONG", "PING", ""):
                                    self.stats.last_keepalive_ts_ns = recv_ts_ns
                                    idle_s = time.monotonic() - last_data_mono
                                    if self._subscribed_ids and idle_s > self._cfg.data_stall_timeout_seconds:
                                        self.stats.gap_count += 1
                                        await record_gap_event(
                                            self._writer,
                                            self._db,
                                            feed="polymarket_clob",
                                            stream="ws",
                                            reason="data_stall_timeout",
                                            gap_duration_ms=round(idle_s * 1000.0, 2),
                                            details=f"keepalives_only_for_{idle_s:.1f}s",
                                        )
                                        log.warning("polymarket_clob_data_stall_timeout", idle_s=round(idle_s, 1))
                                        break
                                    continue
                                try:
                                    events = normalize_ws_payload(msg.data)
                                except (json.JSONDecodeError, TypeError, ValueError) as exc:
                                    self.malformed_frames += 1
                                    log.warning("clob_malformed_ws_json", error=str(exc))
                                    continue
                                self.stats.last_msg_ts_ns = recv_ts_ns
                                self.stats.last_data_msg_ts_ns = recv_ts_ns
                                last_data_mono = time.monotonic()
                                self.stats.total_messages += 1
                                if (time.monotonic() - connected_at) > 60.0:
                                    backoff.reset()
                                for ev in events:
                                    try:
                                        await self._handle_event(ev, recv_ts_ns, mono_ns)
                                    except (KeyError, TypeError, ValueError) as exc:
                                        self.malformed_frames += 1
                                        log.warning(
                                            "clob_malformed_ws_event",
                                            event_type=ev.get("event_type"),
                                            error=str(exc),
                                        )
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
                                    feed="polymarket_clob",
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
                        feed="polymarket_clob",
                        stream="ws",
                        reason="ws_exception",
                        gap_duration_ms=gap_ms,
                        details=str(exc),
                    )
                    log.warning("polymarket_clob_ws_error", error=str(exc), gap_duration_ms=gap_ms)
                finally:
                    if ping_task is not None:
                        ping_task.cancel()
                        try:
                            await ping_task
                        except asyncio.CancelledError:
                            pass
                    self._ws = None
                    self._subscribed_ids.clear()
                    self.stats.mark_disconnected()

                if not self._stop_event.is_set():
                    delay = backoff.next_delay()
                    try:
                        await asyncio.wait_for(self._stop_event.wait(), timeout=delay)
                    except TimeoutError:
                        pass
        finally:
            resync_task.cancel()
            for wt in worker_tasks:
                wt.cancel()
            for t in (resync_task, *worker_tasks):
                try:
                    await t
                except asyncio.CancelledError:
                    pass
