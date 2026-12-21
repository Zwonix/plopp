"""Polymarket CLOB WebSocket market channel collector + REST book resync."""

from __future__ import annotations

import asyncio
import json
import time
from collections import defaultdict
from typing import TYPE_CHECKING, Any

import aiohttp
import structlog

from plopp.config import PolymarketConfig
from plopp.feeds.base import (
    ExponentialBackoff,
    FeedStats,
    is_transient_http_status,
    parse_finite_float,
    parse_optional_finite_float,
    parse_retry_after,
    record_gap_event,
)
from plopp.feeds.polymarket_discovery import ActiveTokenMeta
from plopp.orderbook import PolymarketBook
from plopp.storage.metadata_db import MetadataDB
from plopp.storage.parquet_writer import ParquetBatchWriter
from plopp.telemetry.clock import now_ns

if TYPE_CHECKING:
    from plopp.dashboard.live_state import LiveStateHub

log = structlog.get_logger(__name__)

_VALID_SIDES = frozenset(("BUY", "BID", "BIDS", "SELL", "ASK", "ASKS"))


def normalize_ws_payload(raw_text: str) -> list[dict[str, Any]]:
    """Parse CLOB WS text payload which may be a JSON dict or a list of dicts."""
    parsed = json.loads(raw_text)
    if isinstance(parsed, list):
        return [item for item in parsed if isinstance(item, dict)]
    if isinstance(parsed, dict):
        return [parsed]
    return []


def _parse_float_opt(val: Any) -> float | None:
    return parse_optional_finite_float(val)


def _parse_int_opt(val: Any) -> int | None:
    if val is None or val == "":
        return None
    if isinstance(val, str) and not val.strip():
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
        healthy_reset_seconds: float = 60.0,
    ) -> None:
        self._cfg = config
        self._session = session
        self._db = db
        self._writer = writer
        self._live_state = live_state
        self._healthy_reset_seconds = max(0.0, float(healthy_reset_seconds))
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
        self._tick_size_from_ws: set[str] = set()
        self._rest_cooldown_until_mono: float = 0.0

    @property
    def books(self) -> dict[str, PolymarketBook]:
        return self._books

    @property
    def tokens(self) -> dict[str, ActiveTokenMeta]:
        return self._tokens

    def stop(self) -> None:
        self._stop_event.set()
        self._tokens_event.set()

    def _prune_stale_state(self, active_ids: set[str]) -> None:
        for tid in list(self._books):
            if tid not in active_ids:
                self._books.pop(tid, None)
        for tid in list(self._asset_locks):
            if tid not in active_ids and not self._asset_locks[tid].locked():
                self._asset_locks.pop(tid, None)
        self._pending_resyncs.intersection_update(active_ids)
        self._tick_size_from_ws.intersection_update(active_ids)

    async def _sleep_interruptible(self, seconds: float) -> bool:
        """Sleep up to `seconds`, returning True if stopped early."""
        if seconds <= 0.0:
            return self._stop_event.is_set()
        try:
            await asyncio.wait_for(self._stop_event.wait(), timeout=seconds)
            return True
        except TimeoutError:
            return self._stop_event.is_set()

    async def update_tokens(self, tokens: dict[str, ActiveTokenMeta]) -> None:
        """Called by PolymarketDiscovery when the active token set rolls over."""
        old_ids = set(self._tokens.keys())
        new_ids = set(tokens.keys())
        self._tokens = tokens

        for tid in new_ids:
            if tid not in self._books:
                self._books[tid] = PolymarketBook(tid, tick_size=tokens[tid].tick_size)
            elif tid not in self._tick_size_from_ws and tokens[tid].tick_size is not None:
                self._books[tid].tick_size = tokens[tid].tick_size
        for tid in old_ids - new_ids:
            self._books.pop(tid, None)
            lock = self._asset_locks.get(tid)
            if lock is None or not lock.locked():
                self._asset_locks.pop(tid, None)
            self._pending_resyncs.discard(tid)
            self._tick_size_from_ws.discard(tid)
        self._prune_stale_state(new_ids)

        if self._ws is not None and not self._ws.closed:
            to_add = sorted(new_ids - self._subscribed_ids)
            to_remove = sorted(self._subscribed_ids - new_ids)
            send_failed = False
            if to_remove:
                try:
                    await self._ws.send_json({"assets_ids": to_remove, "operation": "unsubscribe"})
                    self._subscribed_ids -= set(to_remove)
                except (aiohttp.ClientError, ConnectionError, RuntimeError) as exc:
                    log.warning("clob_unsubscribe_error", error=str(exc))
                    send_failed = True
            if to_add and not send_failed:
                try:
                    await self._ws.send_json({"assets_ids": to_add, "operation": "subscribe"})
                    self._subscribed_ids |= set(to_add)
                    for tid in to_add:
                        self._enqueue_resync(tid, reason="new_token_subscribe")
                except (aiohttp.ClientError, ConnectionError, RuntimeError) as exc:
                    log.warning("clob_subscribe_error", error=str(exc))
                    send_failed = True
            if send_failed and self._ws is not None and not self._ws.closed:
                try:
                    await self._ws.close()
                except (aiohttp.ClientError, OSError, RuntimeError):
                    pass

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
            try:
                if asset_id in self._tokens:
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
                AttributeError,
                RuntimeError,
            ) as exc:
                log.warning("clob_resync_worker_error", asset_id=asset_id, reason=reason, error=str(exc))
            finally:
                self._pending_resyncs.discard(asset_id)
                self._resync_queue.task_done()

    async def _resync_book_rest(self, asset_id: str, reason: str) -> None:
        if asset_id not in self._tokens:
            return
        lock = self._asset_locks.setdefault(asset_id, asyncio.Lock())
        async with lock:
            meta = self._tokens.get(asset_id)
            if meta is None:
                return
            url = f"{self._cfg.clob_base_url.rstrip('/')}/book"
            payload: dict[str, Any] | None = None
            max_attempts = 3
            for attempt in range(1, max_attempts + 1):
                if self._stop_event.is_set() or asset_id not in self._tokens:
                    return
                cooldown_rem = self._rest_cooldown_until_mono - time.monotonic()
                if cooldown_rem > 0.0:
                    if await self._sleep_interruptible(min(cooldown_rem, 30.0)):
                        return
                    if asset_id not in self._tokens:
                        return
                try:
                    async with self._session.get(
                        url,
                        params={"token_id": asset_id},
                        timeout=aiohttp.ClientTimeout(total=self._cfg.rest_timeout_seconds),
                    ) as resp:
                        if resp.status != 200:
                            if is_transient_http_status(resp.status) and attempt < max_attempts:
                                delay = parse_retry_after(
                                    resp.headers.get("Retry-After"),
                                    default_seconds=0.5 * (2 ** (attempt - 1)),
                                    max_seconds=30.0,
                                )
                                if resp.status == 429:
                                    self._rest_cooldown_until_mono = max(
                                        self._rest_cooldown_until_mono,
                                        time.monotonic() + delay,
                                    )
                                log.warning(
                                    "clob_rest_book_retry",
                                    asset_id=asset_id,
                                    status=resp.status,
                                    attempt=attempt,
                                    delay_s=round(delay, 2),
                                )
                                if await self._sleep_interruptible(delay):
                                    return
                                continue
                            log.warning("clob_rest_book_non_200", asset_id=asset_id, status=resp.status)
                            return
                        raw_payload = await resp.json()
                        if not isinstance(raw_payload, dict):
                            log.warning(
                                "clob_rest_book_unexpected_shape",
                                asset_id=asset_id,
                                payload_type=type(raw_payload).__name__,
                            )
                            return
                        payload = raw_payload
                        break
                except (
                    aiohttp.ClientError,
                    OSError,
                    TimeoutError,
                    json.JSONDecodeError,
                    ValueError,
                    TypeError,
                ) as exc:
                    if attempt < max_attempts:
                        delay = 0.5 * (2 ** (attempt - 1))
                        log.warning(
                            "clob_rest_book_error_retry",
                            asset_id=asset_id,
                            attempt=attempt,
                            error=str(exc),
                        )
                        if await self._sleep_interruptible(delay):
                            return
                        continue
                    log.warning("clob_rest_book_error", asset_id=asset_id, error=str(exc))
                    return

            if payload is None:
                return

            recv_ts_ns, mono_ns = now_ns()
            raw_bids = payload.get("bids")
            raw_asks = payload.get("asks")
            if raw_bids is None:
                raw_bids = []
            if raw_asks is None:
                raw_asks = []
            if not isinstance(raw_bids, list) or not isinstance(raw_asks, list):
                log.warning("clob_rest_book_invalid_levels", asset_id=asset_id)
                return
            try:
                bids = [
                    (
                        parse_finite_float(x["price"], field_name="price"),
                        parse_finite_float(x["size"], field_name="size"),
                    )
                    for x in raw_bids
                ]
                asks = [
                    (
                        parse_finite_float(x["price"], field_name="price"),
                        parse_finite_float(x["size"], field_name="size"),
                    )
                    for x in raw_asks
                ]
                ex_ts = _parse_int_opt(payload.get("timestamp"))
            except (KeyError, TypeError, ValueError) as exc:
                log.warning("clob_rest_book_parse_error", asset_id=asset_id, error=str(exc))
                return
            book_hash = payload.get("hash")

            # Re-fetch meta after await in case token expired during HTTP call
            meta = self._tokens.get(asset_id)
            if meta is None:
                return
            pbook = self._books.setdefault(asset_id, PolymarketBook(asset_id, meta.tick_size))
            applied = pbook.apply_book_snapshot(
                bids=bids,
                asks=asks,
                book_hash=str(book_hash) if book_hash is not None else None,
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
                    "book_hash": str(book_hash) if book_hash is not None else None,
                    "bids": sorted_bids,
                    "asks": sorted_asks,
                    "best_bid": pbook.book.best_bid(),
                    "best_ask": pbook.book.best_ask(),
                    "mid_price": pbook.book.mid_price(),
                    "spread": pbook.book.spread(),
                    "tick_size": pbook.tick_size,
                },
            )

    async def _handle_event(
        self,
        ev: dict[str, Any],
        recv_ts_ns: int,
        mono_ns: int,
        *,
        raw_json: str | None = None,
    ) -> None:
        if not isinstance(ev, dict):
            raise TypeError(f"Expected dict event, got {type(ev).__name__}")
        event_type = ev.get("event_type")
        ex_ts = _parse_int_opt(ev.get("timestamp"))
        if ex_ts is not None:
            self.stats.last_exchange_ts_ms = ex_ts

        if event_type == "book":
            asset_id = str(ev.get("asset_id", ""))
            meta = self._tokens.get(asset_id)
            if meta is None:
                return
            raw_bids = ev.get("bids")
            raw_asks = ev.get("asks")
            if raw_bids is None:
                raw_bids = []
            if raw_asks is None:
                raw_asks = []
            if not isinstance(raw_bids, list) or not isinstance(raw_asks, list):
                raise ValueError("Invalid book event bids/asks container")
            bids = [
                (
                    parse_finite_float(x["price"], field_name="price"),
                    parse_finite_float(x["size"], field_name="size"),
                )
                for x in raw_bids
            ]
            asks = [
                (
                    parse_finite_float(x["price"], field_name="price"),
                    parse_finite_float(x["size"], field_name="size"),
                )
                for x in raw_asks
            ]
            book_hash = ev.get("hash")
            pbook = self._books.setdefault(asset_id, PolymarketBook(asset_id, meta.tick_size))
            pbook.apply_book_snapshot(
                bids=bids,
                asks=asks,
                book_hash=str(book_hash) if book_hash is not None else None,
                exchange_ts_ms=ex_ts,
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
                    "book_hash": str(book_hash) if book_hash is not None else None,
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
            raw_changes = ev.get("price_changes")
            if raw_changes is None:
                return
            if not isinstance(raw_changes, list):
                raise ValueError(f"Expected list for price_changes, got {type(raw_changes).__name__}")

            # Phase 1: parse & validate ALL items before mutating books or enqueuing Parquet deltas.
            parsed_deltas: list[tuple[str, ActiveTokenMeta, dict[str, Any], str, float, float, float | None, float | None]] = []
            grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
            for item in raw_changes:
                if not isinstance(item, dict):
                    raise TypeError(f"Expected dict price_change item, got {type(item).__name__}")
                asset_id = str(item.get("asset_id", ""))
                meta = self._tokens.get(asset_id)
                if meta is None:
                    continue
                side = str(item["side"])
                if side.upper() not in _VALID_SIDES:
                    raise ValueError(f"Invalid price_change side: {side!r}")
                price = parse_finite_float(item["price"], field_name="price")
                if price < 0.0 or price > 1.0:
                    raise ValueError(f"Out-of-range Polymarket price: {price!r}")
                size = parse_finite_float(item["size"], field_name="size")
                r_bb = _parse_float_opt(item.get("best_bid"))
                r_ba = _parse_float_opt(item.get("best_ask"))
                parsed_deltas.append((asset_id, meta, item, side, price, size, r_bb, r_ba))
                grouped[asset_id].append(
                    {
                        "side": side,
                        "price": price,
                        "size": size,
                        "reported_best_bid": r_bb,
                        "reported_best_ask": r_ba,
                        "book_hash": item.get("hash"),
                    }
                )

            # Phase 2: record raw deltas and apply atomic batch per asset_id.
            for asset_id, meta, item, side, price, size, r_bb, r_ba in parsed_deltas:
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

            for asset_id, batch_items in grouped.items():
                meta = self._tokens[asset_id]
                pbook = self._books.setdefault(asset_id, PolymarketBook(asset_id, meta.tick_size))
                err = pbook.apply_price_change_batch(batch_items, exchange_ts_ms=ex_ts)
                if err == "unsynced_book":
                    # Only emit integrity gap if this token had previously been synced and no resync is already queued
                    if (
                        pbook.last_hash is not None or pbook.last_exchange_ts_ms is not None
                    ) and asset_id not in self._pending_resyncs:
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
                elif err is not None:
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
            trade_price = parse_finite_float(ev["price"], field_name="price")
            trade_size = parse_finite_float(ev["size"], field_name="size")
            fee_bps = _parse_float_opt(ev.get("fee_rate_bps"))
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
                    "fee_rate_bps": fee_bps,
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
            bb = _parse_float_opt(ev.get("best_bid"))
            ba = _parse_float_opt(ev.get("best_ask"))
            spr = _parse_float_opt(ev.get("spread"))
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
                    "best_bid": bb,
                    "best_ask": ba,
                    "spread": spr,
                },
            )

        elif event_type == "tick_size_change":
            asset_id = str(ev.get("asset_id", ""))
            meta = self._tokens.get(asset_id)
            if meta is None:
                return
            new_tick = parse_finite_float(ev["new_tick_size"], field_name="new_tick_size")
            if new_tick <= 0.0:
                raise ValueError(f"Non-positive new_tick_size: {new_tick!r}")
            old_tick = _parse_float_opt(ev.get("old_tick_size"))
            if asset_id in self._books:
                self._books[asset_id].tick_size = new_tick
            meta.tick_size = new_tick
            self._tick_size_from_ws.add(asset_id)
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
                    "old_tick_size": old_tick,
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
                    "payload_json": raw_json if raw_json is not None else json.dumps(ev, separators=(",", ":")),
                },
            )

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

    async def _periodic_resync_loop(self) -> None:
        while not self._stop_event.is_set():
            if await self._sleep_interruptible(self._cfg.book_resync_interval_seconds):
                break
            self._prune_stale_state(set(self._tokens.keys()))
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
                                if msg.data.strip().upper() in ("PONG", "PING", ""):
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
                                if not events:
                                    # Empty JSON array `[]` or non-object scalar is not market data.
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

                                raw_single = (
                                    msg.data
                                    if (len(events) == 1 and msg.data.lstrip().startswith("{"))
                                    else None
                                )
                                processed_ok = 0
                                for ev in events:
                                    try:
                                        await self._handle_event(ev, recv_ts_ns, mono_ns, raw_json=raw_single)
                                        processed_ok += 1
                                    except (KeyError, TypeError, ValueError, AttributeError) as exc:
                                        self.malformed_frames += 1
                                        log.warning(
                                            "clob_malformed_ws_event",
                                            event_type=ev.get("event_type") if isinstance(ev, dict) else None,
                                            error=str(exc),
                                        )
                                if processed_ok > 0:
                                    self.stats.last_msg_ts_ns = recv_ts_ns
                                    self.stats.last_data_msg_ts_ns = recv_ts_ns
                                    last_data_mono = time.monotonic()
                                    self.stats.total_messages += 1
                                    if (last_data_mono - connected_at) >= self._healthy_reset_seconds:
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
                        except (asyncio.CancelledError, aiohttp.ClientError, OSError, RuntimeError):
                            pass
                    self._ws = None
                    self._subscribed_ids.clear()
                    self.stats.mark_disconnected()

                if not self._stop_event.is_set():
                    delay = backoff.next_delay()
                    await self._sleep_interruptible(delay)
        finally:
            resync_task.cancel()
            for wt in worker_tasks:
                wt.cancel()
            for t in (resync_task, *worker_tasks):
                try:
                    await t
                except asyncio.CancelledError:
                    pass
