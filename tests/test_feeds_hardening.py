"""Hardening regression tests for orderbook, Polymarket CLOB, Gamma discovery, and Binance feeds."""

from __future__ import annotations

import asyncio
import datetime as dt
import json
from pathlib import Path

import aiohttp
import pytest
from aiohttp import web

from plopp.config import BinanceConfig, PolymarketConfig, StorageConfig
from plopp.feeds.base import ExponentialBackoff, parse_retry_after
from plopp.feeds.binance_spot import (
    BinanceSpotFeed,
    parse_binance_agg_trade,
    parse_binance_depth_update,
)
from plopp.feeds.polymarket_clob import PolymarketClobFeed
from plopp.feeds.polymarket_discovery import (
    ActiveTokenMeta,
    PolymarketDiscovery,
    parse_gamma_event,
)
from plopp.orderbook import BinanceOrderBook, L2OrderBook, PolymarketBook
from plopp.storage.metadata_db import MetadataDB
from plopp.storage.parquet_writer import ParquetBatchWriter


def _tok(tid: str = "tok-up", *, tick_size: float | None = 0.01, slug: str = "btc-updown-15m-1700000000") -> ActiveTokenMeta:
    return ActiveTokenMeta(
        asset_id=tid,
        outcome="Up",
        market_slug=slug,
        condition_id="cond-1",
        tick_size=tick_size,
        end_ts=9_999_999_999.0,
    )


def test_l2_orderbook_rejects_nan_inf_negative_invalid_side_atomically() -> None:
    book = L2OrderBook()
    book.apply_snapshot(bids=[(0.48, 10.0)], asks=[(0.52, 10.0)])

    for bad_px, bad_sz in (
        (float("nan"), 1.0),
        (0.49, float("nan")),
        (float("inf"), 1.0),
        (0.49, float("-inf")),
        (-0.01, 1.0),
    ):
        with pytest.raises(ValueError):
            book.apply_level("BUY", bad_px, bad_sz)

    with pytest.raises(ValueError):
        book.apply_level("UNKNOWN", 0.49, 5.0)

    # Atomic apply_snapshot must preserve prior book when an entry is invalid
    with pytest.raises(ValueError):
        book.apply_snapshot(bids=[(0.45, 5.0)], asks=[(float("nan"), 5.0)])

    assert book.best_bid() == 0.48
    assert book.best_ask() == 0.52
    assert book.top_n(0) == ([], [])


def test_polymarket_book_precision_tick_deletion_and_empty_side_sentinels() -> None:
    pb = PolymarketBook("tok-prec", tick_size=0.01)
    # 0.56 + 0.01 has binary float representation 0.5700000000000001
    pb.apply_book_snapshot(
        bids=[(0.56 + 0.01, 15.0), (0.455, 8.0)],
        asks=[(0.58, 20.0)],
        exchange_ts_ms=1000,
    )
    assert pb.book.best_bid() == 0.57
    assert pb.book.spread() == 0.01
    assert abs((pb.book.mid_price() or 0.0) - 0.575) < 1e-12
    # Genuine sub-tick resting level (0.455) must not be mangled to 0.46
    assert 0.455 in pb.book.bids

    # size=0 deletion at exact 0.57 deletes the 0.56 + 0.01 level
    err = pb.apply_price_change(
        side="BUY",
        price=0.57,
        size=0.0,
        reported_best_bid=0.455,
        reported_best_ask=0.58,
        exchange_ts_ms=1010,
    )
    assert err is None
    assert pb.book.best_bid() == 0.455

    # Empty-side sentinels best_bid=0 / best_ask=1 catch phantom levels and allow true empty sides
    phantom_err = pb.validate_top_of_book(reported_best_bid=0.0, reported_best_ask=0.58)
    assert phantom_err is not None and "best_bid_mismatch" in phantom_err

    pb_empty = PolymarketBook("tok-empty", tick_size=0.01)
    pb_empty.apply_book_snapshot(bids=[], asks=[], exchange_ts_ms=1000)
    assert pb_empty.validate_top_of_book(reported_best_bid=0.0, reported_best_ask=1.0) is None

    # NaN reported top-of-book must fail validation rather than passing silently
    assert pb_empty.validate_top_of_book(reported_best_bid=float("nan")) is not None


def test_polymarket_book_batch_atomicity_and_rollback() -> None:
    pb = PolymarketBook("tok-atomic", tick_size=0.01)
    pb.apply_book_snapshot(
        bids=[(0.48, 100.0), (0.45, 50.0)],
        asks=[(0.52, 100.0)],
        book_hash="h0",
        exchange_ts_ms=1000,
    )

    # Batch fails top-of-book check on item 2 -> item 1 must be rolled back completely
    err = pb.apply_price_change_batch(
        [
            {"side": "BUY", "price": "0.49", "size": "25", "best_bid": "0.49", "best_ask": "0.52", "hash": "h1"},
            {"side": "BUY", "price": "0.50", "size": "30", "best_bid": "0.41", "best_ask": "0.52", "hash": "h2"},
        ],
        exchange_ts_ms=1100,
    )
    assert err is not None and "best_bid_mismatch" in err
    assert pb.synced is False
    assert pb.book.bids == {0.48: 100.0, 0.45: 50.0}
    assert pb.last_hash == "h0"
    assert pb.last_exchange_ts_ms == 1000

    # Re-sync and verify exception mid-batch rolls back cleanly too
    pb.apply_book_snapshot(
        bids=[(0.48, 100.0)],
        asks=[(0.52, 100.0)],
        book_hash="h0",
        exchange_ts_ms=1000,
    )
    with pytest.raises(ValueError):
        pb.apply_price_change_batch(
            [
                {"side": "BUY", "price": "0.49", "size": "10", "hash": "h1"},
                {"side": "BUY", "price": "NaN", "size": "10", "hash": "h2"},
            ],
            exchange_ts_ms=1100,
        )
    assert pb.synced is True
    assert pb.book.bids == {0.48: 100.0}
    assert pb.last_hash == "h0"


def test_binance_orderbook_out_of_order_buffer_overflow_and_stale_snapshot_race() -> None:
    bb = BinanceOrderBook("BTCUSDT", max_buffer_size=5)
    # Out-of-order buffered WS updates
    bb.buffer_depth_update({"U": 103, "u": 105, "b": [["50001", "2.0"]], "a": []})
    bb.buffer_depth_update({"U": 100, "u": 102, "b": [["50000", "1.0"]], "a": [["50010", "1.0"]]})

    assert bb.apply_rest_snapshot(
        last_update_id=101,
        bids=[(49999.0, 5.0)],
        asks=[(50011.0, 5.0)],
        only_if_newer=True,
    ) == "synced"
    assert bb.last_update_id == 105
    assert bb.book.best_bid() == 50001.0

    # Stale snapshot arriving later must not replace newer synced state
    assert bb.apply_rest_snapshot(
        last_update_id=104,
        bids=[(40000.0, 1.0)],
        asks=[(60000.0, 1.0)],
        only_if_newer=True,
    ) == "snapshot_too_old"
    assert bb.book.best_bid() == 50001.0

    # Overflow clears buffer on buffer_gap
    bb2 = BinanceOrderBook("BTCUSDT", max_buffer_size=2)
    for i in range(4):
        bb2.buffer_depth_update({"U": 10 + i, "u": 10 + i, "b": [], "a": []})
    assert bb2.apply_rest_snapshot(last_update_id=9, bids=[], asks=[]) == "buffer_gap"
    assert len(bb2._buffer) == 0

    with pytest.raises(ValueError):
        bb2.buffer_depth_update({"U": 20, "u": 19, "b": [], "a": []})


def test_parse_retry_after_numeric_and_http_date() -> None:
    assert parse_retry_after(None, default_seconds=2.5) == 2.5
    assert parse_retry_after("3.5", max_seconds=10.0) == 3.5
    assert parse_retry_after("120", max_seconds=30.0) == 30.0
    future = (dt.datetime.now(dt.UTC) + dt.timedelta(seconds=5)).strftime("%a, %d %b %Y %H:%M:%S GMT")
    parsed = parse_retry_after(future, max_seconds=30.0)
    assert 1.0 <= parsed <= 6.0


@pytest.mark.asyncio
async def test_clob_stale_delta_empty_batch_and_atomic_malformed_frame(tmp_data_dir: Path) -> None:
    db = MetadataDB(tmp_data_dir / "meta.sqlite")
    await db.connect()
    writer = ParquetBatchWriter(tmp_data_dir / "raw", StorageConfig(batch_size=50, flush_interval_seconds=0.1))
    writer.start()

    try:
        async with aiohttp.ClientSession() as session:
            feed = PolymarketClobFeed(config=PolymarketConfig(), session=session, db=db, writer=writer)
            await feed.update_tokens({"tok-up": _tok("tok-up")})
            feed.books["tok-up"].apply_book_snapshot(
                bids=[(0.50, 10.0)],
                asks=[(0.55, 10.0)],
                book_hash="h0",
                exchange_ts_ms=2000,
            )

            # 1. Stale delta (1900 < 2000) with outdated best_bid=0.40 must NOT fail validation or desync!
            await feed._handle_event(
                {
                    "event_type": "price_change",
                    "timestamp": "1900",
                    "price_changes": [
                        {
                            "asset_id": "tok-up",
                            "side": "BUY",
                            "price": "0.40",
                            "size": "5",
                            "best_bid": "0.40",
                            "best_ask": "0.55",
                            "hash": "stale",
                        }
                    ],
                },
                recv_ts_ns=2_000_000,
                mono_ns=100,
            )
            assert feed.books["tok-up"].synced is True
            assert feed.stats.gap_count == 0

            # 2. Multi-item batch that empties bid book (best_bid="0.50" -> best_bid="0") must NOT false-mismatch
            await feed._handle_event(
                {
                    "event_type": "price_change",
                    "timestamp": "2050",
                    "price_changes": [
                        {
                            "asset_id": "tok-up",
                            "side": "BUY",
                            "price": "0.49",
                            "size": "5",
                            "best_bid": "0.50",
                            "best_ask": "0.55",
                        },
                        {
                            "asset_id": "tok-up",
                            "side": "BUY",
                            "price": "0.50",
                            "size": "0",
                            "best_bid": "0.49",
                            "best_ask": "0.55",
                        },
                        {
                            "asset_id": "tok-up",
                            "side": "BUY",
                            "price": "0.49",
                            "size": "0",
                            "best_bid": "0",
                            "best_ask": "0.55",
                        },
                    ],
                },
                recv_ts_ns=2_050_000,
                mono_ns=200,
            )
            assert feed.books["tok-up"].synced is True
            assert feed.books["tok-up"].book.best_bid() is None
            assert feed.stats.gap_count == 0

            # 3. Malformed item 2 (NaN) in batch aborts whole event without half-mutating book or queuing deltas
            q_before = writer.queue_size
            with pytest.raises(ValueError):
                await feed._handle_event(
                    {
                        "event_type": "price_change",
                        "timestamp": "2100",
                        "price_changes": [
                            {"asset_id": "tok-up", "side": "BUY", "price": "0.48", "size": "12"},
                            {"asset_id": "tok-up", "side": "BUY", "price": "NaN", "size": "1"},
                        ],
                    },
                    recv_ts_ns=2_100_000,
                    mono_ns=300,
                )
            assert feed.books["tok-up"].book.best_bid() is None
            assert writer.queue_size == q_before
    finally:
        await writer.close()
        await db.close()


@pytest.mark.asyncio
async def test_clob_backoff_reset_429_retry_and_rollover_cleanup(
    tmp_data_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    reset_calls = 0
    orig_reset = ExponentialBackoff.reset

    def _spy_reset(self: ExponentialBackoff) -> None:
        nonlocal reset_calls
        reset_calls += 1
        orig_reset(self)

    monkeypatch.setattr(ExponentialBackoff, "reset", _spy_reset)

    conn_idx = 0
    book_calls = 0

    async def ws_handler(request: web.Request) -> web.WebSocketResponse:
        nonlocal conn_idx
        conn_idx += 1
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        if conn_idx == 1:
            # Instant empty JSON array + immediate close: must NOT reset backoff!
            await ws.send_str("[]")
            await ws.close()
        elif conn_idx == 2:
            # Stay healthy past healthy_reset_seconds=0.08 with real data -> MUST reset backoff!
            await asyncio.sleep(0.12)
            await ws.send_str(
                json.dumps(
                    {
                        "event_type": "book",
                        "asset_id": "tok-1",
                        "timestamp": "2000",
                        "hash": "hb",
                        "bids": [{"price": "0.49", "size": "10"}],
                        "asks": [{"price": "0.51", "size": "10"}],
                    }
                )
            )
            await asyncio.sleep(0.05)
            await ws.close()
        else:
            await asyncio.sleep(0.5)
        return ws

    async def book_handler(request: web.Request) -> web.Response:
        nonlocal book_calls
        book_calls += 1
        if book_calls == 1:
            return web.Response(status=429, headers={"Retry-After": "0.02"}, text="rate limited")
        if book_calls == 2:
            # Unexpected non-dict JSON shape must not crash worker
            return web.json_response(["unexpected-list"])
        return web.json_response(
            {
                "bids": [{"price": "0.49", "size": "10"}],
                "asks": [{"price": "0.51", "size": "10"}],
                "timestamp": "1900",
                "hash": "h1",
            }
        )

    app = web.Application()
    app.router.add_get("/ws/market", ws_handler)
    app.router.add_get("/book", book_handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]

    db = MetadataDB(tmp_data_dir / "meta.sqlite")
    await db.connect()
    writer = ParquetBatchWriter(tmp_data_dir / "raw", StorageConfig(batch_size=10, flush_interval_seconds=0.1))
    writer.start()

    try:
        cfg = PolymarketConfig(
            clob_ws_url=f"ws://127.0.0.1:{port}/ws/market",
            clob_base_url=f"http://127.0.0.1:{port}",
            ping_interval_seconds=0.5,
            heartbeat_timeout_seconds=1.0,
            data_stall_timeout_seconds=2.0,
            book_resync_interval_seconds=60.0,
        )
        # Speed up reconnect wait in test
        monkeypatch.setattr(ExponentialBackoff, "next_delay", lambda _self: 0.03)
        async with aiohttp.ClientSession() as session:
            feed = PolymarketClobFeed(
                config=cfg,
                session=session,
                db=db,
                writer=writer,
                healthy_reset_seconds=0.08,
            )
            await feed.update_tokens({"tok-1": _tok("tok-1", tick_size=0.01)})
            task = asyncio.create_task(feed.run())
            deadline = asyncio.get_running_loop().time() + 4.0
            while reset_calls < 1 and asyncio.get_running_loop().time() < deadline:
                await asyncio.sleep(0.02)
            assert reset_calls >= 1
            assert book_calls >= 2

            # Verify WS tick_size_change takes precedence over stale Gamma tick_size,
            # while rollover cleans up old token locks/books cleanly.
            await feed._handle_event(
                {
                    "event_type": "tick_size_change",
                    "asset_id": "tok-1",
                    "timestamp": "2500",
                    "old_tick_size": "0.01",
                    "new_tick_size": "0.001",
                    "side": "BUY",
                },
                recv_ts_ns=2_500_000,
                mono_ns=500,
            )
            assert feed.books["tok-1"].tick_size == 0.001
            await feed.update_tokens({"tok-1": _tok("tok-1", tick_size=0.01)})
            assert feed.books["tok-1"].tick_size == 0.001  # WS tick_size preserved!

            # Rollover removes tok-1 completely and stale resync call must not leak a lock
            await feed.update_tokens({"tok-2": _tok("tok-2", tick_size=0.01)})
            await feed._resync_book_rest("tok-1", reason="stale_queued")
            assert "tok-1" not in feed.books
            assert "tok-1" not in feed._asset_locks

            feed.stop()
            await asyncio.wait_for(task, timeout=2.0)
    finally:
        await writer.close()
        await db.close()
        await runner.cleanup()


@pytest.mark.asyncio
async def test_discovery_prelisted_metadata_tie_void_429_and_pruning(
    tmp_data_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # 1. parse_gamma_event: Yes/No, tie, void, blank priceToBeat
    ev_yesno = {
        "slug": "yesno-test",
        "eventMetadata": {"priceToBeat": "", "finalPrice": ""},
        "markets": [
            {
                "id": "1",
                "conditionId": "0xyesno",
                "outcomes": '["Yes", "No"]',
                "outcomePrices": '["0", "1"]',
                "clobTokenIds": '["ty", "tn"]',
                "endDate": "2026-12-15T22:30:00Z",
                "closed": True,
                "resolutionStatus": "resolved",
            }
        ],
    }
    p_yesno = parse_gamma_event(ev_yesno, "btc", "15m", recv_ts_ns=100)
    assert p_yesno["winning_outcome"] == "No"
    assert p_yesno["price_to_beat"] is None

    ev_tie = {
        "slug": "tie-test",
        "markets": [
            {
                "id": "2",
                "conditionId": "0xtie",
                "outcomes": '["Up", "Down"]',
                "outcomePrices": '["0.5", "0.5"]',
                "clobTokenIds": '["tu", "td"]',
                "endDate": "2026-12-15T22:30:00Z",
                "closed": True,
                "resolutionStatus": "resolved",
            }
        ],
    }
    p_tie = parse_gamma_event(ev_tie, "btc", "15m", recv_ts_ns=200)
    assert p_tie["winning_outcome"] is None
    assert p_tie["resolution_status"] == "resolved_tie"

    ev_void = {
        "slug": "void-test",
        "markets": [
            {
                "id": "3",
                "conditionId": "0xvoid",
                "outcomes": '["Up", "Down"]',
                "outcomePrices": '["0.5", "0.5"]',
                "clobTokenIds": '["tv1", "tv2"]',
                "endDate": "2026-12-15T22:30:00Z",
                "closed": True,
                "umaResolutionStatus": "voided",
            }
        ],
    }
    p_void = parse_gamma_event(ev_void, "btc", "15m", recv_ts_ns=300)
    assert p_void["resolution_status"] == "voided_or_stale"

    # 2. HTTP 429 Retry-After + prelisted partial updates + pruning
    gamma_calls: dict[str, int] = {}
    fee_calls = 0
    fake_now = 1797374175.0
    monkeypatch.setattr("plopp.feeds.polymarket_discovery.time.time", lambda: fake_now)

    stage = 1

    async def gamma_handler(request: web.Request) -> web.Response:
        slug = request.query.get("slug", "")
        gamma_calls[slug] = gamma_calls.get(slug, 0) + 1
        if slug == "btc-updown-15m-1797373800":
            if gamma_calls[slug] == 1:
                return web.Response(status=429, headers={"Retry-After": "0.02"}, text="slow down")
            if stage == 1:
                # Pre-listed market: no clobTokenIds, blank priceToBeat, no tick_size
                return web.json_response(
                    [
                        {
                            "slug": slug,
                            "eventMetadata": {"priceToBeat": ""},
                            "markets": [
                                {
                                    "id": "m1",
                                    "conditionId": "0xcur15",
                                    "endDate": "2026-12-15T22:45:00Z",
                                    "outcomes": '["Up", "Down"]',
                                    "clobTokenIds": "[]",
                                    "closed": False,
                                }
                            ],
                        }
                    ]
                )
            if stage == 2:
                # Tokens & priceToBeat & tick_size arrive later
                return web.json_response(
                    [
                        {
                            "slug": slug,
                            "eventMetadata": {"priceToBeat": 95500.0},
                            "markets": [
                                {
                                    "id": "m1",
                                    "conditionId": "0xcur15",
                                    "endDate": "2026-12-15T22:45:00Z",
                                    "outcomes": '["Up", "Down"]',
                                    "clobTokenIds": '["tok-a", "tok-b"]',
                                    "orderPriceMinTickSize": 0.01,
                                    "closed": False,
                                }
                            ],
                        }
                    ]
                )
            # Stage 3: tick_size updates to 0.001, priceToBeat omitted by partial response
            return web.json_response(
                [
                    {
                        "slug": slug,
                        "eventMetadata": {},
                        "markets": [
                            {
                                "id": "m1",
                                "conditionId": "0xcur15",
                                "endDate": "2026-12-15T22:45:00Z",
                                "outcomes": '["Up", "Down"]',
                                "clobTokenIds": '["tok-a", "tok-b"]',
                                "orderPriceMinTickSize": 0.001,
                                "closed": False,
                            }
                        ],
                    }
                ]
            )
        return web.json_response([])

    async def fee_handler(_request: web.Request) -> web.Response:
        nonlocal fee_calls
        fee_calls += 1
        if fee_calls == 1:
            return web.Response(status=503, text="busy")
        return web.json_response({"base_fee": 1000})

    app = web.Application()
    app.router.add_get("/events", gamma_handler)
    app.router.add_get("/fee-rate", fee_handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]

    db = MetadataDB(tmp_data_dir / "meta.sqlite")
    await db.connect()
    writer = ParquetBatchWriter(tmp_data_dir / "raw", StorageConfig(batch_size=10, flush_interval_seconds=0.1))
    writer.start()
    token_events: list[dict[str, ActiveTokenMeta]] = []

    async def _on_tokens(tokens: dict[str, ActiveTokenMeta]) -> None:
        token_events.append(tokens)

    try:
        cfg = PolymarketConfig(
            gamma_base_url=f"http://127.0.0.1:{port}",
            clob_base_url=f"http://127.0.0.1:{port}",
            timeframes=["15m"],
        )
        async with aiohttp.ClientSession() as session:
            disc = PolymarketDiscovery(
                config=cfg,
                session=session,
                db=db,
                writer=writer,
                on_tokens_changed=_on_tokens,
            )
            # Stage 1: prelisted (429 retried!) -> 0 tokens yet
            await disc.discover_once()
            assert disc.known_markets["btc-updown-15m-1797373800"]["price_to_beat"] is None
            assert disc.active_tokens == {}
            first_disc_ts = disc.known_markets["btc-updown-15m-1797373800"]["discovered_ts_ns"]

            # Stage 2: tokens + priceToBeat arrive -> on_tokens_changed fires & fee-rate 503 retried!
            stage = 2
            await disc.discover_once()
            assert set(disc.active_tokens.keys()) == {"tok-a", "tok-b"}
            assert disc.active_tokens["tok-a"].tick_size == 0.01
            assert disc.known_markets["btc-updown-15m-1797373800"]["price_to_beat"] == 95500.0
            assert len(token_events) == 1

            # Stage 3: tick_size changes -> on_tokens_changed fires again, prior price_to_beat & discovered_ts preserved!
            stage = 3
            await disc.discover_once()
            assert len(token_events) == 2
            assert disc.active_tokens["tok-a"].tick_size == 0.001
            assert disc.known_markets["btc-updown-15m-1797373800"]["price_to_beat"] == 95500.0
            assert disc.known_markets["btc-updown-15m-1797373800"]["discovered_ts_ns"] == first_disc_ts

            # Pruning bounds terminal market cache
            for idx in range(300):
                s = f"old-mkt-{idx}"
                disc._known_markets[s] = {
                    "slug": s,
                    "resolution_status": "resolved",
                    "winning_outcome": "Up",
                    "updated_ts_ns": idx,
                }
                disc._last_fee_snapshot[s] = float(idx)
            disc._prune_old_terminal_markets({"btc-updown-15m-1797373800"})
            assert len(disc.known_markets) <= disc._MAX_CACHED_TERMINAL_MARKETS + 2
            assert "old-mkt-0" not in disc._last_fee_snapshot
    finally:
        await writer.close()
        await db.close()
        await runner.cleanup()


@pytest.mark.asyncio
async def test_binance_stale_resync_isolation_outage_recovery_and_malformed_guards(
    tmp_data_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Parser hardening checks
    with pytest.raises(ValueError):
        parse_binance_depth_update({"s": "BTCUSDT", "E": 1, "U": 5, "u": 4, "b": [], "a": []})
    with pytest.raises(ValueError):
        parse_binance_agg_trade(
            {"s": "BTCUSDT", "E": 1, "T": 1, "a": 1, "f": 1, "l": 1, "p": "NaN", "q": "1", "m": False}
        )
    trade_fallback = parse_binance_agg_trade(
        {"e": "trade", "s": "BTCUSDT", "E": 100, "T": 100, "t": 777, "p": "95000.0", "q": "0.5", "m": True}
    )
    assert trade_fallback["agg_trade_id"] == 777

    conn_count = 0
    depth_req_count = 0
    reset_calls = 0
    orig_reset = ExponentialBackoff.reset

    def _spy_reset(self: ExponentialBackoff) -> None:
        nonlocal reset_calls
        reset_calls += 1
        orig_reset(self)

    monkeypatch.setattr(ExponentialBackoff, "reset", _spy_reset)
    monkeypatch.setattr(ExponentialBackoff, "next_delay", lambda _self: 0.03)

    async def ws_handler(request: web.Request) -> web.WebSocketResponse:
        nonlocal conn_count
        conn_count += 1
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        if conn_count == 1:
            # Non-dict JSON, bad nested data, control ack, wait for initial REST depth to be in-flight, then drop
            await ws.send_str("[]")
            await ws.send_str(json.dumps({"stream": "btcusdt@depth@100ms", "data": "bad"}))
            await ws.send_str(json.dumps({"result": None, "id": 1}))
            await asyncio.sleep(0.22)
            await ws.close()
        elif conn_count == 2:
            # Empty bids/asks depth update + healthy window to trigger backoff reset and unsynced recovery
            await ws.send_str(
                json.dumps(
                    {
                        "stream": "btcusdt@depth@100ms",
                        "data": {"e": "depthUpdate", "E": 1000, "s": "BTCUSDT", "U": 500, "u": 501, "b": [], "a": []},
                    }
                )
            )
            await asyncio.sleep(0.15)
            await ws.send_str(
                json.dumps(
                    {
                        "stream": "btcusdt@depth@100ms",
                        "data": {
                            "e": "depthUpdate",
                            "E": 1100,
                            "s": "BTCUSDT",
                            "U": 502,
                            "u": 502,
                            "b": [["95000", "1.0"]],
                            "a": [],
                        },
                    }
                )
            )
            await asyncio.sleep(0.3)
        return ws

    async def depth_handler(_request: web.Request) -> web.Response:
        nonlocal depth_req_count
        depth_req_count += 1
        if depth_req_count == 1:
            # Slow stale snapshot from conn 1 (must be cancelled/ignored by conn 2)
            await asyncio.sleep(0.35)
            return web.json_response({"lastUpdateId": 50, "bids": [["1", "1"]], "asks": [["2", "1"]]})
        if depth_req_count == 2:
            return web.Response(status=429, headers={"Retry-After": "0.02"}, text="rate limit")
        return web.json_response({"lastUpdateId": 501, "bids": [["94999", "2.0"]], "asks": [["95001", "2.0"]]})

    app = web.Application()
    app.router.add_get("/stream", ws_handler)
    app.router.add_get("/api/v3/depth", depth_handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]

    db = MetadataDB(tmp_data_dir / "meta.sqlite")
    await db.connect()
    writer = ParquetBatchWriter(tmp_data_dir / "raw", StorageConfig(batch_size=10, flush_interval_seconds=0.1))
    writer.start()

    try:
        cfg = BinanceConfig(
            ws_base_url=f"ws://127.0.0.1:{port}",
            rest_base_url=f"http://127.0.0.1:{port}",
            heartbeat_timeout_seconds=1.5,
            snapshot_emit_interval_seconds=5.0,
        )
        async with aiohttp.ClientSession() as session:
            feed = BinanceSpotFeed(
                config=cfg,
                session=session,
                db=db,
                writer=writer,
                healthy_reset_seconds=0.1,
            )
            task = asyncio.create_task(feed.run())
            deadline = asyncio.get_running_loop().time() + 5.0
            while not (feed.orderbook.synced and reset_calls >= 1) and asyncio.get_running_loop().time() < deadline:
                await asyncio.sleep(0.03)
            feed.stop()
            await asyncio.wait_for(task, timeout=2.0)

        assert feed.malformed_frames == 2
        assert depth_req_count >= 3
        assert feed.orderbook.synced is True
        assert feed.orderbook.last_update_id >= 501
        assert feed.orderbook.book.best_bid() in (94999.0, 95000.0)
        assert reset_calls >= 1
    finally:
        await writer.close()
        await db.close()
        await runner.cleanup()


@pytest.mark.asyncio
async def test_binance_outage_backoff_and_unsynced_recovery(tmp_data_dir: Path) -> None:
    """Verify failed REST resync backs off instead of tight-looping and recovers on later depth."""
    depth_calls = 0

    async def depth_handler(_request: web.Request) -> web.Response:
        nonlocal depth_calls
        depth_calls += 1
        if depth_calls <= 5:
            return web.Response(status=503, text="outage")
        return web.json_response({"lastUpdateId": 102, "bids": [["95000", "1.0"]], "asks": [["95001", "1.0"]]})

    app = web.Application()
    app.router.add_get("/api/v3/depth", depth_handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]

    db = MetadataDB(tmp_data_dir / "meta.sqlite")
    await db.connect()
    writer = ParquetBatchWriter(tmp_data_dir / "raw", StorageConfig(batch_size=10, flush_interval_seconds=0.1))
    writer.start()

    try:
        cfg = BinanceConfig(rest_base_url=f"http://127.0.0.1:{port}", rest_timeout_seconds=1.0)
        async with aiohttp.ClientSession() as session:
            feed = BinanceSpotFeed(config=cfg, session=session, db=db, writer=writer)
            feed._resync_backoff = ExponentialBackoff(min_delay=0.05, max_delay=0.1)
            # Speed up 5-attempt loop sleep in test by overriding _sleep_interruptible on this instance?
            # Keep real sleep minimal by letting outage fail once via _fetch_and_sync_snapshot directly:
            orig_sleep = feed._sleep_interruptible

            async def _fast_sleep(_seconds: float) -> bool:
                return await orig_sleep(0.005)

            feed._sleep_interruptible = _fast_sleep  # type: ignore[method-assign]
            await feed._fetch_and_sync_snapshot(reason="initial")
            assert feed.orderbook.synced is False
            assert depth_calls == 5
            assert feed._next_resync_allowed_mono > 0.0

            # Immediate depthUpdate during backoff cooldown must NOT trigger tight-loop resync
            msg1 = json.dumps(
                {
                    "stream": "btcusdt@depth@100ms",
                    "data": {"e": "depthUpdate", "E": 1000, "s": "BTCUSDT", "U": 101, "u": 102, "b": [], "a": []},
                }
            )
            await feed._handle_message(msg1, 1_000_000, 10)
            assert feed._resync_task is None

            # Wait past backoff cooldown, next depthUpdate schedules unsynced_recovery & succeeds!
            await asyncio.sleep(0.12)
            msg2 = json.dumps(
                {
                    "stream": "btcusdt@depth@100ms",
                    "data": {"e": "depthUpdate", "E": 1100, "s": "BTCUSDT", "U": 103, "u": 103, "b": [["95000.5", "2.0"]], "a": []},
                }
            )
            await feed._handle_message(msg2, 1_100_000, 20)
            assert feed._resync_task is not None
            await asyncio.wait_for(feed._resync_task, timeout=2.0)
            assert feed.orderbook.synced is True
            assert feed.orderbook.last_update_id == 103
            assert feed.orderbook.book.best_bid() == 95000.5
    finally:
        await writer.close()
        await db.close()
        await runner.cleanup()
