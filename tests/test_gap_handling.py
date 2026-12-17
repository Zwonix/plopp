"""Unit tests for sequence-gap detection and resync triggers."""

import asyncio
import json

import aiohttp
import pytest
from aiohttp import web

from plopp.config import BinanceConfig, PolymarketConfig, StorageConfig
from plopp.feeds.binance_spot import BinanceSpotFeed
from plopp.feeds.polymarket_clob import PolymarketClobFeed
from plopp.feeds.polymarket_discovery import ActiveTokenMeta
from plopp.orderbook import BinanceOrderBook, PolymarketBook, SequenceGap
from plopp.storage.metadata_db import MetadataDB
from plopp.storage.parquet_writer import ParquetBatchWriter


def test_binance_sequence_gap_detection():
    bb = BinanceOrderBook("BTCUSDT")
    assert bb.apply_rest_snapshot(last_update_id=100, bids=[(50000.0, 1.0)], asks=[(50001.0, 1.0)]) == "synced"

    # Contiguous update (U=101..103)
    assert bb.apply_depth_update({"U": 101, "u": 103, "b": [["50000.5", "2.0"]], "a": []}) is None
    assert bb.last_update_id == 103

    # Outdated duplicate update (u <= 103) is ignored
    assert bb.apply_depth_update({"U": 99, "u": 103, "b": [], "a": []}) is None

    # Gap update (expected 104, got U=106)
    gap = bb.apply_depth_update({"U": 106, "u": 108, "b": [["50002.0", "1.0"]], "a": []})
    assert isinstance(gap, SequenceGap)
    assert gap.expected == 104
    assert gap.actual == 106
    assert bb.synced is False


def test_polymarket_crossed_book_and_mismatch_detection():
    pb = PolymarketBook("asset-1")
    pb.apply_book_snapshot(bids=[(0.48, 10.0)], asks=[(0.52, 10.0)])

    # Mismatched reported best_bid triggers resync flag
    err = pb.apply_price_change(
        side="BUY",
        price=0.49,
        size=5.0,
        reported_best_bid=0.45,  # mismatch vs local 0.49
        reported_best_ask=0.52,
    )
    assert err is not None and "best_bid_mismatch" in err
    assert pb.synced is False

    # Crossed book triggers resync flag
    pb.apply_book_snapshot(bids=[(0.48, 10.0)], asks=[(0.52, 10.0)])
    err2 = pb.apply_price_change(side="BUY", price=0.55, size=5.0)
    assert err2 == "crossed_book"
    assert pb.synced is False


@pytest.mark.asyncio
async def test_binance_feed_records_aggtrade_gap_marker(tmp_data_dir):
    db = MetadataDB(tmp_data_dir / "meta.sqlite")
    await db.connect()
    writer = ParquetBatchWriter(tmp_data_dir / "raw", StorageConfig(batch_size=10, flush_interval_seconds=0.1))
    writer.start()

    async with aiohttp.ClientSession() as session:
        feed = BinanceSpotFeed(config=BinanceConfig(), session=session, db=db, writer=writer)
        msg1 = json.dumps(
            {
                "stream": "btcusdt@aggTrade",
                "data": {"e": "aggTrade", "E": 1000, "s": "BTCUSDT", "a": 50, "p": "45000", "q": "0.1", "f": 1, "l": 1, "T": 1000, "m": False},
            }
        )
        msg2 = json.dumps(
            {
                "stream": "btcusdt@aggTrade",
                "data": {"e": "aggTrade", "E": 1005, "s": "BTCUSDT", "a": 53, "p": "45001", "q": "0.2", "f": 4, "l": 4, "T": 1005, "m": True},
            }
        )
        await feed._handle_message(msg1, 1_000_000_000, 100)
        await feed._handle_message(msg2, 1_005_000_000, 200)
        assert feed.stats.gap_count == 1

    await writer.close()
    async with db.conn.execute("SELECT * FROM gap_events") as cur:
        rows = [dict(r) for r in await cur.fetchall()]
    await db.close()

    assert len(rows) == 1
    assert rows[0]["reason"] == "trade_id_gap"
    assert rows[0]["expected_seq"] == 51
    assert rows[0]["actual_seq"] == 53


def _dummy_token(tid: str = "tok-up") -> ActiveTokenMeta:
    return ActiveTokenMeta(
        asset_id=tid,
        outcome="Up",
        market_slug="btc-updown-15m-1700000000",
        condition_id="cond-1",
        tick_size=0.01,
        end_ts=9_999_999_999.0,
    )


@pytest.mark.asyncio
async def test_c1_multi_item_batch_no_false_mismatch_and_nonblocking_resync(tmp_data_dir):
    """Multi-item price_changes validate post-batch; true mismatch queues resync non-blockingly."""
    db = MetadataDB(tmp_data_dir / "meta.sqlite")
    await db.connect()
    writer = ParquetBatchWriter(tmp_data_dir / "raw", StorageConfig(batch_size=20, flush_interval_seconds=0.1))
    writer.start()

    async with aiohttp.ClientSession() as session:
        feed = PolymarketClobFeed(config=PolymarketConfig(), session=session, db=db, writer=writer)
        tok = _dummy_token("tok-up")
        await feed.update_tokens({"tok-up": tok})
        feed.books["tok-up"].apply_book_snapshot(
            bids=[(0.50, 100.0), (0.48, 50.0)],
            asks=[(0.52, 100.0)],
            book_hash="h0",
            exchange_ts_ms=1000,
        )

        # Frame removes 0.50 and inserts 0.49; post-batch reported best_bid is 0.49 on both items
        frame_ok = {
            "event_type": "price_change",
            "timestamp": "1050",
            "price_changes": [
                {
                    "asset_id": "tok-up",
                    "side": "BUY",
                    "price": "0.50",
                    "size": "0",
                    "best_bid": "0.49",
                    "best_ask": "0.52",
                    "hash": "h1",
                },
                {
                    "asset_id": "tok-up",
                    "side": "BUY",
                    "price": "0.49",
                    "size": "40",
                    "best_bid": "0.49",
                    "best_ask": "0.52",
                    "hash": "h2",
                },
            ],
        }
        await feed._handle_event(frame_ok, 1_050_000_000, 100)
        assert feed.stats.gap_count == 0
        assert feed.books["tok-up"].synced is True
        assert feed.books["tok-up"].book.best_bid() == 0.49
        assert feed._resync_queue.qsize() == 0

        # Stale periodic REST snapshot (ex_ts=900 < 1050) must NOT overwrite synced book
        stale_applied = feed.books["tok-up"].apply_book_snapshot(
            bids=[(0.30, 10.0)],
            asks=[(0.70, 10.0)],
            book_hash="old",
            exchange_ts_ms=900,
            only_if_newer=True,
        )
        assert stale_applied is False
        assert feed.books["tok-up"].book.best_bid() == 0.49

        # Genuine post-batch mismatch triggers 1 gap & queues background resync synchronously
        frame_bad = {
            "event_type": "price_change",
            "timestamp": "1100",
            "price_changes": [
                {
                    "asset_id": "tok-up",
                    "side": "BUY",
                    "price": "0.49",
                    "size": "60",
                    "best_bid": "0.42",
                    "best_ask": "0.52",
                    "hash": "h3",
                }
            ],
        }
        await feed._handle_event(frame_bad, 1_100_000_000, 200)
        assert feed.stats.gap_count == 1
        assert feed.books["tok-up"].synced is False
        assert feed._resync_queue.qsize() == 1
        queued_tid, queued_reason = feed._resync_queue.get_nowait()
        assert (queued_tid, queued_reason) == ("tok-up", "integrity_mismatch")
        feed._resync_queue.task_done()

    await writer.close()
    await db.close()


@pytest.mark.asyncio
async def test_h2_pong_keepalive_does_not_mask_data_stall(tmp_data_dir):
    """PONG frames update last_keepalive_ts_ns only and trigger data_stall_timeout."""
    async def ws_handler(request: web.Request) -> web.WebSocketResponse:
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        try:
            async for msg in ws:
                if msg.type == aiohttp.WSMsgType.TEXT and msg.data == "PING":
                    await ws.send_str("PONG")
        except asyncio.CancelledError:
            pass
        return ws

    async def book_handler(_request: web.Request) -> web.Response:
        return web.json_response({"bids": [{"price": "0.49", "size": "10"}], "asks": [{"price": "0.51", "size": "10"}], "timestamp": "1000", "hash": "h0"})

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
            ping_interval_seconds=0.03,
            heartbeat_timeout_seconds=0.5,
            data_stall_timeout_seconds=0.12,
            book_resync_interval_seconds=60.0,
        )
        async with aiohttp.ClientSession() as session:
            feed = PolymarketClobFeed(config=cfg, session=session, db=db, writer=writer)
            await feed.update_tokens({"tok-up": _dummy_token("tok-up")})
            task = asyncio.create_task(feed.run())
            # Wait just long enough for data_stall_timeout to fire once via PONG loop
            deadline = asyncio.get_running_loop().time() + 3.0
            while feed.stats.gap_count == 0 and asyncio.get_running_loop().time() < deadline:
                await asyncio.sleep(0.03)
            feed.stop()
            await asyncio.wait_for(task, timeout=2.0)

        assert feed.stats.last_keepalive_ts_ns is not None
        assert feed.stats.last_data_msg_ts_ns is None
        assert feed.stats.last_msg_ts_ns is None

        async with db.conn.execute("SELECT reason, gap_duration_ms FROM gap_events") as cur:
            gaps = [dict(r) for r in await cur.fetchall()]
        assert any(g["reason"] == "data_stall_timeout" and (g["gap_duration_ms"] or 0.0) >= 100.0 for g in gaps)
    finally:
        await writer.close()
        await db.close()
        await runner.cleanup()


@pytest.mark.asyncio
async def test_m2_and_c4_malformed_ws_frames_survive_and_timeout_records_duration(tmp_data_dir):
    """Malformed frames must not disconnect WS; heartbeat_timeout and ws_closed record gap_duration_ms."""
    conn_count = 0

    async def ws_handler(request: web.Request) -> web.WebSocketResponse:
        nonlocal conn_count
        conn_count += 1
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        if conn_count == 1:
            # Bad JSON, bad payload fields, then a valid aggTrade, then go silent to trigger heartbeat_timeout
            await ws.send_str("{broken-json")
            await ws.send_str(json.dumps({"stream": "btcusdt@aggTrade", "data": {"e": "aggTrade", "s": "BTCUSDT"}}))
            await ws.send_str(
                json.dumps(
                    {
                        "stream": "btcusdt@aggTrade",
                        "data": {
                            "e": "aggTrade",
                            "E": 2000,
                            "s": "BTCUSDT",
                            "a": 10,
                            "p": "50000",
                            "q": "0.1",
                            "f": 1,
                            "l": 1,
                            "T": 2000,
                            "m": False,
                        },
                    }
                )
            )
            await asyncio.sleep(0.5)
        else:
            await ws.close()
        return ws

    async def depth_handler(_request: web.Request) -> web.Response:
        return web.json_response({"lastUpdateId": 10, "bids": [["50000", "1"]], "asks": [["50001", "1"]]})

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
            heartbeat_timeout_seconds=0.12,
            snapshot_emit_interval_seconds=5.0,
        )
        async with aiohttp.ClientSession() as session:
            feed = BinanceSpotFeed(config=cfg, session=session, db=db, writer=writer)
            task = asyncio.create_task(feed.run())
            deadline = asyncio.get_running_loop().time() + 4.0
            while conn_count < 2 and asyncio.get_running_loop().time() < deadline:
                await asyncio.sleep(0.03)
            await asyncio.sleep(0.08)
            feed.stop()
            await asyncio.wait_for(task, timeout=2.0)

        assert feed.malformed_frames == 2
        assert feed.stats.total_messages >= 1  # valid trade arrived after malformed frames without disconnect!
        async with db.conn.execute("SELECT reason, gap_duration_ms FROM gap_events") as cur:
            gaps = [dict(r) for r in await cur.fetchall()]
        hb = [g for g in gaps if g["reason"] == "heartbeat_timeout"]
        wc = [g for g in gaps if g["reason"] == "ws_closed"]
        assert hb and hb[0]["gap_duration_ms"] is not None and hb[0]["gap_duration_ms"] >= 100.0
        assert wc and wc[0]["gap_duration_ms"] is not None
    finally:
        await writer.close()
        await db.close()
        await runner.cleanup()


