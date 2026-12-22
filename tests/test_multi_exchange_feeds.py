"""Offline async WebSocket/REST, timestamping, schema, and checksum tests for Coinbase & Kraken feeds."""

from __future__ import annotations

import asyncio
import datetime as dt
import json
import zlib
from decimal import Decimal
from pathlib import Path
from typing import Any

import aiohttp
import polars as pl
import pyarrow as pa
import pytest
from aiohttp import web

from plopp.config import StorageConfig
from plopp.feeds.base import ExponentialBackoff
from plopp.feeds.coinbase_spot import (
    COINBASE_SCHEMAS,
    CoinbaseSpotConfig,
    CoinbaseSpotFeed,
    parse_coinbase_l2update,
    parse_coinbase_levels,
    parse_coinbase_match,
)
from plopp.feeds.coinbase_spot import parse_iso_to_ms as cb_parse_iso_to_ms
from plopp.feeds.coinbase_spot import parse_iso_to_ns as cb_parse_iso_to_ns
from plopp.feeds.kraken_spot import (
    KRAKEN_SCHEMAS,
    KrakenSpotConfig,
    KrakenSpotFeed,
    compute_kraken_checksum,
    normalize_kraken_symbol,
    parse_kraken_book_levels,
    parse_kraken_trade_item,
    verify_kraken_checksum,
)
from plopp.feeds.kraken_spot import parse_iso_to_ms as kr_parse_iso_to_ms
from plopp.feeds.kraken_spot import parse_iso_to_ns as kr_parse_iso_to_ns
from plopp.replay.replayer import MarketDataReplayer
from plopp.storage.metadata_db import MetadataDB
from plopp.storage.parquet_writer import ParquetBatchWriter
from plopp.storage.schemas import LEVEL_LIST


@pytest.mark.asyncio
async def test_coinbase_and_kraken_schemas_exported_and_parquet_roundtrip(tmp_data_dir: Path) -> None:
    """Verify explicit PyArrow schema exports and end-to-end ParquetBatchWriter + Replayer roundtrip."""
    assert set(COINBASE_SCHEMAS) == {"coinbase_book_snapshots", "coinbase_trades"}
    assert set(KRAKEN_SCHEMAS) == {"kraken_book_snapshots", "kraken_trades"}

    for tbl_name, schema in (*COINBASE_SCHEMAS.items(), *KRAKEN_SCHEMAS.items()):
        assert isinstance(schema, pa.Schema), f"{tbl_name} must be a PyArrow Schema"
        for required in ("recv_ts_ns", "monotonic_ns", "exchange_ts_ms", "local_seq", "symbol"):
            assert required in schema.names

    for snap_schema in (
        COINBASE_SCHEMAS["coinbase_book_snapshots"],
        KRAKEN_SCHEMAS["kraken_book_snapshots"],
    ):
        for col in ("bids", "asks"):
            assert snap_schema.field(col).type == LEVEL_LIST
        for col in ("best_bid", "best_ask", "mid_price", "spread"):
            assert snap_schema.field(col).type == pa.float64()

    writer = ParquetBatchWriter(
        tmp_data_dir / "raw", StorageConfig(batch_size=10, flush_interval_seconds=0.1)
    )
    writer.start()
    writer.enqueue_nowait(
        "coinbase",
        "coinbase_book_snapshots",
        {
            "recv_ts_ns": 100,
            "monotonic_ns": 10,
            "exchange_ts_ms": 1,
            "local_seq": 1,
            "symbol": "BTC-USD",
            "source_kind": "ws_snapshot",
            "bids": [{"price": 95000.0, "size": 1.0}],
            "asks": [{"price": 95001.0, "size": 1.0}],
            "best_bid": 95000.0,
            "best_ask": 95001.0,
            "mid_price": 95000.5,
            "spread": 1.0,
        },
    )
    writer.enqueue_nowait(
        "coinbase",
        "coinbase_trades",
        {
            "recv_ts_ns": 200,
            "monotonic_ns": 20,
            "exchange_ts_ms": 2,
            "local_seq": 1,
            "symbol": "BTC-USD",
            "trade_id": 1,
            "sequence": 1,
            "side": "BUY",
            "price": 95000.0,
            "size": 0.5,
        },
    )
    writer.enqueue_nowait(
        "kraken",
        "kraken_book_snapshots",
        {
            "recv_ts_ns": 300,
            "monotonic_ns": 30,
            "exchange_ts_ms": 3,
            "local_seq": 1,
            "symbol": "BTC/USD",
            "source_kind": "ws_snapshot",
            "checksum": 12345,
            "bids": [{"price": 95000.0, "size": 1.0}],
            "asks": [{"price": 95001.0, "size": 1.0}],
            "best_bid": 95000.0,
            "best_ask": 95001.0,
            "mid_price": 95000.5,
            "spread": 1.0,
        },
    )
    writer.enqueue_nowait(
        "kraken",
        "kraken_trades",
        {
            "recv_ts_ns": 400,
            "monotonic_ns": 40,
            "exchange_ts_ms": 4,
            "local_seq": 1,
            "symbol": "BTC/USD",
            "trade_id": 1,
            "side": "SELL",
            "ord_type": "market",
            "price": 95001.0,
            "size": 0.25,
        },
    )
    await writer.close()

    replayer = MarketDataReplayer(tmp_data_dir / "raw")
    events = [ev async for ev in replayer.stream(speed=0.0)]
    assert [ev.table for ev in events] == [
        "coinbase_book_snapshots",
        "coinbase_trades",
        "kraken_book_snapshots",
        "kraken_trades",
    ]


def test_pure_integer_iso_parsing_no_float_drift() -> None:
    """Pure integer ISO parser must preserve exact single-nanosecond precision without float drift."""
    ts = "2026-12-22T02:27:14.123456789Z"
    expected_sec = int(dt.datetime(2026, 12, 22, 2, 27, 14, tzinfo=dt.UTC).timestamp())
    expected_ns = expected_sec * 1_000_000_000 + 123_456_789
    expected_ms = expected_sec * 1000 + 123

    # Verify float * 1e9 genuinely drifts here while pure-integer arithmetic stays exact
    float_drifted = int(dt.datetime(2026, 12, 22, 2, 27, 14, 123457, tzinfo=dt.UTC).timestamp() * 1e9)
    assert float_drifted != expected_ns

    assert cb_parse_iso_to_ns(ts) == expected_ns
    assert kr_parse_iso_to_ns(ts) == expected_ns
    assert cb_parse_iso_to_ms(ts) == expected_ms
    assert kr_parse_iso_to_ms(ts) == expected_ms

    # Sub-second padding/truncation and timezone offsets
    assert cb_parse_iso_to_ns("2024-02-29T23:59:59.5Z") % 1_000_000_000 == 500_000_000
    assert kr_parse_iso_to_ns("2026-12-22T04:27:14.123456789999+02:00") == expected_ns
    assert cb_parse_iso_to_ns("2026-12-21T21:27:14.123456789-05:00") == expected_ns

    for bad in ("", "not-a-date", "2025-02-29T00:00:00Z", "2026-12-22T25:00:00Z", "2026-12-22T00:00:00+24:00"):
        with pytest.raises(ValueError):
            cb_parse_iso_to_ns(bad)
        with pytest.raises(ValueError):
            kr_parse_iso_to_ns(bad)


def test_coinbase_parsers_and_validation() -> None:
    """Validate Coinbase WS/REST level, l2update, and match parsers + error guards."""
    levels = parse_coinbase_levels([["95000.50", "1.25", 3], ["94999.00", "0.5"]], "bids")
    assert levels == [(95000.5, 1.25), (94999.0, 0.5)]

    with pytest.raises(ValueError):
        parse_coinbase_levels([["NaN", "1.0"]], "bids")
    with pytest.raises(ValueError):
        parse_coinbase_levels([["95000", "-1.0"]], "asks")

    l2 = parse_coinbase_l2update(
        {
            "type": "l2update",
            "product_id": "btc-usd",
            "time": "2026-12-22T02:27:14.500Z",
            "changes": [["buy", "95000.5", "2.0"], ["sell", "95001.0", "0"]],
        }
    )
    assert l2["symbol"] == "BTC-USD"
    assert l2["changes"] == [("BUY", 95000.5, 2.0), ("SELL", 95001.0, 0.0)]
    assert l2["exchange_ts_ms"] == cb_parse_iso_to_ms("2026-12-22T02:27:14.500Z")

    with pytest.raises(ValueError):
        parse_coinbase_l2update({"product_id": "BTC-USD", "changes": [["bad_side", "100", "1"]]})

    trade = parse_coinbase_match(
        {
            "type": "match",
            "trade_id": 42,
            "sequence": 999,
            "product_id": "ETH-USD",
            "time": "2026-12-22T02:27:14.250Z",
            "side": "sell",
            "price": "3500.25",
            "size": "1.5",
        }
    )
    assert trade["symbol"] == "ETH-USD"
    assert trade["trade_id"] == 42
    assert trade["side"] == "SELL"
    with pytest.raises(ValueError):
        parse_coinbase_match(
            {"trade_id": 1, "product_id": "BTC-USD", "side": "buy", "price": "0", "size": "1"}
        )


def test_kraken_symbol_normalization_and_crc32_checksum() -> None:
    """Verify Kraken XBT->BTC normalization and exact official CRC32 top-10 checksum rules."""
    assert normalize_kraken_symbol("XBT/USD") == "BTC/USD"
    assert normalize_kraken_symbol("xbt/usd") == "BTC/USD"
    assert normalize_kraken_symbol("ETH/XBT") == "ETH/BTC"
    assert normalize_kraken_symbol("XXBTZUSD") == "BTC/USD"
    assert normalize_kraken_symbol("BTC/USD") == "BTC/USD"

    # Official Kraken CRC32 rules:
    # - top 10 asks (asc) then top 10 bids (desc)
    # - keep trailing decimal zeros, remove '.', strip leading zeros
    asks = [("0.0500", "1.2000"), ("0.0600", "0.0040")]
    bids = [("0.0400", "2.0000"), ("0.0300", "0.0001")]
    # Concatenation: asks ("500" + "12000" + "600" + "40") + bids ("400" + "20000" + "300" + "1")
    expected_str = "500" + "12000" + "600" + "40" + "400" + "20000" + "300" + "1"
    expected_crc = zlib.crc32(expected_str.encode("ascii")) & 0xFFFFFFFF

    # Unsorted inputs and dict/mapping inputs must yield identical checksum
    assert compute_kraken_checksum(list(reversed(bids)), list(reversed(asks))) == expected_crc
    assert verify_kraken_checksum(bids, asks, expected_crc) is True
    assert verify_kraken_checksum(bids, asks, expected_crc + 1) is False

    # Trailing zeros must matter (Kraken v2 scale preservation)
    assert compute_kraken_checksum(bids, [("0.050", "1.2000"), ("0.0600", "0.0040")]) != expected_crc

    # Only top 10 levels per side affect CRC32 (level 11+ ignored)
    bids_12 = [(f"{100 - i:.2f}", "1.00") for i in range(12)]
    asks_12 = [(f"{101 + i:.2f}", "1.00") for i in range(12)]
    crc_12 = compute_kraken_checksum(bids_12, asks_12)
    bids_12_mod_11th = list(bids_12)
    bids_12_mod_11th[10] = ("80.00", "999.00")
    assert verify_kraken_checksum(bids_12_mod_11th, asks_12, crc_12) is True

    # Modifying rank-10 level MUST change checksum
    bids_12_mod_10th = list(bids_12)
    bids_12_mod_10th[9] = ("91.00", "999.00")
    assert verify_kraken_checksum(bids_12_mod_10th, asks_12, crc_12) is False

    parsed_lvls = parse_kraken_book_levels([{"price": Decimal("45000.50"), "qty": Decimal("0.0100")}], "bids")
    assert parsed_lvls == [(Decimal("45000.50"), Decimal("0.0100"), 45000.5, 0.01)]
    parsed_tr = parse_kraken_trade_item(
        {
            "symbol": "XBT/USD",
            "side": "buy",
            "qty": Decimal("0.25"),
            "price": Decimal("95000.5"),
            "ord_type": "market",
            "trade_id": Decimal(77),
            "timestamp": "2026-12-22T02:27:14.123456Z",
        }
    )
    assert parsed_tr["symbol"] == "BTC/USD"
    assert parsed_tr["trade_id"] == 77
    assert parsed_tr["side"] == "BUY"


@pytest.mark.asyncio
async def test_coinbase_ws_l2_trades_rest_fallback_and_stall_recovery(
    tmp_data_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Exercise Coinbase WS connect, stall detection, malformed frames, REST level=2 fallback, top-20 snapshots, and trades."""
    reset_calls = 0
    orig_reset = ExponentialBackoff.reset

    def _spy_reset(self: ExponentialBackoff) -> None:
        nonlocal reset_calls
        reset_calls += 1
        orig_reset(self)

    monkeypatch.setattr(ExponentialBackoff, "reset", _spy_reset)
    monkeypatch.setattr(ExponentialBackoff, "next_delay", lambda _self: 0.03)

    conn_count = 0
    sub_messages: list[dict[str, Any]] = []
    rest_calls: dict[str, int] = {}

    async def ws_handler(request: web.Request) -> web.WebSocketResponse:
        nonlocal conn_count
        conn_count += 1
        ws = web.WebSocketResponse()
        await ws.prepare(request)

        sub_raw = await ws.receive_str()
        sub_messages.append(json.loads(sub_raw))
        await ws.send_str(json.dumps({"type": "subscriptions", "channels": []}))

        if conn_count == 1:
            # Keepalive heartbeats without market data -> triggers data_stall_timeout, must NOT reset backoff!
            for _ in range(8):
                await ws.send_str(
                    json.dumps(
                        {
                            "type": "heartbeat",
                            "sequence": 1,
                            "last_trade_id": 1,
                            "product_id": "BTC-USD",
                            "time": "2026-12-22T02:27:14.000Z",
                        }
                    )
                )
                await asyncio.sleep(0.04)
        elif conn_count == 2:
            # Malformed frames survive without disconnect
            await ws.send_str("{broken-json")
            await ws.send_str("[]")
            await ws.send_str(
                json.dumps(
                    {
                        "type": "l2update",
                        "product_id": "BTC-USD",
                        "time": "2026-12-22T02:27:14.100Z",
                        "changes": [["buy", "NaN", "1.0"]],
                    }
                )
            )
            # Send ETH-USD snapshot with 25 levels -> verify top_n=20 clamping in Parquet!
            eth_bids = [[f"{3500 - i:.2f}", "1.0"] for i in range(25)]
            eth_asks = [[f"{3501 + i:.2f}", "1.0"] for i in range(25)]
            await ws.send_str(
                json.dumps(
                    {
                        "type": "snapshot",
                        "product_id": "ETH-USD",
                        "bids": eth_bids,
                        "asks": eth_asks,
                    }
                )
            )
            # Omit BTC-USD WS snapshot so rest_fallback_delay (0.06s) triggers REST /products/BTC-USD/book?level=2
            await asyncio.sleep(0.14)
            await ws.send_str(
                json.dumps(
                    {
                        "type": "l2update",
                        "product_id": "BTC-USD",
                        "time": "2026-12-22T02:27:15.123Z",
                        "changes": [["buy", "95000.50", "3.25"], ["sell", "95001.00", "0"]],
                    }
                )
            )
            # Send last_match + match + gapped match (trade_id 10 -> 11 -> 14)
            await ws.send_str(
                json.dumps(
                    {
                        "type": "last_match",
                        "trade_id": 10,
                        "sequence": 100,
                        "product_id": "BTC-USD",
                        "time": "2026-12-22T02:27:15.200Z",
                        "price": "95000.50",
                        "size": "0.10",
                        "side": "buy",
                    }
                )
            )
            await ws.send_str(
                json.dumps(
                    {
                        "type": "match",
                        "trade_id": 11,
                        "sequence": 101,
                        "product_id": "BTC-USD",
                        "time": "2026-12-22T02:27:15.300Z",
                        "price": "95001.00",
                        "size": "0.20",
                        "side": "sell",
                    }
                )
            )
            await ws.send_str(
                json.dumps(
                    {
                        "type": "match",
                        "trade_id": 14,
                        "sequence": 105,
                        "product_id": "BTC-USD",
                        "time": "2026-12-22T02:27:15.400Z",
                        "price": "95002.00",
                        "size": "0.30",
                        "side": "buy",
                    }
                )
            )
            await asyncio.sleep(0.3)
        else:
            await asyncio.sleep(0.5)
        return ws

    async def rest_book_handler(request: web.Request) -> web.Response:
        pid = request.match_info["product_id"]
        assert request.query.get("level") == "2"
        rest_calls[pid] = rest_calls.get(pid, 0) + 1
        if pid == "BTC-USD" and rest_calls[pid] == 1:
            return web.Response(status=429, headers={"Retry-After": "0.02"}, text="rate limit")
        return web.json_response(
            {
                "sequence": 500,
                "bids": [["95000.00", "2.0", 3]],
                "asks": [["95001.00", "1.5", 2], ["95002.00", "4.0", 1]],
                "time": "2026-12-22T02:27:15.000Z",
            }
        )

    app = web.Application()
    app.router.add_get("/ws", ws_handler)
    app.router.add_get("/products/{product_id}/book", rest_book_handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]

    db = MetadataDB(tmp_data_dir / "meta.sqlite")
    await db.connect()
    writer = ParquetBatchWriter(
        tmp_data_dir / "raw", StorageConfig(batch_size=50, flush_interval_seconds=0.1)
    )
    writer.start()

    try:
        cfg = CoinbaseSpotConfig(
            ws_url=f"ws://127.0.0.1:{port}/ws",
            rest_base_url=f"http://127.0.0.1:{port}",
            products=["BTC-USD", "ETH-USD"],
            channels=["level2", "matches"],
            top_n_levels=20,
            heartbeat_timeout_seconds=0.5,
            data_stall_timeout_seconds=0.22,
            rest_fallback_delay_seconds=0.05,
            snapshot_emit_interval_seconds=5.0,
        )
        async with aiohttp.ClientSession() as session:
            feed = CoinbaseSpotFeed(
                config=cfg,
                session=session,
                db=db,
                writer=writer,
                healthy_reset_seconds=0.08,
            )
            task = asyncio.create_task(feed.run())
            deadline = asyncio.get_running_loop().time() + 5.0
            while (
                not (feed.is_synced("BTC-USD") and feed.is_synced("ETH-USD") and reset_calls >= 1 and feed.stats.total_messages >= 5)
                and asyncio.get_running_loop().time() < deadline
            ):
                await asyncio.sleep(0.02)
            feed.stop()
            await asyncio.wait_for(task, timeout=2.0)

        assert sub_messages[0] == {
            "type": "subscribe",
            "product_ids": ["BTC-USD", "ETH-USD"],
            "channels": ["level2", "matches"],
        }
        assert feed.malformed_frames == 3
        assert rest_calls.get("BTC-USD", 0) >= 2
        assert feed.books["BTC-USD"].best_bid() == 95000.5
        assert feed.books["BTC-USD"].best_ask() == 95002.0
        assert feed.books["ETH-USD"].best_bid() == 3500.0
        assert feed.books["ETH-USD"].best_ask() == 3501.0
        assert reset_calls >= 1

        async with db.conn.execute("SELECT feed, reason, expected_seq, actual_seq FROM gap_events") as cur:
            gaps = [dict(r) for r in await cur.fetchall()]
        reasons = {g["reason"] for g in gaps}
        assert "data_stall_timeout" in reasons
        assert "ws_reconnected" in reasons
        assert any(
            g["reason"] == "trade_id_gap" and g["expected_seq"] == 12 and g["actual_seq"] == 14
            for g in gaps
        )
    finally:
        await writer.close()
        await db.close()
        await runner.cleanup()

    snap_df = pl.read_parquet(
        str(tmp_data_dir / "raw/source=coinbase/table=coinbase_book_snapshots/date=*/*.parquet")
    )
    eth_ws_snaps = snap_df.filter(
        (pl.col("symbol") == "ETH-USD") & (pl.col("source_kind") == "ws_snapshot")
    )
    assert eth_ws_snaps.height == 1
    assert len(eth_ws_snaps["bids"][0]) == 20
    assert len(eth_ws_snaps["asks"][0]) == 20

    trades_df = pl.read_parquet(
        str(tmp_data_dir / "raw/source=coinbase/table=coinbase_trades/date=*/*.parquet")
    )
    assert trades_df.height == 3
    assert trades_df["trade_id"].to_list() == [10, 11, 14]


@pytest.mark.asyncio
async def test_coinbase_crossed_book_triggers_rest_fallback(tmp_data_dir: Path) -> None:
    """Crossed Coinbase l2update must emit gap_event, unsync book, and resync from REST level=2."""
    rest_called = False

    async def rest_book_handler(_request: web.Request) -> web.Response:
        nonlocal rest_called
        rest_called = True
        return web.json_response(
            {
                "sequence": 900,
                "bids": [["95000.00", "2.0", 1]],
                "asks": [["95005.00", "2.0", 1]],
                "time": "2026-12-22T02:27:16.000Z",
            }
        )

    app = web.Application()
    app.router.add_get("/products/{product_id}/book", rest_book_handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]

    db = MetadataDB(tmp_data_dir / "meta.sqlite")
    await db.connect()
    writer = ParquetBatchWriter(
        tmp_data_dir / "raw", StorageConfig(batch_size=20, flush_interval_seconds=0.1)
    )
    writer.start()

    try:
        cfg = CoinbaseSpotConfig(
            rest_base_url=f"http://127.0.0.1:{port}",
            products=["BTC-USD"],
        )
        async with aiohttp.ClientSession() as session:
            feed = CoinbaseSpotFeed(config=cfg, session=session, db=db, writer=writer)
            await feed._handle_message(
                json.dumps(
                    {
                        "type": "snapshot",
                        "product_id": "BTC-USD",
                        "bids": [["95000.00", "1.0"]],
                        "asks": [["95005.00", "1.0"]],
                    }
                ),
                1_000_000_000,
                100,
            )
            assert feed.is_synced("BTC-USD") is True

            is_data, _ = await feed._handle_message(
                json.dumps(
                    {
                        "type": "l2update",
                        "product_id": "BTC-USD",
                        "time": "2026-12-22T02:27:15.500Z",
                        "changes": [["buy", "95010.00", "1.0"]],
                    }
                ),
                2_000_000_000,
                200,
            )
            assert is_data is False
            assert feed.is_synced("BTC-USD") is False
            resync_task = feed._resync_tasks.get("BTC-USD")
            assert resync_task is not None
            await asyncio.wait_for(resync_task, timeout=2.0)

            assert rest_called is True
            assert feed.is_synced("BTC-USD") is True
            assert feed.books["BTC-USD"].best_bid() == 95000.0
            assert feed.books["BTC-USD"].best_ask() == 95005.0

        async with db.conn.execute("SELECT reason, feed FROM gap_events") as cur:
            gaps = [dict(r) for r in await cur.fetchall()]
        assert any(g["feed"] == "coinbase_spot" and g["reason"] == "crossed_book" for g in gaps)
    finally:
        await writer.close()
        await db.close()
        await runner.cleanup()


@pytest.mark.asyncio
async def test_kraken_ws_v2_checksum_resync_trades_and_stall(
    tmp_data_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Exercise Kraken WS v2 book+trade, XBT->BTC normalization, CRC32 mismatch unsubscribe+resubscribe resync, malformed guards, and stall."""
    reset_calls = 0
    orig_reset = ExponentialBackoff.reset

    def _spy_reset(self: ExponentialBackoff) -> None:
        nonlocal reset_calls
        reset_calls += 1
        orig_reset(self)

    monkeypatch.setattr(ExponentialBackoff, "reset", _spy_reset)
    monkeypatch.setattr(ExponentialBackoff, "next_delay", lambda _self: 0.03)

    conn_count = 0
    client_requests: list[dict[str, Any]] = []

    snap_bids = [("95000.50", "1.25000000"), ("94999.00", "2.00000000")]
    snap_asks = [("95001.00", "1.50000000"), ("95002.00", "3.00000000")]
    snap_crc = compute_kraken_checksum(snap_bids, snap_asks)

    upd_bids = [("95000.50", "2.50000000"), ("94999.00", "2.00000000")]
    upd_crc = compute_kraken_checksum(upd_bids, snap_asks)

    resync_bids = [("95010.00", "1.00000000")]
    resync_asks = [("95011.00", "1.00000000")]
    resync_crc = compute_kraken_checksum(resync_bids, resync_asks)

    async def ws_handler(request: web.Request) -> web.WebSocketResponse:
        nonlocal conn_count
        conn_count += 1
        ws = web.WebSocketResponse()
        await ws.prepare(request)

        # Expect initial book + trade subscription frames
        for _ in range(2):
            req = json.loads(await ws.receive_str())
            client_requests.append(req)
            await ws.send_str(
                json.dumps(
                    {
                        "method": req["method"],
                        "result": req["params"],
                        "success": True,
                        "req_id": req.get("req_id"),
                    }
                )
            )

        if conn_count == 1:
            # Keepalive-only heartbeats trigger data_stall_timeout without resetting backoff
            for _ in range(8):
                await ws.send_str(json.dumps({"channel": "heartbeat"}))
                await asyncio.sleep(0.04)
        elif conn_count == 2:
            # Malformed frames survive cleanly
            await ws.send_str("{bad-json")
            await ws.send_str(json.dumps({"channel": "book", "type": "update", "data": "invalid"}))
            await ws.send_str(
                json.dumps(
                    {
                        "channel": "trade",
                        "type": "update",
                        "data": [
                            {
                                "symbol": "BTC/USD",
                                "side": "buy",
                                "qty": "NaN",
                                "price": 95000.5,
                                "trade_id": 1,
                            }
                        ],
                    }
                )
            )

            # Snapshot preserving exact decimal trailing zeros on wire (sent as XBT/USD -> normalized BTC/USD)
            raw_snap = (
                '{"channel":"book","type":"snapshot","data":[{"symbol":"XBT/USD",'
                '"bids":[{"price":95000.50,"qty":1.25000000},{"price":94999.00,"qty":2.00000000}],'
                '"asks":[{"price":95001.00,"qty":1.50000000},{"price":95002.00,"qty":3.00000000}],'
                f'"checksum":{snap_crc},"timestamp":"2026-12-22T02:27:14.123456Z"}}]'
                "}"
            )
            await ws.send_str(raw_snap)

            # Valid update matching CRC32 with trailing zeros
            raw_upd = (
                '{"channel":"book","type":"update","data":[{"symbol":"BTC/USD",'
                '"bids":[{"price":95000.50,"qty":2.50000000}],'
                '"asks":[],'
                f'"checksum":{upd_crc},"timestamp":"2026-12-22T02:27:14.223456Z"}}]'
                "}"
            )
            await ws.send_str(raw_upd)

            # Trade updates with trade_id gap (10 -> 13)
            await ws.send_str(
                json.dumps(
                    {
                        "channel": "trade",
                        "type": "update",
                        "data": [
                            {
                                "symbol": "XBT/USD",
                                "side": "buy",
                                "qty": 0.25,
                                "price": 95000.5,
                                "ord_type": "market",
                                "trade_id": 10,
                                "timestamp": "2026-12-22T02:27:14.300000Z",
                            },
                            {
                                "symbol": "BTC/USD",
                                "side": "sell",
                                "qty": 0.15,
                                "price": 95001.0,
                                "ord_type": "limit",
                                "trade_id": 13,
                                "timestamp": "2026-12-22T02:27:14.400000Z",
                            },
                        ],
                    }
                )
            )

            # Sleep past healthy_reset_seconds (0.08s) while staying < recv_timeout (0.22s), then send a valid trade to reset backoff
            await asyncio.sleep(0.11)
            await ws.send_str(
                json.dumps(
                    {
                        "channel": "trade",
                        "type": "update",
                        "data": [
                            {
                                "symbol": "BTC/USD",
                                "side": "buy",
                                "qty": 0.05,
                                "price": 95001.5,
                                "ord_type": "limit",
                                "trade_id": 14,
                                "timestamp": "2026-12-22T02:27:14.450000Z",
                            }
                        ],
                    }
                )
            )

            # Send corrupted checksum update -> must trigger unsubscribe + resubscribe!
            bad_crc = (upd_crc ^ 0x12345678) & 0xFFFFFFFF
            await ws.send_str(
                '{"channel":"book","type":"update","data":[{"symbol":"BTC/USD",'
                '"bids":[{"price":95000.50,"qty":9.99000000}],'
                f'"asks":[],"checksum":{bad_crc},"timestamp":"2026-12-22T02:27:14.500000Z"}}]'
                "}"
            )

            # Receive unsubscribe + resubscribe from client
            unsub_msg = json.loads(await ws.receive_str())
            resub_msg = json.loads(await ws.receive_str())
            client_requests.extend([unsub_msg, resub_msg])

            # Stale update arriving before new snapshot must be ignored
            await ws.send_str(
                '{"channel":"book","type":"update","data":[{"symbol":"BTC/USD",'
                '"bids":[{"price":100.00,"qty":1.00000000}],'
                '"asks":[],"checksum":123,"timestamp":"2026-12-22T02:27:14.550000Z"}]}'
            )

            # Fresh snapshot restores synced orderbook cleanly
            await ws.send_str(
                '{"channel":"book","type":"snapshot","data":[{"symbol":"BTC/USD",'
                '"bids":[{"price":95010.00,"qty":1.00000000}],'
                '"asks":[{"price":95011.00,"qty":1.00000000}],'
                f'"checksum":{resync_crc},"timestamp":"2026-12-22T02:27:14.600000Z"}}]'
                "}"
            )
            await asyncio.sleep(0.2)
        else:
            await asyncio.sleep(0.5)
        return ws

    app = web.Application()
    app.router.add_get("/v2", ws_handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]

    db = MetadataDB(tmp_data_dir / "meta.sqlite")
    await db.connect()
    writer = ParquetBatchWriter(
        tmp_data_dir / "raw", StorageConfig(batch_size=50, flush_interval_seconds=0.1)
    )
    writer.start()

    try:
        cfg = KrakenSpotConfig(
            ws_url=f"ws://127.0.0.1:{port}/v2",
            symbols=["XBT/USD", "ETH/USD"],
            book_depth=10,
            top_n_levels=20,
            ping_interval_seconds=5.0,
            heartbeat_timeout_seconds=0.5,
            data_stall_timeout_seconds=0.22,
            snapshot_emit_interval_seconds=5.0,
        )
        async with aiohttp.ClientSession() as session:
            feed = KrakenSpotFeed(
                config=cfg,
                session=session,
                db=db,
                writer=writer,
                healthy_reset_seconds=0.08,
            )
            task = asyncio.create_task(feed.run())
            deadline = asyncio.get_running_loop().time() + 5.0
            while (
                not (
                    feed.checksum_mismatches >= 1
                    and feed.resync_requests_sent >= 1
                    and feed.is_synced("BTC/USD")
                    and feed.books["BTC/USD"].best_bid() == 95010.0
                    and reset_calls >= 1
                )
                and asyncio.get_running_loop().time() < deadline
            ):
                await asyncio.sleep(0.02)
            feed.stop()
            await asyncio.wait_for(task, timeout=2.0)

        assert feed.malformed_frames == 3
        assert feed.checksum_mismatches == 1
        assert feed.resync_requests_sent == 1
        assert feed.books["BTC/USD"].best_bid() == 95010.0
        assert feed.books["BTC/USD"].best_ask() == 95011.0
        assert reset_calls >= 1

        # Verify initial subscribe normalized XBT/USD -> BTC/USD and resync sent unsubscribe + subscribe
        book_sub = next(r for r in client_requests if r.get("method") == "subscribe" and r["params"]["channel"] == "book")
        assert book_sub["params"]["symbol"] == ["BTC/USD", "ETH/USD"]
        assert book_sub["params"]["depth"] == 10
        trade_sub = next(r for r in client_requests if r.get("method") == "subscribe" and r["params"]["channel"] == "trade")
        assert trade_sub["params"]["symbol"] == ["BTC/USD", "ETH/USD"]

        unsub = next(r for r in client_requests if r.get("method") == "unsubscribe")
        assert unsub["params"] == {"channel": "book", "symbol": ["BTC/USD"], "depth": 10}
        resub = client_requests[-1]
        assert resub["method"] == "subscribe"
        assert resub["params"] == {"channel": "book", "symbol": ["BTC/USD"], "depth": 10, "snapshot": True}

        async with db.conn.execute(
            "SELECT feed, stream, reason, expected_seq, actual_seq FROM gap_events"
        ) as cur:
            gaps = [dict(r) for r in await cur.fetchall()]
        reasons = {g["reason"] for g in gaps}
        assert "data_stall_timeout" in reasons
        assert "ws_reconnected" in reasons
        assert "checksum_mismatch" in reasons
        assert any(
            g["reason"] == "trade_id_gap" and g["expected_seq"] == 11 and g["actual_seq"] == 13
            for g in gaps
        )
    finally:
        await writer.close()
        await db.close()
        await runner.cleanup()

    snap_df = pl.read_parquet(
        str(tmp_data_dir / "raw/source=kraken/table=kraken_book_snapshots/date=*/*.parquet")
    )
    assert snap_df.height == 3  # initial snapshot + valid update + resync snapshot (corrupt update omitted)
    assert snap_df["symbol"].to_list() == ["BTC/USD", "BTC/USD", "BTC/USD"]

    trades_df = pl.read_parquet(
        str(tmp_data_dir / "raw/source=kraken/table=kraken_trades/date=*/*.parquet")
    )
    assert trades_df.height == 3
    assert trades_df["symbol"].to_list() == ["BTC/USD", "BTC/USD", "BTC/USD"]
    assert trades_df["trade_id"].to_list() == [10, 13, 14]

    # Verify MarketDataReplayer replays Kraken Parquet tables cleanly
    replayer = MarketDataReplayer(tmp_data_dir / "raw", sources={"kraken"})
    events = [ev async for ev in replayer.stream(speed=0.0)]
    assert len(events) == 6
