"""Offline unit & integration tests for ResolutionOracleFeed, DeribitContextFeed, and Track B R5."""

from __future__ import annotations

import asyncio
import datetime as dt
import json
import math
from pathlib import Path
from typing import Any

import aiohttp
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from aiohttp import web

from plopp.config import StorageConfig
from plopp.feeds.deribit_options import (
    DERIBIT_SCHEMAS,
    DeribitContextConfig,
    DeribitContextFeed,
    parse_deribit_instrument_name,
)
from plopp.feeds.oracle_feed import (
    ORACLE_SCHEMAS,
    OracleFeedConfig,
    ResolutionOracleFeed,
    RollingTWAP,
    normalize_oracle_asset,
)
from plopp.research.fees import FeeSchedule
from plopp.research.pit_reader import DEFAULT_FREEZE_TS_NS, HoldoutAccessError
from plopp.research.registry import ExperimentRegistry
from plopp.research.run_r5 import (
    DeribitVolSurface,
    bs_call_price,
    compute_slippage_capacity_usd,
    digital_prob_bs,
    digital_prob_skew,
    parse_range_or_strike_market,
    run_r5_study,
)
from plopp.research.run_r5 import main as r5_main
from plopp.research.simulator import walk_book_taker
from plopp.research.strategy import OrderBookView
from plopp.storage.metadata_db import MetadataDB
from plopp.storage.parquet_writer import ParquetBatchWriter
from plopp.storage.schemas import SCHEMAS


def _ns_to_iso(ts_ns: int) -> str:
    sec, rem_ns = divmod(ts_ns, 1_000_000_000)
    base = dt.datetime.fromtimestamp(sec, tz=dt.UTC)
    if rem_ns:
        base = base + dt.timedelta(microseconds=rem_ns // 1_000)
    return base.strftime("%Y-%m-%dT%H:%M:%SZ")


def _write_table_with_schema(
    raw_dir: Path,
    source: str,
    table: str,
    rows: list[dict[str, Any]],
    schema: pa.Schema,
    date_str: str = "2026-12-16",
) -> None:
    part_dir = raw_dir / f"source={source}" / f"table={table}" / f"date={date_str}"
    part_dir.mkdir(parents=True, exist_ok=True)
    tbl = pa.Table.from_pylist(rows, schema=schema)
    pq.write_table(tbl, part_dir / "part-test-000001.parquet")


def test_oracle_twap_and_normalization() -> None:
    assert normalize_oracle_asset("btc/usd") == "BTC"
    assert normalize_oracle_asset("BTCUSDT") == "BTC"
    assert normalize_oracle_asset("XBT-USD") == "BTC"
    assert normalize_oracle_asset("eth/usd") == "ETH"
    assert normalize_oracle_asset("ETHUSDT") == "ETH"
    assert normalize_oracle_asset("   ") is None

    twap = RollingTWAP(window_seconds=60.0)
    t0 = 1_700_000_000_000_000_000
    assert twap.update(t0, 100.0) == pytest.approx(100.0)
    # 45s at 100.0, then 15s at 200.0 => over [t0, t0+60s], TWAP = (45*100 + 15*200) / 60 = 125.0
    twap.update(t0 + 45_000_000_000, 200.0)
    val_60 = twap.update(t0 + 60_000_000_000, 200.0)
    assert val_60 == pytest.approx(125.0, abs=1e-9)

    # At t0 + 105s with constant 200 since t0+45s => entire 60s window [45s, 105s] is 200.0
    val_105 = twap.update(t0 + 105_000_000_000, 200.0)
    assert val_105 == pytest.approx(200.0, abs=1e-9)

    # Out-of-order past sample must not regress or corrupt TWAP
    assert twap.update(t0 + 50_000_000_000, 1.0) == pytest.approx(200.0, abs=1e-9)


@pytest.mark.asyncio
async def test_oracle_feed_rtds_ws_cadence_staleness_and_proxy_fallback(tmp_data_dir: Path) -> None:
    sub_messages: list[dict[str, Any]] = []
    ws_conn_num = 0

    async def rtds_ws_handler(request: web.Request) -> web.WebSocketResponse:
        nonlocal ws_conn_num
        ws_conn_num += 1
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        raw_sub = await ws.receive_str()
        sub_messages.append(json.loads(raw_sub))
        # 1. Direct Chainlink BTC ticks at 0s, 30s, 45s -> TWAP at 45s = (30*90000 + 15*90300)/45 = 90100
        #    Wait: with ZOH, update(t=0, 90000), update(t=30s, 90300), update(t=45s, 90300) => 90100
        base_ms = 1_797_000_000_000
        await ws.send_str(
            json.dumps(
                {
                    "topic": "crypto_prices_chainlink",
                    "type": "update",
                    "timestamp": base_ms,
                    "payload": {"symbol": "btc/usd", "timestamp": base_ms, "value": 90000.0},
                }
            )
        )
        # 30s later (> cadence_gap_threshold=10s) -> triggers cadence_gap + step TWAP
        await ws.send_str(
            json.dumps(
                {
                    "topic": "crypto_prices_chainlink",
                    "type": "update",
                    "timestamp": base_ms + 30_000,
                    "payload": {"symbol": "btc/usd", "timestamp": base_ms + 30_000, "value": 90300.0},
                }
            )
        )
        # Array snapshot format on crypto_prices_chainlink for ETH & BTC continuation
        await ws.send_str(
            json.dumps(
                {
                    "topic": "crypto_prices_chainlink",
                    "payload": {
                        "symbol": "btc/usd",
                        "data": [{"timestamp": base_ms + 45_000, "value": 90300.0}],
                    },
                }
            )
        )
        # RTDS crypto_prices topic (Binance/exchange spot relay -> is_proxy=True, isolated from Chainlink TWAP)
        await ws.send_str(
            json.dumps(
                {
                    "topic": "crypto_prices",
                    "payload": {"symbol": "ethusdt", "timestamp": base_ms + 1_000, "value": 3100.0},
                }
            )
        )
        # Malformed frame must increment malformed_frames without dropping WS
        await ws.send_str("{bad_json")
        await asyncio.sleep(0.35)
        await ws.close()
        return ws

    async def coinbase_handler(request: web.Request) -> web.Response:
        if "BTC" in request.path:
            return web.json_response({"data": {"base": "BTC", "currency": "USD", "amount": "90500.0"}})
        return web.json_response({"data": {"base": "ETH", "currency": "USD", "amount": "3150.0"}})

    async def kraken_handler(request: web.Request) -> web.Response:
        pair = request.query.get("pair", "")
        if "XBT" in pair:
            return web.json_response({"error": [], "result": {"XXBTZUSD": {"c": ["90600.0", "1.0"]}}})
        return web.json_response({"error": [], "result": {"XETHZUSD": {"c": ["3160.0", "1.0"]}}})

    async def binance_handler(_request: web.Request) -> web.Response:
        # Simulate one failing proxy source (500) -> composite median still succeeds across 2 healthy venues!
        return web.Response(status=500, text="temporary outage")

    app = web.Application()
    app.router.add_get("/ws", rtds_ws_handler)
    app.router.add_get("/v2/prices/{pair}/spot", coinbase_handler)
    app.router.add_get("/0/public/Ticker", kraken_handler)
    app.router.add_get("/api/v3/ticker/price", binance_handler)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]

    db = MetadataDB(tmp_data_dir / "meta.sqlite")
    await db.connect()
    writer = ParquetBatchWriter(tmp_data_dir / "raw", StorageConfig(batch_size=10, flush_interval_seconds=0.1))
    writer.start()
    writer_closed = False

    try:
        cfg = OracleFeedConfig(
            rtds_ws_url=f"ws://127.0.0.1:{port}/ws",
            coinbase_rest_url=f"http://127.0.0.1:{port}",
            kraken_rest_url=f"http://127.0.0.1:{port}",
            binance_rest_url=f"http://127.0.0.1:{port}",
            cadence_gap_threshold_seconds=10.0,
            staleness_threshold_seconds=0.15,
            proxy_activate_after_stale_seconds=0.15,
            proxy_poll_interval_seconds=0.15,
            heartbeat_timeout_seconds=2.0,
            ping_interval_seconds=1.0,
        )
        async with aiohttp.ClientSession() as session:
            feed = ResolutionOracleFeed(config=cfg, session=session, db=db, writer=writer)
            task = asyncio.create_task(feed.run())
            deadline = asyncio.get_running_loop().time() + 4.0
            while feed.stats.total_messages < 4 and asyncio.get_running_loop().time() < deadline:
                await asyncio.sleep(0.02)

            # Wait briefly so staleness watchdog fires & triggers REST proxy fallback
            await asyncio.sleep(0.25)
            feed.stop()
            await asyncio.wait_for(task, timeout=2.0)

        assert sub_messages and sub_messages[0]["action"] == "subscribe"
        assert feed.malformed_frames == 1

        # Direct Chainlink BTC tick has is_proxy=False and TWAP = (30*90000 + 15*90300)/45 = 90100.0
        cl_btc = feed.get_latest_tick("BTC", include_proxy=False)
        assert cl_btc is not None
        assert cl_btc["is_proxy"] is False
        assert cl_btc["feed_kind"] == "chainlink"
        assert cl_btc["twap_60s"] == pytest.approx(90100.0, abs=1e-6)

        # Direct ETH was never received; ETH came from crypto_prices / proxy (is_proxy=True)
        assert feed.get_latest_tick("ETH", include_proxy=False) is None
        eth_any = feed.get_latest_tick("ETH", include_proxy=True)
        assert eth_any is not None
        assert eth_any["is_proxy"] is True

        # Explicit proxy poll produces composite median of Coinbase (90500) & Kraken (90600) = 90550
        async with aiohttp.ClientSession() as session:
            proxy_rows = await ResolutionOracleFeed(
                config=cfg, session=session, db=db, writer=writer
            ).poll_proxy_once(assets=["BTC", "ETH"])
        assert len(proxy_rows) == 2
        btc_p = next(r for r in proxy_rows if r["asset"] == "BTC")
        assert btc_p["is_proxy"] is True
        assert btc_p["spot_price"] == pytest.approx(90550.0, abs=1e-6)

        # Verify Parquet files conform strictly to ORACLE_SCHEMAS["oracle_ticks"]
        await writer.close()
        writer_closed = True
        oracle_files = list((tmp_data_dir / "raw" / "source=oracle" / "table=oracle_ticks").rglob("*.parquet"))
        assert oracle_files
        df_oracle = pl.read_parquet([str(p) for p in oracle_files])
        assert set(ORACLE_SCHEMAS["oracle_ticks"].names).issubset(set(df_oracle.columns))
        assert df_oracle.filter(~pl.col("is_proxy")).height >= 3
        assert df_oracle.filter(pl.col("is_proxy")).height >= 2

        # Verify gap events written to MetadataDB (cadence_gap + oracle_stale + oracle_proxy_fallback)
        assert db.conn is not None
        async with db.conn.execute("SELECT reason FROM gap_events WHERE feed = 'oracle'") as cur:
            reasons = {row[0] for row in await cur.fetchall()}
        assert "cadence_gap" in reasons
        assert "oracle_stale" in reasons
    finally:
        if not writer_closed:
            await writer.close()
        await db.close()
        await runner.cleanup()


def test_deribit_instrument_parser() -> None:
    parsed = parse_deribit_instrument_name("BTC-25DEC26-100000-C")
    assert parsed["currency"] == "BTC"
    assert parsed["expiry_str"] == "25DEC26"
    assert parsed["strike"] == 100000.0
    assert parsed["option_type"] == "C"
    expected_ms = int(dt.datetime(2026, 12, 25, 8, 0, 0, tzinfo=dt.UTC).timestamp() * 1000)
    assert parsed["expiry_ts_ms"] == expected_ms

    parsed_put = parse_deribit_instrument_name("eth-5jan27-3500-p")
    assert parsed_put["currency"] == "ETH"
    assert parsed_put["strike"] == 3500.0
    assert parsed_put["option_type"] == "P"

    parsed_dec = parse_deribit_instrument_name("SOL-25DEC26-150d5-C")
    assert parsed_dec["strike"] == pytest.approx(150.5)

    for bad in ("BTC-PERPETUAL", "BTC-99DEC26-100000-C", "BTC-25FOO26-100-C", ""):
        with pytest.raises(ValueError):
            parse_deribit_instrument_name(bad)


@pytest.mark.asyncio
async def test_deribit_feed_public_endpoints_429_5xx_backoff_and_schemas(tmp_data_dir: Path) -> None:
    auth_headers_seen: list[str] = []
    chain_calls = 0
    ticker_calls = 0
    dvol_calls = 0

    async def book_summary_handler(request: web.Request) -> web.Response:
        nonlocal chain_calls
        chain_calls += 1
        if "Authorization" in request.headers:
            auth_headers_seen.append(request.headers["Authorization"])
        curr = request.query.get("currency", "BTC")
        if curr == "BTC" and chain_calls == 1:
            return web.Response(status=429, headers={"Retry-After": "0.02"}, text="rate limited")
        if curr == "ETH" and chain_calls == 3:
            return web.Response(status=503, text="upstream busy")
        spot = 95000.0 if curr == "BTC" else 3400.0
        strikes = (90000, 95000, 100000) if curr == "BTC" else (3200, 3400, 3600)
        return web.json_response(
            {
                "jsonrpc": "2.0",
                "result": [
                    {
                        "instrument_name": f"{curr}-25DEC26-{k}-C",
                        "underlying_index": f"{curr}-25DEC26",
                        "underlying_price": spot,
                        "mark_price": 0.05,
                        "mark_iv": 58.5,
                        "bid_price": 0.049,
                        "ask_price": 0.051,
                        "open_interest": 1200.0,
                        "volume_usd": 45000.0,
                        "interest_rate": 0.0,
                        "creation_timestamp": 1797000000000,
                    }
                    for k in strikes
                ],
            }
        )

    async def ticker_handler(request: web.Request) -> web.Response:
        nonlocal ticker_calls
        ticker_calls += 1
        if "Authorization" in request.headers:
            auth_headers_seen.append(request.headers["Authorization"])
        inst = request.query.get("instrument_name", "BTC-PERPETUAL")
        if inst == "BTC-PERPETUAL" and ticker_calls == 1:
            return web.Response(status=502, text="bad gateway")
        px = 95025.0 if "BTC" in inst else 3402.0
        return web.json_response(
            {
                "jsonrpc": "2.0",
                "result": {
                    "instrument_name": inst,
                    "timestamp": 1797000001000,
                    "mark_price": px,
                    "index_price": px - 5.0,
                    "best_bid_price": px - 0.5,
                    "best_ask_price": px + 0.5,
                    "open_interest": 500_000_000.0,
                    "funding_8h": 0.0001,
                    "current_funding": 0.00004,
                },
            }
        )

    async def dvol_handler(request: web.Request) -> web.Response:
        nonlocal dvol_calls
        dvol_calls += 1
        curr = request.query.get("currency", "BTC")
        if curr == "ETH":
            # Optional DVOL failure must NOT drop ETH-PERPETUAL context!
            return web.Response(status=500, text="dvol unavailable")
        return web.json_response(
            {
                "jsonrpc": "2.0",
                "result": {
                    "data": [
                        [1797000000000, 54.0, 55.2, 53.8, 54.9],
                    ]
                },
            }
        )

    app = web.Application()
    app.router.add_get("/api/v2/public/get_book_summary_by_currency", book_summary_handler)
    app.router.add_get("/api/v2/public/get_ticker", ticker_handler)
    app.router.add_get("/api/v2/public/get_volatility_index_data", dvol_handler)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]

    db = MetadataDB(tmp_data_dir / "meta.sqlite")
    await db.connect()
    writer = ParquetBatchWriter(tmp_data_dir / "raw", StorageConfig(batch_size=50, flush_interval_seconds=0.1))
    writer.start()
    writer_closed = False

    try:
        cfg = DeribitContextConfig(
            base_url=f"http://127.0.0.1:{port}/api/v2",
            poll_interval_seconds=60.0,
            min_backoff_seconds=0.01,
            max_backoff_seconds=0.05,
            max_retries=2,
        )
        async with aiohttp.ClientSession() as session:
            feed = DeribitContextFeed(config=cfg, session=session, db=db, writer=writer)
            summary = await feed.poll_once()

        assert auth_headers_seen == []
        assert summary["options_rows"] == 6
        assert summary["perp_rows"] == 2
        assert summary["dvol_by_currency"]["BTC"]["dvol"] == pytest.approx(54.9)
        assert summary["dvol_by_currency"]["ETH"]["dvol"] is None
        assert chain_calls >= 3
        assert ticker_calls >= 3
        assert dvol_calls == 4  # 1 BTC ok + 3 ETH attempts (max_retries=2 on 500)

        await writer.close()
        writer_closed = True

        chain_files = list((tmp_data_dir / "raw" / "source=deribit" / "table=deribit_options_chain").rglob("*.parquet"))
        perp_files = list((tmp_data_dir / "raw" / "source=deribit" / "table=deribit_perp_context").rglob("*.parquet"))
        assert chain_files and perp_files

        df_chain = pl.read_parquet([str(p) for p in chain_files])
        df_perp = pl.read_parquet([str(p) for p in perp_files])
        assert set(DERIBIT_SCHEMAS["deribit_options_chain"].names).issubset(set(df_chain.columns))
        assert set(DERIBIT_SCHEMAS["deribit_perp_context"].names).issubset(set(df_perp.columns))
        assert sorted(df_perp["instrument_name"].to_list()) == ["BTC-PERPETUAL", "ETH-PERPETUAL"]
        btc_perp = df_perp.filter(pl.col("currency") == "BTC").to_dicts()[0]
        assert btc_perp["dvol"] == pytest.approx(54.9)
        assert btc_perp["funding_8h"] == pytest.approx(0.0001)
    finally:
        if not writer_closed:
            await writer.close()
        await db.close()
        await runner.cleanup()


def test_r5_black_scholes_digital_skew_and_slippage_capacity() -> None:
    spot = 100_000.0
    strike = 100_000.0
    iv = 0.60
    t_years = 7.0 / 365.0

    p_call = digital_prob_bs(spot, strike, iv, t_years, r=0.0, option_type="call")
    p_put = digital_prob_bs(spot, strike, iv, t_years, r=0.0, option_type="put")
    assert p_call + p_put == pytest.approx(1.0, abs=1e-12)
    assert 0.45 < p_call < 0.50  # ATM log-normal drift -0.5*sigma^2*T shifts d2 slightly < 0

    # Discounted check (r > 0)
    r = 0.05
    p_call_r = digital_prob_bs(spot, strike, iv, t_years, r=r, option_type="call")
    p_put_r = digital_prob_bs(spot, strike, iv, t_years, r=r, option_type="put")
    assert p_call_r + p_put_r == pytest.approx(math.exp(-r * t_years), abs=1e-12)

    # Flat IV smile -> tight call spread equals exact BS digital & matches manual call spread
    dk = strike * 0.001
    manual_spread = (bs_call_price(spot, strike - dk, iv, t_years, 0.0) - bs_call_price(spot, strike + dk, iv, t_years, 0.0)) / (2.0 * dk)
    p_flat_fd = digital_prob_skew(spot, strike, lambda _k: iv, t_years, r=0.0, option_type="call")
    assert p_flat_fd == pytest.approx(manual_spread, abs=1e-12)
    assert p_flat_fd == pytest.approx(p_call, abs=1e-5)

    # Negative skew (lower strikes have higher IV) increases digital call price above flat BS
    def neg_skew(k: float) -> float:
        return max(0.2, iv - 0.10 * ((k - spot) / spot))

    p_neg_skew = digital_prob_skew(spot, strike, neg_skew, t_years, r=0.0, option_type="call")
    assert p_neg_skew > p_call + 0.004

    # Positive skew (higher strikes have higher IV) decreases digital call price below flat BS
    def pos_skew(k: float) -> float:
        return max(0.2, iv + 0.10 * ((k - spot) / spot))

    p_pos_skew = digital_prob_skew(spot, strike, pos_skew, t_years, r=0.0, option_type="call")
    assert p_pos_skew < p_call - 0.004

    # Verify <1% slippage capacity against walk_book_taker
    book = OrderBookView(
        bids=((0.49, 100.0), (0.47, 100.0)),
        asks=((0.50, 100.0), (0.52, 100.0), (0.55, 200.0)),
        recv_ts_ns=1_000,
        synced=True,
    )
    cap_buy = compute_slippage_capacity_usd(book=book, side="BUY", tick_size=0.01, max_slippage_pp=0.01)
    # Level 1: 100 * 0.50 = $50. To keep avg_price <= 0.51 at 0.52 level: x = 100 => $52 -> total = $102.0
    assert cap_buy == pytest.approx(102.0, abs=1e-4)

    sched = FeeSchedule(0, "crypto", 0.0, 1.0, True, 0.0, fees_enabled=False)
    fill_ok = walk_book_taker(
        book=book,
        side="BUY",
        size_usd=cap_buy - 0.5,
        tick_size=0.01,
        min_order_size=1.0,
        fee_schedule=sched,
    )
    fill_over = walk_book_taker(
        book=book,
        side="BUY",
        size_usd=cap_buy + 20.0,
        tick_size=0.01,
        min_order_size=1.0,
        fee_schedule=sched,
    )
    assert fill_ok.slippage_pp < 0.01
    assert fill_over.slippage_pp > 0.01


def test_r5_vol_surface_term_structure_and_market_parser() -> None:
    asof_ns = 1_797_000_000_000_000_000
    asof_ms = asof_ns // 1_000_000
    t1_ms = asof_ms + 3 * 86_400 * 1000
    t2_ms = asof_ms + 10 * 86_400 * 1000

    rows = [
        {"recv_ts_ns": asof_ns - 1000, "currency": "BTC", "instrument_name": "BTC-T1-100000-C", "expiry_ts_ms": t1_ms, "strike": 100000.0, "underlying_price": 100000.0, "mark_iv": 50.0},
        {"recv_ts_ns": asof_ns - 1000, "currency": "BTC", "instrument_name": "BTC-T2-100000-C", "expiry_ts_ms": t2_ms, "strike": 100000.0, "underlying_price": 100000.0, "mark_iv": 70.0},
        # Future row after asof_ns MUST be ignored (zero lookahead!)
        {"recv_ts_ns": asof_ns + 1, "currency": "BTC", "instrument_name": "BTC-T1-100000-C", "expiry_ts_ms": t1_ms, "strike": 100000.0, "underlying_price": 120000.0, "mark_iv": 99.0},
    ]
    surf = DeribitVolSurface.from_chain_rows(rows, currency="BTC", asof_ts_ns=asof_ns)
    assert surf is not None
    assert surf.spot_price == pytest.approx(100000.0)
    t_mid_ms = asof_ms + 6 * 86_400 * 1000
    iv_mid = surf.iv_at(100000.0, t_mid_ms)
    assert 0.50 < iv_mid < 0.70

    # Market parser handles above/below/range and excludes 5m/15m
    w_start = 1_797_000_000_000_000_000
    w_end_1d = w_start + 86_400 * 1_000_000_000
    w_end_15m = w_start + 900 * 1_000_000_000

    assert parse_range_or_strike_market(
        {
            "slug": "btc-updown-15m-1",
            "asset": "btc",
            "timeframe": "15m",
            "question": "Bitcoin up or down?",
            "price_to_beat": 90000.0,
            "start_ts_ns": w_start,
            "end_ts_ns": w_end_15m,
            "outcomes_json": '["Up", "Down"]',
        }
    ) is None

    m_range = parse_range_or_strike_market(
        {
            "slug": "btc-range-1",
            "asset": "btc",
            "timeframe": "1d",
            "question": "Will Bitcoin be between $95,000 and $100,000 on Dec 16?",
            "start_ts_ns": w_start,
            "end_ts_ns": w_end_1d,
            "outcomes_json": '["Yes", "No"]',
        }
    )
    assert m_range is not None
    assert m_range["kind"] == "range"
    assert m_range["strike_low"] == 95000.0
    assert m_range["strike_high"] == 100000.0
    assert m_range["positive_outcome"] == "Yes"


@pytest.mark.asyncio
async def test_r5_graceful_missing_data_and_end_to_end_study(tmp_path: Path) -> None:
    # 1. Missing Deribit and range markets -> graceful non-crashing summary
    empty_meta = tmp_path / "empty_meta.sqlite"
    db_empty = MetadataDB(empty_meta)
    await db_empty.connect()
    await db_empty.close()

    empty_out = tmp_path / "out_empty"
    res_empty = run_r5_study(
        metadata_db=empty_meta,
        raw_dir=tmp_path / "empty_raw",
        cache_dir=tmp_path / "empty_cache",
        out_dir=empty_out,
    )
    assert res_empty["status"] == "no_deribit_or_range_markets"
    assert res_empty["holdout_unlock"] is False
    assert res_empty["is_underpowered"] is True
    assert "PILOT - insufficient sample" in res_empty["power_label"]
    assert (empty_out / "r5_summary.json").is_file()

    # Holdout guard refusal
    with pytest.raises(HoldoutAccessError):
        run_r5_study(
            metadata_db=empty_meta,
            raw_dir=tmp_path / "empty_raw",
            cache_dir=tmp_path / "empty_cache",
            out_dir=empty_out,
            freeze_ts_ns=DEFAULT_FREEZE_TS_NS + 1,
        )

    # 2. Full synthetic Deribit + longer-horizon Polymarket dataset
    raw_dir = tmp_path / "raw"
    cache_dir = tmp_path / "cache"
    out_dir = tmp_path / "out"
    meta_db = tmp_path / "metadata.sqlite"

    freeze_ts = DEFAULT_FREEZE_TS_NS - 3_600 * 1_000_000_000
    w_start = freeze_ts - 7 * 86_400 * 1_000_000_000
    w_end = freeze_ts - 600 * 1_000_000_000
    dec_ts = w_end - 3 * 86_400 * 1_000_000_000
    t_snap = dec_ts - 60 * 1_000_000_000
    deribit_exp_ms = (w_end // 1_000_000) + 2 * 86_400 * 1000

    db = MetadataDB(meta_db)
    await db.connect()

    # Market 1: BTC above $100,000 evaluated 3 days before expiry (skewed surface prices ~0.50+, Polymarket ask at 0.40 -> BUY edge!)
    # Market 2: BTC between $95,000 and $105,000 range market (evaluated 3 days before expiry -> non-trivial range prob)
    # Market 3: Post-freeze market (end_date > freeze_ts -> must be ignored!)
    markets_spec = [
        ("btc-above-100000-dec16", "Will BTC be above $100,000 on Dec 16?", 100000.0, "Yes", w_end, w_end),
        ("btc-range-95000-105000-dec16", "Will BTC be between $95,000 and $105,000 on Dec 16?", None, "Yes", w_end, w_end),
        ("btc-above-100000-postfreeze", "Will BTC be above $100,000 tomorrow?", 100000.0, "Yes", freeze_ts + 7200 * 1_000_000_000, freeze_ts + 7200 * 1_000_000_000),
    ]
    for i, (slug, q, p2b, win, m_end, m_res) in enumerate(markets_spec):
        await db.upsert_market(
            {
                "condition_id": f"0xr5_{i}",
                "market_id": f"mr5_{i}",
                "slug": slug,
                "asset": "btc",
                "timeframe": "1d",
                "question": q,
                "description": "test longer-horizon",
                "resolution_source": "deribit",
                "price_to_beat": p2b,
                "final_price": 102000.0,
                "event_start_time": _ns_to_iso(w_start),
                "end_date": _ns_to_iso(m_end),
                "outcomes": ["Yes", "No"],
                "clob_token_ids": [f"tok_y_{i}", f"tok_n_{i}"],
                "tick_size": 0.01,
                "min_order_size": 5.0,
                "fees_enabled": False,
                "fee_type": "standard",
                "closed": True,
                "resolution_status": "resolved",
                "winning_outcome": win,
                "discovered_ts_ns": w_start,
                "resolved_ts_ns": m_res,
                "updated_ts_ns": m_res,
                "raw_json": "{}",
            }
        )
    await db.insert_fee_snapshot(
        {
            "captured_ts_ns": w_start,
            "market_slug": "btc-above-100000-dec16",
            "condition_id": "0xr5_0",
            "token_id": "tok_y_0",
            "fee_type": "standard",
            "taker_base_fee": 0.0,
            "maker_base_fee": 0.0,
            "fee_schedule_json": json.dumps({"feesEnabled": False}),
        }
    )
    await db.close()

    # Deribit options chain with strong negative skew around spot=100,000
    chain_rows: list[dict[str, Any]] = []
    for seq, (k, iv_pct) in enumerate(
        [(90000.0, 72.0), (95000.0, 66.0), (100000.0, 60.0), (105000.0, 54.0), (110000.0, 48.0)],
        start=1,
    ):
        chain_rows.append(
            {
                "recv_ts_ns": t_snap,
                "monotonic_ns": t_snap,
                "exchange_ts_ms": t_snap // 1_000_000,
                "local_seq": seq,
                "currency": "BTC",
                "instrument_name": f"BTC-18DEC26-{int(k)}-C",
                "expiry_ts_ms": deribit_exp_ms,
                "expiry_str": "18DEC26",
                "strike": k,
                "option_type": "C",
                "underlying_index": "BTC-18DEC26",
                "underlying_price": 100000.0,
                "mark_price": 0.05,
                "mark_iv": iv_pct,
                "bid_price": 0.049,
                "ask_price": 0.051,
                "mid_price": 0.05,
                "open_interest": 500.0,
                "volume_usd": 10000.0,
                "interest_rate": 0.0,
            }
        )
    _write_table_with_schema(
        raw_dir, "deribit", "deribit_options_chain", chain_rows, DERIBIT_SCHEMAS["deribit_options_chain"]
    )

    poly_snaps = [
        {
            "recv_ts_ns": t_snap,
            "monotonic_ns": t_snap,
            "exchange_ts_ms": t_snap // 1_000_000,
            "local_seq": 1,
            "market_slug": "btc-above-100000-dec16",
            "condition_id": "0xr5_0",
            "asset_id": "tok_y_0",
            "outcome": "Yes",
            "source_kind": "ws",
            "book_hash": "h0",
            "bids": [{"price": 0.38, "size": 100.0}, {"price": 0.36, "size": 100.0}],
            "asks": [{"price": 0.40, "size": 100.0}, {"price": 0.42, "size": 100.0}],
            "best_bid": 0.38,
            "best_ask": 0.40,
            "mid_price": 0.39,
            "spread": 0.02,
            "tick_size": 0.01,
        },
        {
            "recv_ts_ns": t_snap,
            "monotonic_ns": t_snap,
            "exchange_ts_ms": t_snap // 1_000_000,
            "local_seq": 2,
            "market_slug": "btc-range-95000-105000-dec16",
            "condition_id": "0xr5_1",
            "asset_id": "tok_y_1",
            "outcome": "Yes",
            "source_kind": "ws",
            "book_hash": "h1",
            "bids": [{"price": 0.37, "size": 100.0}],
            "asks": [{"price": 0.39, "size": 100.0}],
            "best_bid": 0.37,
            "best_ask": 0.39,
            "mid_price": 0.38,
            "spread": 0.02,
            "tick_size": 0.01,
        },
    ]
    _write_table_with_schema(
        raw_dir, "polymarket", "polymarket_book_snapshots", poly_snaps, SCHEMAS["polymarket_book_snapshots"]
    )

    rc = r5_main(
        [
            "--metadata-db",
            str(meta_db),
            "--raw-dir",
            str(raw_dir),
            "--cache-dir",
            str(cache_dir),
            "--out-dir",
            str(out_dir),
            "--freeze-ts-ns",
            str(freeze_ts),
            "--decision-offset-s",
            str(3 * 86_400),
        ]
    )
    assert rc == 0
    summary = json.loads((out_dir / "r5_summary.json").read_text(encoding="utf-8"))
    assert summary["status"] == "completed"
    assert summary["holdout_unlock"] is False
    assert summary["n_range_markets"] == 2  # post-freeze market excluded!
    assert summary["n_evaluated"] == 2
    assert summary["n_eff"] == 2
    assert summary["n_req_2pp"] == 4900
    assert summary["is_underpowered"] is True
    assert "PILOT - insufficient sample" in summary["power_label"]
    assert summary["promotion_eligible"] is False
    assert summary["global_trials"] == 3

    by_slug = {c["slug"]: c for c in summary["comparisons"]}
    abv = by_slug["btc-above-100000-dec16"]
    assert abv["p_digital_skew"] > abv["p_digital_bs"]
    assert abv["net_gap_buy_pp"] > 0.10
    assert abv["capacity_1pct_buy_usd"] > 40.0

    rng_cmp = by_slug["btc-range-95000-105000-dec16"]
    assert 0.30 < rng_cmp["p_digital_skew"] < 0.80

    # Verify ExperimentRegistry recorded pre-registered hypotheses and 0 holdout access
    reg = ExperimentRegistry(out_dir / "experiments.sqlite")
    try:
        assert reg.is_registered("R5-DIGITAL-BS")
        assert reg.is_registered("R5-DIGITAL-SKEW")
        assert reg.is_registered("R5-DIGITAL-TAKER")
        assert reg.summary()["experiments_count"] == 3
    finally:
        reg.close()

    # 3. Deribit present, but NO range/longer-horizon markets (only 15m scalp) -> graceful status
    only_15m_meta = tmp_path / "only15m.sqlite"
    db_15m = MetadataDB(only_15m_meta)
    await db_15m.connect()
    await db_15m.upsert_market(
        {
            "condition_id": "0x15m",
            "market_id": "m15m",
            "slug": "btc-updown-15m-1",
            "asset": "btc",
            "timeframe": "15m",
            "question": "BTC 15m updown",
            "description": "short horizon",
            "price_to_beat": 95000.0,
            "event_start_time": _ns_to_iso(w_end - 900 * 1_000_000_000),
            "end_date": _ns_to_iso(w_end),
            "outcomes": ["Up", "Down"],
            "clob_token_ids": ["t1", "t2"],
            "closed": True,
            "resolution_status": "resolved",
            "winning_outcome": "Up",
            "discovered_ts_ns": w_start,
            "resolved_ts_ns": w_end,
            "updated_ts_ns": w_end,
            "raw_json": "{}",
        }
    )
    await db_15m.close()

    out_15m = tmp_path / "out_15m"
    res_15m = run_r5_study(
        metadata_db=only_15m_meta,
        raw_dir=raw_dir,
        cache_dir=tmp_path / "cache_15m",
        out_dir=out_15m,
        freeze_ts_ns=freeze_ts,
    )
    assert res_15m["status"] == "no_deribit_or_range_markets"
    assert res_15m["n_deribit_chain_rows"] == 5
    assert res_15m["n_range_markets"] == 0


@pytest.mark.asyncio
async def test_oracle_frozen_timestamp_and_deribit_outage_gaps(tmp_data_dir: Path) -> None:
    # Oracle frozen upstream exchange_ts_ms writes oracle_stale_timestamp gap event
    db = MetadataDB(tmp_data_dir / "meta.sqlite")
    await db.connect()
    writer = ParquetBatchWriter(tmp_data_dir / "raw", StorageConfig(batch_size=10, flush_interval_seconds=0.1))
    writer.start()
    writer_closed = False

    try:
        async with aiohttp.ClientSession() as session:
            o_cfg = OracleFeedConfig(
                staleness_threshold_seconds=0.5,
                cadence_gap_threshold_seconds=5.0,
            )
            o_feed = ResolutionOracleFeed(config=o_cfg, session=session, db=db, writer=writer)
            msg = json.dumps(
                {
                    "topic": "crypto_prices_chainlink",
                    "payload": {"symbol": "btc/usd", "timestamp": 1797000000000, "value": 91000.0},
                }
            )
            await o_feed.handle_message(msg, recv_ts_ns=1_000_000_000, mono_ns=1_000_000_000)
            await o_feed.handle_message(msg, recv_ts_ns=2_000_000_000, mono_ns=2_000_000_000)
            await o_feed.flush()

        # Deribit persistent 503 outage writes rest_poll_failed gap events to MetadataDB
        async def fail_handler(_request: web.Request) -> web.Response:
            return web.Response(status=503, text="maintenance")

        app = web.Application()
        app.router.add_get("/api/v2/public/get_book_summary_by_currency", fail_handler)
        app.router.add_get("/api/v2/public/get_ticker", fail_handler)
        app.router.add_get("/api/v2/public/get_volatility_index_data", fail_handler)
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        port = site._server.sockets[0].getsockname()[1]

        try:
            d_cfg = DeribitContextConfig(
                base_url=f"http://127.0.0.1:{port}/api/v2",
                currencies=["BTC"],
                perp_instruments=["BTC-PERPETUAL"],
                poll_interval_seconds=0.05,
                min_backoff_seconds=0.01,
                max_backoff_seconds=0.02,
                max_retries=1,
            )
            async with aiohttp.ClientSession() as session:
                d_feed = DeribitContextFeed(config=d_cfg, session=session, db=db, writer=writer)
                task = asyncio.create_task(d_feed.run())
                await asyncio.sleep(0.12)
                d_feed.stop()
                await asyncio.wait_for(task, timeout=2.0)
        finally:
            await runner.cleanup()

        assert db.conn is not None
        async with db.conn.execute("SELECT feed, reason FROM gap_events") as cur:
            rows = {(r[0], r[1]) for r in await cur.fetchall()}
        assert ("oracle", "oracle_stale_timestamp") in rows
        assert ("deribit", "rest_poll_failed") in rows
    finally:
        if not writer_closed:
            await writer.close()
        await db.close()
