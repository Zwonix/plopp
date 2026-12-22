"""End-to-end integration & soak tests covering multi-asset BTC+ETH, longer-horizon discovery,
dual-symbol Binance streams, RecorderOrchestrator soak, compaction, backup/restore,
PointInTimeReader, MarketDataReplayer, and $25 shadow paper replay smoke.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import json
import sqlite3
import time
from pathlib import Path
from typing import Any

import aiohttp
import polars as pl
import pyarrow.parquet as pq
import pytest
import yaml
from aiohttp import web

from plopp.config import (
    AppConfig,
    BinanceConfig,
    CoinbaseConfig,
    DeribitConfig,
    KrakenConfig,
    OracleConfig,
    PolymarketConfig,
    StorageConfig,
    TelemetryConfig,
    effective_assets,
    effective_symbols,
    effective_timeframes,
    load_config,
)
from plopp.feeds.binance_spot import BinanceSpotFeed
from plopp.feeds.polymarket_discovery import (
    ActiveTokenMeta,
    PolymarketDiscovery,
    classify_longer_horizon_event,
)
from plopp.recorder import RecorderOrchestrator
from plopp.replay.replayer import MarketDataReplayer
from plopp.research.pit_reader import HoldoutAccessError, PointInTimeReader
from plopp.research.registry import ExperimentRegistry
from plopp.research.shadow import (
    SHADOW_MODE_HEADER,
    ShadowPaperConfig,
    run_shadow_paper,
)
from plopp.storage.backup import create_backup, verify_backup_archive
from plopp.storage.compaction import compact_closed_hours, compact_closed_partitions
from plopp.storage.metadata_db import MetadataDB
from plopp.storage.parquet_writer import ParquetBatchWriter
from plopp.telemetry.clock import ClockDriftSample, now_ns


def _iso_utc(ts_s: int) -> str:
    return dt.datetime.fromtimestamp(ts_s, tz=dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _make_gamma_event(
    *,
    slug: str,
    condition_id: str,
    token_ids: list[str],
    start_ts: int,
    end_ts: int,
    question: str,
    price_to_beat: float,
    closed: bool = False,
    resolution_status: str | None = None,
    outcome_prices: str = '["0.35", "0.65"]',
    final_price: float | None = None,
    outcomes: str = '["Up", "Down"]',
) -> dict[str, Any]:
    event_meta: dict[str, Any] = {"priceToBeat": price_to_beat}
    if final_price is not None:
        event_meta["finalPrice"] = final_price
    market: dict[str, Any] = {
        "id": f"mkt-{condition_id}",
        "conditionId": condition_id,
        "slug": slug,
        "question": question,
        "description": "Resolves via Chainlink Data Streams.",
        "resolutionSource": "https://data.chain.link/streams/btc-usd-twap-60s-streams",
        "eventStartTime": _iso_utc(start_ts),
        "endDate": _iso_utc(end_ts),
        "outcomes": outcomes,
        "outcomePrices": outcome_prices,
        "clobTokenIds": json.dumps(token_ids),
        "orderPriceMinTickSize": 0.01,
        "orderMinSize": 5,
        "feesEnabled": True,
        "feeType": "crypto_btc_5m_15m_fees",
        "takerBaseFee": 1000,
        "makerBaseFee": 0,
        "makerRebatesFeeShareBps": 2000,
        "feeSchedule": {
            "exponent": 1.0,
            "rate": 0.05,
            "takerOnly": True,
            "rebateRate": 0.2,
        },
        "closed": closed,
    }
    if resolution_status is not None:
        market["resolutionStatus"] = resolution_status
    return {
        "slug": slug,
        "title": question,
        "eventMetadata": event_meta,
        "markets": [market],
    }


def test_config_dormant_defaults_and_multi_asset_resolution(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Default config stays strictly btc + 15m + BTCUSDT while dormant M2 sections stay disabled."""
    repo_default = Path(__file__).resolve().parents[1] / "config" / "default.yaml"
    app_cfg = load_config(repo_default)

    assert effective_assets(app_cfg.polymarket) == ["btc"]
    assert effective_timeframes(app_cfg.polymarket) == [("15m", 900)]
    assert app_cfg.polymarket.enable_longer_horizon_discovery is False
    assert effective_symbols(app_cfg.binance) == ["BTCUSDT"]

    assert isinstance(app_cfg.coinbase, CoinbaseConfig) and app_cfg.coinbase.enabled is False
    assert isinstance(app_cfg.kraken, KrakenConfig) and app_cfg.kraken.enabled is False
    assert isinstance(app_cfg.oracle, OracleConfig) and app_cfg.oracle.enabled is False
    assert app_cfg.oracle.is_proxy is True
    assert isinstance(app_cfg.deribit, DeribitConfig) and app_cfg.deribit.enabled is False

    # Backward compatibility and explicit multi-asset / multi-symbol deduplication
    assert effective_assets(PolymarketConfig(asset="ETH")) == ["eth"]
    assert effective_assets(PolymarketConfig(assets=["BTC", "eth", "btc"])) == ["btc", "eth"]
    assert effective_symbols(BinanceConfig(symbol="ethusdt")) == ["ETHUSDT"]
    assert effective_symbols(BinanceConfig(symbols=["BTCUSDT", "ethusdt", "BTCUSDT"])) == [
        "BTCUSDT",
        "ETHUSDT",
    ]

    with pytest.raises(ValueError):
        PolymarketConfig(assets=[])
    with pytest.raises(ValueError):
        BinanceConfig(symbols=[])

    # YAML + blank env preservation across new nested dormant sections
    clean_dir = tmp_path / "cfg_test"
    clean_dir.mkdir()
    monkeypatch.chdir(clean_dir)
    yaml_path = clean_dir / "multi.yaml"
    yaml_path.write_text(
        yaml.safe_dump(
            {
                "polymarket": {
                    "assets": ["btc", "eth"],
                    "timeframes": ["15m", "5m"],
                    "enable_longer_horizon_discovery": True,
                },
                "binance": {"symbols": ["BTCUSDT", "ETHUSDT"]},
                "oracle": {"enabled": False, "is_proxy": True, "source_name": "chainlink_proxy"},
            }
        )
        + "\ncoinbase:\nkraken:\nderibit:\n",
        encoding="utf-8",
    )
    (clean_dir / ".env").write_text(
        'PLOPP_POLYMARKET__ASSETS=\nPLOPP_BINANCE__SYMBOLS="  "\nPLOPP_ORACLE__ENDPOINT_URL=""\n',
        encoding="utf-8",
    )
    monkeypatch.setenv("PLOPP_POLYMARKET__ASSETS", "")
    loaded = load_config(yaml_path)
    assert effective_assets(loaded.polymarket) == ["btc", "eth"]
    assert effective_timeframes(loaded.polymarket) == [("15m", 900), ("5m", 300)]
    assert loaded.polymarket.enable_longer_horizon_discovery is True
    assert effective_symbols(loaded.binance) == ["BTCUSDT", "ETHUSDT"]
    assert loaded.coinbase.enabled is False
    assert loaded.kraken.enabled is False
    assert loaded.oracle.enabled is False and loaded.oracle.is_proxy is True
    assert loaded.deribit.enabled is False


@pytest.mark.asyncio
async def test_multi_asset_btc_eth_discovery_and_longer_horizon(
    tmp_data_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify BTC+ETH x 5m+15m discovery without slug collisions + optional longer-horizon query."""
    fake_now = 1797374175.0
    monkeypatch.setattr("plopp.feeds.polymarket_discovery.time.time", lambda: fake_now)

    active_query_hits = 0
    events_by_slug: dict[str, dict[str, Any]] = {
        "btc-updown-15m-1797373800": _make_gamma_event(
            slug="btc-updown-15m-1797373800",
            condition_id="0xbtc15",
            token_ids=["btc_15m_up", "btc_15m_dn"],
            start_ts=1797373800,
            end_ts=1797374700,
            question="Bitcoin Up or Down 15m",
            price_to_beat=95000.0,
        ),
        "btc-updown-5m-1797374100": _make_gamma_event(
            slug="btc-updown-5m-1797374100",
            condition_id="0xbtc5",
            token_ids=["btc_5m_up", "btc_5m_dn"],
            start_ts=1797374100,
            end_ts=1797374400,
            question="Bitcoin Up or Down 5m",
            price_to_beat=95100.0,
        ),
        "eth-updown-15m-1797373800": _make_gamma_event(
            slug="eth-updown-15m-1797373800",
            condition_id="0xeth15",
            token_ids=["eth_15m_up", "eth_15m_dn"],
            start_ts=1797373800,
            end_ts=1797374700,
            question="Ethereum Up or Down 15m",
            price_to_beat=3200.0,
        ),
        "eth-updown-5m-1797374100": _make_gamma_event(
            slug="eth-updown-5m-1797374100",
            condition_id="0xeth5",
            token_ids=["eth_5m_up", "eth_5m_dn"],
            start_ts=1797374100,
            end_ts=1797374400,
            question="Ethereum Up or Down 5m",
            price_to_beat=3210.0,
        ),
    }

    longer_horizon_events: list[dict[str, Any]] = [
        _make_gamma_event(
            slug="bitcoin-up-or-down-december-22-3pm-et",
            condition_id="0xbtc1h",
            token_ids=["btc_1h_up", "btc_1h_dn"],
            start_ts=1797372000,
            end_ts=1797375600,
            question="Bitcoin Up or Down - December 22, 3PM ET",
            price_to_beat=95250.0,
        ),
        {
            "slug": "ethereum-above-strikes-dec-22",
            "title": "Ethereum price on December 22",
            "eventMetadata": {"priceToBeat": 3200.0},
            "markets": [
                {
                    "id": "m_eth_abv_3200",
                    "conditionId": "0xeth_abv_3200",
                    "slug": "ethereum-above-3200-on-december-22",
                    "question": "Ethereum above $3,200 on December 22?",
                    "description": "Range/above strike market",
                    "eventStartTime": _iso_utc(1797370000),
                    "endDate": _iso_utc(1797456400),
                    "outcomes": '["Yes", "No"]',
                    "outcomePrices": '["0.55", "0.45"]',
                    "clobTokenIds": '["eth_abv_3200_y", "eth_abv_3200_n"]',
                    "orderPriceMinTickSize": 0.01,
                    "closed": False,
                },
                {
                    "id": "m_eth_abv_3400",
                    "conditionId": "0xeth_abv_3400",
                    "slug": "ethereum-above-3400-on-december-22",
                    "question": "Ethereum above $3,400 on December 22?",
                    "description": "Range/above strike market",
                    "eventStartTime": _iso_utc(1797370000),
                    "endDate": _iso_utc(1797456400),
                    "outcomes": '["Yes", "No"]',
                    "outcomePrices": '["0.22", "0.78"]',
                    "clobTokenIds": '["eth_abv_3400_y", "eth_abv_3400_n"]',
                    "orderPriceMinTickSize": 0.01,
                    "closed": False,
                },
            ],
        },
        _make_gamma_event(
            slug="bitcoin-price-between-94000-and-96000-dec-22",
            condition_id="0xbtcrange",
            token_ids=["btc_rng_y", "btc_rng_n"],
            start_ts=1797370000,
            end_ts=1797456400,
            question="Bitcoin price between $94,000 and $96,000 on December 22?",
            price_to_beat=95000.0,
            outcomes='["Yes", "No"]',
        ),
        # Unrelated non-price market mentioning Ethereum/whether must NOT match
        _make_gamma_event(
            slug="will-ethereum-foundation-publish-roadmap-2026",
            condition_id="0xunrelated",
            token_ids=["unrel_y", "unrel_n"],
            start_ts=1797370000,
            end_ts=1797456400,
            question="Will Ethereum Foundation publish roadmap?",
            price_to_beat=1.0,
            outcomes='["Yes", "No"]',
        ),
    ]

    # Direct unit checks on longer-horizon classifier
    assert classify_longer_horizon_event(longer_horizon_events[0], allowed_assets={"btc", "eth"}) == ("btc", "1h")
    assert classify_longer_horizon_event(longer_horizon_events[2], allowed_assets={"btc", "eth"}) == ("btc", "1d")
    assert classify_longer_horizon_event(longer_horizon_events[3], allowed_assets={"btc", "eth"}) is None
    assert classify_longer_horizon_event(events_by_slug["btc-updown-5m-1797374100"], allowed_assets={"btc", "eth"}) is None

    async def gamma_handler(request: web.Request) -> web.Response:
        nonlocal active_query_hits
        slug = request.query.get("slug")
        if slug:
            ev = events_by_slug.get(slug)
            return web.json_response([ev] if ev is not None else [])
        active_query_hits += 1
        return web.json_response(longer_horizon_events)

    async def fee_handler(_request: web.Request) -> web.Response:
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
    writer = ParquetBatchWriter(
        tmp_data_dir / "raw",
        StorageConfig(batch_size=20, flush_interval_seconds=0.1),
    )
    writer.start()
    callbacks: list[dict[str, ActiveTokenMeta]] = []

    async def _on_tokens(tokens: dict[str, ActiveTokenMeta]) -> None:
        callbacks.append(tokens)

    try:
        async with aiohttp.ClientSession() as session:
            # 1. enable_longer_horizon_discovery=False -> zero active query, 4 short-horizon markets only
            cfg_short = PolymarketConfig(
                gamma_base_url=f"http://127.0.0.1:{port}",
                clob_base_url=f"http://127.0.0.1:{port}",
                assets=["btc", "eth"],
                timeframes=["15m", "5m"],
                enable_longer_horizon_discovery=False,
            )
            disc_short = PolymarketDiscovery(
                config=cfg_short,
                session=session,
                db=db,
                writer=writer,
                on_tokens_changed=_on_tokens,
            )
            await disc_short.discover_once()
            assert active_query_hits == 0
            assert set(disc_short.known_markets.keys()) == set(events_by_slug.keys())
            assert disc_short.known_markets["btc-updown-5m-1797374100"]["asset"] == "btc"
            assert disc_short.known_markets["btc-updown-5m-1797374100"]["timeframe"] == "5m"
            assert disc_short.known_markets["eth-updown-15m-1797373800"]["asset"] == "eth"
            assert disc_short.known_markets["eth-updown-15m-1797373800"]["timeframe"] == "15m"
            assert len(disc_short.active_tokens) == 8

            # 2. enable_longer_horizon_discovery=True -> adds BTC/ETH hourly/above-X/range markets cleanly
            cfg_lh = PolymarketConfig(
                gamma_base_url=f"http://127.0.0.1:{port}",
                clob_base_url=f"http://127.0.0.1:{port}",
                assets=["btc", "eth"],
                timeframes=["15m", "5m"],
                enable_longer_horizon_discovery=True,
            )
            disc_lh = PolymarketDiscovery(
                config=cfg_lh,
                session=session,
                db=db,
                writer=writer,
                on_tokens_changed=_on_tokens,
            )
            await disc_lh.discover_once()
            assert active_query_hits == 1
            expected_lh_slugs = {
                "bitcoin-up-or-down-december-22-3pm-et",
                "ethereum-above-3200-on-december-22",
                "ethereum-above-3400-on-december-22",
                "bitcoin-price-between-94000-and-96000-dec-22",
            }
            assert expected_lh_slugs.issubset(disc_lh.known_markets.keys())
            assert "will-ethereum-foundation-publish-roadmap-2026" not in disc_lh.known_markets
            assert disc_lh.known_markets["bitcoin-up-or-down-december-22-3pm-et"]["timeframe"] == "1h"
            assert disc_lh.known_markets["ethereum-above-3200-on-december-22"]["asset"] == "eth"
            assert disc_lh.known_markets["ethereum-above-3200-on-december-22"]["timeframe"] == "1d"
            assert len(disc_lh.active_tokens) == 16  # 8 short-horizon + 8 longer-horizon tokens
    finally:
        await writer.close()
        await db.close()
        await runner.cleanup()


@pytest.mark.asyncio
async def test_binance_dual_symbol_isolated_orderbook_sync_and_gaps(tmp_data_dir: Path) -> None:
    """Verify combined WS stream, per-symbol REST sync, isolated sequence gaps, and aggTrade IDs."""
    ws_paths: list[str] = []
    rest_calls: dict[str, int] = {"BTCUSDT": 0, "ETHUSDT": 0}
    trigger_eth_gap = asyncio.Event()

    async def ws_handler(request: web.Request) -> web.WebSocketResponse:
        ws_paths.append(request.path_qs)
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        # Initial buffered depth updates for both BTCUSDT and ETHUSDT
        await ws.send_str(
            json.dumps(
                {
                    "stream": "btcusdt@depth@100ms",
                    "data": {
                        "e": "depthUpdate",
                        "E": 1000,
                        "s": "BTCUSDT",
                        "U": 101,
                        "u": 102,
                        "b": [["95000.0", "1.5"]],
                        "a": [["95002.0", "1.5"]],
                    },
                }
            )
        )
        await ws.send_str(
            json.dumps(
                {
                    "stream": "ethusdt@depth@100ms",
                    "data": {
                        "e": "depthUpdate",
                        "E": 1001,
                        "s": "ETHUSDT",
                        "U": 51,
                        "u": 52,
                        "b": [["3200.0", "4.0"]],
                        "a": [["3202.0", "4.0"]],
                    },
                }
            )
        )
        # Distinct aggTrade IDs per symbol must never false-trigger trade_id_gap
        await ws.send_str(
            json.dumps(
                {
                    "stream": "btcusdt@aggTrade",
                    "data": {
                        "e": "aggTrade",
                        "E": 1005,
                        "s": "BTCUSDT",
                        "a": 5000,
                        "p": "95001.0",
                        "q": "0.25",
                        "f": 10,
                        "l": 10,
                        "T": 1005,
                        "m": False,
                    },
                }
            )
        )
        await ws.send_str(
            json.dumps(
                {
                    "stream": "ethusdt@aggTrade",
                    "data": {
                        "e": "aggTrade",
                        "E": 1006,
                        "s": "ETHUSDT",
                        "a": 10,
                        "p": "3201.0",
                        "q": "1.0",
                        "f": 1,
                        "l": 1,
                        "T": 1006,
                        "m": True,
                    },
                }
            )
        )
        await trigger_eth_gap.wait()
        # Inject sequence gap ONLY on ETHUSDT (expected 53, actual 70); BTCUSDT keeps contiguous U=103
        await ws.send_str(
            json.dumps(
                {
                    "stream": "ethusdt@depth@100ms",
                    "data": {
                        "e": "depthUpdate",
                        "E": 1200,
                        "s": "ETHUSDT",
                        "U": 70,
                        "u": 71,
                        "b": [["3205.0", "2.0"]],
                        "a": [],
                    },
                }
            )
        )
        await ws.send_str(
            json.dumps(
                {
                    "stream": "btcusdt@depth@100ms",
                    "data": {
                        "e": "depthUpdate",
                        "E": 1201,
                        "s": "BTCUSDT",
                        "U": 103,
                        "u": 103,
                        "b": [["95000.5", "2.0"]],
                        "a": [],
                    },
                }
            )
        )
        await asyncio.sleep(0.5)
        return ws

    async def depth_handler(request: web.Request) -> web.Response:
        sym = request.query.get("symbol", "").upper()
        rest_calls[sym] = rest_calls.get(sym, 0) + 1
        if sym == "BTCUSDT":
            return web.json_response(
                {
                    "lastUpdateId": 101,
                    "bids": [["94999.0", "3.0"]],
                    "asks": [["95002.0", "3.0"]],
                }
            )
        if rest_calls[sym] == 1:
            return web.json_response(
                {
                    "lastUpdateId": 51,
                    "bids": [["3199.0", "5.0"]],
                    "asks": [["3202.0", "5.0"]],
                }
            )
        return web.json_response(
            {
                "lastUpdateId": 70,
                "bids": [["3205.0", "2.0"]],
                "asks": [["3206.0", "2.0"]],
            }
        )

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
    writer = ParquetBatchWriter(
        tmp_data_dir / "raw",
        StorageConfig(batch_size=50, flush_interval_seconds=0.1),
    )
    writer.start()

    try:
        cfg = BinanceConfig(
            ws_base_url=f"ws://127.0.0.1:{port}",
            rest_base_url=f"http://127.0.0.1:{port}",
            symbols=["BTCUSDT", "ETHUSDT"],
            heartbeat_timeout_seconds=2.0,
            snapshot_emit_interval_seconds=5.0,
        )
        async with aiohttp.ClientSession() as session:
            feed = BinanceSpotFeed(config=cfg, session=session, db=db, writer=writer)
            assert (
                feed._ws_url()
                == f"ws://127.0.0.1:{port}/stream?streams=btcusdt@depth@100ms/btcusdt@aggTrade/ethusdt@depth@100ms/ethusdt@aggTrade"
            )
            task = asyncio.create_task(feed.run())
            deadline = asyncio.get_running_loop().time() + 4.0
            while (
                not (feed.orderbooks["BTCUSDT"].synced and feed.orderbooks["ETHUSDT"].synced)
                and asyncio.get_running_loop().time() < deadline
            ):
                await asyncio.sleep(0.02)

            assert feed.orderbooks["BTCUSDT"].synced is True
            assert feed.orderbooks["ETHUSDT"].synced is True
            assert feed.stats.gap_count == 0
            assert feed.orderbooks["BTCUSDT"].book.best_bid() == 95000.0
            assert feed.orderbooks["ETHUSDT"].book.best_bid() == 3200.0

            # Trigger ETHUSDT sequence gap and verify isolated resync
            trigger_eth_gap.set()
            deadline2 = asyncio.get_running_loop().time() + 4.0
            while (
                not (
                    feed.orderbooks["ETHUSDT"].synced
                    and feed.orderbooks["ETHUSDT"].last_update_id >= 71
                    and feed.orderbooks["BTCUSDT"].last_update_id >= 103
                )
                and asyncio.get_running_loop().time() < deadline2
            ):
                await asyncio.sleep(0.02)

            assert feed.orderbooks["BTCUSDT"].synced is True
            assert feed.orderbooks["BTCUSDT"].book.best_bid() == 95000.5
            assert feed.orderbooks["ETHUSDT"].synced is True
            assert feed.orderbooks["ETHUSDT"].last_update_id >= 71
            assert feed.stats.gap_count == 1  # only the injected ETHUSDT sequence gap
            feed._emit_periodic_snapshot()

            feed.stop()
            await asyncio.wait_for(task, timeout=2.0)

        await writer.close()
        df_snaps = pl.read_parquet(
            str(tmp_data_dir / "raw" / "source=binance" / "table=binance_book_snapshots" / "**" / "*.parquet")
        )
        assert set(df_snaps["symbol"].to_list()) == {"BTCUSDT", "ETHUSDT"}
        assert ws_paths and "ethusdt@depth@100ms" in ws_paths[0]
    finally:
        await writer.close()
        await db.close()
        await runner.cleanup()


def _build_e2e_mock_app(
    *,
    markets_by_slug: dict[str, dict[str, Any]],
    tokens_by_id: dict[str, dict[str, Any]],
    binance_books: dict[str, dict[str, Any]],
    state: dict[str, Any],
) -> web.Application:
    """Build local aiohttp mock server for Gamma, CLOB WS/REST, and Binance WS/REST."""

    async def gamma_events(request: web.Request) -> web.Response:
        slug = request.query.get("slug")
        if slug:
            if state.get("resolved"):
                ev = state["resolved_events"].get(slug) or markets_by_slug.get(slug)
            else:
                ev = markets_by_slug.get(slug)
            return web.json_response([ev] if ev is not None else [])
        return web.json_response([])

    async def clob_time(_request: web.Request) -> web.Response:
        return web.json_response({"epoch": int(time.time())})

    async def clob_fee_rate(_request: web.Request) -> web.Response:
        return web.json_response({"base_fee": 1000})

    async def clob_book(request: web.Request) -> web.Response:
        tid = request.query.get("token_id", "")
        spec = tokens_by_id.get(tid, {"bb": "0.50", "ba": "0.52"})
        return web.json_response(
            {
                "bids": [{"price": spec["bb"], "size": "200"}],
                "asks": [{"price": spec["ba"], "size": "200"}],
                "timestamp": "1000",
                "hash": f"h-{tid}",
            }
        )

    async def clob_ws(request: web.Request) -> web.WebSocketResponse:
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        sent_tokens: set[str] = set()

        async def _emit_for_tokens(token_ids: list[str]) -> None:
            for idx, tid in enumerate(token_ids):
                if tid in sent_tokens:
                    continue
                sent_tokens.add(tid)
                spec = tokens_by_id.get(tid, {"bb": "0.50", "ba": "0.52", "lower_bid": "0.49"})
                ex_ms = 1100 + idx
                await ws.send_str(
                    json.dumps(
                        {
                            "event_type": "book",
                            "asset_id": tid,
                            "timestamp": str(ex_ms),
                            "hash": f"h-ws-{tid}",
                            "bids": [{"price": spec["bb"], "size": "200"}],
                            "asks": [{"price": spec["ba"], "size": "200"}],
                        }
                    )
                )
                await ws.send_str(
                    json.dumps(
                        {
                            "event_type": "price_change",
                            "timestamp": str(ex_ms + 10),
                            "price_changes": [
                                {
                                    "asset_id": tid,
                                    "side": "BUY",
                                    "price": spec["lower_bid"],
                                    "size": "80",
                                    "best_bid": spec["bb"],
                                    "best_ask": spec["ba"],
                                    "hash": f"h-delta-{tid}",
                                }
                            ],
                        }
                    )
                )
                await ws.send_str(
                    json.dumps(
                        {
                            "event_type": "best_bid_ask",
                            "asset_id": tid,
                            "timestamp": str(ex_ms + 15),
                            "best_bid": spec["bb"],
                            "best_ask": spec["ba"],
                            "spread": f"{float(spec['ba']) - float(spec['bb']):.2f}",
                        }
                    )
                )
                await ws.send_str(
                    json.dumps(
                        {
                            "event_type": "last_trade_price",
                            "asset_id": tid,
                            "timestamp": str(ex_ms + 20),
                            "side": "BUY",
                            "price": spec["ba"],
                            "size": "15",
                            "fee_rate_bps": "100",
                        }
                    )
                )

        try:
            async for msg in ws:
                if msg.type != aiohttp.WSMsgType.TEXT:
                    continue
                if msg.data == "PING":
                    await ws.send_str("PONG")
                    continue
                payload = json.loads(msg.data)
                if isinstance(payload, dict) and payload.get("assets_ids"):
                    op = payload.get("operation")
                    if op in (None, "subscribe"):
                        await _emit_for_tokens([str(x) for x in payload["assets_ids"]])
        except asyncio.CancelledError:
            pass
        return ws

    async def binance_time(_request: web.Request) -> web.Response:
        return web.json_response({"serverTime": int(time.time() * 1000)})

    async def binance_depth(request: web.Request) -> web.Response:
        sym = request.query.get("symbol", "BTCUSDT").upper()
        spec = binance_books[sym]
        return web.json_response(
            {
                "lastUpdateId": 101,
                "bids": [[spec["bid"], "2.5"]],
                "asks": [[spec["ask"], "2.5"]],
            }
        )

    async def binance_ws(request: web.Request) -> web.WebSocketResponse:
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        syms = list(binance_books.keys())
        for sym in syms:
            spec = binance_books[sym]
            await ws.send_str(
                json.dumps(
                    {
                        "stream": f"{sym.lower()}@depth@100ms",
                        "data": {
                            "e": "depthUpdate",
                            "E": 1000,
                            "s": sym,
                            "U": 101,
                            "u": 102,
                            "b": [[spec["bid"], "3.0"]],
                            "a": [[spec["ask"], "3.0"]],
                        },
                    }
                )
            )
        await asyncio.sleep(0.25)
        for seq_idx in range(3):
            uid = 103 + seq_idx
            for sym in syms:
                spec = binance_books[sym]
                await ws.send_str(
                    json.dumps(
                        {
                            "stream": f"{sym.lower()}@depth@100ms",
                            "data": {
                                "e": "depthUpdate",
                                "E": 1100 + seq_idx * 50,
                                "s": sym,
                                "U": uid,
                                "u": uid,
                                "b": [[spec["bid"], str(3.0 + seq_idx)]],
                                "a": [],
                            },
                        }
                    )
                )
                await ws.send_str(
                    json.dumps(
                        {
                            "stream": f"{sym.lower()}@aggTrade",
                            "data": {
                                "e": "aggTrade",
                                "E": 1100 + seq_idx * 50,
                                "s": sym,
                                "a": 1 + seq_idx,
                                "p": spec["trade_px"],
                                "q": "0.5",
                                "f": 1 + seq_idx,
                                "l": 1 + seq_idx,
                                "T": 1100 + seq_idx * 50,
                                "m": False,
                            },
                        }
                    )
                )
            await asyncio.sleep(0.15)
        try:
            async for _ in ws:
                pass
        except asyncio.CancelledError:
            pass
        return ws

    app = web.Application()
    app.router.add_get("/events", gamma_events)
    app.router.add_get("/time", clob_time)
    app.router.add_get("/fee-rate", clob_fee_rate)
    app.router.add_get("/book", clob_book)
    app.router.add_get("/ws/market", clob_ws)
    app.router.add_get("/api/v3/time", binance_time)
    app.router.add_get("/api/v3/depth", binance_depth)
    app.router.add_get("/stream", binance_ws)
    return app


def _count_parquet_rows(raw_dir: Path) -> tuple[int, dict[str, int]]:
    total = 0
    by_table: dict[str, int] = {}
    for table_dir in sorted(raw_dir.glob("source=*/table=*")):
        table_name = table_dir.name.split("=", 1)[-1]
        rows = 0
        for pf_path in table_dir.rglob("*.parquet"):
            rows += int(pq.read_metadata(pf_path).num_rows)
        by_table[table_name] = rows
        total += rows
    return total, by_table


@pytest.mark.asyncio
async def test_e2e_full_soak_compact_backup_pit_replayer_and_shadow_paper(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Full pipeline soak: RecorderOrchestrator -> Parquet/SQLite -> hour/day compaction ->
    backup/verify -> PointInTimeReader -> MarketDataReplayer -> $25 run_shadow_paper replay smoke.
    """
    now_s = int(time.time())
    cur_start = (now_s // 900) * 900
    target_start = cur_start if (cur_start + 900 - now_s) >= 25 else (cur_start + 900)
    target_end = target_start + 900
    slug = f"btc-updown-15m-{target_start}"

    markets_by_slug = {
        slug: _make_gamma_event(
            slug=slug,
            condition_id="0xe2e_btc_15m",
            token_ids=["tok_e2e_up", "tok_e2e_dn"],
            start_ts=target_start,
            end_ts=target_end,
            question=f"Bitcoin Up or Down ({slug})?",
            price_to_beat=95000.0,
        )
    }
    resolved_events = {
        slug: _make_gamma_event(
            slug=slug,
            condition_id="0xe2e_btc_15m",
            token_ids=["tok_e2e_up", "tok_e2e_dn"],
            start_ts=target_start,
            end_ts=target_end,
            question=f"Bitcoin Up or Down ({slug})?",
            price_to_beat=95000.0,
            closed=True,
            resolution_status="resolved",
            outcome_prices='["1", "0"]',
            final_price=95800.0,
        )
    }
    tokens_by_id = {
        "tok_e2e_up": {"bb": "0.34", "ba": "0.36", "lower_bid": "0.33"},
        "tok_e2e_dn": {"bb": "0.64", "ba": "0.66", "lower_bid": "0.63"},
    }
    binance_books = {
        "BTCUSDT": {"bid": "95799.0", "ask": "95801.0", "trade_px": "95800.0"},
    }
    server_state: dict[str, Any] = {"resolved": False, "resolved_events": resolved_events}
    app = _build_e2e_mock_app(
        markets_by_slug=markets_by_slug,
        tokens_by_id=tokens_by_id,
        binance_books=binance_books,
        state=server_state,
    )
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_http = f"http://127.0.0.1:{port}"
    base_ws = f"ws://127.0.0.1:{port}"

    async def _mock_drift(_ntp: str = "pool.ntp.org") -> ClockDriftSample:
        t_ns, m_ns = now_ns()
        return ClockDriftSample(t_ns, m_ns, "mock_ntp", 0.4)

    monkeypatch.setattr("plopp.recorder.probe_clock_drift", _mock_drift)

    data_dir = tmp_path / "data"
    raw_dir = data_dir / "raw"
    meta_db = data_dir / "metadata.sqlite"
    backup_dir = tmp_path / "backups"
    research_dir = tmp_path / "research_out"

    cfg = AppConfig(
        region="e2e-test",
        data_dir=data_dir,
        backup_dir=backup_dir,
        metadata_db_path=meta_db,
        polymarket=PolymarketConfig(
            gamma_base_url=base_http,
            clob_base_url=base_http,
            clob_ws_url=f"{base_ws}/ws/market",
            asset="btc",
            timeframe="15m",
            discovery_poll_seconds=0.3,
            pre_subscribe_lead_seconds=900.0,
            post_expiry_grace_seconds=90.0,
            resolution_poll_seconds=0.5,
            ping_interval_seconds=5.0,
            heartbeat_timeout_seconds=10.0,
            data_stall_timeout_seconds=15.0,
            book_resync_interval_seconds=30.0,
        ),
        binance=BinanceConfig(
            rest_base_url=base_http,
            ws_base_url=base_ws,
            symbol="BTCUSDT",
            snapshot_emit_interval_seconds=0.2,
            heartbeat_timeout_seconds=10.0,
        ),
        storage=StorageConfig(batch_size=2, flush_interval_seconds=0.08),
        telemetry=TelemetryConfig(
            clock_drift_poll_seconds=0.3,
            latency_probe_interval_seconds=0.3,
            disk_poll_seconds=0.3,
        ),
    )

    try:
        # 1. Run RecorderOrchestrator short soak
        orch = RecorderOrchestrator(cfg, duration_seconds=1.5, enable_dashboard=False)
        await orch.run()
        soak_done_s = int(time.time())

        # 2. Simulate window expiry & Gamma resolution poll via PolymarketDiscovery
        server_state["resolved"] = True
        monkeypatch.setattr("plopp.feeds.polymarket_discovery.time.time", lambda: float(target_end + 5))
        db = MetadataDB(meta_db)
        await db.connect()
        writer = ParquetBatchWriter(raw_dir, cfg.storage)
        writer.start()

        async def _noop_tokens(_tokens: dict[str, ActiveTokenMeta]) -> None:
            return None

        async with aiohttp.ClientSession() as session:
            disc = PolymarketDiscovery(
                config=cfg.polymarket,
                session=session,
                db=db,
                writer=writer,
                on_tokens_changed=_noop_tokens,
            )
            await disc.bootstrap_unresolved_from_db()
            await disc.discover_once()
        await writer.close()
        await db.close()

        # Verify SQLite metadata populated cleanly
        conn = sqlite3.connect(str(meta_db))
        conn.row_factory = sqlite3.Row
        try:
            mkt_row = conn.execute("SELECT * FROM markets WHERE slug = ?", (slug,)).fetchone()
            assert mkt_row is not None
            assert mkt_row["winning_outcome"] == "Up"
            assert mkt_row["price_to_beat"] == 95000.0
            assert conn.execute("SELECT COUNT(*) FROM fee_snapshots").fetchone()[0] >= 1
            assert conn.execute("SELECT COUNT(*) FROM recorder_runs WHERE clean_shutdown = 1").fetchone()[0] == 1
            assert conn.execute("SELECT COUNT(*) FROM feed_heartbeats").fetchone()[0] == 2
            assert conn.execute("SELECT COUNT(*) FROM gap_events").fetchone()[0] == 0
        finally:
            conn.close()

        rows_before, table_counts_before = _count_parquet_rows(raw_dir)
        assert rows_before > 0
        for req_tbl in (
            "polymarket_book_snapshots",
            "polymarket_book_deltas",
            "polymarket_trades",
            "polymarket_best_bid_ask",
            "polymarket_lifecycle",
            "binance_book_snapshots",
            "binance_book_deltas",
            "binance_trades",
            "system_telemetry",
        ):
            assert table_counts_before.get(req_tbl, 0) >= 1

        # 3. Lossless compaction: compact_closed_hours + compact_closed_partitions
        date_dirs = sorted(raw_dir.glob("source=*/table=*/date=*"))
        soak_date = date_dirs[0].name.split("=", 1)[-1]
        now_utc = dt.datetime.now(dt.UTC)
        if now_utc.hour < 23:
            hr_now = dt.datetime.fromisoformat(f"{soak_date}T23:59:00+00:00")
            hr_res = compact_closed_hours(
                raw_dir, target_date=soak_date, min_age_seconds=0.0, now_utc=hr_now
            )
            assert any(r.status == "compacted" for r in hr_res)

        day_res = compact_closed_partitions(
            raw_dir,
            target_date=soak_date,
            min_age_seconds=0.0,
            allow_today=True,
        )
        assert day_res
        rows_after, table_counts_after = _count_parquet_rows(raw_dir)
        assert rows_after == rows_before
        assert table_counts_after == table_counts_before

        # 4. Create & verify backup archive
        exp_db = research_dir / "experiments.sqlite"
        reg = ExperimentRegistry(exp_db)
        reg.close()
        archive_path = create_backup(
            raw_dir=raw_dir,
            metadata_db_path=meta_db,
            backup_dir=backup_dir,
            experiments_db_path=exp_db,
            target_date=soak_date,
            compact_before_backup=False,
        )
        restore = verify_backup_archive(archive_path, check_parquet=True)
        assert restore.ok is True
        assert restore.metadata_present is True
        assert restore.sqlite_integrity_ok is True
        assert restore.experiments_present is True
        assert restore.experiments_integrity_ok is True
        assert restore.markets_count >= 1
        assert restore.parquet_files_corrupted == 0
        assert restore.parquet_rows_verified == rows_before

        # 5. PointInTimeReader with freeze_ts_ns + holdout guard
        freeze_ts_ns = (target_end + 60) * 1_000_000_000
        reg_pit = ExperimentRegistry(exp_db)
        try:
            reader = PointInTimeReader(
                raw_dir=raw_dir,
                metadata_db_path=meta_db,
                cache_dir=research_dir / "cache",
                registry=reg_pit,
                freeze_ts_ns=freeze_ts_ns,
            )
            df_bin = reader.load_table(
                source="binance",
                table="binance_book_snapshots",
                end_ts_ns=freeze_ts_ns,
                caller="e2e_soak",
            )
            assert df_bin.height >= 2
            meta_pit = reader.load_metadata(end_ts_ns=freeze_ts_ns, caller="e2e_soak")
            assert len(meta_pit["markets"]) == 1
            assert meta_pit["markets"][0]["winning_outcome"] == "Up"

            with pytest.raises(HoldoutAccessError):
                reader.load_table(
                    source="binance",
                    table="binance_book_snapshots",
                    end_ts_ns=freeze_ts_ns + 1_000_000_000,
                    caller="e2e_soak_holdout_check",
                )
        finally:
            reg_pit.close()

        # 6. MarketDataReplayer chronological stream
        replayer = MarketDataReplayer(raw_dir, date_filter=soak_date, skip_corrupted=False)
        replayed = [ev async for ev in replayer.stream(speed=0.0)]
        assert len(replayed) == rows_before
        assert all(
            replayed[i].recv_ts_ns <= replayed[i + 1].recv_ts_ns
            for i in range(len(replayed) - 1)
        )

        # 7. $25 Read-Only Shadow Paper Replay Smoke (decision 2s after soak finish so snapshots stay fresh < 10s)
        dec_offset_s = max(5.0, float(target_end - (soak_done_s + 2)))
        shadow_cfg = ShadowPaperConfig(
            initial_bankroll_usd=25.0,
            strategy_name="naive_phi",
            decision_offset_from_end_s=dec_offset_s,
            default_rtt_ms=0.0,
            db_path=research_dir / "shadow_paper.sqlite",
            report_path=research_dir / "shadow_report.json",
        )
        shadow_report = await run_shadow_paper(
            shadow_cfg,
            replay_smoke=True,
            raw_dir=raw_dir,
            metadata_db=meta_db,
            cache_dir=research_dir / "cache",
            freeze_ts_ns=freeze_ts_ns,
        )
        assert shadow_report["mode_header"] == SHADOW_MODE_HEADER
        assert shadow_report["initial_bankroll_usd"] == 25.0
        assert shadow_report["n_decisions"] == 1
        assert shadow_report["n_trades"] == 1
        assert shadow_report["n_settled"] == 1
        assert shadow_report["realized_pnl_usd"] > 0.0
        assert shadow_report["final_equity_usd"] > 25.0
        assert (research_dir / "shadow_paper.sqlite").is_file()
        assert (research_dir / "shadow_report.json").is_file()
    finally:
        await runner.cleanup()


@pytest.mark.asyncio
async def test_e2e_multi_asset_btc_eth_soak_compaction_backup_and_replayer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Multi-asset BTC+ETH (5m+15m) + dual-symbol Binance (BTCUSDT+ETHUSDT) E2E soak pipeline."""
    now_s = int(time.time())
    s15 = (now_s // 900) * 900
    s5 = (now_s // 300) * 300

    markets_by_slug = {
        f"btc-updown-15m-{s15}": _make_gamma_event(
            slug=f"btc-updown-15m-{s15}",
            condition_id="0xma_btc15",
            token_ids=["ma_btc15_u", "ma_btc15_d"],
            start_ts=s15,
            end_ts=s15 + 900,
            question="BTC 15m",
            price_to_beat=95000.0,
        ),
        f"btc-updown-5m-{s5}": _make_gamma_event(
            slug=f"btc-updown-5m-{s5}",
            condition_id="0xma_btc5",
            token_ids=["ma_btc5_u", "ma_btc5_d"],
            start_ts=s5,
            end_ts=s5 + 300,
            question="BTC 5m",
            price_to_beat=95050.0,
        ),
        f"eth-updown-15m-{s15}": _make_gamma_event(
            slug=f"eth-updown-15m-{s15}",
            condition_id="0xma_eth15",
            token_ids=["ma_eth15_u", "ma_eth15_d"],
            start_ts=s15,
            end_ts=s15 + 900,
            question="ETH 15m",
            price_to_beat=3200.0,
        ),
        f"eth-updown-5m-{s5}": _make_gamma_event(
            slug=f"eth-updown-5m-{s5}",
            condition_id="0xma_eth5",
            token_ids=["ma_eth5_u", "ma_eth5_d"],
            start_ts=s5,
            end_ts=s5 + 300,
            question="ETH 5m",
            price_to_beat=3205.0,
        ),
    }
    tokens_by_id = {
        tid: {"bb": "0.48", "ba": "0.50", "lower_bid": "0.47"}
        for ev in markets_by_slug.values()
        for tid in json.loads(ev["markets"][0]["clobTokenIds"])
    }
    binance_books = {
        "BTCUSDT": {"bid": "95000.0", "ask": "95002.0", "trade_px": "95001.0"},
        "ETHUSDT": {"bid": "3200.0", "ask": "3202.0", "trade_px": "3201.0"},
    }
    app = _build_e2e_mock_app(
        markets_by_slug=markets_by_slug,
        tokens_by_id=tokens_by_id,
        binance_books=binance_books,
        state={"resolved": False, "resolved_events": {}},
    )
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_http = f"http://127.0.0.1:{port}"
    base_ws = f"ws://127.0.0.1:{port}"

    async def _mock_drift(_ntp: str = "pool.ntp.org") -> ClockDriftSample:
        t_ns, m_ns = now_ns()
        return ClockDriftSample(t_ns, m_ns, "mock_ntp", 0.3)

    monkeypatch.setattr("plopp.recorder.probe_clock_drift", _mock_drift)

    data_dir = tmp_path / "ma_data"
    raw_dir = data_dir / "raw"
    meta_db = data_dir / "metadata.sqlite"
    backup_dir = tmp_path / "ma_backups"

    cfg = AppConfig(
        region="e2e-multi-asset",
        data_dir=data_dir,
        backup_dir=backup_dir,
        metadata_db_path=meta_db,
        polymarket=PolymarketConfig(
            gamma_base_url=base_http,
            clob_base_url=base_http,
            clob_ws_url=f"{base_ws}/ws/market",
            assets=["btc", "eth"],
            timeframes=["15m", "5m"],
            discovery_poll_seconds=0.3,
            pre_subscribe_lead_seconds=0.0,
            ping_interval_seconds=5.0,
            heartbeat_timeout_seconds=10.0,
            data_stall_timeout_seconds=15.0,
            book_resync_interval_seconds=30.0,
        ),
        binance=BinanceConfig(
            rest_base_url=base_http,
            ws_base_url=base_ws,
            symbols=["BTCUSDT", "ETHUSDT"],
            snapshot_emit_interval_seconds=0.2,
            heartbeat_timeout_seconds=10.0,
        ),
        storage=StorageConfig(batch_size=4, flush_interval_seconds=0.1),
        telemetry=TelemetryConfig(
            clock_drift_poll_seconds=0.4,
            latency_probe_interval_seconds=0.4,
            disk_poll_seconds=0.4,
        ),
    )

    try:
        orch = RecorderOrchestrator(cfg, duration_seconds=1.5, enable_dashboard=False)
        await orch.run()

        conn = sqlite3.connect(str(meta_db))
        conn.row_factory = sqlite3.Row
        try:
            mkts = [dict(r) for r in conn.execute("SELECT slug, asset, timeframe FROM markets").fetchall()]
            assert {(m["asset"], m["timeframe"]) for m in mkts} == {
                ("btc", "15m"),
                ("btc", "5m"),
                ("eth", "15m"),
                ("eth", "5m"),
            }
            assert conn.execute("SELECT COUNT(*) FROM gap_events").fetchone()[0] == 0
        finally:
            conn.close()

        rows_before, _ = _count_parquet_rows(raw_dir)
        soak_date = min(raw_dir.glob("source=*/table=*/date=*")).name.split("=", 1)[-1]
        compact_closed_partitions(
            raw_dir, target_date=soak_date, min_age_seconds=0.0, allow_today=True
        )
        rows_after, _ = _count_parquet_rows(raw_dir)
        assert rows_after == rows_before

        archive = create_backup(
            raw_dir=raw_dir,
            metadata_db_path=meta_db,
            backup_dir=backup_dir,
            target_date=soak_date,
            compact_before_backup=False,
        )
        restore = verify_backup_archive(archive, check_parquet=True)
        assert restore.ok is True
        assert restore.markets_count == 4
        assert restore.parquet_rows_verified == rows_before

        # PointInTimeReader can filter cleanly by asset/symbol across multi-asset store
        freeze_ts_ns = int(time.time_ns()) + 10_000_000_000
        reader = PointInTimeReader(
            raw_dir=raw_dir,
            metadata_db_path=meta_db,
            cache_dir=tmp_path / "ma_cache",
            freeze_ts_ns=freeze_ts_ns,
        )
        df_bin_all = reader.load_table(
            source="binance",
            table="binance_book_snapshots",
            end_ts_ns=freeze_ts_ns,
        )
        assert set(df_bin_all["symbol"].to_list()) == {"BTCUSDT", "ETHUSDT"}

        df_poly_snaps = reader.load_table(
            source="polymarket",
            table="polymarket_book_snapshots",
            end_ts_ns=freeze_ts_ns,
        )
        assert set(markets_by_slug.keys()).issubset(set(df_poly_snaps["market_slug"].to_list()))

        replayer = MarketDataReplayer(raw_dir, date_filter=soak_date, skip_corrupted=False)
        replayed = [ev async for ev in replayer.stream(speed=0.0)]
        assert len(replayed) == rows_before
        assert all(
            replayed[i].recv_ts_ns <= replayed[i + 1].recv_ts_ns
            for i in range(len(replayed) - 1)
        )
    finally:
        await runner.cleanup()
