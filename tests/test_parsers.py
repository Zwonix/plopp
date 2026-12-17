"""Unit tests for Gamma API, Polymarket CLOB WS, and Binance parsers."""

import json

import aiohttp
import pytest

from plopp.config import PolymarketConfig, StorageConfig
from plopp.feeds.binance_spot import parse_binance_agg_trade, parse_binance_depth_update
from plopp.feeds.polymarket_clob import normalize_ws_payload
from plopp.feeds.polymarket_discovery import (
    PolymarketDiscovery,
    compute_window_slugs,
    parse_gamma_event,
)
from plopp.storage.metadata_db import MetadataDB
from plopp.storage.parquet_writer import ParquetBatchWriter


def test_compute_window_slugs_deterministic():
    slugs = compute_window_slugs(now_s=1797374175, asset="btc", timeframe="15m", interval_seconds=900)
    assert slugs == [
        (1797372900, "btc-updown-15m-1797372900"),
        (1797373800, "btc-updown-15m-1797373800"),
        (1797374700, "btc-updown-15m-1797374700"),
    ]

    slugs_no_next = compute_window_slugs(
        now_s=1797374175, asset="btc", timeframe="15m", interval_seconds=900, include_next=False
    )
    assert len(slugs_no_next) == 2


def test_parse_gamma_event_active_and_resolved():
    raw_event = {
        "slug": "btc-updown-15m-1797372900",
        "title": "Bitcoin Up or Down",
        "eventMetadata": {"priceToBeat": 45134.21, "finalPrice": 45270.11},
        "markets": [
            {
                "id": "7826660",
                "conditionId": "0xabc123",
                "slug": "btc-updown-15m-1797372900",
                "question": "Bitcoin Up or Down?",
                "description": "Resolves to Up if TWAP >= start.",
                "resolutionSource": "https://data.chain.link/streams/btc-usd-twap-60s-streams",
                "eventStartTime": "2026-12-15T22:15:00Z",
                "endDate": "2026-12-15T22:30:00Z",
                "outcomes": '["Up", "Down"]',
                "outcomePrices": '["1", "0"]',
                "clobTokenIds": '["111", "222"]',
                "orderPriceMinTickSize": 0.01,
                "orderMinSize": 5,
                "feesEnabled": True,
                "feeType": "crypto_btc_5m_15m_fees",
                "takerBaseFee": 1000,
                "makerBaseFee": 1000,
                "makerRebatesFeeShareBps": 10000,
                "feeSchedule": {"exponent": 1, "rate": 0.05, "takerOnly": True, "rebateRate": 0.2},
                "closed": True,
                "resolutionStatus": "resolved",
            }
        ],
    }

    parsed = parse_gamma_event(raw_event, asset="btc", timeframe="15m", recv_ts_ns=123456789)
    assert parsed["condition_id"] == "0xabc123"
    assert parsed["price_to_beat"] == 45134.21
    assert parsed["final_price"] == 45270.11
    assert parsed["outcomes"] == ["Up", "Down"]
    assert parsed["clob_token_ids"] == ["111", "222"]
    assert parsed["winning_outcome"] == "Up"
    assert parsed["resolved_ts_ns"] == 123456789
    assert json.loads(parsed["fee_schedule_json"])["rate"] == 0.05


def test_normalize_ws_payload_handles_list_and_dict():
    as_list = normalize_ws_payload('[{"event_type":"book","asset_id":"1"},{"event_type":"book","asset_id":"2"}]')
    assert len(as_list) == 2
    as_dict = normalize_ws_payload('{"event_type":"best_bid_ask","asset_id":"1"}')
    assert len(as_dict) == 1
    assert as_dict[0]["event_type"] == "best_bid_ask"


def test_parse_binance_messages():
    depth = parse_binance_depth_update(
        {
            "e": "depthUpdate",
            "E": 1797374205714,
            "s": "BTCUSDT",
            "U": 100,
            "u": 105,
            "b": [["45000.5", "1.25"]],
            "a": [["45001.0", "0.0"]],
        }
    )
    assert depth["symbol"] == "BTCUSDT"
    assert depth["first_update_id"] == 100
    assert depth["final_update_id"] == 105
    assert depth["bids"] == [{"price": 45000.5, "size": 1.25}]
    assert depth["asks"] == [{"price": 45001.0, "size": 0.0}]

    trade = parse_binance_agg_trade(
        {
            "e": "aggTrade",
            "E": 1797374205785,
            "s": "BTCUSDT",
            "a": 999,
            "p": "45000.50",
            "q": "0.10",
            "f": 10,
            "l": 12,
            "T": 1797374205780,
            "m": True,
        }
    )
    assert trade["agg_trade_id"] == 999
    assert trade["price"] == 45000.50
    assert trade["is_buyer_maker"] is True


def test_parse_gamma_closed_pending_resolution_vs_proposed():
    """Closed market without decisive outcome must NOT be marked resolved."""
    ev_pending = {
        "slug": "btc-updown-15m-900",
        "title": "BTC Up or Down",
        "markets": [
            {
                "id": "1",
                "conditionId": "0xpending",
                "question": "BTC?",
                "outcomes": '["Up", "Down"]',
                "outcomePrices": '["0.5", "0.5"]',
                "clobTokenIds": '["t1", "t2"]',
                "endDate": "2026-12-15T22:30:00Z",
                "closed": True,
                "feesEnabled": False,
            }
        ],
    }
    p1 = parse_gamma_event(ev_pending, asset="btc", timeframe="15m", recv_ts_ns=100)
    assert p1["closed"] is True
    assert p1["winning_outcome"] is None
    assert p1["resolution_status"] == "pending_resolution"
    assert p1["fees_enabled"] is False

    ev_pending["markets"][0]["umaResolutionStatus"] = "proposed"
    p2 = parse_gamma_event(ev_pending, asset="btc", timeframe="15m", recv_ts_ns=200)
    assert p2["resolution_status"] == "proposed"
    assert p2["winning_outcome"] is None


@pytest.mark.asyncio
async def test_h7_discovery_stops_polling_aged_voided_markets(tmp_data_dir):
    """Unresolved markets older than max_unresolved_poll_hours are marked voided_or_stale."""
    db = MetadataDB(tmp_data_dir / "meta.sqlite")
    await db.connect()
    writer = ParquetBatchWriter(tmp_data_dir / "raw", StorageConfig(batch_size=10, flush_interval_seconds=0.1))
    writer.start()

    polled_slugs: list[str] = []

    async def _fake_fetch_event(slug: str) -> None:
        polled_slugs.append(slug)

    async def _noop_tokens(tokens: dict) -> None:
        assert isinstance(tokens, dict)

    try:
        await db.upsert_market(
            {
                "condition_id": "0xold_void",
                "market_id": "1",
                "slug": "btc-updown-15m-1000",
                "asset": "btc",
                "timeframe": "15m",
                "question": "Old?",
                "description": "",
                "resolution_source": "",
                "price_to_beat": 50000.0,
                "final_price": None,
                "event_start_time": "2020-01-01T00:00:00Z",
                "end_date": "2020-01-01T00:15:00Z",
                "outcomes": ["Up", "Down"],
                "clob_token_ids": ["a1", "a2"],
                "tick_size": 0.01,
                "min_order_size": 1.0,
                "fees_enabled": True,
                "fee_type": None,
                "closed": True,
                "resolution_status": "pending_resolution",
                "winning_outcome": None,
                "discovered_ts_ns": 100,
                "resolved_ts_ns": None,
                "updated_ts_ns": 100,
                "raw_json": "{}",
            }
        )
        cfg = PolymarketConfig(max_unresolved_poll_hours=1.0, resolution_poll_seconds=30.0)
        async with aiohttp.ClientSession() as session:
            disc = PolymarketDiscovery(
                config=cfg,
                session=session,
                db=db,
                writer=writer,
                on_tokens_changed=_noop_tokens,
            )
            disc._fetch_event_by_slug = _fake_fetch_event  # type: ignore[method-assign]
            await disc.bootstrap_unresolved_from_db()
            await disc.discover_once()
            assert "btc-updown-15m-1000" not in polled_slugs
            assert disc.known_markets["btc-updown-15m-1000"]["resolution_status"] == "voided_or_stale"
            assert await db.get_unresolved_markets() == []
    finally:
        await writer.close()
        await db.close()

