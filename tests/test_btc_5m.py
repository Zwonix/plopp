"""Offline unit tests for multi-timeframe (BTC 5m + 15m) config, discovery, and CLOB handling."""

from __future__ import annotations

import datetime as dt
from pathlib import Path
from typing import Any

import aiohttp
import pytest

from plopp.config import (
    PolymarketConfig,
    StorageConfig,
    effective_timeframes,
    load_config,
    timeframe_to_seconds,
)
from plopp.feeds.polymarket_clob import PolymarketClobFeed
from plopp.feeds.polymarket_discovery import (
    ActiveTokenMeta,
    PolymarketDiscovery,
    compute_window_slugs,
    parse_gamma_event,
)
from plopp.storage.metadata_db import MetadataDB
from plopp.storage.parquet_writer import ParquetBatchWriter


def _iso_utc(ts_s: int) -> str:
    return dt.datetime.fromtimestamp(ts_s, tz=dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _make_gamma_event(
    *,
    slug: str,
    condition_id: str,
    token_ids: list[str],
    start_ts: int,
    end_ts: int,
    closed: bool = False,
    resolution_status: str | None = None,
    outcome_prices: str = '["0.52", "0.48"]',
    price_to_beat: float = 95000.0,
    final_price: float | None = None,
) -> dict[str, Any]:
    event_meta: dict[str, Any] = {"priceToBeat": price_to_beat}
    if final_price is not None:
        event_meta["finalPrice"] = final_price
    market: dict[str, Any] = {
        "id": f"mkt-{condition_id}",
        "conditionId": condition_id,
        "slug": slug,
        "question": f"Bitcoin Up or Down ({slug})?",
        "description": "Resolves to Up if end TWAP >= start TWAP.",
        "resolutionSource": "https://data.chain.link/streams/btc-usd-twap-60s-streams",
        "eventStartTime": _iso_utc(start_ts),
        "endDate": _iso_utc(end_ts),
        "outcomes": '["Up", "Down"]',
        "outcomePrices": outcome_prices,
        "clobTokenIds": f'["{token_ids[0]}", "{token_ids[1]}"]',
        "orderPriceMinTickSize": 0.01,
        "orderMinSize": 5,
        "feesEnabled": True,
        "feeType": "crypto_btc_5m_15m_fees",
        "takerBaseFee": 1000,
        "makerBaseFee": 1000,
        "makerRebatesFeeShareBps": 10000,
        "feeSchedule": {"exponent": 1, "rate": 0.05, "takerOnly": True, "rebateRate": 0.2},
        "closed": closed,
    }
    if resolution_status is not None:
        market["resolutionStatus"] = resolution_status
    return {
        "slug": slug,
        "title": "Bitcoin Up or Down",
        "eventMetadata": event_meta,
        "markets": [market],
    }


def test_timeframe_to_seconds_supported_and_invalid() -> None:
    assert timeframe_to_seconds("5m") == 300
    assert timeframe_to_seconds("15m") == 900
    assert timeframe_to_seconds("1h") == 3600
    assert timeframe_to_seconds("4h") == 14400
    assert timeframe_to_seconds("1d") == 86400
    assert timeframe_to_seconds("30m") == 1800
    assert timeframe_to_seconds("2h") == 7200
    assert timeframe_to_seconds(" 5M ") == 300

    for bad in ("", "0m", "-5m", "15s", "1w", "invalid", "m"):
        with pytest.raises(ValueError):
            timeframe_to_seconds(bad)


def test_effective_timeframes_backward_compatibility() -> None:
    # Strict default remains 15m only
    default_cfg = PolymarketConfig()
    assert default_cfg.timeframe == "15m"
    assert default_cfg.interval_seconds == 900
    assert default_cfg.timeframes == ["15m"]
    assert effective_timeframes(default_cfg) == [("15m", 900)]

    # Repo default.yaml stays strictly 15m-only (5m code dormant)
    repo_default_path = Path(__file__).resolve().parents[1] / "config" / "default.yaml"
    app_cfg = load_config(repo_default_path)
    assert effective_timeframes(app_cfg.polymarket) == [("15m", 900)]

    # Legacy single-timeframe fallback without `timeframes`
    legacy_with_interval = PolymarketConfig(timeframe="5m", interval_seconds=300)
    assert effective_timeframes(legacy_with_interval) == [("5m", 300)]

    legacy_tf_only = PolymarketConfig(timeframe="5m")
    assert effective_timeframes(legacy_tf_only) == [("5m", 300)]

    # Explicit multi-timeframe list preserves order and deduplicates
    dual = PolymarketConfig(timeframes=["15m", "5m"])
    assert effective_timeframes(dual) == [("15m", 900), ("5m", 300)]

    dedup = PolymarketConfig(timeframes=["15m", "5m", "15m", " 5M "])
    assert effective_timeframes(dedup) == [("15m", 900), ("5m", 300)]

    # Explicit `timeframes` takes precedence over legacy `timeframe`
    override = PolymarketConfig(timeframe="5m", timeframes=["15m", "5m"])
    assert effective_timeframes(override) == [("15m", 900), ("5m", 300)]


def test_compute_window_slugs_btc_5m() -> None:
    # 1797374175 sits in [1797374100, 1797374400) on the 300s grid
    slugs = compute_window_slugs(
        now_s=1797374175,
        asset="btc",
        timeframe="5m",
        interval_seconds=300,
    )
    assert slugs == [
        (1797373800, "btc-updown-5m-1797373800"),
        (1797374100, "btc-updown-5m-1797374100"),
        (1797374400, "btc-updown-5m-1797374400"),
    ]

    exact_boundary = compute_window_slugs(
        now_s=1797374100,
        asset="btc",
        timeframe="5m",
        interval_seconds=300,
        include_next=False,
    )
    assert exact_boundary == [
        (1797373800, "btc-updown-5m-1797373800"),
        (1797374100, "btc-updown-5m-1797374100"),
    ]


def test_parse_gamma_event_btc_5m_metadata() -> None:
    raw_active = _make_gamma_event(
        slug="btc-updown-5m-1797374100",
        condition_id="0x5m_active",
        token_ids=["5m_up", "5m_down"],
        start_ts=1797374100,
        end_ts=1797374400,
        closed=False,
        price_to_beat=96123.45,
    )
    parsed_active = parse_gamma_event(raw_active, asset="btc", timeframe="5m", recv_ts_ns=5000)
    assert parsed_active["slug"] == "btc-updown-5m-1797374100"
    assert parsed_active["asset"] == "btc"
    assert parsed_active["timeframe"] == "5m"
    assert parsed_active["condition_id"] == "0x5m_active"
    assert parsed_active["price_to_beat"] == 96123.45
    assert parsed_active["outcomes"] == ["Up", "Down"]
    assert parsed_active["clob_token_ids"] == ["5m_up", "5m_down"]
    assert parsed_active["fee_type"] == "crypto_btc_5m_15m_fees"
    assert parsed_active["fees_enabled"] is True
    assert parsed_active["resolution_status"] == "active"
    assert parsed_active["winning_outcome"] is None

    raw_resolved = _make_gamma_event(
        slug="btc-updown-5m-1797373800",
        condition_id="0x5m_done",
        token_ids=["5m_prev_up", "5m_prev_down"],
        start_ts=1797373800,
        end_ts=1797374100,
        closed=True,
        resolution_status="resolved",
        outcome_prices='["0", "1"]',
        price_to_beat=96000.0,
        final_price=95950.0,
    )
    parsed_resolved = parse_gamma_event(raw_resolved, asset="btc", timeframe="5m", recv_ts_ns=9000)
    assert parsed_resolved["timeframe"] == "5m"
    assert parsed_resolved["winning_outcome"] == "Down"
    assert parsed_resolved["final_price"] == 95950.0
    assert parsed_resolved["resolution_status"] == "resolved"
    assert parsed_resolved["resolved_ts_ns"] == 9000


@pytest.mark.asyncio
async def test_discovery_simultaneous_15m_and_5m_emits_union_tokens(
    tmp_data_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Simultaneous 15m + 5m discovery emits all 4 tokens and isolates per-timeframe metadata."""
    db = MetadataDB(tmp_data_dir / "meta.sqlite")
    await db.connect()
    writer = ParquetBatchWriter(tmp_data_dir / "raw", StorageConfig(batch_size=10, flush_interval_seconds=0.1))
    writer.start()

    # Window state at t = 1797374175:
    # - 15m current: [1797373800, 1797374700)
    # -  5m current: [1797374100, 1797374400)
    fake_now = 1797374175.0
    monkeypatch.setattr("plopp.feeds.polymarket_discovery.time.time", lambda: fake_now)

    events_by_slug: dict[str, dict[str, Any]] = {
        "btc-updown-15m-1797373800": _make_gamma_event(
            slug="btc-updown-15m-1797373800",
            condition_id="0x15m_cur",
            token_ids=["tok_15m_up", "tok_15m_down"],
            start_ts=1797373800,
            end_ts=1797374700,
            price_to_beat=95100.0,
        ),
        "btc-updown-5m-1797374100": _make_gamma_event(
            slug="btc-updown-5m-1797374100",
            condition_id="0x5m_cur",
            token_ids=["tok_5m_up", "tok_5m_down"],
            start_ts=1797374100,
            end_ts=1797374400,
            price_to_beat=95200.0,
        ),
    }
    polled_slugs: list[str] = []
    token_callbacks: list[dict[str, ActiveTokenMeta]] = []

    async def _fake_fetch_event(slug: str) -> dict[str, Any] | None:
        polled_slugs.append(slug)
        return events_by_slug.get(slug)

    async def _fake_fee_rate(token_id: str) -> float:
        assert token_id
        return 1000.0

    async def _on_tokens_changed(tokens: dict[str, ActiveTokenMeta]) -> None:
        token_callbacks.append(tokens)

    try:
        cfg = PolymarketConfig(
            asset="btc",
            timeframes=["15m", "5m"],
            pre_subscribe_lead_seconds=120.0,
            post_expiry_grace_seconds=90.0,
            resolution_poll_seconds=0.0,
        )
        async with aiohttp.ClientSession() as session:
            disc = PolymarketDiscovery(
                config=cfg,
                session=session,
                db=db,
                writer=writer,
                on_tokens_changed=_on_tokens_changed,
            )
            disc._fetch_event_by_slug = _fake_fetch_event  # type: ignore[method-assign]
            disc._fetch_clob_fee_rate = _fake_fee_rate  # type: ignore[method-assign]

            await disc.discover_once()

            assert "btc-updown-15m-1797373800" in polled_slugs
            assert "btc-updown-5m-1797374100" in polled_slugs
            assert len(token_callbacks) == 1

            emitted = token_callbacks[0]
            assert set(emitted.keys()) == {"tok_15m_up", "tok_15m_down", "tok_5m_up", "tok_5m_down"}
            assert emitted["tok_15m_up"].market_slug == "btc-updown-15m-1797373800"
            assert emitted["tok_15m_up"].outcome == "Up"
            assert emitted["tok_15m_down"].outcome == "Down"
            assert emitted["tok_5m_up"].market_slug == "btc-updown-5m-1797374100"
            assert emitted["tok_5m_up"].outcome == "Up"
            assert emitted["tok_5m_down"].outcome == "Down"

            assert disc.known_markets["btc-updown-15m-1797373800"]["timeframe"] == "15m"
            assert disc.known_markets["btc-updown-5m-1797374100"]["timeframe"] == "5m"

            unresolved = await db.get_unresolved_markets()
            tf_by_slug = {row["slug"]: row["timeframe"] for row in unresolved}
            assert tf_by_slug == {
                "btc-updown-15m-1797373800": "15m",
                "btc-updown-5m-1797374100": "5m",
            }

            # Verify 5m rollover at 1797374710 -> 5m market leaves candidates, enters resolution
            # re-poll, and keeps timeframe="5m" without interference from 15m config defaults.
            events_by_slug["btc-updown-5m-1797374100"] = _make_gamma_event(
                slug="btc-updown-5m-1797374100",
                condition_id="0x5m_cur",
                token_ids=["tok_5m_up", "tok_5m_down"],
                start_ts=1797374100,
                end_ts=1797374400,
                closed=True,
                resolution_status="resolved",
                outcome_prices='["1", "0"]',
                price_to_beat=95200.0,
                final_price=95250.0,
            )
            events_by_slug["btc-updown-5m-1797374700"] = _make_gamma_event(
                slug="btc-updown-5m-1797374700",
                condition_id="0x5m_next",
                token_ids=["tok_5m_next_up", "tok_5m_next_down"],
                start_ts=1797374700,
                end_ts=1797375000,
                price_to_beat=95250.0,
            )
            fake_now = 1797374710.0  # 10s past 15m end (still within 90s grace), new 5m window active

            await disc.discover_once()
            assert disc.known_markets["btc-updown-5m-1797374100"]["timeframe"] == "5m"
            assert disc.known_markets["btc-updown-5m-1797374100"]["winning_outcome"] == "Up"
            assert disc.known_markets["btc-updown-5m-1797374700"]["timeframe"] == "5m"
            assert set(disc.active_tokens.keys()) == {
                "tok_15m_up",
                "tok_15m_down",
                "tok_5m_next_up",
                "tok_5m_next_down",
            }
    finally:
        await writer.close()
        await db.close()


@pytest.mark.asyncio
async def test_clob_feed_routes_simultaneous_5m_and_15m_tokens(tmp_data_dir: Path) -> None:
    """PolymarketClobFeed isolates books and event metadata across simultaneous 15m and 5m tokens."""
    db = MetadataDB(tmp_data_dir / "meta.sqlite")
    await db.connect()
    writer = ParquetBatchWriter(tmp_data_dir / "raw", StorageConfig(batch_size=10, flush_interval_seconds=0.1))
    writer.start()

    try:
        cfg = PolymarketConfig(timeframes=["15m", "5m"])
        async with aiohttp.ClientSession() as session:
            feed = PolymarketClobFeed(config=cfg, session=session, db=db, writer=writer)
            tokens = {
                "tok_15m_up": ActiveTokenMeta(
                    asset_id="tok_15m_up",
                    outcome="Up",
                    market_slug="btc-updown-15m-1797373800",
                    condition_id="0x15m",
                    tick_size=0.01,
                    end_ts=1797374700.0,
                ),
                "tok_15m_down": ActiveTokenMeta(
                    asset_id="tok_15m_down",
                    outcome="Down",
                    market_slug="btc-updown-15m-1797373800",
                    condition_id="0x15m",
                    tick_size=0.01,
                    end_ts=1797374700.0,
                ),
                "tok_5m_up": ActiveTokenMeta(
                    asset_id="tok_5m_up",
                    outcome="Up",
                    market_slug="btc-updown-5m-1797374100",
                    condition_id="0x5m",
                    tick_size=0.01,
                    end_ts=1797374400.0,
                ),
                "tok_5m_down": ActiveTokenMeta(
                    asset_id="tok_5m_down",
                    outcome="Down",
                    market_slug="btc-updown-5m-1797374100",
                    condition_id="0x5m",
                    tick_size=0.01,
                    end_ts=1797374400.0,
                ),
            }
            await feed.update_tokens(tokens)
            assert set(feed.books.keys()) == set(tokens.keys())

            await feed._handle_event(
                {
                    "event_type": "book",
                    "asset_id": "tok_15m_up",
                    "timestamp": "1797374175000",
                    "hash": "h15",
                    "bids": [{"price": "0.51", "size": "10"}],
                    "asks": [{"price": "0.53", "size": "10"}],
                },
                recv_ts_ns=1_000_000,
                mono_ns=100,
            )
            await feed._handle_event(
                {
                    "event_type": "book",
                    "asset_id": "tok_5m_up",
                    "timestamp": "1797374175100",
                    "hash": "h5",
                    "bids": [{"price": "0.61", "size": "20"}],
                    "asks": [{"price": "0.63", "size": "20"}],
                },
                recv_ts_ns=2_000_000,
                mono_ns=200,
            )

            assert feed.books["tok_15m_up"].book.best_bid() == 0.51
            assert feed.books["tok_5m_up"].book.best_bid() == 0.61
            assert feed.tokens["tok_15m_up"].market_slug == "btc-updown-15m-1797373800"
            assert feed.tokens["tok_5m_up"].market_slug == "btc-updown-5m-1797374100"
            assert feed.stats.gap_count == 0
    finally:
        await writer.close()
        await db.close()
