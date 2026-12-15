"""Unit tests for sequence-gap detection and resync triggers."""

import asyncio
import json

import aiohttp
import pytest

from plopp.config import BinanceConfig, StorageConfig
from plopp.feeds.binance_spot import BinanceSpotFeed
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
