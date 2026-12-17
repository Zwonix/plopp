"""Unit tests for L2 order book reconstruction (Polymarket & Binance)."""

from plopp.orderbook import BinanceOrderBook, L2OrderBook, PolymarketBook


def test_l2_book_sorts_unsorted_rest_snapshot_and_deletes_zero():
    book = L2OrderBook()
    # Polymarket REST returns bids ascending (0.01 -> 0.48); book must sort descending!
    book.apply_snapshot(
        bids=[(0.01, 100.0), (0.48, 50.0), (0.30, 20.0)],
        asks=[(0.55, 80.0), (0.51, 10.0), (0.99, 200.0)],
    )
    assert book.best_bid() == 0.48
    assert book.best_ask() == 0.51
    assert abs(book.mid_price() - 0.495) < 1e-9
    assert abs(book.spread() - 0.03) < 1e-9

    top_bids, top_asks = book.top_n(2)
    assert [x["price"] for x in top_bids] == [0.48, 0.30]
    assert [x["price"] for x in top_asks] == [0.51, 0.55]

    # Zero size removes level
    book.apply_level("BUY", 0.48, 0.0)
    assert book.best_bid() == 0.30


def test_polymarket_book_price_change_replaces_size_and_validates_top():
    pb = PolymarketBook("token-up", tick_size=0.01)
    pb.apply_book_snapshot(
        bids=[(0.40, 100.0), (0.45, 50.0)],
        asks=[(0.50, 60.0), (0.55, 120.0)],
        book_hash="h1",
        exchange_ts_ms=1000,
    )
    err = pb.apply_price_change(
        side="BUY",
        price=0.47,
        size=25.0,
        reported_best_bid=0.47,
        reported_best_ask=0.50,
        book_hash="h2",
    )
    assert err is None
    assert pb.book.best_bid() == 0.47
    assert pb.book.bids[0.47] == 25.0

    # Replace size (not additive) and remove level
    err = pb.apply_price_change(
        side="BUY",
        price=0.47,
        size=0.0,
        reported_best_bid=0.45,
        reported_best_ask=0.50,
    )
    assert err is None
    assert pb.book.best_bid() == 0.45

    # Stale price_change older than snapshot timestamp (1000) is ignored
    err_stale = pb.apply_price_change(
        side="BUY",
        price=0.49,
        size=10.0,
        reported_best_bid=0.49,
        reported_best_ask=0.50,
        exchange_ts_ms=999,
    )
    assert err_stale is None
    assert pb.book.best_bid() == 0.45


def test_binance_buffered_sync_happy_path_and_stale_snapshot():
    bb = BinanceOrderBook("BTCUSDT")
    # Buffer events arriving before REST snapshot
    bb.buffer_depth_update({"U": 100, "u": 102, "b": [["50000", "1.0"]], "a": []})
    bb.buffer_depth_update({"U": 103, "u": 105, "b": [["50001", "2.0"]], "a": [["50010", "1.5"]]})

    # Stale REST snapshot (lastUpdateId=98 -> 100 > 98+1)
    status_old = bb.apply_rest_snapshot(
        last_update_id=98,
        bids=[(49999.0, 5.0)],
        asks=[(50011.0, 5.0)],
    )
    assert status_old == "snapshot_too_old"
    assert bb.synced is False

    # Valid REST snapshot (lastUpdateId=101 -> overlaps [100, 102] cleanly)
    status_ok = bb.apply_rest_snapshot(
        last_update_id=101,
        bids=[(49999.0, 5.0)],
        asks=[(50011.0, 5.0)],
    )
    assert status_ok == "synced"
    assert bb.synced is True
    assert bb.last_update_id == 105
    assert bb.book.best_bid() == 50001.0
    assert bb.book.best_ask() == 50010.0


def test_l2_orderbook_property_invariants() -> None:
    """Property sweep: L2OrderBook maintains strict ordering, zero-removal, and top-level coherence."""
    import random

    rng = random.Random(20261217)
    book = L2OrderBook()
    for step in range(250):
        if step % 25 == 0:
            init_bids = [(round(rng.uniform(0.01, 0.49), 2), round(rng.uniform(1.0, 200.0), 2)) for _ in range(8)]
            init_asks = [(round(rng.uniform(0.51, 0.99), 2), round(rng.uniform(1.0, 200.0), 2)) for _ in range(8)]
            book.apply_snapshot(bids=init_bids, asks=init_asks)
        else:
            side = rng.choice(["BUY", "SELL"])
            price = round(rng.uniform(0.01, 0.99), 2)
            size = 0.0 if rng.random() < 0.35 else round(rng.uniform(0.5, 250.0), 2)
            book.apply_level(side, price, size)

        # Invariant 1: no zero or negative resting sizes remain
        assert all(sz > 0.0 for sz in book.bids.values())
        assert all(sz > 0.0 for sz in book.asks.values())

        # Invariant 2: top_n strictly ordered descending bids / ascending asks & bounded count
        top_bids, top_asks = book.top_n(5)
        assert len(top_bids) <= 5
        assert len(top_asks) <= 5
        bid_px = [lvl["price"] for lvl in top_bids]
        ask_px = [lvl["price"] for lvl in top_asks]
        assert bid_px == sorted(bid_px, reverse=True)
        assert ask_px == sorted(ask_px)

        # Invariant 3: best_bid / best_ask / mid / spread agree with extreme resting prices
        if book.bids:
            assert book.best_bid() == max(book.bids)
        else:
            assert book.best_bid() is None
        if book.asks:
            assert book.best_ask() == min(book.asks)
        else:
            assert book.best_ask() is None

        if book.bids and book.asks:
            assert book.mid_price() == (max(book.bids) + min(book.asks)) / 2.0
            assert abs((book.spread() or 0.0) - (min(book.asks) - max(book.bids))) < 1e-12
        else:
            assert book.mid_price() is None
            assert book.spread() is None


def test_binance_buffer_cap_and_polymarket_empty_local_mismatch() -> None:
    """Verify M2 bounded Binance buffer prevents OOM and empty-local bid mismatch is flagged."""
    bb = BinanceOrderBook("BTCUSDT", max_buffer_size=5)
    for idx in range(12):
        bb.buffer_depth_update({"U": 100 + idx, "u": 100 + idx, "b": [], "a": []})
    assert len(bb._buffer) == 5
    assert bb.buffer_overflows > 0
    assert bb.apply_rest_snapshot(last_update_id=99, bids=[(50000.0, 1.0)], asks=[(50001.0, 1.0)]) == "buffer_gap"

    pb = PolymarketBook("tok-empty")
    pb.apply_book_snapshot(bids=[], asks=[(0.55, 10.0)])
    err = pb.validate_top_of_book(reported_best_bid=0.45, reported_best_ask=0.55)
    assert err is not None and "best_bid_mismatch(local=None" in err


