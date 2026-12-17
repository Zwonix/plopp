"""In-memory L2 order book reconstruction with sorting, sync, and gap detection."""

from __future__ import annotations

from collections import deque
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any


@dataclass(slots=True)
class SequenceGap(Exception):
    """Raised or returned when an incremental feed skips expected sequence IDs."""

    expected: int
    actual: int

    def __str__(self) -> str:
        return f"SequenceGap(expected={self.expected}, actual={self.actual})"


class L2OrderBook:
    """Generic price-level order book maintaining descending bids & ascending asks."""

    def __init__(self) -> None:
        self.bids: dict[float, float] = {}
        self.asks: dict[float, float] = {}

    def apply_snapshot(
        self,
        bids: Iterable[tuple[float, float]],
        asks: Iterable[tuple[float, float]],
    ) -> None:
        self.bids.clear()
        self.asks.clear()
        for price, size in bids:
            p, s = float(price), float(size)
            if s > 0.0:
                self.bids[p] = s
        for price, size in asks:
            p, s = float(price), float(size)
            if s > 0.0:
                self.asks[p] = s

    def apply_level(self, side: str, price: float, size: float) -> None:
        """Set absolute resting size at (side, price); remove level if size <= 0."""
        p, s = float(price), float(size)
        side_norm = side.upper()
        book = self.bids if side_norm in ("BUY", "BID", "BIDS") else self.asks
        if s <= 0.0:
            book.pop(p, None)
        else:
            book[p] = s

    def best_bid(self) -> float | None:
        return max(self.bids.keys()) if self.bids else None

    def best_ask(self) -> float | None:
        return min(self.asks.keys()) if self.asks else None

    def mid_price(self) -> float | None:
        bb, ba = self.best_bid(), self.best_ask()
        if bb is None or ba is None:
            return None
        return (bb + ba) / 2.0

    def spread(self) -> float | None:
        bb, ba = self.best_bid(), self.best_ask()
        if bb is None or ba is None:
            return None
        return ba - bb

    def is_crossed(self) -> bool:
        bb, ba = self.best_bid(), self.best_ask()
        return bb is not None and ba is not None and bb >= ba

    def top_n(self, n: int | None = None) -> tuple[list[dict[str, float]], list[dict[str, float]]]:
        sorted_bids = sorted(self.bids.items(), key=lambda kv: kv[0], reverse=True)
        sorted_asks = sorted(self.asks.items(), key=lambda kv: kv[0])
        if n is not None:
            sorted_bids = sorted_bids[:n]
            sorted_asks = sorted_asks[:n]
        return (
            [{"price": p, "size": s} for p, s in sorted_bids],
            [{"price": p, "size": s} for p, s in sorted_asks],
        )


class PolymarketBook:
    """Order book state for a single Polymarket CLOB outcome token."""

    def __init__(self, asset_id: str, tick_size: float | None = None) -> None:
        self.asset_id = asset_id
        self.tick_size = tick_size
        self.book = L2OrderBook()
        self.synced = False
        self.last_hash: str | None = None
        self.last_exchange_ts_ms: int | None = None

    def apply_book_snapshot(
        self,
        *,
        bids: Iterable[tuple[float, float]],
        asks: Iterable[tuple[float, float]],
        book_hash: str | None = None,
        exchange_ts_ms: int | None = None,
        only_if_newer: bool = False,
    ) -> bool:
        if (
            only_if_newer
            and self.synced
            and exchange_ts_ms is not None
            and self.last_exchange_ts_ms is not None
            and exchange_ts_ms < self.last_exchange_ts_ms
        ):
            return False
        self.book.apply_snapshot(bids, asks)
        self.synced = True
        self.last_hash = book_hash
        self.last_exchange_ts_ms = exchange_ts_ms
        return True

    def validate_top_of_book(
        self,
        *,
        reported_best_bid: float | None = None,
        reported_best_ask: float | None = None,
    ) -> str | None:
        """Validate book non-crossing & reported top-of-book once all deltas in a batch apply."""
        if not self.synced:
            return "unsynced_book"

        if self.book.is_crossed():
            self.synced = False
            return "crossed_book"

        # Verify reported top-of-book against local reconstruction (within floating eps)
        eps = 1e-9
        local_bb = self.book.best_bid()
        local_ba = self.book.best_ask()
        if reported_best_bid is not None and (
            local_bb is None or abs(local_bb - reported_best_bid) > eps
        ):
            self.synced = False
            return f"best_bid_mismatch(local={local_bb},reported={reported_best_bid})"
        if reported_best_ask is not None and (
            local_ba is None or abs(local_ba - reported_best_ask) > eps
        ):
            self.synced = False
            return f"best_ask_mismatch(local={local_ba},reported={reported_best_ask})"
        return None

    def apply_price_change(
        self,
        *,
        side: str,
        price: float,
        size: float,
        reported_best_bid: float | None = None,
        reported_best_ask: float | None = None,
        book_hash: str | None = None,
        exchange_ts_ms: int | None = None,
        validate_top: bool = True,
    ) -> str | None:
        """Apply a Polymarket price_change item.

        When validate_top=False (multi-item batch frame), caller must invoke
        validate_top_of_book() once after all items in the batch are applied.
        Returns an integrity error reason string if resync is needed, else None.
        """
        if not self.synced:
            return "unsynced_book"
        if (
            exchange_ts_ms is not None
            and self.last_exchange_ts_ms is not None
            and exchange_ts_ms < self.last_exchange_ts_ms
        ):
            # Ignore stale delta older than our latest book snapshot
            return None

        self.book.apply_level(side, price, size)
        if book_hash is not None:
            self.last_hash = book_hash
        if exchange_ts_ms is not None:
            self.last_exchange_ts_ms = exchange_ts_ms

        if not validate_top:
            return None
        return self.validate_top_of_book(
            reported_best_bid=reported_best_bid,
            reported_best_ask=reported_best_ask,
        )


class BinanceOrderBook:
    """Binance Spot L2 order book implementing the official REST + WS buffered sync protocol."""

    def __init__(self, symbol: str, max_buffer_size: int = 10_000) -> None:
        self.symbol = symbol
        self.book = L2OrderBook()
        self.synced = False
        self.last_update_id: int = 0
        self._max_buffer_size = max(1, max_buffer_size)
        self._buffer: deque[dict[str, Any]] = deque(maxlen=self._max_buffer_size)
        self.buffer_overflows: int = 0

    def reset(self) -> None:
        self.synced = False
        self.last_update_id = 0
        self._buffer.clear()
        self.buffer_overflows = 0

    def buffer_depth_update(self, event: dict[str, Any]) -> None:
        if len(self._buffer) >= self._max_buffer_size:
            self.buffer_overflows += 1
        self._buffer.append(event)

    def apply_rest_snapshot(
        self,
        *,
        last_update_id: int,
        bids: Iterable[tuple[float, float]],
        asks: Iterable[tuple[float, float]],
    ) -> str:
        """Synchronize book from REST snapshot and drain buffered WS updates.

        Returns:
            "synced" on success (including when buffer had no post-snapshot events yet)
            "snapshot_too_old" if earliest buffered event already jumped past last_update_id + 1
            "buffer_gap" if buffered events overflowed or contain an internal sequence gap
        """
        if self.buffer_overflows > 0:
            self.buffer_overflows = 0
            return "buffer_gap"
        kept = [ev for ev in self._buffer if int(ev["u"]) > last_update_id]
        if kept:
            first = kept[0]
            first_u = int(first["U"])
            first_final = int(first["u"])
            if first_u > last_update_id + 1:
                # REST snapshot is behind the WS buffer; caller should fetch a fresher snapshot
                return "snapshot_too_old"
            if not (first_u <= last_update_id + 1 <= first_final):
                return "snapshot_too_old"

        self.book.apply_snapshot(bids, asks)
        self.last_update_id = last_update_id
        self.synced = True

        # Replay kept buffered events in order
        pending = list(kept)
        self._buffer.clear()
        for ev in pending:
            gap = self.apply_depth_update(ev)
            if gap is not None:
                return "buffer_gap"
        return "synced"

    def apply_depth_update(self, event: dict[str, Any]) -> SequenceGap | None:
        """Apply a Binance depthUpdate payload (`U`, `u`, `b`, `a`).

        Returns SequenceGap (and marks unsynced) if U > last_update_id + 1.
        """
        if not self.synced:
            self.buffer_depth_update(event)
            return None

        first_u = int(event["U"])
        final_u = int(event["u"])

        if final_u <= self.last_update_id:
            return None

        expected = self.last_update_id + 1
        if first_u > expected:
            self.synced = False
            self._buffer.clear()
            self._buffer.append(event)
            return SequenceGap(expected=expected, actual=first_u)

        for price_str, size_str in event.get("b", []):
            self.book.apply_level("BUY", float(price_str), float(size_str))
        for price_str, size_str in event.get("a", []):
            self.book.apply_level("SELL", float(price_str), float(size_str))

        self.last_update_id = final_u
        return None
