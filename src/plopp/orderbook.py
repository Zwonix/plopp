"""In-memory L2 order book reconstruction with sorting, sync, and gap detection."""

from __future__ import annotations

import bisect
import math
from collections import deque
from collections.abc import Iterable
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

_BID_SIDES = frozenset(("BUY", "BID", "BIDS"))
_ASK_SIDES = frozenset(("SELL", "ASK", "ASKS"))


@dataclass(slots=True)
class SequenceGap(Exception):
    """Raised or returned when an incremental feed skips expected sequence IDs."""

    expected: int
    actual: int

    def __str__(self) -> str:
        return f"SequenceGap(expected={self.expected}, actual={self.actual})"


def _validate_level(price: float, size: float) -> tuple[float, float]:
    p = float(price)
    s = float(size)
    if not (math.isfinite(p) and math.isfinite(s)):
        raise ValueError(f"Non-finite order book level: price={price!r}, size={size!r}")
    if p < 0.0:
        raise ValueError(f"Negative order book price: {price!r}")
    return p, s


class L2OrderBook:
    """Generic price-level order book maintaining descending bids & ascending asks."""

    def __init__(self) -> None:
        self.bids: dict[float, float] = {}
        self.asks: dict[float, float] = {}
        # Sorted ascending price indices give O(1) best_bid/best_ask and O(K) top_n(K).
        self._bid_prices: list[float] = []
        self._ask_prices: list[float] = []

    def _ensure_bid_index(self) -> None:
        if len(self._bid_prices) != len(self.bids):
            self._bid_prices = sorted(self.bids)

    def _ensure_ask_index(self) -> None:
        if len(self._ask_prices) != len(self.asks):
            self._ask_prices = sorted(self.asks)

    def apply_snapshot(
        self,
        bids: Iterable[tuple[float, float]],
        asks: Iterable[tuple[float, float]],
    ) -> None:
        new_bids: dict[float, float] = {}
        new_asks: dict[float, float] = {}
        for price, size in bids:
            p, s = _validate_level(price, size)
            if s > 0.0:
                new_bids[p] = s
        for price, size in asks:
            p, s = _validate_level(price, size)
            if s > 0.0:
                new_asks[p] = s

        self.bids.clear()
        self.bids.update(new_bids)
        self.asks.clear()
        self.asks.update(new_asks)
        self._bid_prices = sorted(new_bids)
        self._ask_prices = sorted(new_asks)

    def apply_level(self, side: str, price: float, size: float) -> None:
        """Set absolute resting size at (side, price); remove level if size <= 0."""
        p, s = _validate_level(price, size)
        side_norm = side.upper()
        if side_norm in _BID_SIDES:
            self._ensure_bid_index()
            book = self.bids
            prices = self._bid_prices
        elif side_norm in _ASK_SIDES:
            self._ensure_ask_index()
            book = self.asks
            prices = self._ask_prices
        else:
            raise ValueError(f"Invalid order book side: {side!r}")

        existed = p in book
        if s <= 0.0:
            if existed:
                del book[p]
                idx = bisect.bisect_left(prices, p)
                if idx < len(prices) and prices[idx] == p:
                    del prices[idx]
        else:
            book[p] = s
            if not existed:
                bisect.insort(prices, p)

    def best_bid(self) -> float | None:
        self._ensure_bid_index()
        return self._bid_prices[-1] if self._bid_prices else None

    def best_ask(self) -> float | None:
        self._ensure_ask_index()
        return self._ask_prices[0] if self._ask_prices else None

    def mid_price(self) -> float | None:
        bb, ba = self.best_bid(), self.best_ask()
        if bb is None or ba is None:
            return None
        return (bb + ba) / 2.0

    def spread(self) -> float | None:
        bb, ba = self.best_bid(), self.best_ask()
        if bb is None or ba is None:
            return None
        # Decimal subtraction avoids IEEE-754 noise such as 0.58 - 0.57 == 0.010000000000000009.
        return float(Decimal(str(ba)) - Decimal(str(bb)))

    def is_crossed(self) -> bool:
        bb, ba = self.best_bid(), self.best_ask()
        return bb is not None and ba is not None and bb >= ba

    def top_n(self, n: int | None = None) -> tuple[list[dict[str, float]], list[dict[str, float]]]:
        self._ensure_bid_index()
        self._ensure_ask_index()
        if n is not None and n <= 0:
            return [], []
        bid_iter = reversed(self._bid_prices) if n is None else reversed(self._bid_prices[-n:])
        ask_iter = self._ask_prices if n is None else self._ask_prices[:n]
        bids_map = self.bids
        asks_map = self.asks
        return (
            [{"price": p, "size": bids_map[p]} for p in bid_iter],
            [{"price": p, "size": asks_map[p]} for p in ask_iter],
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

    def _normalize_price(self, price: float) -> float:
        p = float(price)
        if not math.isfinite(p) or p < 0.0 or p > 1.0:
            raise ValueError(f"Invalid Polymarket price for {self.asset_id}: {price!r}")
        # Eliminate binary float representation noise (e.g. 0.56 + 0.01 -> 0.57) without distorting sub-ticks.
        rounded = round(p, 10)
        if abs(p - rounded) <= 1e-11:
            return rounded
        if self.tick_size is not None and self.tick_size > 0.0 and math.isfinite(self.tick_size):
            snapped = round(round(p / self.tick_size) * self.tick_size, 10)
            if abs(p - snapped) <= 1e-11:
                return snapped
        return p

    def _normalize_level_list(self, levels: Iterable[tuple[float, float]]) -> list[tuple[float, float]]:
        out: list[tuple[float, float]] = []
        for price, size in levels:
            p = self._normalize_price(price)
            s = float(size)
            if not math.isfinite(s):
                raise ValueError(f"Non-finite Polymarket size for {self.asset_id}: {size!r}")
            out.append((p, s))
        return out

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
            and self.last_exchange_ts_ms is not None
            and (exchange_ts_ms is None or exchange_ts_ms < self.last_exchange_ts_ms)
        ):
            return False
        norm_bids = self._normalize_level_list(bids)
        norm_asks = self._normalize_level_list(asks)
        self.book.apply_snapshot(norm_bids, norm_asks)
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

        local_bb = self.book.best_bid()
        local_ba = self.book.best_ask()
        if local_bb is not None and local_ba is not None and local_bb >= local_ba:
            self.synced = False
            return "crossed_book"

        eps = 1e-9
        if reported_best_bid is not None:
            r_bb = float(reported_best_bid)
            if not math.isfinite(r_bb) or r_bb < 0.0:
                self.synced = False
                return f"best_bid_mismatch(local={local_bb},reported={reported_best_bid})"
            if r_bb <= eps:
                # Polymarket emits best_bid="0" when the bid side is empty.
                if local_bb is not None and local_bb > eps:
                    self.synced = False
                    return f"best_bid_mismatch(local={local_bb},reported={reported_best_bid})"
            elif local_bb is None or abs(local_bb - r_bb) > eps:
                self.synced = False
                return f"best_bid_mismatch(local={local_bb},reported={reported_best_bid})"

        if reported_best_ask is not None:
            r_ba = float(reported_best_ask)
            if not math.isfinite(r_ba) or r_ba < 0.0:
                self.synced = False
                return f"best_ask_mismatch(local={local_ba},reported={reported_best_ask})"
            if r_ba >= 1.0 - eps:
                # Polymarket emits best_ask="1" when the ask side is empty.
                if local_ba is not None and local_ba < 1.0 - eps:
                    self.synced = False
                    return f"best_ask_mismatch(local={local_ba},reported={reported_best_ask})"
            elif local_ba is None or abs(local_ba - r_ba) > eps:
                self.synced = False
                return f"best_ask_mismatch(local={local_ba},reported={reported_best_ask})"
        return None

    def _rollback(
        self,
        undo: list[tuple[str, float, float | None]],
        prev_hash: str | None,
        prev_ts: int | None,
    ) -> None:
        for side, price, old_size in reversed(undo):
            self.book.apply_level(side, price, 0.0 if old_size is None else old_size)
        self.last_hash = prev_hash
        self.last_exchange_ts_ms = prev_ts

    def apply_price_change_batch(
        self,
        changes: Iterable[dict[str, Any]],
        *,
        exchange_ts_ms: int | None = None,
    ) -> str | None:
        """Atomically apply a batch of price_change items and validate top-of-book post-batch.

        Rolls back all level/hash/timestamp mutations if any item is invalid or top-of-book
        validation fails, preventing half-applied book state.
        """
        if not self.synced:
            return "unsynced_book"
        if (
            exchange_ts_ms is not None
            and self.last_exchange_ts_ms is not None
            and exchange_ts_ms < self.last_exchange_ts_ms
        ):
            return None

        parsed_ops: list[tuple[str, float, float, str | None]] = []
        rep_bb: float | None = None
        rep_ba: float | None = None
        for item in changes:
            side_raw = str(item["side"])
            side_norm = side_raw.upper()
            if side_norm in _BID_SIDES:
                canon_side = "BUY"
            elif side_norm in _ASK_SIDES:
                canon_side = "SELL"
            else:
                raise ValueError(f"Invalid order book side: {side_raw!r}")

            price = self._normalize_price(float(item["price"]))
            size = float(item["size"])
            if not math.isfinite(size):
                raise ValueError(f"Non-finite size for {self.asset_id}: {item['size']!r}")
            b_hash_raw = item["book_hash"] if "book_hash" in item else item.get("hash")
            b_hash = str(b_hash_raw) if b_hash_raw is not None else None
            parsed_ops.append((canon_side, price, size, b_hash))

            bb_val = item["reported_best_bid"] if "reported_best_bid" in item else item.get("best_bid")
            ba_val = item["reported_best_ask"] if "reported_best_ask" in item else item.get("best_ask")
            if bb_val is not None and bb_val != "":
                bb_f = float(bb_val)
                if not math.isfinite(bb_f):
                    raise ValueError(f"Non-finite reported_best_bid: {bb_val!r}")
                rep_bb = bb_f
            if ba_val is not None and ba_val != "":
                ba_f = float(ba_val)
                if not math.isfinite(ba_f):
                    raise ValueError(f"Non-finite reported_best_ask: {ba_val!r}")
                rep_ba = ba_f

        if not parsed_ops:
            return None

        prev_hash = self.last_hash
        prev_ts = self.last_exchange_ts_ms
        undo: list[tuple[str, float, float | None]] = []
        try:
            for canon_side, price, size, b_hash in parsed_ops:
                target = self.book.bids if canon_side == "BUY" else self.book.asks
                undo.append((canon_side, price, target.get(price)))
                self.book.apply_level(canon_side, price, size)
                if b_hash is not None:
                    self.last_hash = b_hash
            if exchange_ts_ms is not None:
                self.last_exchange_ts_ms = exchange_ts_ms

            err = self.validate_top_of_book(
                reported_best_bid=rep_bb,
                reported_best_ask=rep_ba,
            )
            if err is not None:
                self._rollback(undo, prev_hash, prev_ts)
                return err
            return None
        except Exception:
            self._rollback(undo, prev_hash, prev_ts)
            raise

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

        if validate_top:
            return self.apply_price_change_batch(
                [
                    {
                        "side": side,
                        "price": price,
                        "size": size,
                        "reported_best_bid": reported_best_bid,
                        "reported_best_ask": reported_best_ask,
                        "book_hash": book_hash,
                    }
                ],
                exchange_ts_ms=exchange_ts_ms,
            )

        norm_price = self._normalize_price(price)
        self.book.apply_level(side, norm_price, size)
        if book_hash is not None:
            self.last_hash = book_hash
        if exchange_ts_ms is not None:
            self.last_exchange_ts_ms = exchange_ts_ms
        return None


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
        first_u = int(event["U"])
        final_u = int(event["u"])
        if final_u < first_u:
            raise ValueError(f"Invalid Binance depthUpdate sequence range: U={first_u}, u={final_u}")
        if len(self._buffer) >= self._max_buffer_size:
            self.buffer_overflows += 1
        self._buffer.append(event)

    def apply_rest_snapshot(
        self,
        *,
        last_update_id: int,
        bids: Iterable[tuple[float, float]],
        asks: Iterable[tuple[float, float]],
        only_if_newer: bool = False,
    ) -> str:
        """Synchronize book from REST snapshot and drain buffered WS updates.

        Returns:
            "synced" on success (including when buffer had no post-snapshot events yet)
            "snapshot_too_old" if earliest buffered event already jumped past last_update_id + 1
            "buffer_gap" if buffered events overflowed or contain an internal sequence gap
        """
        if self.buffer_overflows > 0:
            self.buffer_overflows = 0
            self._buffer.clear()
            return "buffer_gap"
        if only_if_newer:
            if self.synced and last_update_id <= self.last_update_id:
                return "snapshot_too_old"
            if last_update_id < self.last_update_id:
                return "snapshot_too_old"

        kept = sorted(
            (ev for ev in self._buffer if int(ev["u"]) > last_update_id),
            key=lambda ev: (int(ev["U"]), int(ev["u"])),
        )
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
        self._buffer.clear()
        for ev in kept:
            gap = self.apply_depth_update(ev)
            if gap is not None:
                return "buffer_gap"
        return "synced"

    def apply_depth_update(
        self,
        event: dict[str, Any],
        *,
        parsed_bids: list[tuple[float, float]] | None = None,
        parsed_asks: list[tuple[float, float]] | None = None,
    ) -> SequenceGap | None:
        """Apply a Binance depthUpdate payload (`U`, `u`, `b`, `a`).

        Returns SequenceGap (and marks unsynced) if U > last_update_id + 1.
        """
        first_u = int(event["U"])
        final_u = int(event["u"])
        if final_u < first_u:
            raise ValueError(f"Invalid Binance depthUpdate sequence range: U={first_u}, u={final_u}")

        if not self.synced:
            self.buffer_depth_update(event)
            return None

        if final_u <= self.last_update_id:
            return None

        expected = self.last_update_id + 1
        if first_u > expected:
            self.synced = False
            self._buffer.clear()
            self._buffer.append(event)
            return SequenceGap(expected=expected, actual=first_u)

        if parsed_bids is None:
            raw_bids = event.get("b")
            if raw_bids is None:
                raw_bids = []
            elif not isinstance(raw_bids, list):
                raise ValueError(f"Invalid Binance depth bids field: {type(raw_bids).__name__}")
            parsed_bids = [_validate_level(float(p), float(s)) for p, s in raw_bids]
        else:
            parsed_bids = [_validate_level(p, s) for p, s in parsed_bids]

        if parsed_asks is None:
            raw_asks = event.get("a")
            if raw_asks is None:
                raw_asks = []
            elif not isinstance(raw_asks, list):
                raise ValueError(f"Invalid Binance depth asks field: {type(raw_asks).__name__}")
            parsed_asks = [_validate_level(float(p), float(s)) for p, s in raw_asks]
        else:
            parsed_asks = [_validate_level(p, s) for p, s in parsed_asks]

        for p, s in parsed_bids:
            self.book.apply_level("BUY", p, s)
        for p, s in parsed_asks:
            self.book.apply_level("SELL", p, s)

        self.last_update_id = final_u
        return None
