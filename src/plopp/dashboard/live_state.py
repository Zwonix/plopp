"""In-memory telemetry bridge between active feeds and the real-time dashboard."""

from __future__ import annotations

import threading
import time
from collections import deque
from typing import TYPE_CHECKING, Any

from plopp.dashboard.analytics import infer_interval_seconds

if TYPE_CHECKING:
    from plopp.feeds.binance_spot import BinanceSpotFeed
    from plopp.feeds.polymarket_clob import PolymarketClobFeed
    from plopp.feeds.polymarket_discovery import PolymarketDiscovery
    from plopp.storage.parquet_writer import ParquetBatchWriter


def _safe_top_n(book: Any, n: int = 12) -> tuple[list[dict[str, float]], list[dict[str, float]]] | None:
    """Safely read top_n + mid/best levels, retrying briefly if mutated concurrently on event loop."""
    for _ in range(3):
        try:
            top_bids, top_asks = book.top_n(n)
            return top_bids, top_asks
        except RuntimeError:
            continue
    return None


class LiveStateHub:
    """Zero-I/O, bounded ring-buffer hub for live dashboard observability."""

    def __init__(self, *, run_id: str = "", region: str = "") -> None:
        self.run_id = run_id
        self.region = region
        self._started_mono = time.monotonic()

        self._clob_feed: PolymarketClobFeed | None = None
        self._binance_feed: BinanceSpotFeed | None = None
        self._discovery: PolymarketDiscovery | None = None
        self._writer: ParquetBatchWriter | None = None
        self._queue_maxsize: int = 0

        self._lock = threading.RLock()
        self.price_history: deque[dict[str, Any]] = deque(maxlen=360)
        self.recent_trades: deque[dict[str, Any]] = deque(maxlen=80)
        self.recent_events: deque[dict[str, Any]] = deque(maxlen=60)

        self._prev_sample_mono = time.monotonic()
        self._prev_msg_counts: dict[str, int] = {}
        self._instant_rates: dict[str, float] = {}
        self._last_books_by_slug: dict[str, dict[str, Any]] = {}
        self._last_binance_data: dict[str, Any] = {}

    def attach(
        self,
        *,
        clob_feed: PolymarketClobFeed | None = None,
        binance_feed: BinanceSpotFeed | None = None,
        discovery: PolymarketDiscovery | None = None,
        writer: ParquetBatchWriter | None = None,
        queue_maxsize: int = 0,
    ) -> None:
        with self._lock:
            self._clob_feed = clob_feed
            self._binance_feed = binance_feed
            self._discovery = discovery
            self._writer = writer
            self._queue_maxsize = queue_maxsize

    def push_trade(
        self,
        *,
        ts_ms: int,
        source: str,
        market: str,
        side: str,
        price: float,
        size: float,
    ) -> None:
        with self._lock:
            self.recent_trades.appendleft(
                {
                    "ts_ms": ts_ms,
                    "source": source,
                    "market": market,
                    "side": side,
                    "price": price,
                    "size": size,
                }
            )

    def push_event(
        self,
        *,
        ts_ms: int,
        source: str,
        kind: str,
        summary: str,
        severity: str = "INFO",
    ) -> None:
        with self._lock:
            self.recent_events.appendleft(
                {
                    "ts_ms": ts_ms,
                    "source": source,
                    "kind": kind,
                    "summary": summary,
                    "severity": severity,
                }
            )

    def _get_active_markets_books(self) -> list[dict[str, Any]]:
        with self._lock:
            discovery = self._discovery
            clob_feed = self._clob_feed
        if discovery is None or clob_feed is None:
            return []

        token_items: list[tuple[str, Any]] = []
        for _ in range(3):
            try:
                token_items = list(clob_feed.tokens.items())
                break
            except RuntimeError:
                continue
        else:
            with self._lock:
                return [dict(v) for v in self._last_books_by_slug.values()]

        books = clob_feed.books
        known = discovery.known_markets

        by_slug: dict[str, dict[str, Any]] = {}
        for tid, meta in token_items:
            slug = meta.market_slug
            if slug not in by_slug:
                km = known.get(slug, {})
                tf = str(km.get("timeframe") or "")
                tf_secs = infer_interval_seconds(
                    {
                        "slug": slug,
                        "timeframe": tf,
                        "event_start_time": km.get("event_start_time"),
                        "end_date": km.get("end_date"),
                    }
                )
                by_slug[slug] = {
                    "slug": slug,
                    "condition_id": meta.condition_id,
                    "question": km.get("question", slug),
                    "timeframe": tf or (f"{tf_secs // 60}m" if tf_secs % 60 == 0 and tf_secs < 3600 else "15m"),
                    "interval_s": tf_secs,
                    "price_to_beat": km.get("price_to_beat"),
                    "event_start_time": km.get("event_start_time"),
                    "end_date": km.get("end_date"),
                    "resolution_source": km.get("resolution_source"),
                    "fee_type": km.get("fee_type"),
                    "fee_schedule_json": km.get("fee_schedule_json"),
                    "end_ts": meta.end_ts,
                    "outcomes": {},
                }
            pbook = books.get(tid)
            if pbook is not None:
                top_res = _safe_top_n(pbook.book, 12)
                if top_res is not None:
                    top_bids, top_asks = top_res
                    best_bid = top_bids[0]["price"] if top_bids else None
                    best_ask = top_asks[0]["price"] if top_asks else None
                    mid_price = ((best_bid + best_ask) / 2.0) if (best_bid is not None and best_ask is not None) else None
                    spread = (best_ask - best_bid) if (best_bid is not None and best_ask is not None) else None
                    outcome_entry = {
                        "asset_id": tid,
                        "synced": pbook.synced,
                        "tick_size": pbook.tick_size,
                        "best_bid": best_bid,
                        "best_ask": best_ask,
                        "mid_price": mid_price,
                        "spread": spread,
                        "bids": top_bids,
                        "asks": top_asks,
                    }
                else:
                    with self._lock:
                        cached_mkt = self._last_books_by_slug.get(slug, {})
                        outcome_entry = dict(cached_mkt.get("outcomes", {}).get(meta.outcome, {}))
                if outcome_entry:
                    by_slug[slug]["outcomes"][meta.outcome] = outcome_entry

        now_s = time.time()
        ordered = sorted(
            by_slug.values(),
            key=lambda m: (
                0 if (m.get("end_ts") or 0.0) >= now_s else 1,
                m.get("end_ts") or 0.0,
                int(m.get("interval_s") or 900),
                str(m.get("slug") or ""),
            ),
        )
        with self._lock:
            self._last_books_by_slug = {m["slug"]: m for m in ordered}
        return ordered

    def _pick_primary_market(self, markets: list[dict[str, Any]]) -> dict[str, Any] | None:
        if not markets:
            return None
        now_s = time.time()
        # Prefer active window whose end_ts is soonest in the future
        upcoming = [m for m in markets if (m.get("end_ts") or 0.0) >= now_s]
        if upcoming:
            return upcoming[0]
        return markets[-1]

    def sample_1hz(self) -> None:
        """Compute 1Hz rolling message rates and append a chart history point."""
        with self._lock:
            now_m = time.monotonic()
            dt_s = max(0.1, now_m - self._prev_sample_mono)
            self._prev_sample_mono = now_m
            clob_feed = self._clob_feed
            binance_feed = self._binance_feed

            for feed in (clob_feed, binance_feed):
                if feed is None:
                    continue
                name = feed.stats.feed
                cur = feed.stats.total_messages
                prev = self._prev_msg_counts.get(name, cur)
                self._instant_rates[name] = round(max(0, cur - prev) / dt_s, 2)
                self._prev_msg_counts[name] = cur

            poly_rate = self._instant_rates.get("polymarket_clob", 0.0)
            bin_rate = self._instant_rates.get("binance_spot", 0.0)

        btc_mid: float | None = None
        if binance_feed is not None and binance_feed.orderbook.synced:
            top_res = _safe_top_n(binance_feed.orderbook.book, 1)
            if top_res and top_res[0] and top_res[1]:
                btc_mid = (top_res[0][0]["price"] + top_res[1][0]["price"]) / 2.0

        markets = self._get_active_markets_books()
        primary = self._pick_primary_market(markets)
        poly_up_mid: float | None = None
        poly_down_mid: float | None = None
        price_to_beat: float | None = None
        active_slug: str | None = None
        if primary is not None:
            active_slug = primary["slug"]
            price_to_beat = primary.get("price_to_beat")
            up_ob = primary["outcomes"].get("Up")
            down_ob = primary["outcomes"].get("Down")
            if up_ob:
                poly_up_mid = up_ob.get("mid_price")
            if down_ob:
                poly_down_mid = down_ob.get("mid_price")

        with self._lock:
            self.price_history.append(
                {
                    "ts_ms": int(time.time() * 1000),
                    "btc_mid": btc_mid,
                    "poly_up_mid": poly_up_mid,
                    "poly_down_mid": poly_down_mid,
                    "price_to_beat": price_to_beat,
                    "active_slug": active_slug,
                    "poly_msg_rate": poly_rate,
                    "binance_msg_rate": bin_rate,
                }
            )

    def snapshot(self) -> dict[str, Any]:
        """Return a JSON-serializable snapshot of live recorder state."""
        with self._lock:
            clob_feed = self._clob_feed
            binance_feed = self._binance_feed
            writer = self._writer
            queue_maxsize = self._queue_maxsize
            instant_rates = dict(self._instant_rates)
            price_history_copy = list(self.price_history)
            recent_trades_copy = list(self.recent_trades)[:40]
            recent_events_copy = list(self.recent_events)[:40]
            started_mono = self._started_mono

        feeds_data: list[dict[str, Any]] = []
        for feed in (clob_feed, binance_feed):
            if feed is None:
                continue
            st = feed.stats
            up_s = st.current_uptime_seconds()
            feeds_data.append(
                {
                    "feed": st.feed,
                    "connected": st.connected,
                    "uptime_seconds": round(up_s, 1),
                    "total_messages": st.total_messages,
                    "avg_msg_rate": round(st.total_messages / up_s, 2) if up_s > 0 else 0.0,
                    "instant_msg_rate": instant_rates.get(st.feed, 0.0),
                    "gap_count": st.gap_count,
                    "last_msg_ts_ns": st.last_msg_ts_ns,
                    "last_exchange_ts_ms": st.last_exchange_ts_ms,
                }
            )

        writer_data: dict[str, Any] = {}
        if writer is not None:
            writer_data = {
                "queue_size": writer.queue_size,
                "queue_maxsize": queue_maxsize,
                "total_written": writer.total_written,
                "total_files": writer.total_files,
                "dropped_rows": writer.dropped_rows,
            }

        binance_data: dict[str, Any] = {}
        if binance_feed is not None:
            ob = binance_feed.orderbook
            top_res = _safe_top_n(ob.book, 12)
            if top_res is not None:
                top_bids, top_asks = top_res
                best_bid = top_bids[0]["price"] if top_bids else None
                best_ask = top_asks[0]["price"] if top_asks else None
                mid_price = ((best_bid + best_ask) / 2.0) if (best_bid is not None and best_ask is not None) else None
                spread = (best_ask - best_bid) if (best_bid is not None and best_ask is not None) else None
                binance_data = {
                    "symbol": ob.symbol,
                    "synced": ob.synced,
                    "last_update_id": ob.last_update_id,
                    "best_bid": best_bid,
                    "best_ask": best_ask,
                    "mid_price": mid_price,
                    "spread": spread,
                    "bids": top_bids,
                    "asks": top_asks,
                }
                with self._lock:
                    self._last_binance_data = dict(binance_data)
            else:
                with self._lock:
                    binance_data = dict(self._last_binance_data)

        return {
            "run_id": self.run_id,
            "region": self.region,
            "uptime_s": round(time.monotonic() - started_mono, 1),
            "writer": writer_data,
            "feeds": feeds_data,
            "active_markets": self._get_active_markets_books(),
            "binance": binance_data,
            "price_history": price_history_copy,
            "recent_trades": recent_trades_copy,
            "recent_events": recent_events_copy,
        }
