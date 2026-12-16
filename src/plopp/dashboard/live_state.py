"""In-memory telemetry bridge between active feeds and the real-time dashboard."""

from __future__ import annotations

import time
from collections import deque
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from plopp.feeds.binance_spot import BinanceSpotFeed
    from plopp.feeds.polymarket_clob import PolymarketClobFeed
    from plopp.feeds.polymarket_discovery import PolymarketDiscovery
    from plopp.storage.parquet_writer import ParquetBatchWriter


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

        self.price_history: deque[dict[str, Any]] = deque(maxlen=360)
        self.recent_trades: deque[dict[str, Any]] = deque(maxlen=80)
        self.recent_events: deque[dict[str, Any]] = deque(maxlen=60)

        self._prev_sample_mono = time.monotonic()
        self._prev_msg_counts: dict[str, int] = {}
        self._instant_rates: dict[str, float] = {}

    def attach(
        self,
        *,
        clob_feed: PolymarketClobFeed | None = None,
        binance_feed: BinanceSpotFeed | None = None,
        discovery: PolymarketDiscovery | None = None,
        writer: ParquetBatchWriter | None = None,
        queue_maxsize: int = 0,
    ) -> None:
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
        if self._discovery is None or self._clob_feed is None:
            return []

        tokens = self._clob_feed.tokens
        books = self._clob_feed.books
        known = self._discovery.known_markets

        by_slug: dict[str, dict[str, Any]] = {}
        for tid, meta in tokens.items():
            slug = meta.market_slug
            if slug not in by_slug:
                km = known.get(slug, {})
                tf = str(km.get("timeframe") or "")
                tf_secs = {"5m": 300, "15m": 900, "1h": 3600, "4h": 14400, "1d": 86400}.get(tf, 900)
                by_slug[slug] = {
                    "slug": slug,
                    "condition_id": meta.condition_id,
                    "question": km.get("question", slug),
                    "timeframe": tf or "15m",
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
                top_bids, top_asks = pbook.book.top_n(12)
                by_slug[slug]["outcomes"][meta.outcome] = {
                    "asset_id": tid,
                    "synced": pbook.synced,
                    "tick_size": pbook.tick_size,
                    "best_bid": pbook.book.best_bid(),
                    "best_ask": pbook.book.best_ask(),
                    "mid_price": pbook.book.mid_price(),
                    "spread": pbook.book.spread(),
                    "bids": top_bids,
                    "asks": top_asks,
                }
        return sorted(by_slug.values(), key=lambda m: m.get("end_ts") or 0.0)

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
        now_m = time.monotonic()
        dt_s = max(0.1, now_m - self._prev_sample_mono)
        self._prev_sample_mono = now_m

        for feed in (self._clob_feed, self._binance_feed):
            if feed is None:
                continue
            name = feed.stats.feed
            cur = feed.stats.total_messages
            prev = self._prev_msg_counts.get(name, cur)
            self._instant_rates[name] = round(max(0, cur - prev) / dt_s, 2)
            self._prev_msg_counts[name] = cur

        btc_mid: float | None = None
        if self._binance_feed is not None and self._binance_feed.orderbook.synced:
            btc_mid = self._binance_feed.orderbook.book.mid_price()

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

        self.price_history.append(
            {
                "ts_ms": int(time.time() * 1000),
                "btc_mid": btc_mid,
                "poly_up_mid": poly_up_mid,
                "poly_down_mid": poly_down_mid,
                "price_to_beat": price_to_beat,
                "active_slug": active_slug,
                "poly_msg_rate": self._instant_rates.get("polymarket_clob", 0.0),
                "binance_msg_rate": self._instant_rates.get("binance_spot", 0.0),
            }
        )

    def snapshot(self) -> dict[str, Any]:
        """Return a JSON-serializable snapshot of live recorder state."""
        feeds_data: list[dict[str, Any]] = []
        for feed in (self._clob_feed, self._binance_feed):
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
                    "instant_msg_rate": self._instant_rates.get(st.feed, 0.0),
                    "gap_count": st.gap_count,
                    "last_msg_ts_ns": st.last_msg_ts_ns,
                    "last_exchange_ts_ms": st.last_exchange_ts_ms,
                }
            )

        writer_data: dict[str, Any] = {}
        if self._writer is not None:
            writer_data = {
                "queue_size": self._writer.queue_size,
                "queue_maxsize": self._queue_maxsize,
                "total_written": self._writer.total_written,
                "total_files": self._writer.total_files,
                "dropped_rows": self._writer.dropped_rows,
            }

        binance_data: dict[str, Any] = {}
        if self._binance_feed is not None:
            ob = self._binance_feed.orderbook
            top_bids, top_asks = ob.book.top_n(12)
            binance_data = {
                "symbol": ob.symbol,
                "synced": ob.synced,
                "last_update_id": ob.last_update_id,
                "best_bid": ob.book.best_bid(),
                "best_ask": ob.book.best_ask(),
                "mid_price": ob.book.mid_price(),
                "spread": ob.book.spread(),
                "bids": top_bids,
                "asks": top_asks,
            }

        return {
            "run_id": self.run_id,
            "region": self.region,
            "uptime_s": round(time.monotonic() - self._started_mono, 1),
            "writer": writer_data,
            "feeds": feeds_data,
            "active_markets": self._get_active_markets_books(),
            "binance": binance_data,
            "price_history": list(self.price_history),
            "recent_trades": list(self.recent_trades)[:40],
            "recent_events": list(self.recent_events)[:40],
        }
