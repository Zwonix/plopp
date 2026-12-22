"""Explicit PyArrow schemas for all append-only Parquet market-data tables."""

from __future__ import annotations

import pyarrow as pa

LEVEL_STRUCT = pa.struct([("price", pa.float64()), ("size", pa.float64())])
LEVEL_LIST = pa.list_(LEVEL_STRUCT)

SCHEMAS: dict[str, pa.Schema] = {
    "polymarket_book_snapshots": pa.schema(
        [
            pa.field("recv_ts_ns", pa.int64(), nullable=False),
            pa.field("monotonic_ns", pa.int64(), nullable=False),
            pa.field("exchange_ts_ms", pa.int64(), nullable=True),
            pa.field("local_seq", pa.int64(), nullable=False),
            pa.field("market_slug", pa.string(), nullable=False),
            pa.field("condition_id", pa.string(), nullable=False),
            pa.field("asset_id", pa.string(), nullable=False),
            pa.field("outcome", pa.string(), nullable=False),
            pa.field("source_kind", pa.string(), nullable=False),
            pa.field("book_hash", pa.string(), nullable=True),
            pa.field("bids", LEVEL_LIST, nullable=False),
            pa.field("asks", LEVEL_LIST, nullable=False),
            pa.field("best_bid", pa.float64(), nullable=True),
            pa.field("best_ask", pa.float64(), nullable=True),
            pa.field("mid_price", pa.float64(), nullable=True),
            pa.field("spread", pa.float64(), nullable=True),
            pa.field("tick_size", pa.float64(), nullable=True),
        ]
    ),
    "polymarket_book_deltas": pa.schema(
        [
            pa.field("recv_ts_ns", pa.int64(), nullable=False),
            pa.field("monotonic_ns", pa.int64(), nullable=False),
            pa.field("exchange_ts_ms", pa.int64(), nullable=True),
            pa.field("local_seq", pa.int64(), nullable=False),
            pa.field("market_slug", pa.string(), nullable=False),
            pa.field("condition_id", pa.string(), nullable=False),
            pa.field("asset_id", pa.string(), nullable=False),
            pa.field("outcome", pa.string(), nullable=False),
            pa.field("side", pa.string(), nullable=False),
            pa.field("price", pa.float64(), nullable=False),
            pa.field("size", pa.float64(), nullable=False),
            pa.field("best_bid", pa.float64(), nullable=True),
            pa.field("best_ask", pa.float64(), nullable=True),
            pa.field("book_hash", pa.string(), nullable=True),
            pa.field("epoch", pa.string(), nullable=True),
        ]
    ),
    "polymarket_trades": pa.schema(
        [
            pa.field("recv_ts_ns", pa.int64(), nullable=False),
            pa.field("monotonic_ns", pa.int64(), nullable=False),
            pa.field("exchange_ts_ms", pa.int64(), nullable=True),
            pa.field("local_seq", pa.int64(), nullable=False),
            pa.field("market_slug", pa.string(), nullable=False),
            pa.field("condition_id", pa.string(), nullable=False),
            pa.field("asset_id", pa.string(), nullable=False),
            pa.field("outcome", pa.string(), nullable=False),
            pa.field("side", pa.string(), nullable=False),
            pa.field("price", pa.float64(), nullable=False),
            pa.field("size", pa.float64(), nullable=False),
            pa.field("fee_rate_bps", pa.float64(), nullable=True),
        ]
    ),
    "polymarket_best_bid_ask": pa.schema(
        [
            pa.field("recv_ts_ns", pa.int64(), nullable=False),
            pa.field("monotonic_ns", pa.int64(), nullable=False),
            pa.field("exchange_ts_ms", pa.int64(), nullable=True),
            pa.field("local_seq", pa.int64(), nullable=False),
            pa.field("market_slug", pa.string(), nullable=False),
            pa.field("condition_id", pa.string(), nullable=False),
            pa.field("asset_id", pa.string(), nullable=False),
            pa.field("outcome", pa.string(), nullable=False),
            pa.field("best_bid", pa.float64(), nullable=True),
            pa.field("best_ask", pa.float64(), nullable=True),
            pa.field("spread", pa.float64(), nullable=True),
        ]
    ),
    "polymarket_tick_size_changes": pa.schema(
        [
            pa.field("recv_ts_ns", pa.int64(), nullable=False),
            pa.field("monotonic_ns", pa.int64(), nullable=False),
            pa.field("exchange_ts_ms", pa.int64(), nullable=True),
            pa.field("local_seq", pa.int64(), nullable=False),
            pa.field("market_slug", pa.string(), nullable=False),
            pa.field("condition_id", pa.string(), nullable=False),
            pa.field("asset_id", pa.string(), nullable=False),
            pa.field("outcome", pa.string(), nullable=False),
            pa.field("old_tick_size", pa.float64(), nullable=True),
            pa.field("new_tick_size", pa.float64(), nullable=False),
            pa.field("side", pa.string(), nullable=True),
        ]
    ),
    "polymarket_lifecycle": pa.schema(
        [
            pa.field("recv_ts_ns", pa.int64(), nullable=False),
            pa.field("monotonic_ns", pa.int64(), nullable=False),
            pa.field("exchange_ts_ms", pa.int64(), nullable=True),
            pa.field("local_seq", pa.int64(), nullable=False),
            pa.field("event_type", pa.string(), nullable=False),
            pa.field("market_slug", pa.string(), nullable=False),
            pa.field("condition_id", pa.string(), nullable=False),
            pa.field("payload_json", pa.string(), nullable=False),
        ]
    ),
    "binance_book_snapshots": pa.schema(
        [
            pa.field("recv_ts_ns", pa.int64(), nullable=False),
            pa.field("monotonic_ns", pa.int64(), nullable=False),
            pa.field("exchange_ts_ms", pa.int64(), nullable=True),
            pa.field("local_seq", pa.int64(), nullable=False),
            pa.field("symbol", pa.string(), nullable=False),
            pa.field("last_update_id", pa.int64(), nullable=False),
            pa.field("source_kind", pa.string(), nullable=False),
            pa.field("bids", LEVEL_LIST, nullable=False),
            pa.field("asks", LEVEL_LIST, nullable=False),
            pa.field("best_bid", pa.float64(), nullable=True),
            pa.field("best_ask", pa.float64(), nullable=True),
            pa.field("mid_price", pa.float64(), nullable=True),
            pa.field("spread", pa.float64(), nullable=True),
        ]
    ),
    "binance_book_deltas": pa.schema(
        [
            pa.field("recv_ts_ns", pa.int64(), nullable=False),
            pa.field("monotonic_ns", pa.int64(), nullable=False),
            pa.field("exchange_ts_ms", pa.int64(), nullable=True),
            pa.field("local_seq", pa.int64(), nullable=False),
            pa.field("symbol", pa.string(), nullable=False),
            pa.field("first_update_id", pa.int64(), nullable=False),
            pa.field("final_update_id", pa.int64(), nullable=False),
            pa.field("bids", LEVEL_LIST, nullable=False),
            pa.field("asks", LEVEL_LIST, nullable=False),
        ]
    ),
    "binance_trades": pa.schema(
        [
            pa.field("recv_ts_ns", pa.int64(), nullable=False),
            pa.field("monotonic_ns", pa.int64(), nullable=False),
            pa.field("exchange_ts_ms", pa.int64(), nullable=True),
            pa.field("trade_ts_ms", pa.int64(), nullable=True),
            pa.field("local_seq", pa.int64(), nullable=False),
            pa.field("symbol", pa.string(), nullable=False),
            pa.field("agg_trade_id", pa.int64(), nullable=False),
            pa.field("first_trade_id", pa.int64(), nullable=False),
            pa.field("last_trade_id", pa.int64(), nullable=False),
            pa.field("price", pa.float64(), nullable=False),
            pa.field("quantity", pa.float64(), nullable=False),
            pa.field("is_buyer_maker", pa.bool_(), nullable=False),
        ]
    ),
    "system_gap_events": pa.schema(
        [
            pa.field("recv_ts_ns", pa.int64(), nullable=False),
            pa.field("monotonic_ns", pa.int64(), nullable=False),
            pa.field("feed", pa.string(), nullable=False),
            pa.field("stream", pa.string(), nullable=False),
            pa.field("reason", pa.string(), nullable=False),
            pa.field("expected_seq", pa.int64(), nullable=True),
            pa.field("actual_seq", pa.int64(), nullable=True),
            pa.field("gap_duration_ms", pa.float64(), nullable=True),
            pa.field("details", pa.string(), nullable=False),
        ]
    ),
    "system_telemetry": pa.schema(
        [
            pa.field("recv_ts_ns", pa.int64(), nullable=False),
            pa.field("monotonic_ns", pa.int64(), nullable=False),
            pa.field("metric_type", pa.string(), nullable=False),
            pa.field("region", pa.string(), nullable=False),
            pa.field("target", pa.string(), nullable=False),
            pa.field("value", pa.float64(), nullable=True),
            pa.field("unit", pa.string(), nullable=False),
            pa.field("details", pa.string(), nullable=False),
        ]
    ),
    "coinbase_book_snapshots": pa.schema(
        [
            pa.field("recv_ts_ns", pa.int64(), nullable=False),
            pa.field("monotonic_ns", pa.int64(), nullable=False),
            pa.field("exchange_ts_ms", pa.int64(), nullable=True),
            pa.field("local_seq", pa.int64(), nullable=False),
            pa.field("symbol", pa.string(), nullable=False),
            pa.field("source_kind", pa.string(), nullable=False),
            pa.field("bids", LEVEL_LIST, nullable=False),
            pa.field("asks", LEVEL_LIST, nullable=False),
            pa.field("best_bid", pa.float64(), nullable=True),
            pa.field("best_ask", pa.float64(), nullable=True),
            pa.field("mid_price", pa.float64(), nullable=True),
            pa.field("spread", pa.float64(), nullable=True),
        ]
    ),
    "coinbase_trades": pa.schema(
        [
            pa.field("recv_ts_ns", pa.int64(), nullable=False),
            pa.field("monotonic_ns", pa.int64(), nullable=False),
            pa.field("exchange_ts_ms", pa.int64(), nullable=True),
            pa.field("local_seq", pa.int64(), nullable=False),
            pa.field("symbol", pa.string(), nullable=False),
            pa.field("trade_id", pa.int64(), nullable=False),
            pa.field("sequence", pa.int64(), nullable=True),
            pa.field("side", pa.string(), nullable=False),
            pa.field("price", pa.float64(), nullable=False),
            pa.field("size", pa.float64(), nullable=False),
        ]
    ),
    "kraken_book_snapshots": pa.schema(
        [
            pa.field("recv_ts_ns", pa.int64(), nullable=False),
            pa.field("monotonic_ns", pa.int64(), nullable=False),
            pa.field("exchange_ts_ms", pa.int64(), nullable=True),
            pa.field("local_seq", pa.int64(), nullable=False),
            pa.field("symbol", pa.string(), nullable=False),
            pa.field("source_kind", pa.string(), nullable=False),
            pa.field("checksum", pa.int64(), nullable=True),
            pa.field("bids", LEVEL_LIST, nullable=False),
            pa.field("asks", LEVEL_LIST, nullable=False),
            pa.field("best_bid", pa.float64(), nullable=True),
            pa.field("best_ask", pa.float64(), nullable=True),
            pa.field("mid_price", pa.float64(), nullable=True),
            pa.field("spread", pa.float64(), nullable=True),
        ]
    ),
    "kraken_trades": pa.schema(
        [
            pa.field("recv_ts_ns", pa.int64(), nullable=False),
            pa.field("monotonic_ns", pa.int64(), nullable=False),
            pa.field("exchange_ts_ms", pa.int64(), nullable=True),
            pa.field("local_seq", pa.int64(), nullable=False),
            pa.field("symbol", pa.string(), nullable=False),
            pa.field("trade_id", pa.int64(), nullable=False),
            pa.field("side", pa.string(), nullable=False),
            pa.field("ord_type", pa.string(), nullable=True),
            pa.field("price", pa.float64(), nullable=False),
            pa.field("size", pa.float64(), nullable=False),
        ]
    ),
    "oracle_ticks": pa.schema(
        [
            pa.field("recv_ts_ns", pa.int64(), nullable=False),
            pa.field("monotonic_ns", pa.int64(), nullable=False),
            pa.field("exchange_ts_ms", pa.int64(), nullable=True),
            pa.field("local_seq", pa.int64(), nullable=False),
            pa.field("asset", pa.string(), nullable=False),
            pa.field("source", pa.string(), nullable=False),
            pa.field("feed_kind", pa.string(), nullable=False),
            pa.field("is_proxy", pa.bool_(), nullable=False),
            pa.field("spot_price", pa.float64(), nullable=False),
            pa.field("twap_60s", pa.float64(), nullable=False),
            pa.field("cadence_ms", pa.float64(), nullable=True),
        ]
    ),
    "deribit_options_chain": pa.schema(
        [
            pa.field("recv_ts_ns", pa.int64(), nullable=False),
            pa.field("monotonic_ns", pa.int64(), nullable=False),
            pa.field("exchange_ts_ms", pa.int64(), nullable=True),
            pa.field("local_seq", pa.int64(), nullable=False),
            pa.field("currency", pa.string(), nullable=False),
            pa.field("instrument_name", pa.string(), nullable=False),
            pa.field("expiry_ts_ms", pa.int64(), nullable=False),
            pa.field("expiry_str", pa.string(), nullable=False),
            pa.field("strike", pa.float64(), nullable=False),
            pa.field("option_type", pa.string(), nullable=False),
            pa.field("underlying_index", pa.string(), nullable=True),
            pa.field("underlying_price", pa.float64(), nullable=True),
            pa.field("mark_price", pa.float64(), nullable=True),
            pa.field("mark_iv", pa.float64(), nullable=True),
            pa.field("bid_price", pa.float64(), nullable=True),
            pa.field("ask_price", pa.float64(), nullable=True),
            pa.field("mid_price", pa.float64(), nullable=True),
            pa.field("open_interest", pa.float64(), nullable=True),
            pa.field("volume_usd", pa.float64(), nullable=True),
            pa.field("interest_rate", pa.float64(), nullable=True),
        ]
    ),
    "deribit_perp_context": pa.schema(
        [
            pa.field("recv_ts_ns", pa.int64(), nullable=False),
            pa.field("monotonic_ns", pa.int64(), nullable=False),
            pa.field("exchange_ts_ms", pa.int64(), nullable=True),
            pa.field("local_seq", pa.int64(), nullable=False),
            pa.field("currency", pa.string(), nullable=False),
            pa.field("instrument_name", pa.string(), nullable=False),
            pa.field("mark_price", pa.float64(), nullable=True),
            pa.field("index_price", pa.float64(), nullable=True),
            pa.field("best_bid_price", pa.float64(), nullable=True),
            pa.field("best_ask_price", pa.float64(), nullable=True),
            pa.field("open_interest", pa.float64(), nullable=True),
            pa.field("funding_8h", pa.float64(), nullable=True),
            pa.field("current_funding", pa.float64(), nullable=True),
            pa.field("dvol", pa.float64(), nullable=True),
            pa.field("dvol_ts_ms", pa.int64(), nullable=True),
        ]
    ),
}
