# Data Dictionary & Storage Schema

All raw market data is stored strictly **append-only** in Apache Parquet (ZSTD level-3 compressed by default, page checksums and column statistics enabled) partitioned by `source`, `table`, and UTC date:

```
data/raw/
  source=<source>/
    table=<table>/
      date=YYYY-MM-DD/
        part-<utc_compact>-<run_id8>-<seq6>.parquet
        hour-<YYYY-MM-DDTHH>-<idx4>.parquet      # intraday closed-hour compaction
        compact-<YYYY-MM-DD>-<idx4>.parquet     # closed UTC day compaction
```

Raw flush files are written atomically via `.<filename>.tmp` + `os.replace()` and **never overwritten or modified**. Closed hours and closed UTC days can be losslessly compacted via `compact_closed_hours()` and `compact_closed_partitions()`, which verify exact row counts, timestamp counts, min/max `recv_ts_ns`, 64-bit modular timestamp sums (`PartitionDigest`), and Parquet page checksums before atomically swapping outputs. Data gaps are explicitly recorded in `system_gap_events` and `metadata.sqlite:gap_events` and are **never silently interpolated**.

---

## 1. Timestamping, Monotonicity & Point-in-Time Guarantees

### 1.1 Dual-Clock Capture & Common Columns

Every incoming WS frame or REST response is stamped at arrival via `plopp.telemetry.clock.now_ns()` -> `(time.time_ns(), time.monotonic_ns())` before parsing or queueing:

| Column | Arrow Type | Nullable | Description |
|---|---|---|---|
| `recv_ts_ns` | `int64` | No | Local UTC wall-clock receive timestamp (`time.time_ns()`), monitored via `chronyc` / `w32tm` / UDP SNTP. |
| `monotonic_ns` | `int64` | No | Local monotonic clock (`time.monotonic_ns()`), guaranteed non-decreasing intra-process even across NTP slews or wall-clock steps. |
| `exchange_ts_ms` | `int64` | Yes | Exchange/venue-supplied event timestamp in Unix milliseconds (`null` for REST snapshots or local system rows without venue timestamp). |
| `local_seq` | `int64` | No | Strictly monotonically increasing per-process event sequence number within the feed/table. |

Nested order book level type (`LEVEL_LIST`):
`list<struct<price: double, size: double>>` (`LEVEL_STRUCT`) — `bids` are always stored sorted descending by `price`; `asks` are always stored sorted ascending by `price`.

### 1.2 Monotonicity, Ordering & Partition Routing Guarantees

1. **Exact UTC Date Partitioning**: `ParquetBatchWriter` computes `date=YYYY-MM-DD` using exact integer arithmetic (`recv_ts_ns // 86_400_000_000_000`), avoiding float64 precision loss or local-timezone midnight drift.
2. **Intra-Process & Replay Ordering**: `monotonic_ns` and `local_seq` provide a deterministic tie-breaker when two events share the same `recv_ts_ns` (or if wall clock steps backwards under NTP adjustment). `PointInTimeReader.load_table()` sorts results by `["recv_ts_ns", "monotonic_ns", "local_seq"]` with `maintain_order=True`. `MarketDataReplayer.stream()` merges across all selected tables via a min-heap keyed by `(recv_ts_ns, tie_seq)`.
3. **Zero Silent Interpolation & Gap Marking**: Disconnects, heartbeat timeouts, data stalls (`PONG`-only connections), sequence gaps (`BinanceOrderBook`, `PolymarketBook`), failed REST resyncs, and queue backpressure drops (`parquet_queue_full`) emit explicit rows into both `system_gap_events` (Parquet) and `gap_events` (SQLite).
4. **Clock Drift Guard**: `probe_clock_drift()` records NTP offset in `clock_drift` and `system_telemetry` (`clock_drift_ms`). Any market window overlapping `|offset_ms| > 100.0` ms is mechanically excluded (`clock_drift_gt_100ms`) in `PointInTimeReader.evaluate_exclusions()`.
5. **Point-in-Time & Forward-Holdout Enforcement**:
   - `PointInTimeReader` enforces `recv_ts_ns <= effective_end` (capped at `freeze_ts_ns` unless explicitly unlocked once via `holdout_unlock=True` and logged to `data_access_log` + `holdout_state`).
   - `PointInTimeReader.load_metadata()` strips `winning_outcome`, `final_price`, and `resolved_ts_ns` (resetting `closed = 0`, `resolution_status = "active"`, `raw_json = "{}"`) for any market whose `resolved_ts_ns` is missing or `> effective_end`, preventing future-settlement leakage.
   - `extract_pit_features_asof()` strictly filters all inputs to `recv_ts_ns <= decision_ts_ns`.

### 1.3 `is_proxy` Oracle Semantics

- Polymarket crypto Up/Down markets settle against **Chainlink Data Streams** (e.g. `https://data.chain.link/streams/btc-usd-twap-60s-streams`), whereas Binance (`BTCUSDT`, `ETHUSDT`), Coinbase (`BTC-USD`, `ETH-USD`), and Kraken (`BTC/USD`, `ETH/USD`) feeds are **exchange-specific spot proxies**, not the settlement oracle itself.
- The dormant `OracleConfig` model (`src/plopp/config.py`, `enabled: bool = False`) includes an explicit `is_proxy: bool = True` flag.
- **Invariant**: Any future `oracle_*` Parquet table or oracle reference feed **must** attach `is_proxy: bool`:
  - `is_proxy = true`: Sourced from an exchange composite, aggregated index, or non-canonical proxy feed (must **not** be treated as exact settlement truth when computing expiry basis or settlement arbitrage).
  - `is_proxy = false`: Sourced directly from the verified canonical resolution oracle stream named in `markets.resolution_source`.

---

## 2. Raw Parquet Tables (11 Active Schemas in `src/plopp/storage/schemas.py`)

### 2.1 `source=polymarket / table=polymarket_book_snapshots`
Full L2 order book snapshots from CLOB WS `book` events or REST `/book` resyncs.

| Column | Arrow Type | Nullable | Description |
|---|---|---|---|
| `recv_ts_ns` | `int64` | No | Local UTC receive timestamp (ns). |
| `monotonic_ns` | `int64` | No | Local monotonic timestamp (ns). |
| `exchange_ts_ms` | `int64` | Yes | CLOB server timestamp (ms). |
| `local_seq` | `int64` | No | Per-process CLOB sequence counter. |
| `market_slug` | `string` | No | Gamma market slug (e.g. `btc-updown-15m-<ts>`, `eth-updown-5m-<ts>`). |
| `condition_id` | `string` | No | Polymarket condition ID (`0x...`). |
| `asset_id` | `string` | No | Outcome token ID (`clobTokenIds` entry). |
| `outcome` | `string` | No | Outcome label (e.g. `"Up"`, `"Down"`, `"Yes"`, `"No"`). |
| `source_kind` | `string` | No | `"ws_book"`, `"rest_snapshot"`, `"rest_snapshot:periodic"`, `"rest_snapshot:new_token_subscribe"`, or `"rest_snapshot:integrity_mismatch"`. |
| `book_hash` | `string` | Yes | CLOB order book hash. |
| `bids` | `LEVEL_LIST` | No | Descending bid levels `{price, size}`. |
| `asks` | `LEVEL_LIST` | No | Ascending ask levels `{price, size}`. |
| `best_bid` | `double` | Yes | Top bid price (`null` if bid side empty). |
| `best_ask` | `double` | Yes | Top ask price (`null` if ask side empty). |
| `mid_price` | `double` | Yes | `(best_bid + best_ask) / 2.0` (`null` if one-sided/empty). |
| `spread` | `double` | Yes | Exact decimal `best_ask - best_bid` (`null` if one-sided/empty). |
| `tick_size` | `double` | Yes | Minimum price increment for the token. |

### 2.2 `source=polymarket / table=polymarket_book_deltas`
Incremental price-level updates from CLOB WS `price_change` messages. `size` is the **new aggregate resting size** at `price` (`0.0` removes the price level).

| Column | Arrow Type | Nullable | Description |
|---|---|---|---|
| `recv_ts_ns` | `int64` | No | Local UTC receive timestamp (ns). |
| `monotonic_ns` | `int64` | No | Local monotonic timestamp (ns). |
| `exchange_ts_ms` | `int64` | Yes | CLOB server timestamp (ms). |
| `local_seq` | `int64` | No | Per-process CLOB sequence counter. |
| `market_slug` | `string` | No | Market slug. |
| `condition_id` | `string` | No | Polymarket condition ID. |
| `asset_id` | `string` | No | Outcome token ID. |
| `outcome` | `string` | No | Outcome label. |
| `side` | `string` | No | Raw CLOB side (`"BUY"`, `"SELL"`, `"BID"`, `"ASK"`). |
| `price` | `double` | No | Limit price in `[0.0, 1.0]`. |
| `size` | `double` | No | New aggregate resting size at `price` (`0.0` = delete level). |
| `best_bid` | `double` | Yes | Venue-reported post-delta best bid (may use `0` sentinel for empty bids). |
| `best_ask` | `double` | Yes | Venue-reported post-delta best ask (may use `1` sentinel for empty asks). |
| `book_hash` | `string` | Yes | Venue-reported book hash. |
| `epoch` | `string` | Yes | Venue-reported book epoch string if present. |

### 2.3 `source=polymarket / table=polymarket_trades`
Executed trades from CLOB WS `last_trade_price` events.

| Column | Arrow Type | Nullable | Description |
|---|---|---|---|
| `recv_ts_ns` | `int64` | No | Local UTC receive timestamp (ns). |
| `monotonic_ns` | `int64` | No | Local monotonic timestamp (ns). |
| `exchange_ts_ms` | `int64` | Yes | CLOB server timestamp (ms). |
| `local_seq` | `int64` | No | Per-process CLOB sequence counter. |
| `market_slug` | `string` | No | Market slug. |
| `condition_id` | `string` | No | Polymarket condition ID. |
| `asset_id` | `string` | No | Outcome token ID. |
| `outcome` | `string` | No | Outcome label. |
| `side` | `string` | No | Trade side (`"BUY"` or `"SELL"`). |
| `price` | `double` | No | Execution price. |
| `size` | `double` | No | Executed share quantity. |
| `fee_rate_bps` | `double` | Yes | Venue-reported fee rate in basis points. |

### 2.4 `source=polymarket / table=polymarket_best_bid_ask`
Top-of-book ticks from CLOB WS `best_bid_ask` events (`custom_feature_enabled: true`).

| Column | Arrow Type | Nullable | Description |
|---|---|---|---|
| `recv_ts_ns` | `int64` | No | Local UTC receive timestamp (ns). |
| `monotonic_ns` | `int64` | No | Local monotonic timestamp (ns). |
| `exchange_ts_ms` | `int64` | Yes | CLOB server timestamp (ms). |
| `local_seq` | `int64` | No | Per-process CLOB sequence counter. |
| `market_slug` | `string` | No | Market slug. |
| `condition_id` | `string` | No | Polymarket condition ID. |
| `asset_id` | `string` | No | Outcome token ID. |
| `outcome` | `string` | No | Outcome label. |
| `best_bid` | `double` | Yes | Best bid price. |
| `best_ask` | `double` | Yes | Best ask price. |
| `spread` | `double` | Yes | Reported spread (`best_ask - best_bid`). |

### 2.5 `source=polymarket / table=polymarket_tick_size_changes`
Tick size threshold transitions (e.g. `0.01 -> 0.001`) from CLOB WS `tick_size_change` events.

| Column | Arrow Type | Nullable | Description |
|---|---|---|---|
| `recv_ts_ns` | `int64` | No | Local UTC receive timestamp (ns). |
| `monotonic_ns` | `int64` | No | Local monotonic timestamp (ns). |
| `exchange_ts_ms` | `int64` | Yes | CLOB server timestamp (ms). |
| `local_seq` | `int64` | No | Per-process CLOB sequence counter. |
| `market_slug` | `string` | No | Market slug. |
| `condition_id` | `string` | No | Polymarket condition ID. |
| `asset_id` | `string` | No | Outcome token ID. |
| `outcome` | `string` | No | Outcome label. |
| `old_tick_size` | `double` | Yes | Prior minimum tick size. |
| `new_tick_size` | `double` | No | Updated minimum tick size. |
| `side` | `string` | Yes | Side indicator if supplied by WS event. |

### 2.6 `source=polymarket / table=polymarket_lifecycle`
Market lifecycle WS events (`new_market`, `market_resolved`) and Gamma discovery transitions (`discovered`, `metadata_updated`, `resolved`).

| Column | Arrow Type | Nullable | Description |
|---|---|---|---|
| `recv_ts_ns` | `int64` | No | Local UTC receive timestamp (ns). |
| `monotonic_ns` | `int64` | No | Local monotonic timestamp (ns). |
| `exchange_ts_ms` | `int64` | Yes | Venue timestamp if emitted via CLOB WS (`null` for Gamma discovery). |
| `local_seq` | `int64` | No | Per-process sequence counter (discovery or CLOB). |
| `event_type` | `string` | No | `"discovered"`, `"metadata_updated"`, `"resolved"`, `"new_market"`, or `"market_resolved"`. |
| `market_slug` | `string` | No | Market slug. |
| `condition_id` | `string` | No | Polymarket condition ID. |
| `payload_json` | `string` | No | Compact JSON summary or raw WS lifecycle payload. |

### 2.7 `source=binance / table=binance_book_snapshots`
Synchronized Binance spot L2 book snapshots (initial/recovery REST `/api/v3/depth` sync and periodic top-N verification snapshots). Supports single-symbol (`BTCUSDT`) and multi-symbol (`BTCUSDT`, `ETHUSDT`, etc.).

| Column | Arrow Type | Nullable | Description |
|---|---|---|---|
| `recv_ts_ns` | `int64` | No | Local UTC receive timestamp (ns). |
| `monotonic_ns` | `int64` | No | Local monotonic timestamp (ns). |
| `exchange_ts_ms` | `int64` | Yes | Always `null` for REST `/api/v3/depth` and periodic top-N snapshots. |
| `local_seq` | `int64` | No | Per-process Binance snapshot sequence counter. |
| `symbol` | `string` | No | Uppercase Binance spot symbol (e.g. `"BTCUSDT"`, `"ETHUSDT"`). |
| `last_update_id` | `int64` | No | Synchronized `BinanceOrderBook.last_update_id`. |
| `source_kind` | `string` | No | `"rest_sync"`, `"rest_sync:<reason>"`, or `"periodic_top_n"`. |
| `bids` | `LEVEL_LIST` | No | Descending top-N bid levels `{price, size}`. |
| `asks` | `LEVEL_LIST` | No | Ascending top-N ask levels `{price, size}`. |
| `best_bid` | `double` | Yes | Top bid price. |
| `best_ask` | `double` | Yes | Top ask price. |
| `mid_price` | `double` | Yes | `(best_bid + best_ask) / 2.0`. |
| `spread` | `double` | Yes | Exact decimal `best_ask - best_bid`. |

### 2.8 `source=binance / table=binance_book_deltas`
Raw Binance `@depth@100ms` incremental updates (`depthUpdate`).

| Column | Arrow Type | Nullable | Description |
|---|---|---|---|
| `recv_ts_ns` | `int64` | No | Local UTC receive timestamp (ns). |
| `monotonic_ns` | `int64` | No | Local monotonic timestamp (ns). |
| `exchange_ts_ms` | `int64` | Yes | Binance event time `E` (ms). |
| `local_seq` | `int64` | No | Per-process Binance delta sequence counter. |
| `symbol` | `string` | No | Binance symbol (e.g. `"BTCUSDT"`, `"ETHUSDT"`). |
| `first_update_id` | `int64` | No | First update ID `U` in frame. |
| `final_update_id` | `int64` | No | Final update ID `u` in frame. |
| `bids` | `LEVEL_LIST` | No | Incremental bid updates `{price, size}` (`0.0` removes level). |
| `asks` | `LEVEL_LIST` | No | Incremental ask updates `{price, size}` (`0.0` removes level). |

### 2.9 `source=binance / table=binance_trades`
Binance aggregated trades (`@aggTrade`, with fallback parsing for `@trade`).

| Column | Arrow Type | Nullable | Description |
|---|---|---|---|
| `recv_ts_ns` | `int64` | No | Local UTC receive timestamp (ns). |
| `monotonic_ns` | `int64` | No | Local monotonic timestamp (ns). |
| `exchange_ts_ms` | `int64` | Yes | Binance event time `E` (ms). |
| `trade_ts_ms` | `int64` | Yes | Trade execution time `T` (ms). |
| `local_seq` | `int64` | No | Per-process Binance trade sequence counter. |
| `symbol` | `string` | No | Binance symbol (e.g. `"BTCUSDT"`, `"ETHUSDT"`). |
| `agg_trade_id` | `int64` | No | Aggregated trade ID `a` (tracked independently per symbol for gap detection). |
| `first_trade_id` | `int64` | No | First raw trade ID `f`. |
| `last_trade_id` | `int64` | No | Last raw trade ID `l`. |
| `price` | `double` | No | Execution price `p`. |
| `quantity` | `double` | No | Trade quantity `q`. |
| `is_buyer_maker` | `bool` | No | `m` flag (`true` = seller-initiated market order). |

### 2.10 `source=system / table=system_gap_events`
Explicit data-quality gap markers (disconnects, heartbeat timeouts, data stalls, sequence gaps, book integrity mismatches, resync failures, queue backpressure drops, Parquet write errors).

| Column | Arrow Type | Nullable | Description |
|---|---|---|---|
| `recv_ts_ns` | `int64` | No | Local UTC timestamp when gap was detected/recorded (ns). |
| `monotonic_ns` | `int64` | No | Local monotonic timestamp (ns). |
| `feed` | `string` | No | Source feed name (e.g. `"polymarket_clob"`, `"binance_spot"`, `"system"`). |
| `stream` | `string` | No | Sub-stream or token/table identifier (e.g. `"ws"`, `"depth"`, `"aggTrade"`, `<asset_id>`). |
| `reason` | `string` | No | Machine-readable reason (`"heartbeat_timeout"`, `"data_stall_timeout"`, `"ws_closed"`, `"ws_exception"`, `"ws_reconnected"`, `"sequence_gap"`, `"trade_id_gap"`, `"book_integrity_mismatch"`, `"resync_failed"`, `"parquet_queue_full"`, `"parquet_write_error"`). |
| `expected_seq` | `int64` | Yes | Expected next sequence ID if applicable. |
| `actual_seq` | `int64` | Yes | Observed sequence ID if applicable. |
| `gap_duration_ms` | `double` | Yes | Measured gap/outage duration in milliseconds if applicable. |
| `details` | `string` | No | Diagnostic context string (e.g. `symbol=ETHUSDT`). |

### 2.11 `source=system / table=system_telemetry`
Periodic system health telemetry: NTP/chrony clock drift, per-endpoint HTTP RTT latency by configured hosting region, and disk usage.

| Column | Arrow Type | Nullable | Description |
|---|---|---|---|
| `recv_ts_ns` | `int64` | No | Local UTC probe timestamp (ns). |
| `monotonic_ns` | `int64` | No | Local monotonic probe timestamp (ns). |
| `metric_type` | `string` | No | `"clock_drift_ms"`, `"endpoint_rtt_ms"`, or `"disk_usage_pct"`. |
| `region` | `string` | No | Configured `AppConfig.region` label (e.g. `"eu-north-se-local"`). |
| `target` | `string` | No | Probe target (`"chronyc"`, `"w32tm"`, `"sntp:<host>"`, `"polymarket_gamma"`, `"polymarket_clob"`, `"binance_rest"`, or resolved data path). |
| `value` | `double` | Yes | Numeric measurement value. |
| `unit` | `string` | No | Measurement unit (`"ms"` or `"percent"`). |
| `details` | `string` | No | Auxiliary status or free-space context (e.g. `"status=200"`, `"free_gb=..."`). |

---

## 3. SQLite Metadata Database (`data/metadata.sqlite`)

Configured in `src/plopp/storage/metadata_db.py` with `PRAGMA busy_timeout=5000`, `PRAGMA journal_mode=WAL`, `PRAGMA synchronous=NORMAL`, `PRAGMA foreign_keys=ON`, `PRAGMA wal_autocheckpoint=1000`, and `PRAGMA temp_store=MEMORY`.

### 3.1 `markets`
Normalized Gamma market metadata, fee metadata, strike/final prices, and resolution tracking.

| Column | SQLite Type | Constraints | Description |
|---|---|---|---|
| `condition_id` | `TEXT` | `PRIMARY KEY` | Polymarket condition ID (`0x...`). |
| `market_id` | `TEXT` | Nullable | Gamma numeric/string market ID. |
| `slug` | `TEXT` | `NOT NULL` | Market slug (e.g. `btc-updown-15m-<ts>`). |
| `asset` | `TEXT` | `NOT NULL` | Lowercase underlying asset (`btc`, `eth`, etc.). |
| `timeframe` | `TEXT` | `NOT NULL` | Market duration/horizon tag (`5m`, `15m`, `1h`, `4h`, `1d`, `7d`). |
| `question` | `TEXT` | `NOT NULL` | Human-readable market question/title. |
| `description` | `TEXT` | `NOT NULL` | Full resolution criteria description. |
| `resolution_source` | `TEXT` | Nullable | Settlement oracle URL/description. |
| `price_to_beat` | `REAL` | Nullable | Reference strike / starting price (`eventMetadata.priceToBeat`). |
| `final_price` | `REAL` | Nullable | Final oracle settlement price (`eventMetadata.finalPrice`). |
| `event_start_time` | `TEXT` | Nullable | Window start timestamp (ISO-8601 UTC). |
| `end_date` | `TEXT` | Nullable | Window expiration timestamp (ISO-8601 UTC). |
| `outcomes_json` | `TEXT` | `NOT NULL` | JSON array of outcome labels (e.g. `["Up", "Down"]`). |
| `clob_token_ids_json` | `TEXT` | `NOT NULL` | JSON array of CLOB outcome token IDs. |
| `tick_size` | `REAL` | Nullable | Minimum order price tick size (`orderPriceMinTickSize`). |
| `min_order_size` | `REAL` | Nullable | Minimum order size (`orderMinSize`). |
| `fees_enabled` | `INTEGER` | Nullable | Boolean flag (`0`/`1`) from Gamma `feesEnabled`. |
| `fee_type` | `TEXT` | Nullable | Fee schedule identifier (e.g. `crypto_btc_5m_15m_fees`). |
| `closed` | `INTEGER` | `NOT NULL DEFAULT 0` | Boolean flag (`0`/`1`) indicating market closed. |
| `resolution_status` | `TEXT` | Nullable | `"active"`, `"pending_resolution"`, `"resolved"`, `"resolved_tie"`, or `"voided_or_stale"`. |
| `winning_outcome` | `TEXT` | Nullable | Resolved winning outcome label (`null` until resolved). |
| `discovered_ts_ns` | `INTEGER` | `NOT NULL` | Initial discovery UTC timestamp (ns, preserved across upserts). |
| `resolved_ts_ns` | `INTEGER` | Nullable | Resolution observation UTC timestamp (ns, preserved once set). |
| `updated_ts_ns` | `INTEGER` | `NOT NULL` | Latest metadata update UTC timestamp (ns). |
| `raw_json` | `TEXT` | `NOT NULL` | Raw Gamma `/events` JSON payload. |

**Indexes on `markets`**:
- `idx_markets_slug` ON `markets(slug)`
- `idx_markets_closed` ON `markets(closed, resolution_status)`
- `idx_markets_discovered_ts` ON `markets(discovered_ts_ns)`
- `idx_markets_end_date` ON `markets(end_date, discovered_ts_ns)`
- `idx_markets_unresolved` ON `markets(resolution_status, winning_outcome, event_start_time)`

### 3.2 `fee_snapshots`
Time-versioned Gamma + CLOB `/fee-rate` schedule snapshots used by `TimeVersionedFeeEngine`.

| Column | SQLite Type | Constraints | Description |
|---|---|---|---|
| `id` | `INTEGER` | `PRIMARY KEY AUTOINCREMENT` | Monotonic surrogate key. |
| `captured_ts_ns` | `INTEGER` | `NOT NULL` | UTC capture timestamp (ns). |
| `market_slug` | `TEXT` | `NOT NULL` | Market slug. |
| `condition_id` | `TEXT` | `NOT NULL` | Polymarket condition ID. |
| `token_id` | `TEXT` | `NOT NULL` | Primary CLOB token ID queried on `/fee-rate`. |
| `fee_type` | `TEXT` | Nullable | Gamma `feeType`. |
| `taker_base_fee` | `REAL` | Nullable | Gamma `takerBaseFee`. |
| `maker_base_fee` | `REAL` | Nullable | Gamma `makerBaseFee`. |
| `rebates_share_bps` | `REAL` | Nullable | Gamma `makerRebatesFeeShareBps`. |
| `clob_base_fee` | `REAL` | Nullable | Live CLOB `/fee-rate` `base_fee` response (`null` if unavailable). |
| `fee_schedule_json` | `TEXT` | Nullable | Compact JSON of Gamma `feeSchedule` (`rate`, `exponent`, `takerOnly`, `rebateRate`). |

**Indexes on `fee_snapshots`**:
- `idx_fee_snapshots_ts` ON `fee_snapshots(captured_ts_ns)`
- `idx_fee_snapshots_slug_ts` ON `fee_snapshots(market_slug, captured_ts_ns)`

### 3.3 `gap_events`
Relational mirror of `system_gap_events` for fast exclusion queries and dashboard health metrics.

| Column | SQLite Type | Constraints | Description |
|---|---|---|---|
| `id` | `INTEGER` | `PRIMARY KEY AUTOINCREMENT` | Monotonic surrogate key. |
| `recv_ts_ns` | `INTEGER` | `NOT NULL` | UTC detection timestamp (ns). |
| `feed` | `TEXT` | `NOT NULL` | Feed identifier (`polymarket_clob`, `binance_spot`, `system`). |
| `stream` | `TEXT` | `NOT NULL` | Stream or token/table name. |
| `reason` | `TEXT` | `NOT NULL` | Gap reason code. |
| `expected_seq` | `INTEGER` | Nullable | Expected sequence ID. |
| `actual_seq` | `INTEGER` | Nullable | Observed sequence ID. |
| `gap_duration_ms` | `REAL` | Nullable | Measured gap duration (ms). |
| `details` | `TEXT` | Nullable | Diagnostic detail string. |

**Indexes on `gap_events`**:
- `idx_gap_events_feed_ts` ON `gap_events(feed, recv_ts_ns)`
- `idx_gap_events_recv_ts` ON `gap_events(recv_ts_ns)`
- `idx_gap_events_feed_reason` ON `gap_events(feed, reason)`

### 3.4 `latency_probes`
Concurrent HTTP RTT probes to public Gamma, CLOB, and Binance REST endpoints.

| Column | SQLite Type | Constraints | Description |
|---|---|---|---|
| `id` | `INTEGER` | `PRIMARY KEY AUTOINCREMENT` | Monotonic surrogate key. |
| `ts_ns` | `INTEGER` | `NOT NULL` | UTC probe start timestamp (ns). |
| `region` | `TEXT` | `NOT NULL` | Hosting region label from config. |
| `target` | `TEXT` | `NOT NULL` | Target name (`polymarket_gamma`, `polymarket_clob`, `binance_rest`). |
| `rtt_ms` | `REAL` | Nullable | Round-trip latency in ms (`null` on error). |
| `status_code` | `INTEGER` | Nullable | HTTP status code (`null` on network error). |
| `error` | `TEXT` | Nullable | Error message (`""` on success). |

**Indexes on `latency_probes`**:
- `idx_latency_probes_ts` ON `latency_probes(ts_ns, target)`
- `idx_latency_probes_region_target` ON `latency_probes(region, target, rtt_ms)`

### 3.5 `clock_drift`
Periodic local clock-drift observations vs NTP (`chronyc`, `w32tm`, or UDP SNTP).

| Column | SQLite Type | Constraints | Description |
|---|---|---|---|
| `id` | `INTEGER` | `PRIMARY KEY AUTOINCREMENT` | Monotonic surrogate key. |
| `ts_ns` | `INTEGER` | `NOT NULL` | UTC probe timestamp (ns). |
| `source` | `TEXT` | `NOT NULL` | Probe source (`chronyc`, `w32tm`, or `sntp:<server>`). |
| `offset_ms` | `REAL` | Nullable | Signed offset `local - server` in ms (`+` = fast, `-` = slow). |
| `error` | `TEXT` | Nullable | Error text if probe failed. |

**Indexes on `clock_drift`**:
- `idx_clock_drift_ts` ON `clock_drift(ts_ns)`

### 3.6 `feed_heartbeats`
Latest live connectivity and counter snapshot per feed (upserted on `feed`).

| Column | SQLite Type | Constraints | Description |
|---|---|---|---|
| `feed` | `TEXT` | `PRIMARY KEY` | Feed identifier (`polymarket_clob`, `binance_spot`). |
| `connected` | `INTEGER` | `NOT NULL` | Connection state (`0` or `1`). |
| `uptime_seconds` | `REAL` | `NOT NULL` | Cumulative connected uptime in seconds for current run. |
| `total_messages` | `INTEGER` | `NOT NULL` | Total valid data messages processed. |
| `gap_count` | `INTEGER` | `NOT NULL` | Cumulative gap/timeout/mismatch count. |
| `last_msg_ts_ns` | `INTEGER` | Nullable | Timestamp (ns) of last valid data message. |
| `last_exchange_ts_ms` | `INTEGER` | Nullable | Latest venue exchange timestamp (ms). |
| `updated_ts_ns` | `INTEGER` | `NOT NULL` | UTC timestamp (ns) when heartbeat row was written. |

### 3.7 `recorder_runs`
Lifecycle audit log for every `RecorderOrchestrator` execution.

| Column | SQLite Type | Constraints | Description |
|---|---|---|---|
| `run_id` | `TEXT` | `PRIMARY KEY` | 32-char UUID hex run identifier. |
| `region` | `TEXT` | `NOT NULL` | Configured `AppConfig.region`. |
| `started_ts_ns` | `INTEGER` | `NOT NULL` | Run start UTC timestamp (ns). |
| `stopped_ts_ns` | `INTEGER` | Nullable | Run stop UTC timestamp (ns; `null` while running or if hard-killed). |
| `clean_shutdown` | `INTEGER` | `NOT NULL DEFAULT 0` | `1` on graceful exit/duration completion, `0` while active or on error/cancel. |
| `config_json` | `TEXT` | `NOT NULL` | Serialized `AppConfig.model_dump_json()` snapshot. |

**Indexes on `recorder_runs`**:
- `idx_recorder_runs_started_ts` ON `recorder_runs(started_ts_ns DESC)`

---

## 4. Research Experiment & Registry Database (`research_out/experiments.sqlite`)

Configured in `src/plopp/research/registry.py` with `PRAGMA journal_mode=WAL`, `PRAGMA synchronous=NORMAL`, `PRAGMA foreign_keys=ON`, and `PRAGMA busy_timeout=30000`. Enforces pre-registered hypotheses, global multiple-testing trial counting, and one-time forward-holdout audit logging.

### 4.1 `hypotheses`

| Column | SQLite Type | Constraints | Description |
|---|---|---|---|
| `hypothesis_id` | `TEXT` | `PRIMARY KEY` | Unique pre-registered hypothesis key (e.g. `H1_naive_phi_mispricing`). |
| `title` | `TEXT` | `NOT NULL` | Short hypothesis title. |
| `module` | `TEXT` | `NOT NULL` | Study module identifier (e.g. `R1`, `R2`, `R3`, `R4`). |
| `description` | `TEXT` | `NOT NULL` | Pre-registered hypothesis specification. |
| `is_primary` | `INTEGER` | `NOT NULL DEFAULT 0` | `1` for primary hypothesis, `0` for exploratory/sensitivity. |
| `registered_utc` | `TEXT` | `NOT NULL` | ISO-8601 UTC registration timestamp. |

### 4.2 `global_counters`

| Column | SQLite Type | Constraints | Description |
|---|---|---|---|
| `name` | `TEXT` | `PRIMARY KEY` | Counter key (seeded with `'global_trials'`). |
| `value` | `INTEGER` | `NOT NULL` | Monotonically incremented integer counter for Deflated Sharpe / multiple-testing adjustment. |

### 4.3 `holdout_state`

| Column | SQLite Type | Constraints | Description |
|---|---|---|---|
| `dataset_key` | `TEXT` | `PRIMARY KEY` | Holdout dataset key (e.g. `'forward_holdout_v1.2'`). |
| `freeze_ts_ns` | `INTEGER` | `NOT NULL` | Frozen discovery cutoff timestamp (ns). |
| `consumed` | `INTEGER` | `NOT NULL DEFAULT 0` | One-time latch (`0` = locked/unconsumed, `1` = permanently consumed). |
| `unlocked_utc` | `TEXT` | Nullable | ISO-8601 UTC timestamp when one-time holdout unlock occurred. |
| `reason` | `TEXT` | Nullable | Documented unlock reason. |

### 4.4 `data_access_log`
Immutable audit log recorded on every `PointInTimeReader.load_table()` and `PointInTimeReader.load_metadata()` call.

| Column | SQLite Type | Constraints | Description |
|---|---|---|---|
| `id` | `INTEGER` | `PRIMARY KEY AUTOINCREMENT` | Monotonic audit sequence ID. |
| `ts_utc` | `TEXT` | `NOT NULL` | ISO-8601 UTC access timestamp. |
| `caller` | `TEXT` | `NOT NULL` | Caller label and target table (e.g. `research:binance.binance_book_snapshots`). |
| `start_ts_ns` | `INTEGER` | Nullable | Requested lower timestamp bound (ns). |
| `end_ts_ns` | `INTEGER` | Nullable | Effective upper timestamp bound (ns). |
| `freeze_ts_ns` | `INTEGER` | `NOT NULL` | Active freeze cutoff timestamp (ns). |
| `holdout_requested` | `INTEGER` | `NOT NULL` | `1` if `effective_end > freeze_ts_ns`, else `0`. |
| `allowed` | `INTEGER` | `NOT NULL` | `1` if access permitted, `0` if blocked. |
| `reason` | `TEXT` | Nullable | Decision reason (`discovery_ok`, `missing_holdout_unlock_flag`, `holdout_already_consumed`, `unlocked_once:...`). |

### 4.5 `experiments`

| Column | SQLite Type | Constraints | Description |
|---|---|---|---|
| `experiment_id` | `TEXT` | `PRIMARY KEY` | Unique experiment run identifier. |
| `hypothesis_id` | `TEXT` | `NOT NULL`, `FOREIGN KEY REFERENCES hypotheses(hypothesis_id)` | Pre-registered hypothesis ID. |
| `trial_number` | `INTEGER` | `NOT NULL` | Global trial counter value at completion. |
| `git_commit` | `TEXT` | `NOT NULL` | Short Git commit SHA (`get_git_commit()`). |
| `config_hash` | `TEXT` | `NOT NULL` | 16-char SHA-256 prefix of experiment config. |
| `data_window_hash` | `TEXT` | `NOT NULL` | 16-char SHA-256 prefix of included market/data window. |
| `status` | `TEXT` | `NOT NULL` | Execution status (e.g. `"completed"`). |
| `n_markets_total` | `INTEGER` | Nullable | Total markets evaluated before exclusions. |
| `n_markets_excluded` | `INTEGER` | Nullable | Count of mechanically excluded markets. |
| `n_trades` | `INTEGER` | Nullable | Executed simulated trades count. |
| `net_roi` | `REAL` | Nullable | Net return on turnover/risk. |
| `ci_low` | `REAL` | Nullable | Bootstrap lower confidence bound. |
| `ci_high` | `REAL` | Nullable | Bootstrap upper confidence bound. |
| `brier_model` | `REAL` | Nullable | Model forecast Brier score. |
| `brier_market` | `REAL` | Nullable | Market-implied Brier score. |
| `deflated_sharpe` | `REAL` | Nullable | Deflated Sharpe ratio accounting for `trial_number`. |
| `metrics_json` | `TEXT` | `NOT NULL` | Full JSON metrics payload. |
| `created_utc` | `TEXT` | `NOT NULL` | ISO-8601 UTC creation timestamp. |

### 4.6 `decisions`

| Column | SQLite Type | Constraints | Description |
|---|---|---|---|
| `id` | `INTEGER` | `PRIMARY KEY AUTOINCREMENT` | Monotonic surrogate key. |
| `experiment_id` | `TEXT` | `NOT NULL` | Parent experiment ID. |
| `market_slug` | `TEXT` | `NOT NULL` | Market slug evaluated. |
| `decision_ts_ns` | `INTEGER` | `NOT NULL` | Point-in-time decision timestamp (ns). |
| `model_prob` | `REAL` | Nullable | Model probability forecast. |
| `market_price` | `REAL` | Nullable | Market reference price/mid at decision. |
| `edge` | `REAL` | Nullable | Estimated edge (`model_prob - market_price` or net edge). |
| `decision` | `TEXT` | `NOT NULL` | `"TRADE"` or `"SKIP"`. |
| `skip_reason` | `TEXT` | Nullable | Reason if skipped. |
| `side` | `TEXT` | Nullable | `"BUY"` or `"SELL"`. |
| `outcome` | `TEXT` | Nullable | Outcome targeted (`"Up"` / `"Down"`). |
| `filled_usd` | `REAL` | Nullable | Simulated notional filled in USD. |
| `avg_fill_price` | `REAL` | Nullable | Volume-weighted simulated fill price. |
| `fee_usd` | `REAL` | Nullable | Simulated fee in USD (`TimeVersionedFeeEngine`). |
| `slippage_pp` | `REAL` | Nullable | Slippage in probability points. |
| `realized_outcome` | `TEXT` | Nullable | Settled winning outcome. |
| `pnl_usd` | `REAL` | Nullable | Realized net PnL in USD. |
| `git_commit` | `TEXT` | `NOT NULL` | Short Git commit SHA. |
| `config_hash` | `TEXT` | `NOT NULL` | Config hash. |
| `model_version` | `TEXT` | `NOT NULL` | Strategy/model version string. |
| `features_json` | `TEXT` | `NOT NULL` | Serialized point-in-time feature vector. |

**Indexes on `decisions`**:
- `idx_decisions_exp` ON `decisions(experiment_id)`

---

## 5. Read-Only Shadow Paper Database (`research_out/shadow_paper.sqlite`)

Configured in `src/plopp/research/shadow.py` with `PRAGMA journal_mode=WAL`, `PRAGMA synchronous=NORMAL`, and `PRAGMA foreign_keys=ON`. Strictly **read-only / virtual-bankroll** (`mode_header = 'SHADOW_PAPER_ONLY'`); refuses output paths inside `data/` or `data/metadata.sqlite`.

### 5.1 `runs`

| Column | SQLite Type | Constraints | Description |
|---|---|---|---|
| `run_id` | `TEXT` | `PRIMARY KEY` | Shadow run ID (e.g. `shadow-<utc>-<hex6>`). |
| `mode_header` | `TEXT` | `NOT NULL` | Always `'SHADOW_PAPER_ONLY'`. |
| `git_commit` | `TEXT` | `NOT NULL` | Short Git commit SHA. |
| `config_hash` | `TEXT` | `NOT NULL` | 16-char SHA-256 prefix of `ShadowPaperConfig`. |
| `strategy_name` | `TEXT` | `NOT NULL` | Strategy (`naive_phi`, `naive_phi_twap`, `buy_favorite`, `passive_observer`, `passive_maker`). |
| `initial_bankroll_usd` | `REAL` | `NOT NULL` | Starting virtual bankroll (default `$25.0`). |
| `config_json` | `TEXT` | `NOT NULL` | Serialized `ShadowPaperConfig.model_dump_json()`. |
| `started_utc` | `TEXT` | `NOT NULL` | ISO-8601 UTC start time. |
| `stopped_utc` | `TEXT` | Nullable | ISO-8601 UTC stop time (`null` while running). |
| `status` | `TEXT` | `NOT NULL` | `"running"`, `"completed"`, or `"interrupted"`. |
| `final_equity_usd` | `REAL` | Nullable | Final virtual equity in USD. |
| `summary_json` | `TEXT` | Nullable | Full JSON session summary report. |

### 5.2 `shadow_decisions`

| Column | SQLite Type | Constraints | Description |
|---|---|---|---|
| `id` | `INTEGER` | `PRIMARY KEY AUTOINCREMENT` | Monotonic surrogate key. |
| `run_id` | `TEXT` | `NOT NULL`, `FOREIGN KEY REFERENCES runs(run_id)` | Parent shadow run ID. |
| `mode_header` | `TEXT` | `NOT NULL` | Always `'SHADOW_PAPER_ONLY'`. |
| `market_slug` | `TEXT` | `NOT NULL` | Market slug (paired with `run_id` in `UNIQUE(run_id, market_slug)`). |
| `condition_id` | `TEXT` | `NOT NULL` | Polymarket condition ID. |
| `asset` | `TEXT` | `NOT NULL` | Asset symbol (`btc`, `eth`, etc.). |
| `timeframe` | `TEXT` | `NOT NULL` | Market timeframe (`15m`, `5m`, etc.). |
| `decision_ts_ns` | `INTEGER` | `NOT NULL` | Decision evaluation timestamp (ns). |
| `window_end_ts_ns` | `INTEGER` | `NOT NULL` | Window expiration timestamp (ns). |
| `decision` | `TEXT` | `NOT NULL` | `"TRADE"` or `"SKIP"`. |
| `status` | `TEXT` | `NOT NULL` | `"OPEN"`, `"SETTLED"`, or `"SKIPPED"`. |
| `skip_reason` | `TEXT` | Nullable | Skip/lockout/risk-rejection reason if not traded. |
| `side` | `TEXT` | Nullable | `"BUY"` or `"SELL"`. |
| `outcome` | `TEXT` | Nullable | Outcome token (`"Up"` / `"Down"`). |
| `order_type` | `TEXT` | Nullable | `"TAKER"` or `"MAKER"`. |
| `model_prob` | `REAL` | Nullable | Raw model probability forecast. |
| `market_price` | `REAL` | Nullable | Decision-time reference price/mid. |
| `theoretical_mid` | `REAL` | Nullable | Theoretical book mid at decision time. |
| `decision_limit_price` | `REAL` | Nullable | Intended limit price before simulated RTT. |
| `arrival_best_bid` | `REAL` | Nullable | Observed best bid after simulated RTT flight. |
| `arrival_best_ask` | `REAL` | Nullable | Observed best ask after simulated RTT flight. |
| `raw_edge` | `REAL` | Nullable | Pre-shrink raw edge in probability points. |
| `shrunk_prob` | `REAL` | Nullable | Risk-adjusted Bayesian/uncertainty-shrunk probability. |
| `sized_usd` | `REAL` | Nullable | Risk-approved virtual stake in USD. |
| `filled_shares` | `REAL` | Nullable | Simulated filled shares. |
| `filled_usd` | `REAL` | Nullable | Simulated filled notional USD. |
| `avg_fill_price` | `REAL` | Nullable | Simulated VWAP fill price. |
| `realized_slippage_vs_mid` | `REAL` | Nullable | Signed slippage relative to decision mid. |
| `fee_usd` | `REAL` | Nullable | Simulated transaction fee in USD. |
| `latency_cost_usd` | `REAL` | Nullable | Adverse book drift cost during simulated RTT. |
| `realized_outcome` | `TEXT` | Nullable | Resolved winning outcome (tracked on skips too for Brier). |
| `pnl_usd` | `REAL` | Nullable | Realized virtual net PnL in USD. |
| `settled_ts_ns` | `INTEGER` | Nullable | Settlement UTC timestamp (ns). |
| `git_commit` | `TEXT` | `NOT NULL` | Short Git commit SHA. |
| `config_hash` | `TEXT` | `NOT NULL` | `ShadowPaperConfig` hash. |
| `features_json` | `TEXT` | `NOT NULL` | Point-in-time feature dictionary JSON. |
| `created_utc` | `TEXT` | `NOT NULL` | ISO-8601 UTC insertion timestamp. |

**Constraints & Indexes on `shadow_decisions`**:
- `UNIQUE(run_id, market_slug)`
- `FOREIGN KEY(run_id) REFERENCES runs(run_id)`
- `idx_shadow_decisions_run` ON `shadow_decisions(run_id, status)`

### 5.3 `shadow_equity_snapshots`

| Column | SQLite Type | Constraints | Description |
|---|---|---|---|
| `id` | `INTEGER` | `PRIMARY KEY AUTOINCREMENT` | Monotonic surrogate key. |
| `run_id` | `TEXT` | `NOT NULL`, `FOREIGN KEY REFERENCES runs(run_id)` | Parent shadow run ID. |
| `mode_header` | `TEXT` | `NOT NULL` | Always `'SHADOW_PAPER_ONLY'`. |
| `ts_ns` | `INTEGER` | `NOT NULL` | Snapshot timestamp (ns). |
| `ts_utc` | `TEXT` | `NOT NULL` | ISO-8601 UTC snapshot timestamp. |
| `equity_usd` | `REAL` | `NOT NULL` | Current virtual equity (USD). |
| `peak_equity_usd` | `REAL` | `NOT NULL` | High-water mark equity (USD). |
| `daily_pnl_usd` | `REAL` | `NOT NULL` | Realized virtual PnL for `current_day` (USD). |
| `current_day` | `TEXT` | `NOT NULL` | UTC date string `YYYY-MM-DD`. |
| `open_exposure_usd` | `REAL` | `NOT NULL` | Current open virtual position notional (USD). |
| `drawdown_pct` | `REAL` | `NOT NULL` | Drawdown from peak equity in percent (`0..100`). |
| `losing_streak` | `INTEGER` | `NOT NULL` | Consecutive losing trade count. |
| `cooldown_remaining` | `INTEGER` | `NOT NULL` | Remaining cooldown windows after streak limit. |
| `total_trades` | `INTEGER` | `NOT NULL` | Cumulative executed trades in run. |
| `settled_trades` | `INTEGER` | `NOT NULL` | Cumulative settled trades in run. |
| `realized_pnl_usd` | `REAL` | `NOT NULL` | Cumulative realized net PnL (USD). |
| `total_fees_usd` | `REAL` | `NOT NULL` | Cumulative simulated fees (USD). |
| `lockout_count` | `INTEGER` | `NOT NULL` | Cumulative risk/stale-data/breaker lockouts. |
| `git_commit` | `TEXT` | `NOT NULL` | Short Git commit SHA. |
| `config_hash` | `TEXT` | `NOT NULL` | `ShadowPaperConfig` hash. |

**Constraints & Indexes on `shadow_equity_snapshots`**:
- `FOREIGN KEY(run_id) REFERENCES runs(run_id)`
- `idx_shadow_equity_run_ts` ON `shadow_equity_snapshots(run_id, ts_ns)`

---

## 6. Milestone 2 Multi-Asset Support & Dormant Extensions

- **Active when explicitly configured** (default `config/default.yaml` remains strictly `asset: "btc"`, `timeframe: "15m"`, `symbol: "BTCUSDT"`, `enable_longer_horizon_discovery: false`):
  - `polymarket.assets` + `polymarket.timeframes` (`effective_assets()` x `effective_timeframes()`): concurrent multi-asset (`btc`, `eth`) and multi-timeframe (`5m`, `15m`) deterministic slug discovery without slug collisions.
  - `polymarket.enable_longer_horizon_discovery`: optional Gamma `/events` query (`tag_slug=crypto`) classifying BTC/ETH hourly (`1h`), 4h (`4h`), daily (`1d`), weekly (`7d`), and above-X / price-range markets.
  - `binance.symbols` (`effective_symbols()`): combined `/stream?streams=...` subscription with isolated per-symbol `BinanceOrderBook`, per-symbol REST `/api/v3/depth` snapshots/backoffs, and per-symbol `aggTrade` gap tracking.
- **Dormant Milestone 2 config schemas (`enabled: false` by default in `src/plopp/config.py`, tables registered in `src/plopp/storage/schemas.py` and wired into `RecorderOrchestrator._build_optional_feeds`)**:
  - `CoinbaseConfig` (`source=coinbase`): `coinbase_book_snapshots` (`bids`, `asks`, `best_bid`, `best_ask`, `mid_price`, `spread`), `coinbase_trades` (`trade_id`, `sequence`, `side`, `price`, `size`).
  - `KrakenConfig` (`source=kraken`): `kraken_book_snapshots` (`checksum` CRC32, `bids`, `asks`, `best_bid`, `best_ask`, `mid_price`, `spread`), `kraken_trades` (`trade_id`, `side`, `ord_type`, `price`, `size`).
  - `OracleConfig` (`source=oracle`): `oracle_ticks` (`asset`, `source`, `feed_kind`, `is_proxy`, `spot_price`, `twap_60s`, `cadence_ms`).
  - `DeribitConfig` (`source=deribit`): `deribit_options_chain` (`currency`, `instrument_name`, `expiry_ts_ms`, `strike`, `option_type`, `mark_iv`, `mark_price`, `bid_price`, `ask_price`, `open_interest`), `deribit_perp_context` (`mark_price`, `index_price`, `open_interest`, `funding_8h`, `current_funding`, `dvol`).
