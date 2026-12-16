# Data Dictionary & Storage Schema

All raw market data is stored strictly **append-only** in Apache Parquet (ZSTD compressed) partitioned by `source`, `table`, and UTC date:

```
data/raw/
  source=<source>/
    table=<table>/
      date=YYYY-MM-DD/
        part-<utc_compact>-<run_id8>-<seq6>.parquet
```

Files are written atomically via `.parquet.tmp` + `os.replace()` and **never overwritten or modified**. Gaps are explicitly recorded in `system_gap_events` (and `metadata.sqlite:gap_events`) and are **never silently interpolated**.

---

## 1. Common Timestamp & Sequence Conventions

| Column | Arrow Type | Description |
|---|---|---|
| `recv_ts_ns` | `int64` | Local UTC wall-clock receive timestamp (`time.time_ns()`), synced via NTP/chrony. |
| `monotonic_ns` | `int64` | Local monotonic clock (`time.monotonic_ns()`) for exact intra-process ordering & RTT/duration math. |
| `exchange_ts_ms` | `int64` (nullable) | Exchange/venue-supplied event timestamp in Unix milliseconds. |
| `local_seq` | `int64` | Monotonically increasing per-process event sequence number within the table/feed. |

Nested order book level type (`LEVEL_TYPE`):
`list<struct<price: double, size: double>>` — Bids are always stored sorted descending by `price`; Asks are always stored sorted ascending by `price`.

---

## 2. Milestone 1 Parquet Tables

### `source=polymarket / table=polymarket_book_snapshots`
Full L2 order book snapshots from CLOB WS `book` events or REST `/book` resyncs.
- `recv_ts_ns` (`int64`), `monotonic_ns` (`int64`), `exchange_ts_ms` (`int64`), `local_seq` (`int64`)
- `market_slug` (`string`), `condition_id` (`string`), `asset_id` (`string`), `outcome` (`string`: `"Up"` / `"Down"`)
- `source_kind` (`string`: `"ws_book"` | `"rest_snapshot"`)
- `book_hash` (`string`)
- `bids` (`LEVEL_TYPE`), `asks` (`LEVEL_TYPE`)
- `best_bid` (`double`), `best_ask` (`double`), `mid_price` (`double`), `spread` (`double`), `tick_size` (`double`)

### `source=polymarket / table=polymarket_book_deltas`
Incremental price-level updates from CLOB WS `price_change` messages. Note: `size` is the **new aggregate resting size** at `price` (`0.0` removes the level).
- `recv_ts_ns`, `monotonic_ns`, `exchange_ts_ms`, `local_seq`
- `market_slug`, `condition_id`, `asset_id`, `outcome`
- `side` (`string`: `"BUY"` | `"SELL"`), `price` (`double`), `size` (`double`)
- `best_bid` (`double`), `best_ask` (`double`), `book_hash` (`string`), `epoch` (`string`)

### `source=polymarket / table=polymarket_trades`
Executed trades from CLOB WS `last_trade_price` events.
- `recv_ts_ns`, `monotonic_ns`, `exchange_ts_ms`, `local_seq`
- `market_slug`, `condition_id`, `asset_id`, `outcome`
- `side` (`string`: `"BUY"` | `"SELL"`), `price` (`double`), `size` (`double`), `fee_rate_bps` (`double`)

### `source=polymarket / table=polymarket_best_bid_ask`
Top-of-book ticks from CLOB WS `best_bid_ask` events (`custom_feature_enabled: true`).
- `recv_ts_ns`, `monotonic_ns`, `exchange_ts_ms`, `local_seq`
- `market_slug`, `condition_id`, `asset_id`, `outcome`
- `best_bid` (`double`), `best_ask` (`double`), `spread` (`double`)

### `source=polymarket / table=polymarket_tick_size_changes`
Tick size threshold transitions (e.g. `0.01 -> 0.001`) from `tick_size_change` events.
- `recv_ts_ns`, `monotonic_ns`, `exchange_ts_ms`, `local_seq`
- `market_slug`, `condition_id`, `asset_id`, `outcome`
- `old_tick_size` (`double`), `new_tick_size` (`double`), `side` (`string`)

### `source=polymarket / table=polymarket_lifecycle`
Market lifecycle WS events (`new_market`, `market_resolved`, etc.) and discovery transitions.
- `recv_ts_ns`, `monotonic_ns`, `exchange_ts_ms`, `local_seq`
- `event_type` (`string`), `market_slug` (`string`), `condition_id` (`string`), `payload_json` (`string`)

### `source=binance / table=binance_book_snapshots`
Synchronized Binance spot L2 book snapshots (initial REST `/api/v3/depth` sync and periodic top-N verification snapshots).
- `recv_ts_ns`, `monotonic_ns`, `exchange_ts_ms`, `local_seq`
- `symbol` (`string`: `"BTCUSDT"`), `last_update_id` (`int64`), `source_kind` (`string`: `"rest_sync"` | `"periodic_top_n"`)
- `bids` (`LEVEL_TYPE`), `asks` (`LEVEL_TYPE`), `best_bid` (`double`), `best_ask` (`double`), `mid_price` (`double`), `spread` (`double`)

### `source=binance / table=binance_book_deltas`
Raw Binance `@depth@100ms` incremental updates (`depthUpdate`).
- `recv_ts_ns`, `monotonic_ns`, `exchange_ts_ms`, `local_seq`
- `symbol` (`string`), `first_update_id` (`int64`: `U`), `final_update_id` (`int64`: `u`)
- `bids` (`LEVEL_TYPE`), `asks` (`LEVEL_TYPE`)

### `source=binance / table=binance_trades`
Binance aggregated trades (`@aggTrade`).
- `recv_ts_ns`, `monotonic_ns`, `exchange_ts_ms`, `trade_ts_ms` (`int64`: `T`), `local_seq`
- `symbol` (`string`), `agg_trade_id` (`int64`: `a`), `first_trade_id` (`int64`: `f`), `last_trade_id` (`int64`: `l`)
- `price` (`double`), `quantity` (`double`), `is_buyer_maker` (`bool`: `m`)

### `source=system / table=system_gap_events`
Explicit data-quality gap markers (disconnects, heartbeat timeouts, sequence gaps, book integrity mismatches, queue backpressure drops).
- `recv_ts_ns` (`int64`), `monotonic_ns` (`int64`)
- `feed` (`string`), `stream` (`string`), `reason` (`string`)
- `expected_seq` (`int64`, nullable), `actual_seq` (`int64`, nullable)
- `gap_duration_ms` (`double`, nullable), `details` (`string`)

### `source=system / table=system_telemetry`
System health metrics: NTP/chrony clock drift, per-endpoint HTTP RTT latency by configured hosting region, disk usage.
- `recv_ts_ns` (`int64`), `monotonic_ns` (`int64`)
- `metric_type` (`string`: `"clock_drift_ms"` | `"endpoint_rtt_ms"` | `"disk_usage_pct"`)
- `region` (`string`), `target` (`string`), `value` (`double`), `unit` (`string`), `details` (`string`)

---

## 3. SQLite Metadata Database (`data/metadata.sqlite`)

WAL-enabled SQLite database for fast relational queries, crash recovery, and the quality dashboard:
- `markets`: `condition_id` (PK), `market_id`, `slug`, `asset`, `timeframe`, `question`, `description`, `resolution_source`, `price_to_beat`, `final_price`, `event_start_time`, `end_date`, `outcomes_json`, `clob_token_ids_json`, `tick_size`, `min_order_size`, `fees_enabled`, `fee_type`, `closed`, `resolution_status`, `winning_outcome`, `discovered_ts_ns`, `resolved_ts_ns`, `updated_ts_ns`, `raw_json`
- `fee_snapshots`: `id` (PK), `captured_ts_ns`, `market_slug`, `condition_id`, `token_id`, `fee_type`, `taker_base_fee`, `maker_base_fee`, `rebates_share_bps`, `clob_base_fee`, `fee_schedule_json`
- `gap_events`: mirrored index of `system_gap_events`
- `latency_probes`: `id`, `ts_ns`, `region`, `target`, `rtt_ms`, `status_code`, `error` (indexed by `idx_latency_probes_ts` on `(ts_ns, target)`)
- `clock_drift`: `id`, `ts_ns`, `source`, `offset_ms`, `error` (indexed by `idx_clock_drift_ts` on `(ts_ns)`)
- `feed_heartbeats`: `feed` (PK), `connected`, `uptime_seconds`, `total_messages`, `gap_count`, `last_msg_ts_ns`, `last_exchange_ts_ms`, `updated_ts_ns`
- `recorder_runs`: `run_id` (PK), `region`, `started_ts_ns`, `stopped_ts_ns`, `clean_shutdown`, `config_json`

---

## 3b. Research Experiment & Registry Database (`research_out/experiments.sqlite`)

WAL-enabled SQLite database enforcing Hypothesis Pre-Registration, Forward-Holdout access control, and reproducible Phase 2 simulation logs (`PRAGMA journal_mode=WAL`):
- `hypotheses`: `hypothesis_id` (PK), `title`, `module`, `description`, `is_primary` (`INTEGER`), `registered_utc`
- `global_counters`: `name` (PK, e.g. `'global_trials'`), `value` (`INTEGER` incremented atomically per completed experiment for Deflated Sharpe / multiple-testing tracking)
- `holdout_state`: `dataset_key` (PK), `freeze_ts_ns` (`INTEGER`), `consumed` (`INTEGER`), `unlocked_utc`, `reason`
- `data_access_log`: `id` (PK), `ts_utc`, `caller`, `start_ts_ns`, `end_ts_ns`, `freeze_ts_ns`, `holdout_requested` (`INTEGER`), `allowed` (`INTEGER`), `reason` (immutable audit trail of every `PointInTimeReader` query)
- `experiments`: `experiment_id` (PK), `hypothesis_id` (FK -> `hypotheses`), `trial_number`, `git_commit`, `config_hash`, `data_window_hash`, `status`, `n_markets_total`, `n_markets_excluded`, `n_trades`, `net_roi`, `ci_low`, `ci_high`, `brier_model`, `brier_market`, `deflated_sharpe`, `metrics_json`, `created_utc`
- `decisions`: `id` (PK), `experiment_id`, `market_slug`, `decision_ts_ns`, `model_prob`, `market_price`, `edge`, `decision`, `skip_reason`, `side`, `outcome`, `filled_usd`, `avg_fill_price`, `fee_usd`, `slippage_pp`, `realized_outcome`, `pnl_usd`, `git_commit`, `config_hash`, `model_version`, `features_json` (indexed by `idx_decisions_exp` on `(experiment_id)`)

---

## 4. Planned Milestone 2 Extensions (Not Yet Active in Milestone 1)
- Additional Polymarket scopes: BTC/ETH 5m Up/Down + hourly/daily/weekly "above X" / range markets; low-frequency liquidity survey for secondary assets.
- Additional spot exchanges: Coinbase (`coinbase_*`), Kraken (`kraken_*`).
- Resolution oracle & proxy feeds (`oracle_*`): Chainlink Data Streams / closest accessible proxy explicitly flagged `is_proxy = true`.
- Derivatives context (`derivatives_*`, `deribit_options`): funding rates, open interest, liquidations, Deribit options chain sampled every 1–5 minutes.
