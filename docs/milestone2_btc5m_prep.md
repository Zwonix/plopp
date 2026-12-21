# Milestone 2 Prep: BTC 5m Multi-Timeframe Discovery & Activation Checklist

> [!IMPORTANT]
> **Current Live Status: `DORMANT` (Zero impact on live 15m recording)**
> `config/default.yaml` remains strictly `15m`-only (`timeframe: "15m"`, `interval_seconds: 900`, no `timeframes` override), so `effective_timeframes()` resolves strictly to `[("15m", 900)]`.
> **Governance Reminder:** **NO Amendment 3** and **NO `prereg-v1.3` Git tag** have been created yet. Do not activate BTC 5m on a live forward-holdout recorder until the user explicitly approves activation and updates pre-registration governance.

---

## 1. Code Added & Impact Classification

**Classification:** **`RECORDER-AFFECTING once enabled`** (currently **DORMANT** under `config/default.yaml`).

1. **`src/plopp/config.py`**:
   - Added `timeframe_to_seconds(timeframe: str) -> int` supporting `"5m": 300`, `"15m": 900`, `"1h": 3600`, `"4h": 14400`, `"1d": 86400` and general `<n>m`/`<n>h`/`<n>d` strings, raising `ValueError` on invalid formats or non-positive durations.
   - Extended `PolymarketConfig` with `timeframes: list[str] = Field(default_factory=lambda: ["15m"])` while preserving legacy `timeframe: str = "15m"` and `interval_seconds: int = 900`.
   - Added `effective_timeframes(cfg: PolymarketConfig) -> list[tuple[str, int]]` so:
     - Default `PolymarketConfig()` and `config/default.yaml` resolve strictly to `[("15m", 900)]`.
     - Legacy configs specifying only `timeframe="5m"` (with or without `interval_seconds=300`) resolve to `[("5m", 300)]`.
     - Explicit `timeframes=["15m", "5m"]` resolves cleanly to `[("15m", 900), ("5m", 300)]` without duplicates.

2. **`src/plopp/feeds/polymarket_discovery.py`**:
   - Updated `PolymarketDiscovery.discover_once()` to iterate over all `(tf, interval)` pairs from `effective_timeframes(self._cfg)`.
   - Computes per-timeframe grid boundaries, `pre_subscribe_lead_seconds` lookahead, and `compute_window_slugs(..., timeframe=tf, interval_seconds=interval)`.
   - Tracks `slug -> (asset, timeframe)` across both active candidate polling and unresolved historical re-polling so `5m` and `15m` markets never overwrite each other's `timeframe` in memory or `metadata.sqlite`, and emits the union of active `ActiveTokenMeta`s to `PolymarketClobFeed.update_tokens`.

3. **`src/plopp/feeds/polymarket_clob.py`** *(verified — no patch required)*:
   - `PolymarketClobFeed` keys `_tokens`, `_books`, `_asset_locks`, `_pending_resyncs`, and WS subscribe/unsubscribe diffs strictly by unique CLOB `asset_id` and records `meta.market_slug`, `meta.condition_id`, and `meta.outcome` on every Parquet event. Simultaneous `5m` + `15m` tokens operate cleanly without cross-contamination.

4. **`tests/test_btc_5m.py`**:
   - Offline unit tests covering `timeframe_to_seconds`, `effective_timeframes` backward compatibility, `btc-updown-5m-<ts>` slug generation on the `300s` grid, `parse_gamma_event` for BTC 5m markets, dual-timeframe `discover_once()` emitting all 4 unioned tokens cleanly across rollovers, and `PolymarketClobFeed` dual-timeframe isolation.

---

## 2. Expected Message & Parquet Volume Increase (Engineering Estimate)

Baseline reference from the registered BTC 15m-only Windows archive (`docs/data_archive_registry.md`, `plopp-local-win-pre-vps-20261215-20261221`, `5,484.76 MB` / `153,418,671` rows across `203` compacted Parquet files):

| Component | Observed 15m-Only Baseline | Expected Impact When Adding `5m` Alongside `15m` |
|---|---:|---|
| **Market windows / day** | `96` (`4/hr`) | **`384` total (`+300%` / `4x`: `96` 15m + `288` 5m)** |
| **Concurrent active CLOB tokens** | `2`–`4` tokens (1 active + 1 pre-subscribed/grace) | **`4`–`10` tokens** (`2`–`6` per timeframe across `120s` pre-subscribe / `90s` grace overlap) |
| **`polymarket_book_deltas`** | `5,120.75 MB` (`93.36%` of archive; ~`1.5`–`2.8 GB/day` on active days) | **Estimated `~2x`–`3x` Polymarket CLOB delta volume** (driven by ~2x concurrent active tokens and higher near-expiry quote turnover on 3x more expiries) |
| **`polymarket_book_snapshots`, `polymarket_trades`, `polymarket_best_bid_ask`** | `39.75 MB` combined (`0.73%` of archive) | **Estimated `~2x`–`3x`** (`+~15`–`40 MB/day`) |
| **`polymarket_lifecycle`, `metadata.sqlite` (`markets`, `fee_snapshots`)** | `1.11 MB` Parquet + `6.27 MB` SQLite (`155` markets) | **`~4x` market rows & discovery/resolution events** (still tiny in absolute bytes, `<5 MB/day`) |
| **Binance spot tables + `system_telemetry`** | `322.79 MB` (`5.88%` of archive) | **`1x` (unchanged)** — single `BTCUSDT` feed serves all Polymarket timeframes |
| **Total daily Parquet footprint (estimated)** | ~`2.47`–`2.86 GB/day` on active 15m days (`Dec 16–17`) | **Estimated `~5`–`8 GB/day`** (verify exact figure during 24h soak; >90% remains `polymarket_book_deltas`) |

---

## 3. Step-by-Step Activation Checklist (Execute Only Upon Explicit User Approval)

1. **Governance & Pre-Registration Decision (Before Flipping Live Config)**:
   - Confirm whether BTC 5m is recorded strictly as **exploratory** (preserving BTC 15m as the sole confirmatory hypothesis under Amendment 1) or requires a formal **Amendment 3** (`prereg-v1.3` Git tag).
   - **Do NOT tag `prereg-v1.3` prematurely**; wait for explicit user approval of the amendment text and clean VPS deployment readiness.

2. **Target Environment & Config Flip**:
   - Prefer activating on the 24/7 Linux + `chrony` host (not drift-prone Windows `w32tm`).
   - Enable dual timeframes in the active deployment config (or via `PLOPP_POLYMARKET__TIMEFRAMES='["15m","5m"]'`):
     ```yaml
     polymarket:
       asset: "btc"
       timeframe: "15m"
       interval_seconds: 900
       timeframes:
         - "15m"
         - "5m"
     ```
   - Keep `storage.queue_maxsize` (`20000`) and disk alert thresholds (`80%` warn / `90%` crit) monitored, and ensure host storage accommodates `~5`–`8+ GB/day` (or >14 days retention headroom before cold archival).

3. **Compaction Pairing (`plopp compact --watch`)**:
   - Always run `plopp compact --watch` (default `--interval 1800`s with `--hourly` enabled) alongside `plopp record`.
   - With `5m` active alongside `15m`, raw 60s Parquet flushes emit across more frequent market turnovers and higher `polymarket_book_deltas` row rates; hourly + closed-day ZSTD compaction (`CompactionLock`-guarded) keeps file counts bounded without touching live in-flight `.parquet` parts.

4. **24-Hour Soak Check & Verification Gates**:
   - Run for 24h and verify in logs + `metadata.sqlite` + `system_gap_events`:
     - Both `15m` (`96/day`) and `5m` (`288/day`) markets are discovered, fee-snapshotted, and resolved cleanly (`SELECT timeframe, resolution_status, COUNT(*) FROM markets GROUP BY 1, 2;`).
     - CLOB WS maintains `4`–`10` active tokens across 5m rollovers without dropping 15m subscriptions or triggering `book_integrity_mismatch` storms.
     - Zero `parquet_writer` queue drops (`queue_maxsize=20000` headroom stays comfortable) and `plopp compact --watch` logs zero lock/verification errors.
     - Measure actual 24h GB/day per table (especially `polymarket_book_deltas`) and confirm disk growth matches VPS capacity.
     - Verify `docs/verification.md` §2 live API fee parameters for `btc-updown-5m` match recorded `fee_snapshots`.

5. **Proposed `Recorder Provenance Log` Row (Add to `docs/preregistration.md` Upon User Approval)**:
   Fill in the actual UTC start timestamp, approved commit hash / tag, and host details when activating:

   ```markdown
   | `<YYYY-MM-DDTHH:MMZ>` – ongoing | `<commit-or-tag>` *(e.g. `prereg-v1.3` if amended)* | `<region>` (`<host OS>`, `chrony`) | Activated BTC `5m` alongside BTC `15m` (`polymarket.timeframes: ["15m", "5m"]`, `RECORDER-AFFECTING: YES`) paired with `plopp compact --watch`; BTC `15m` remains sole Amendment 1 confirmatory target. | **No Parquet/SQLite schema change** (`market_slug` / `markets.timeframe` distinguish `5m` vs `15m`). Expected ~2x–3x Polymarket CLOB volume; report 15m and 5m slices separately per pre-reg §2 non-overlapping block rules. |
   ```
