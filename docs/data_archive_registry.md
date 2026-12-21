# Data Archive Registry: Local Windows Pre-VPS Dataset (`2026-12-15` – `2026-12-21`)

- **Archive ID**: `plopp-local-win-pre-vps-20261215-20261221`
- **Registered (UTC)**: `2026-12-21T20:26:10Z`
- **Host / Region**: `eu-north-se-local` (Windows 11, `w32tm`)
- **Pre-Registration Reference**: [docs/preregistration.md](preregistration.md) (`Operational Provenance 2 (POST-HOC)`)
- **Machine-Readable SHA-256 Manifest**: [local_win_archive_20261215_20261221.json](manifests/local_win_archive_20261215_20261221.json) (`251.2 KB` — checksums, exact byte sizes, row counts, UTC bounds for all `203` Parquet files, plus all `13` runs and `155` market metadata rows)
- **Status**: **Option 2 executed (`2026-12-21T20:36Z`):** Deleted `data/raw/source=polymarket/table=polymarket_book_deltas` (`198` files, **`-5,125.55 MB`** freed). Retained remaining `10` lightweight tables (`155` files, `366.59 MB`) + `data/metadata.sqlite` (`6.27 MB`); local recorder paused cleanly so deltas do not regrow until resumed or migrated to VPS. *No strategy ROI or predictive model evaluation was executed on the post-`T_freeze` (`2026-12-16T21:00:00Z`) slice.*

---

## 1. Archive Totals

| Metric | Value |
|---|---:|
| **Parquet Data Span (UTC)** | `2026-12-15T22:42:45Z` → `2026-12-21T20:26:07Z` *(offline/sleep Dec 18–20)* |
| **Compacted Parquet Files** | `203` files *(reduced from >`136,000` raw flush parts via lossless ZSTD compaction)* |
| **Total Parquet Size on Disk** | **`5,484.76 MB`** (`5,751,190,020` bytes / ~`5.36 GiB` / `5.75 GB` decimal) |
| **Total Parquet Rows Recorded** | **`153,418,671`** rows (`1,839` row groups) |
| **`data/metadata.sqlite` Size** | `6.27 MB` (`6,569,984` bytes) |
| **Recorder Runs Logged** | `13` runs (`8` clean shutdowns) |

---

## 2. Breakdown by Date (UTC)

| UTC Date | Files | Size (MB) | Total Rows | Notes |
|---|---:|---:|---:|---|
| `2026-12-15` | `11` | `143.91` | `3,934,552` | Compaction verified (`1` file per table) |
| `2026-12-16` | `27` | `2,473.93` | `68,874,064` | Discovery freeze (`T_freeze = 21:00Z`) + pre-B2 overnight |
| `2026-12-17` | `30` | `2,859.75` | `80,083,592` | Phase B2 cutover at `02:41:46Z`; stopped ~`18:43Z` |
| `2026-12-18` – `2026-12-20` | `0` | `0.00` | `0` | Local laptop idle / offline (~`96h` gap) |
| `2026-12-21` *(snapshot at `20:26Z`)* | `135` | `7.17` | `526,463` | Brief wake `16:32–18:42Z` + live restart `20:19:22Z` |
| **Total** | **`203`** | **`5,484.76`** | **`153,418,671`** | — |

---

## 3. Breakdown by Table

| Source & Table | Files | Size (MB) | Share | Rows | First UTC | Last UTC |
|---|---:|---:|---:|---:|---|---|
| `polymarket.polymarket_book_deltas` | `110` | **`5,120.75`** | **`93.36%`** | `149,195,270` | `2026-12-15T22:42:45Z` | `2026-12-21T20:26:07Z` |
| `binance.binance_book_deltas` | `11` | `248.62` | `4.53%` | `1,286,715` | `2026-12-15T22:42:46Z` | `2026-12-21T20:25:23Z` |
| `binance.binance_trades` | `11` | `67.78` | `1.24%` | `2,404,193` | `2026-12-15T22:42:46Z` | `2026-12-21T20:25:23Z` |
| `polymarket.polymarket_book_snapshots` | `11` | `34.59` | `0.63%` | `217,673` | `2026-12-15T22:42:45Z` | `2026-12-21T20:25:21Z` |
| `binance.binance_book_snapshots` | `11` | `6.25` | `0.11%` | `25,722` | `2026-12-15T22:42:46Z` | `2026-12-21T20:25:23Z` |
| `polymarket.polymarket_trades` | `11` | `3.67` | `0.07%` | `172,307` | `2026-12-15T22:43:13Z` | `2026-12-21T20:25:21Z` |
| `polymarket.polymarket_best_bid_ask` | `11` | `1.49` | `0.03%` | `86,518` | `2026-12-15T22:44:00Z` | `2026-12-21T20:25:23Z` |
| `polymarket.polymarket_lifecycle` | `8` | `1.11` | `0.02%` | `5,129` | `2026-12-15T22:42:45Z` | `2026-12-21T20:23:03Z` |
| `system.system_gap_events` | `5` | `0.35` | `0.01%` | `19,293` | `2026-12-15T22:43:12Z` | `2026-12-21T18:41:34Z` |
| `system.system_telemetry` | `11` | `0.14` | `<0.01%` | `5,583` | `2026-12-15T22:42:45Z` | `2026-12-21T20:24:24Z` |
| `polymarket.polymarket_tick_size_changes` | `3` | `0.03` | `<0.01%` | `268` | `2026-12-15T22:58:06Z` | `2026-12-17T18:43:06Z` |
| **All Tables Total** | **`203`** | **`5,484.76`** | **`100%`** | **`153,418,671`** | — | — |

> **Key Engineering Insight**: **`polymarket.polymarket_book_deltas` consumes `93.36%` (`5.12 GB`) of the entire local archive** (driven ~`63.1%` by uncompressible 40-char `book_hash` SHA-1 hex strings). All other `10` tables combined — full periodic L2 snapshots, best bid/ask, Polymarket trades, Binance L2 + trades, lifecycle, telemetry, and gap markers — occupy only **`364.01 MB` (`6.64%`)**.

---

## 4. Market Outcomes & Mechanical Quality Ledger (No PnL Peeking)

Assessed solely on SQLite `markets`, `clock_drift > 100 ms`, and feed gap/disconnect events (`> 5 s` or WS disconnect) without executing any strategy or forecast PnL model on `> T_freeze` data.

| Slice | Total BTC 15m | Resolved | Up / Down | Voided / Active | Passing QC | Excluded QC | Primary Exclusion Drivers |
|---|---:|---:|---|---:|---:|---:|---|
| **Overall (`Dec 15–21`)** | `155` | `152` | `81 Up` / `71 Down` | `2` void / `1` active | `114` (`73.5%`) | `41` (`26.5%`) | `clock_drift_gt_100ms`: `29`, `feed_gap_gt_5s_or_disconnect`: `13`, `unverified_resolution`: `3` |
| **Pre-Freeze Discovery (`<= Dec 16 21:00Z`)** | `61` | `61` | `31 Up` / `30 Down` | `0` | `51` (`83.6%`) | `10` (`16.4%`) | `clock_drift_gt_100ms`: `8`, `feed_gap_gt_5s_or_disconnect`: `3` *(see note)* |
| **Post-Freeze Local (`> Dec 16 21:00Z`)** | `94` | `91` | `50 Up` / `41 Down` | `2` void / `1` active | `63` (`67.0%`) | `31` (`33.0%`) | `clock_drift_gt_100ms`: `21`, `feed_gap_gt_5s_or_disconnect`: `10`, `unverified_resolution`: `3` |

*(Note: Full book-level sync checks in [phase2_report.md](phase2_report.md) excluded `2` additional pre-freeze markets (`49` included / `12` excluded) for snapshot sync checks.)*

---

## 5. Hardware Telemetry & Cost Parameters Recorded

### 5.1 Windows Clock Drift (`w32tm`, `2,141` valid probes of `2,146`)
- **Median `|offset|`**: `24.44 ms` | **`p95 |offset|`**: `259.42 ms` | **`p99 |offset|`**: `438.09 ms` | **Max `|offset|`**: `737.19 ms` (signed range `-737.19 ms` to `+432.85 ms`).
- **Threshold Violations**: `444` probes (`20.7%`) exceeded `±50 ms`, and **`352` probes (`16.4%`) exceeded `±100 ms`** (mechanical exclusion trigger per Amendment 1 §4).
- **Conclusion**: Running on Windows with `w32tm` causes unacceptable drift-based data loss; production recording requires Linux + `chrony` on a 24/7 VPS.

### 5.2 Endpoint Latency (`eu-north-se-local`, `434` probes each)
| Endpoint Target | Min | `p50` | `p95` | `p99` | Max |
|---|---:|---:|---:|---:|---:|
| `polymarket_gamma` | `5.88 ms` | `11.31 ms` | `31.39 ms` | `60.17 ms` | `2,046.05 ms` |
| `polymarket_clob` | `41.28 ms` | `70.17 ms` | `119.33 ms` | `149.35 ms` | `289.80 ms` |
| `binance_rest` | `263.94 ms` | `326.06 ms` | `372.34 ms` | `787.32 ms` | `3,106.04 ms` |

### 5.3 API Fee Schedule Snapshot (`10` distinct table snapshots captured in SQLite / `178` raw rows)
- Latest recorded schema (`btc-updown-15m`): `fee_type = "crypto_btc_5m_15m_fees"`, `taker_base_fee = 1000.0`, `maker_base_fee = 1000.0`, `rebates_share_bps = 10000.0`, `fee_schedule_json = {"exponent": 1, "rate": 0.05, "takerOnly": true, "rebateRate": 0.2}`.

---

## 6. Safe Deletion Procedure After Registration

Because all `203` files, `153.4M` rows, SHA-256 checksums, market outcomes, and telemetry metrics are permanently logged in Git via this registry and [local_win_archive_20261215_20261221.json](manifests/local_win_archive_20261215_20261221.json), local raw storage can be freed safely whenever you are ready to stop the local Windows recorder / migrate cleanly to VPS:

1. **Stop the active Windows recorder, dashboard, and compaction daemon cleanly (`Ctrl+C`)** so no open `.sqlite-wal` or `.parquet.tmp` handles remain.
2. **Choose scope to delete**:
   - **Maximum space reclamation (`-5.48 GB` Parquet)**: Remove `data/raw/` entirely (`Remove-Item data\raw -Recurse -Force`), retiring the `w32tm`/sleep-affected local Windows data completely ahead of a fresh Linux VPS recording run. Keep `research_out/experiments.sqlite` (`27` pilot trials registered) and `data/metadata.sqlite` (`6.27 MB`, or back it up) if you want local reference history.
   - **Selective reclamation (`-5.12 GB` / `93.4%` freed while keeping `364 MB` snapshots + trades + metadata)**: Remove only `data/raw/source=polymarket/table=polymarket_book_deltas` — keeping all L2 periodic snapshots, Polymarket & Binance trades, best bid/ask, telemetry, gap events, and `metadata.sqlite` intact locally (`~370 MB` total).
