# Phase 2 Research Report — Offline Simulation (R1, R2, R3 & R4 — PILOT - insufficient sample)

> [!WARNING]
> **STATUS: `UNDERPOWERED (PILOT - insufficient sample)`**
> All R1, R2, R3, and R4 results below are **PILOT** runs on `~22.5h` of discovery data (`N_eff <= 49` vs. `N_req = 4,900` independent markets required per Module J for a 2 pp edge at 95% confidence / 80% power). They validate the pipeline and surface structural risks, **not** tradable edge.

- **Generated (UTC)**: 2026-12-21
- **Pre-Registration Reference**: [docs/preregistration.md](preregistration.md) (`prereg-v1.2`, freeze cutoff `T_freeze = 2026-12-16T21:00:00Z`)
- **Code Commit (Latest Research Run)**: `0b1576c` (discovery freeze `cccbf93`)
- **Global Trial Counter (`research_out/experiments.sqlite`)**: `90` trials executed (`18` R1 + baselines, `9` R2, `7` R3, `24` R4, `3` Modules A/B/D, `7` Module G, `1` Track B R5 placeholder, `21` Sensitivity/Adaptivity/Feasibility — all `PILOT - insufficient sample`)
- **Scope**: Read-only offline replay simulation only. Zero live trading, zero private keys, zero wallet integration.

---

## 0. Step 1 Cleanup & Diagnostics (Blocking Pre-Check)

1. **Test & `pit_reader.py` Diff Audit (`484ebb7`)**:
   - `git show 484ebb7 --stat` confirms `src/plopp/research/pit_reader.py` was **completely untouched** (`0` lines changed since its creation in `59d6c2c`).
   - No existing test in `tests/test_research.py` was modified or weakened (`+170 / -0` lines: only the 2 newly added R2 tests were appended, fixing their synthetic fixture key from `"bids_json"` to Polars struct `"bids": [{"price": ..., "size": ...}]`).
2. **Why Valid Synchronized Books Drop from `82%` (`50/61`) at `750s` to `28%` (`17/61`) at `60s` and `7%` (`4/61`) at `30s`**:
   - **Verdict: Genuinely thin / one-sided order books near expiry — NOT a recorder or book-sync bug.**
   - Exact breakdown of excluded books across horizons:
     - `750s`: `one_sided = 0`, `crossed = 0`, `empty = 0`, `no_snap = 4`
     - `300s`: `one_sided = 1`, `crossed = 0`, `empty = 0`, `no_snap = 3`
     - `180s`: `one_sided = 7`, `crossed = 0`, `empty = 0`, `no_snap = 3`
     - `120s`: `one_sided = 20`, `crossed = 0`, `empty = 0`, `no_snap = 2`
     - `60s`: `one_sided = 36`, `crossed = 0`, `empty = 0`, `no_snap = 2` (`17` bid-only `>= 0.95`, `19` ask-only `<= 0.05`, `0` other)
     - `30s`: `one_sided = 52`, `crossed = 0`, `empty = 0`, `no_snap = 2`
   - As the 15m outcome locks in near 0 or 1, market makers cancel the losing side (`best_ask = None` or `best_bid = None`), so `evaluate_exclusions` mechanically excludes the window.
3. **Why `max_drawdown_breaker` Fired `516` Times Across `29` Trades in `R2-TRIG` (Fixed + Regression Test)**:
   - **Root Cause**: Inside `run_signal_triggered_replay`, the `while h >= stop_horizon_s:` loop scans every `15s` (`47` ticks per 15m window). Once portfolio drawdown exceeded `15%`, the loop continued calling `risk_mgr.evaluate_and_size()` on every remaining `15s` tick across the `~11` halted windows (`11 * 47 ≈ 517` calls) instead of breaking out of the window on a portfolio-level halt.
   - **Fix**: Immediately `break` out of the window scan loop when `rdec.reason in ("max_drawdown_breaker", "daily_loss_limit", "losing_streak_cooldown")`, so each halted window logs at most `1` breaker event and cannot burn multi-window cooldowns inside a single window. Verified by `test_r2_drawdown_breaker_fires_at_most_once_per_window`.
4. **`UNDERPOWERED` Gate**:
   - Hard-coded in `summarize_simulation()` (`is_underpowered`, `power_label = "UNDERPOWERED (PILOT - insufficient sample)"`, `n_more_needed`, `promotion_eligible = False` whenever `n_eff < n_req_2pp`), surfaced in `ExperimentRunner.run_experiment()` and the Dashboard `"Forskning"` badge (`PILOT · UNDERPOWERED`).

---

## Executive Summary (Svenska)

**Slutsats efter R1 (Primär hypotes): INGEN SÄKERSTÄLLD EDGE HITTAD — BEFORDRAS INTE TILL FAS 3.**

På det frysta discovery-urvalet (~22,5 timmar, `61` BTC 15m-marknader varav `49` klarade Amendment 1:s mekaniska datakvalitetsregler och `12` / `19,7%` exkluderades) slår **Polymarkets eget marknadspris** (`Brier = 0,1076`, `Log Loss = 0,3287`, kalibreringslutning `0,99`) samtliga R1-modeller (`R1-0` till `R1-6`) i prognosprecision. Den frysta basmodellen `R1-0` gav `+3,67%` netto-ROI över endast `17` avslut men med ett extremt brett 95% konfidensintervall (`[-62,1%, +144,7%]`), Deflated Sharpe = `0,028`, instabila tidsblock (`[+99%, -10%, -35%]`) och `21` träffar på den hårda dagsförlustspärren. Samtliga GLM-tillägg (`R1-1`–`R1-6`) överanpassade på `N = 49` och gav `-80%` till `-94%` netto-ROI. Dessutom skilde sig Binance-spot från det officiella Chainlink 60s TWAP-utfallet i `7` av `49` marknader (`14,3%`). Med `N_eff = 17` jämfört med `N_req = 4 900` oberoende spel för att påvisa 2 procentenheters edge är urvalet kraftigt underdimensionerat.

---

## Executive Summary (English)

**Conclusion after R1 (Primary Hypothesis): NO TRADABLE EDGE FOUND — DOES NOT PASS PROMOTION GATE.**

On the frozen ~22.5h discovery set (`61` BTC 15m markets total; `49` included, `12` / `19.7%` mechanically excluded per Amendment 1), **Polymarket's mid-price itself** (`Brier = 0.1076`, `Log Loss = 0.3287`, calibration slope `0.9896`) outperformed **every** R1 model (`R1-0` through `R1-6`) out-of-sample. Frozen naive `R1-0` produced `+3.67%` net ROI over `17` trades with a wide block-bootstrap 95% CI `[-62.1%, +144.7%]`, Deflated Sharpe `0.0276`, unstable 3-block signs (`[+99.3%, -10.2%, -34.9%]`), and `21` daily-loss-limit triggers. Every one-at-a-time GLM addition (`R1-1`–`R1-6`) lost `-80%` to `-94%` net ROI due to overfitting on `N = 49` windows. Furthermore, Binance spot close disagreed with the official Chainlink 60s TWAP resolution in `7 / 49` (`14.3%`) windows. With `N_eff = 17` vs `N_req = 4,900` required for 2 pp power, the dataset is severely underpowered and the forward holdout remains strictly untouched.

---

## 1. Data-Quality Exclusions (Amendment 1 Mechanical Rules)

- **Total Discovery Markets (`<= 2026-12-16T21:00:00Z`)**: `61`
- **Included Markets**: `49` (`80.3%`)
- **Excluded Markets**: `12` (`19.7%`)
  - `clock_drift_gt_100ms`: `8`
  - `unsynced_or_missing_book`: `3`
  - `unsynced_or_crossed_book`: `1`
  - `feed_gap_gt_5s`: `1`
  - `unverified_resolution_or_strike`: `1`
- **Measured CLOB RTT (`eu-north-se-local`)**: `p50 = 64.50 ms`, `p95 = 115.62 ms`.
- **Oracle vs. Binance Close Disagreements**: `7 / 49` (`14.3%`) included windows.

---

## 2. R1 Primary Study & Baselines — `PILOT - insufficient sample` (BTC 15m Executable Taker, `T = 300s` to Expiry)

| ID | Description | Trades (`N_eff`) | Net ROI | 95% Clustered CI | Brier (Mkt = `0.1076`) | Log Loss (Mkt = `0.3287`) | DM `p` (vs Mkt) | DSR | 3-Block Stable | Keep? |
|---|---|---:|---:|---|---:|---:|---:|---:|---|---|
| `BASE-50` | Always 50% | 0 | 0.00% | `[0.0%, 0.0%]` | `0.2500` | `0.6932` | `0.000` (worse) | `0.000` | No | Baseline |
| `BASE-RAND` | Random Taker | 12 | +89.42% | `[-48.7%, +249.9%]` | `0.2500` | `0.6932` | `0.000` (worse) | `0.225` | No | Baseline |
| `BASE-MKT` | Market Mid Forecast | 0 | 0.00% | `[0.0%, 0.0%]` | **`0.1076`** | **`0.3287`** | `1.000` | `0.000` | No | Benchmark |
| `BASE-FAV` | Buy Favorite | 19 | +1.52% | `[-15.8%, +15.6%]` | `0.4128` | `1.4943` | `0.000` (worse) | `0.057` | No | Baseline |
| `R1-0` | Frozen Naive $\Phi$ | 17 | +3.67% | `[-62.1%, +144.7%]` | `0.1305` | `0.4001` | `0.245` | `0.028` | No (`+0.99, -0.10, -0.35`) | Benchmark |
| `R1-1` | + TWAP-60s GLM | 23 | -80.40% | `[-104.2%, +78.4%]` | `0.1134` | `0.3625` | `0.319` | `0.013` | No | **Reject** |
| `R1-2` | + Order-Book Imb | 19 | -84.78% | `[-104.4%, -12.5%]` | `0.1202` | `0.3804` | `0.037` (worse) | `0.005` | Yes (all neg) | **Reject** |
| `R1-3` | + Trade-Flow Imb | 11 | -93.80% | `[-104.4%, +198.8%]` | `0.1223` | `0.3831` | `0.047` (worse) | `0.014` | No | **Reject** |
| `R1-4` | + 5s Lead-Lag Spot | 18 | -85.34% | `[-104.5%, -34.6%]` | `0.1145` | `0.3662` | `0.232` | `0.002` | Yes (all neg) | **Reject** |
| `R1-5` | + Jump / Vol Ratio | 16 | -81.83% | `[-104.3%, +118.7%]` | `0.1211` | `0.3830` | `0.053` | `0.010` | No | **Reject** |
| `R1-6` | + Intraday Vol | 15 | -84.86% | `[-104.0%, +0.8%]` | `0.1251` | `0.3850` | `0.056` | `0.004` | Yes (all neg) | **Reject** |

---

## 3. PnL Decomposition & Risk-Layer Triggers (`R1-0`)

- **Turnover**: `$824.23` across `17` trades (`final equity = $1,030.21`, max drawdown `16.64%` over `8` windows, profit factor `1.082`).
- **Decomposition**:
  - Gross before costs: `+$48.90`
  - Time-versioned Taker Fees (`rate=0.05, exp=1`): `-$16.53` (`2.01%` of turnover)
  - Book-walk Slippage: `-$2.16`
  - Measured Latency Arrival Slippage: `$0.00` (5-minute-before-expiry snapshots rarely shifted within 65 ms)
  - Net Realized PnL: `+$30.21` (`+3.67%` ROI, CI straddles zero heavily)
- **Hard Risk-Layer Triggers (`R1-0`)**: `daily_loss_limit: 21`, `stale_data_lockout: 4`.

---

## 4. Sensitivity Grid (`R1-0`)

| Scenario | Trades | Net ROI | 95% Clustered CI | Net PnL ($) | Fees ($) |
|---|---:|---:|---|---:|---:|
| Base (`p50 = 64.5 ms`, fee `1.0x`, slip `1.0x`) | 17 | +3.67% | `[-62.1%, +144.7%]` | +30.21 | 16.53 |
| Fee `-50%` | 17 | +4.34% | `[-60.7%, +146.3%]` | +37.67 | 8.60 |
| Fee `+50%` | 16 | +2.97% | `[-66.7%, +151.8%]` | +23.09 | 23.76 |
| Latency `p95 = 115.6 ms` | 17 | +3.67% | `[-62.1%, +144.7%]` | +30.21 | 16.53 |
| Latency `2x p95 = 231.2 ms` | 17 | +3.66% | `[-62.1%, +144.7%]` | +30.19 | 16.55 |
| Slippage `+50%` | 17 | +3.54% | `[-62.2%, +144.7%]` | +29.23 | 16.50 |
| **Pessimistic Corner** (`2x p95`, fee `1.5x`, slip `1.5x`) | 16 | +2.82% | `[-66.7%, +151.8%]` | +21.95 | 23.76 |

---

## 5. Where `R1` Would Likely Fail Live & Limitations

1. **Market Efficiency**: Polymarket's implied mid-price already achieves `0.1076` Brier score and `0.99` calibration slope; simple parametric $\Phi$ models underperform it on both Brier and Log Loss.
2. **Oracle Basis Risk**: `14.3%` (`7/49`) of windows resolved differently under Chainlink 60s TWAP vs. Binance spot close; any model relying on Binance spot without direct Chainlink TWAP streaming suffers basis noise near strike.
3. **Severe Underpowering & Holiday Regime**: Only `49` included windows (`~22.5h`, single calendar day) vs. `N_req = 4,900` needed to confirm a 2 pp binary edge at 95% confidence / 80% power; holiday/regime stratification cannot yet be computed on < 1 day of data.
4. **Pending Manual Verification**: All primary-source checks in [docs/verification.md](verification.md) remain unchecked by the researcher.

---

## 6. R2 Study — `PILOT - insufficient sample` (Time-to-Expiry, Hazard of Decided Outcome & Signal-Triggered Entry)

- **Scope**: Exploratory (cannot trigger GO alone per Amendment 1). Evaluated on the same frozen `~22.5h` discovery set (`61` BTC 15m markets) at 8 fixed horizons (`750s` down to `30s` before expiry) plus a point-in-time signal-triggered scanner (`R2-TRIG`, scanning every `15s` from `750s` to `60s` with a hazard-of-decided-outcome cap `max(p_up, p_down) < 0.90`).
- **Measured CLOB RTT**: `p50 = 65.41 ms`, `p95 = 115.38 ms`.

### 6.1 Horizon Curve: Informativeness vs. Cost vs. Hazard of Decided Outcome

| Horizon (`T`) | Valid / Excl | Hazard `>=90%` | Hazard `>=95%` | Brier Mkt | Brier TWAP-$\Phi$ | DM `p` (vs Mkt) | Med Spread | Med Fee | Total Cost (`$50`) | Trades | Net ROI | 95% Clustered CI | DSR |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|
| `750s` | `50 / 11` | `4.0%` | `0.0%` | `0.2128` | `0.2395` | `0.224` | `1.0¢` | `1.16 pp` | `1.66 pp` | 35 | +12.24% | `[-32.7%, +73.2%]` | `0.014` |
| `600s` | `50 / 11` | `14.0%` | `4.0%` | `0.1495` | `0.1779` | `0.204` | `1.0¢` | `0.95 pp` | `1.45 pp` | 19 | -15.24% | `[-63.4%, +22.6%]` | `0.001` |
| `450s` | `50 / 11` | `38.0%` | `20.0%` | `0.1390` | `0.1788` | `0.065` | `1.0¢` | `0.67 pp` | `1.17 pp` | 15 | -16.65% | `[-59.3%, +22.5%]` | `0.001` |
| `300s` | `49 / 12` | `46.9%` | `36.7%` | `0.1076` | `0.1315` | `0.241` | `1.0¢` | `0.45 pp` | `0.95 pp` | 17 | +2.63% | `[-62.1%, +144.7%]` | `0.005` |
| `180s` | `43 / 18` | `58.1%` | `41.9%` | `0.0831` | `0.1498` | **`0.033`** (worse) | `1.0¢` | `0.33 pp` | `0.83 pp` | 16 | +0.12% | `[-38.4%, +67.1%]` | `0.005` |
| `120s` | `32 / 29` | `56.2%` | `56.2%` | `0.0889` | `0.2005` | `0.055` | `1.0¢` | `0.19 pp` | `0.69 pp` | 11 | +33.81% | `[-48.9%, +137.1%]` | `0.011` |
| `60s` | `17 / 44` | `64.7%` | `52.9%` | `0.1319` | `0.3220` | `0.104` | `1.0¢` | `0.15 pp` | `0.65 pp` | 9 | +20.00% | `[-47.4%, +87.2%]` | `0.010` |
| `30s` | `4 / 57` | `25.0%` | `25.0%` | `0.0511` | `0.0001` | `0.086` | `1.0¢` | `0.71 pp` | `1.21 pp` | 2 | +20.88% | `[+20.9%, +20.9%]`* | `0.000` |

*\*`30s` has only `n_valid = 4` (`2` trades, `93%` of windows excluded because books thin out or stop quoting near expiry); not interpretable.*

### 6.2 Fixed-Time vs. Signal-Triggered Entry (`R2-TRIG`)

| Strategy | Trades (`N_eff`) | Median Entry `T` | Net ROI | 95% Clustered CI | Net PnL ($) | Brier (vs Mkt) | DM `p` | DSR | 3-Block Stable | Risk Triggers |
|---|---:|---:|---:|---|---:|---|---:|---:|---|---|
| `R2-T750` (Fixed `750s`) | 35 | `750s` | +12.24% | `[-32.7%, +73.2%]` | +133.12 | `0.2395` vs `0.2128` | `0.224` | `0.014` | No (`+0.40, +0.38, -0.38`) | `stale_data: 14` |
| `R2-T300` (Fixed `300s`) | 17 | `300s` | +2.63% | `[-62.1%, +144.7%]` | +23.39 | `0.1315` vs `0.1076` | `0.241` | `0.005` | No (`+0.99, -0.10, -0.35`) | `daily_loss: 21, stale: 4` |
| `R2-TRIG` (Signal-Triggered Base) | 29 | `750s` | **-14.49%** | `[-48.0%, +34.4%]` | **-156.22** | `0.2144` vs `0.1442` | **`0.018`** (worse) | `0.002` | No (`-0.03, +0.14, -0.38`) | `max_dd: 516, stale: 26` |
| `R2-TRIG` (**Pessimistic Corner**: `2x p95`, `1.5x` fee/slip) | 28 | `750s` | **-15.47%** | `[-45.1%, +36.6%]` | **-153.90** | — | — | — | No | — |

### 6.3 R2 Findings & Where It Would Fail Live (Svenska & English)

- **Svenska**: R2 visar att marknaden snabbt "låser sig" (vid `300s` kvar är redan `46,9%` av fönstren prissatta `>=90%`, och vid `60s` är `64,7%` låsta medan `44` av `61` böcker har tunnats ut eller försvunnit). Även om avgiften per aktie sjunker mot slutet (`1,16 pp` vid `750s` till `0,15 pp` vid `60s`), exploderar den faktiska bok-slippage vid `60s` (`$75,50` på `$900` omsättning = `8,4%`). Signal-triggad entry (`R2-TRIG`) går **sämre** än fast tidpunkt (`-14,49%` ROI, `-$156,22`, signifikant sämre Brier än marknaden med `DM p = 0,018`) eftersom skanning var 15:e sekund selekterar på modellens brus tidigast i fönstret (`median entry = 750s`). **Ingen R2-variant klarar befordringskraven.**
- **English**:
  1. **Hazard of Decided Outcome**: Nearly half (`46.9%`) of windows are already priced `>= 90%` by `300s` before expiry, rising to `64.7%` by `60s`, while valid synchronized books collapse from `50/61` (`82%`) at `450s+` down to `17/61` (`28%`) at `60s` and `4/61` (`7%`) at `30s`.
  2. **Cost Illusion Late in Window**: Headline taker fee drops from `1.16 pp` at `750s` to `0.15 pp` at `60s` (because `p*(1-p)` shrinks near extremes), **but** realized book-walk slippage explodes at `60s` (`$75.50` on `$900` turnover = `8.4%`) as resting depth disappears.
  3. **Signal-Triggered Selection Bias**: `R2-TRIG` enters almost immediately (`median = 750s`) and loses `-14.49%` (`-$156.22`, pessimistic `-15.47%`), performing **significantly worse** than the market mid-price (`DM p = 0.0177`) and hitting `max_drawdown_breaker` `516` times. Scanning continuously for `|p_model - ask| >= 2%` selects for model overconfidence/noise rather than genuine mispricing.
  4. **No Horizon Passes**: Every horizon with `n_valid >= 10` has a 95% CI spanning zero, `DSR <= 0.014`, unstable 3-block signs, and worse Brier/Log Loss than Polymarket's mid-price.

---

## 7. R3 Study — `UNDERPOWERED (PILOT - insufficient sample)` (Calibration & Favorite-Longshot Bias)

> [!IMPORTANT]
> **STATUS: `UNDERPOWERED (PILOT - insufficient sample)` — `N_eff = 49` vs. `N_req = 4,900` (`4,851` additional independent markets required for 2 pp binary power).** Promotion eligible: **`False`** (`exploratory_only = True`).

- **Pre-registered Hypotheses Executed**: `7` (`R3-CAL`, `R3-FAV-T300`, `R3-LONG-T300`, `R3-FAV-EXT-T300`, `R3-LONG-EXT-T300`, `R3-FAV-T750`, `R3-LONG-T750`), all registered in `research_out/experiments.sqlite` before execution (`holdout_unlock = False`, `rtt_p50 = 65.41 ms`, `rtt_p95 = 115.38 ms`).

### 7.1 Calibration Curve Across Horizons

| Horizon (`T`) | Valid Obs | ECE | MCE | Brier Score | Cal Slope | Cal Intercept | Mean Bias (95% Clustered CI) | Clustered `p` |
|---:|---:|---:|---:|---:|---:|---:|---|---:|
| `750s` | `49` | `0.1248` | `0.2625` | `0.2170` | `0.9315` | `0.0317` | `-0.05 pp` `[-13.57, +13.47 pp]` | `0.994` |
| `300s` | `48` | `0.1422` | `0.3950` | `0.1097` | `0.9848` | `0.0101` | `+0.29 pp` `[-9.43, +10.01 pp]` | `0.953` |
| `180s` | `42` | `0.0902` | `0.5900` | `0.0847` | `1.0276` | `-0.0301` | `-1.59 pp` `[-10.76, +7.58 pp]` | `0.728` |
| `60s` | `17` | `0.2277` | `0.7375` | `0.1319` | `0.9113` | `0.1236` | `+8.41 pp` `[-10.32, +27.13 pp]` | `0.355` |
| **Pooled (`N_eff=49`)** | `156` | `0.0710` | `0.1450` | `0.1391` | `0.9804` | `0.0150` | `+0.56 pp` `[-9.54, +10.66 pp]` | `0.912` |

### 7.2 Pooled Favorite vs. Longshot & Executable Taker Simulations

- **Pooled Favorite (`p_mid >= 0.50`, `156` fills / `49` clusters)**: Mean implied `79.85%`, mean executable ask `80.39%`, realized win rate `76.28%` (Wilson 95% CI `[69.0%, 82.3%]`), net executable ROI **`-7.70%`** (`95% CI [-16.52%, +1.06%]`, `-$600.76` on `$7,800` turnover, `$76.50` fees).
- **Pooled Longshot (`p_mid < 0.50`, `156` fills / `49` clusters)**: Mean implied `20.16%`, mean executable ask `20.84%`, realized win rate `23.72%` (Wilson 95% CI `[17.7%, 31.0%]`), net executable ROI **`-27.72%`** (`95% CI [-52.40%, -0.71%]`, `-$2,162.32` on `$7,800` turnover, `$308.71` fees).

| Strategy ID | Trades (`N_eff`) | Net ROI | 95% Clustered CI | Net PnL ($) | Fees ($) | Bonf. `p` (`M=11`) | DSR |
|---|---:|---:|---|---:|---:|---:|---:|
| `R3-FAV-T300` | 31 | -6.74% | `[-21.02%, +5.74%]` | -75.16 | 8.35 | `1.000` | `0.000` |
| `R3-LONG-T300` | 37 | -6.15% | `[-63.79%, +62.59%]` | -20.36 | 13.72 | `1.000` | `0.016` |
| `R3-FAV-EXT-T300` (`>=0.70`) | 24 | -1.51% | `[-15.79%, +10.13%]` | -15.44 | 6.51 | `1.000` | `0.002` |
| `R3-LONG-EXT-T300` (`<=0.30`) | 27 | -36.36% | `[-104.43%, +55.77%]` | -82.41 | 9.97 | `1.000` | `0.013` |
| `R3-FAV-T750` | 38 | -7.61% | `[-30.75%, +12.38%]` | -67.57 | 11.12 | `1.000` | `0.002` |
| `R3-LONG-T750` | 36 | +10.33% | `[-44.40%, +74.63%]` | +34.86 | 11.52 | `1.000` | `0.036` |

- **Svenska & English Summary**: Kalibreringslutningen ligger nära `1,0` (`0,98` poolat) och inga kalibreringsavvikelser eller favorite-longshot-strategier överlever avgifter/slippage (`bonferroni_p = 1,000`, `DSR <= 0,036`). Samplet är starkt underdimensionerat (`49 / 4 900`).

---

## 8. R4 Study — `UNDERPOWERED (PILOT - insufficient sample)` (Maker Feasibility & Queue/Rebate Sensitivity)

> [!WARNING]
> **STATUS: `UNDERPOWERED (PILOT - insufficient sample)` — `N_eff_max = 11` vs. `N_req = 4,900` (`4,889` additional independent markets needed).** Promotion eligible: **`False`**.
> **Queue Sensitivity Data Limitation**: `deltas_available = False` (`n_delta_rows = 0` after Option 2 cleanup removed local `polymarket_book_deltas`). Queue depletion falls back gracefully to periodic `polymarket_book_snapshots` resting depth plus `polymarket_trades`; intra-snapshot queue cancellations and additions are unobserved. Because observed trades crossed strictly through quote prices, `optimistic`, `base`, and `pessimistic` queue assumptions produced identical fill counts on these `14` submitted quotes (`optimistic` is ignored for decisions).

- **Setup**: `T = 300s` before expiry, `61` total markets (`48` included, `13` excluded: `clock_drift_gt_100ms=8`, `unsynced_or_missing_book=3`, `feed_gap_gt_5s=2`, `unsynced_or_crossed_book=1`, `unverified_resolution_or_strike=1`). Global trial counter after R4 + rebate sensitivity: `58`.

### 8.1 Decision-Relevant Queue Modes (`base` & `pessimistic`, No Rebates)

| Hypothesis ID | Quotes | Filled (`%`) | Filled WR vs Unfilled WR | `1s` / `5s` / `30s` Markout | Adv. Sel. Gap | Net ROI (`no rebate`) | 95% Clustered CI | DSR | 3-Block ROIs (`Stable?`) | With Rebate (`+ROI`) |
|---|---:|---:|---|---:|---:|---:|---|---:|---|---:|
| `R4-TOB` (Best Bid) | 14 | 10 (`71.4%`) | `30.0%` vs `100.0%` | `-3.97 / -2.87 / -3.06 pp` | `-32.47 pp` | +23.26% (`+$87.16`) | `[-83.21%, +254.86%]` | `0.025–0.027` | `[+2.11, -0.43, -0.61]` (`No`) | +23.79% (`+$2.07`) |
| `R4-INSIDE` (`+1 tick`) | 14 | 11 (`78.6%`) | `36.4%` vs `100.0%` | `-3.34 / -2.16 / -2.51 pp` | `-31.31 pp` | +24.38% (`+$103.29`) | `[-70.36%, +222.74%]` | `0.021–0.022` | `[+2.13, -0.21, -0.61]` (`No`) | +24.89% (`+$2.17`) |
| `R4-PASSIVE-1T` (`-1 tick`) | 14 | 10 (`71.4%`) | `30.0%` vs `100.0%` | `-3.42 / -2.32 / -2.51 pp` | `-32.25 pp` | +42.20% (`+$161.83`) | `[-83.51%, +320.69%]` | `0.020–0.021` | `[+2.61, -0.43, -0.61]` (`No`) | +42.78% (`+$2.17`) |
| `R4-SPOT-CANCEL` (`10 bps` jump filter) | 14 (`8` canc) | 9 (`64.3%`) | `33.3%` vs `80.0%` | `-4.17 / -2.94 / -3.22 pp` | `-26.60 pp` | +28.74% (`+$103.13`) | `[-82.65%, +282.89%]` | `0.019–0.020` | `[+3.90, -0.53, -0.61]` (`No`) | +29.27% (`+$1.92`) |

### 8.2 R4 Microstructure Interpretation & Limitations (Svenska & English)

- **Svenska**: Passiv market-making visar en tydlig och konsekvent **adverse selection** på samtliga fyra strategier: varje gång vår limitorder fylls tappar positionen omedelbart värde (`-3,3` till `-4,2 pp` inom `1s`), vinstfrekvensen på fyllda ordrar är bara `30%`–`36,4%` jämfört med `80%`–`100%` på missade ordrar (`adverse_selection_gap = -26,6` till `-32,5 pp`), och två av tre kronologiska block är kraftigt negativa (`-21%` till `-61%`). Punktestimatet dras ensamt upp av några få tidiga fyllningar (`N_eff <= 11`, `95% CI` från `-83%` till `+321%`, `DSR <= 0,027`). Dessutom saknas `polymarket_book_deltas` i den rensade lokala cachen, vilket underskattar orderköer vid stillastående priser.
- **English**: Passive maker quoting displays clear **adverse selection** across every tested variant: post-fill `1s` markouts are uniformly negative (`-3.34` to `-4.17 pp`), filled quotes win only `30.0%`–`36.4%` vs. `80.0%`–`100.0%` on missed quotes (`-26.60` to `-32.47 pp` adverse selection gap), and `2` of `3` discovery blocks lose `-21%` to `-61%`. Even with spot-jump cancel filtering (`R4-SPOT-CANCEL`, cancelling `8/14` quotes), `1s` markout remains `-4.17 pp` (`-26.60 pp` resolution gap) because Polymarket quotes reprice fast enough relative to our `~65 ms` baseline latency. Re-evaluating maker queue competition once `polymarket_book_deltas` are captured continuously on the VPS is required before any Phase 3 maker consideration.

---

## 9. Analysis Modules A, B, D & G (`PILOT - insufficient sample`, Frozen Discovery `<= T_freeze`)

### 9.1 Module A — Latency & Lead-Lag (`MOD-A-LEADLAG`, Trial `59`)
- **Sample**: `48 / 61` included windows (`13` excluded; `1,722,768` grid obs at `25 ms` step / `250 ms` return window; `N_eff = 48` vs `N_req = 4,900`).
- **Peak Spot -> Poly Mid Correlation**: `-250 ms` (`pooled_corr = 0.03737`); positive-lag peak `+25 ms` (`corr = 0.02903`, `trade_repricing_lag = +250 ms`, `corr = 0.14745`).
- **Latency Comparison vs Costs**: Measured CLOB RTT `p50 = 65.41 ms`, `p95 = 115.38 ms` (+ `50 ms` reaction = `115.4 ms` / `165.4 ms`) vs estimated taker cost `1.30 pp` -> net capture **`-0.60 pp`**.
- **Conclusion (`is_exploitable_non_colocated = False`)**: Lead-lag arbitrage is **not** structurally exploitable by a non-colocated participant.

### 9.2 Module B — Oracle Basis (`MOD-B-BASIS`, Trial `60`)
- **Data Mode**: **`proxy`** (`direct_chainlink_rtds_available = False`; compares Binance `BTCUSDT` close / 60s TWAP proxy vs official Chainlink `winning_outcome`).
- **Basis Spread**: `spot_close - strike` mean `$36.62` (`std $167.51`, `8.30 bps`); `binance_twap_60s - spot_close` mean `$3.95` (`std $20.55`, `0.89 bps`).
- **Outcome Flip Rate**: Overall **`7 / 48` (`14.58%`**, Wilson 95% CI `[7.25%, 27.17%]`). Near strike: **`7 / 10` (`70.0%`**, CI `[39.7%, 89.2%]`) when `|spot - strike| <= 10 bps`, and `7 / 26` (`26.9%`, CI `[13.7%, 46.1%]`) within `<= 25 bps`. **Direct Chainlink RTDS recording is critical before near-strike execution.**

### 9.3 Module D — Liquidity & Capacity Survey (`MOD-D-LIQ`, Trial `61`)

| Horizon (`T`) | Valid / Invalid / One-Sided | Median Spread (`Up`) | Depth `<=1c` (`p50`) | Depth `<=2c` (`p50`) | Depth `<=5c` (`p50`) | Max Cap `<1 pp` (`p50`) | Trades/Min (`p50` Size) |
|---:|---|---:|---:|---:|---:|---:|---:|
| `750s` | `49 / 12 / 0` | `0.01 pp` | `$1,210.69` | `$3,536.80` | `$11,115.22` | `$2,553.03` | `61.7` (`6.58` sh / `$3.60`) |
| `300s` | `48 / 12 / 1` | `0.01 pp` | `$810.63` | `$3,341.85` | `$9,982.74` | `$1,545.31` | `68.5` (`9.00` sh / `$3.80`) |
| `180s` | `42 / 12 / 7` | `0.01 pp` | `$1,039.59` | `$3,264.64` | `$10,620.59` | `$1,825.19` | `98.1` (`7.00` sh / `$4.40`) |
| `60s` | `17 / 11 / 33` | `0.01 pp` | `$166.31` | `$514.08` | `$2,003.28` | **`$315.00`** | `287.8` (`7.58` sh / `$4.65`) |
| `30s` | `4 / 11 / 46` | `0.01 pp` | `$553.66` | `$1,617.26` | `$5,372.49` | `$879.30` | `311.7` (`7.00` sh / `$4.65`) |

### 9.4 Module G / R8 — Volatility Seasonality & Multiple-Testing Registry (`G-01`..`G-07`, Trials `62`–`68`)
- Across `M = 7` pre-registered hypotheses (`59` non-overlapping 15m blocks; overall median 15m RV `32.10 bps`, `23:30–00:30 UTC` `45.57 bps`, `01:00–06:59 UTC` `30.54 bps`):
  - Lowest raw Kruskal-Wallis `p` was `G-01` (`raw_p = 0.0266`), which adjusts to **`bonferroni_p = 0.1860`** and **`bh_fdr_q = 0.1860`** (**`0` significant findings** after correction). All uncorrected patterns remain suppressed.

---

## 10. Track B / R5 Status & Milestone 2 Readiness (Trial `69`)
- `run_r5.py` executed against the frozen discovery DB returned `status: "no_deribit_or_range_markets"` (`0` Deribit option rows, `0` longer-horizon range markets before `T_freeze`). Milestone 2 feeds (`CoinbaseSpotFeed`, `KrakenSpotFeed`, `ResolutionOracleFeed`, `DeribitContextFeed`, multi-asset `ETH`) are implemented and **dormant by default** pending VPS deployment & provenance updates.

---

## 11. Adaptivity, Sensitivity Grid & `$25` Real-Capital Feasibility (Trials `70`–`90`)
- **Promotion Gate #1 (`Pessimistic Corner`: `2x p95 = 230.76 ms`, `1.5x` fee, `1.5x` slippage)**: **`FAILED`** (`15` trades, `+9.14%` point ROI, **`95% CI [-46.32%, +116.75%]`**, `DSR = 0.0099`, `block_rois = [+1.02, +0.02, -0.33]`, **`block_stable = False`**).
- **Overfitting & Adaptivity**: `CSCV PBO` (`70` combinations across `4` candidates) = **`0.9286`** (`92.9%` overfitting probability). `BayesianThompsonAllocator` scored `+$51.22` (`Sharpe 0.2252`) vs static `equal_weight` `+$53.52` (`Sharpe 0.2354`, `helps_out_of_sample = False`) -> dynamic allocator **rejected**. `CusumDriftDetector` + `RollingLossMonitor` fired `alert = True` (`rolling_brier_diff = +0.0315` worse than market).
- **`$25` vs `$100`+ Real-Capital CLOB Feasibility (`min_order_size = 5` shares, `0.25x` Kelly, `50%` shrink, `10%` max bet cap, `5%` CLOB taker rate + `1c` spread)**:
  - **`$25` bankroll (`max_bet = $2.50`)**: Only `5 / 9` price buckets (`0.10–0.50`) clear the `10%` single-bet cap (`0.60–0.90` require `$3.00–$4.50` min order -> impossible). Even at `p = 0.50`, `0.25x` Kelly requires **`+42.1 pp` raw edge above mid (`p_model >= 0.921`)** just to buy `5` shares!
  - **`$100` / `$250` / `$1,000` bankrolls**: All `9 / 9` buckets clear the `10%` cap; required raw edge above mid at `p = 0.50` drops to `+13.15 pp` (`$100`), `+7.36 pp` (`$250`), and `+4.47 pp` (`$1,000`).
  - **Bottom Line for `$25` Real Money in ~18h**: **STRUCTURAL + STATISTICAL NO-GO** under disciplined sizing — zero strategy passes Phase 2 discovery (`PBO = 0.93`, `Gate #1 = False`, `N_eff <= 49 / 4,900`, `70%` proxy basis flip within `10 bps` of strike), and `$25` cannot clear Polymarket's `5-share` minimum without violating Kelly caps. Use `plopp shadow --bankroll 25 --duration-hours 18` strictly as a **read-only live-feed diagnostic**.
