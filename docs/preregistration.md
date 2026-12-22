# Pre-Registration: Polymarket Crypto Microstructure Feasibility Study

- **Project**: Plopp (Read-Only Market Data Recording & Microstructure Feasibility Research)
- **Pre-Registration Date (UTC)**: 2026-12-15 (frozen BEFORE any exploratory analysis or model fitting)
- **Strict Scope**: Read-only public market data. No trading execution, no private keys, no wallet integration.
- **Primary Research Question**: *Is there a plausible net-of-fee, net-of-slippage, net-of-latency edge in Polymarket short-duration crypto Up/Down markets (5m/15m) and/or longer-horizon crypto markets, given realistic retail/VPS latency and measured execution costs?*

---

## 1. Untouched Holdout Protocol

1. **Recording Target**: Continuous recording for 28 calendar days (minimum 21 days).
2. **Holdout Split Rule**:
   - **Discovery / In-Sample Set**: First **75%** of recorded calendar duration (e.g., Days 1–21 of a 28-day window).
   - **Untouched Holdout Set**: Final **25%** of recorded calendar duration (e.g., Days 22–28, minimum final 7 days).
   - **Data Cutoff Timestamp**: To be locked as `T_cutoff = T_start + 0.75 * (T_end - T_start)` rounded to the nearest UTC `00:00:00` boundary immediately upon concluding recording and **before** running any analysis script on the discovery split.
3. **Contamination Prevention**:
   - All model parameter fitting (e.g., EWMA decay $\lambda$, Deribit skew interpolation, calibration buckets, latency window selection, maker queue thresholds) MUST use data strictly prior to `T_cutoff`.
   - The holdout partition is evaluated **once** after all analysis specifications and strategy rules are frozen.

---

## 2. Independence & Effective Sample Size Rules

Short-horizon Polymarket markets can overlap (e.g., 5m windows nested inside 15m windows, BTC and ETH co-moving, or multiple trades within the same 15m contract). Treating correlated observations as independent inflates $t$-statistics. Therefore:
- **Within-Market Independence**: Multiple snapshots or hypothetical fills within the same contract window (`condition_id`) count as **1 cluster** (cluster-robust standard errors / market-level aggregation).
- **Cross-Market Simultaneous Correlation**: Overlapping markets resolved over overlapping time intervals (e.g., BTC 5m + BTC 15m + ETH 15m at the same time) are grouped into **non-overlapping 15-minute (or longest-horizon) blocks** when computing effective sample size $N_{\text{eff}}$ and statistical power.

---

## 3. Pre-Registered Hypotheses & Metrics (Modules A–J)

### Null Hypothesis ($H_0$)
For a non-colocated participant (VPS or home connection), expected net PnL per dollar risked after current API taker/maker fees, observed L2 book slippage, adverse selection, and measured round-trip latency is $\le 0$:
$$H_0: \mathbb{E}[\text{Net Edge}] \le 0$$

### Module A — Latency & Lead-Lag
- **Hypothesis ($H_A$)**: Spot price innovations (Binance/Coinbase/Kraken) lead Polymarket mid-price updates by more than our measured round-trip latency $\text{RTT}_{95}$ plus order reaction budget ($\ge 50\text{ ms}$ safety margin).
- **Metrics**: Cross-correlation function $\rho(\Delta S_t, \Delta P_{t+\tau})$ at $\tau \in [-2000\text{ ms}, +5000\text{ ms}]$ at 10–50 ms bins; impulse-response half-life of Polymarket repricing; empirical distribution of measured endpoint RTTs ($\text{p50}, \text{p95}$) by VPS region.
- **Falsification**: If peak repricing lag $\tau_{\text{reprice}} \le \text{RTT}_{\text{p50}}$ or net capture after taker fee + book-walk slippage is $\le 0$, latency arbitrage is **not exploitable** for a non-colocated participant.

### Module B — Oracle Basis
- **Hypothesis ($H_B$)**: Basis between the Polymarket resolution source (Chainlink Data Streams BTC/USD 60s TWAP for 5m/15m markets) and spot exchange composite prices exhibits measurable dispersion and update cadence lag, causing outcome flips near the threshold $K$.
- **Metrics**: Basis distribution ($\text{Oracle} - \text{Spot}$) in bps; oracle update cadence (median/p95 inter-update ms); fraction of resolved markets where $|\text{Final} - K| < 2 \cdot \sigma_{\text{basis}}$ and fraction where Chainlink 60s TWAP outcome differs from raw Binance spot close.

### Module C — Fee & Cost Analysis
- **Fee Formula**: Dynamic snapshot from API (`feeSchedule`: `rate * p * (1 - p)^exponent` or `base_fee`). Currently verified live for `btc-updown-15m`: `rate = 0.05`, `exponent = 1`, `takerOnly = true`, `rebateRate = 0.2`, `clob /fee-rate base_fee = 1000`.
- **Metrics**: Break-even probability edge $\Delta p_{\text{BE}}(p)$ per $0.05$ price bucket (taker and maker); effective half-spread + book-walk slippage for order sizes $\$25, \$100, \$500, \$2000$.

### Module D — Liquidity Survey
- **Metrics**: Quoted bid-ask spread (mean, median, p90); cumulative depth within 1¢, 2¢, and 5¢ of mid; trade count, volume (USDC & shares), and average trade size by market type, time-to-expiry, and UTC hour. Estimated maximum capacity per bet at $< 1\%$ slippage.

### Module E — Calibration Baseline
- **Hypothesis ($H_E$)**: Polymarket mid-prices exhibit systematic miscalibration (e.g., favorite-longshot bias) exceeding break-even costs.
- **Metrics**: Reliability diagram in $0.05$ or $0.10$ implied-probability buckets across time-to-expiry buckets ($[0,3\text{m}), [3,10\text{m}), [10,15\text{m}]$), Wilson 95% confidence intervals (and market-clustered CIs), calibration slope & intercept, ECE (Expected Calibration Error). Report exact sample size $N$ and whether $N$ suffices to bound calibration error within $\pm 2\text{ pp}$.

### Module F — Naive Fair-Value Benchmark
- **Model**:
  $$P_{\text{model}}(\text{Up}) = \Phi\!\left(\frac{\ln(S_t / K)}{\sigma_{\text{EWMA}} \sqrt{T}}\right) \quad \text{or} \quad \Phi\!\left(\frac{S_t - K}{\sigma_{\text{EWMA}} \sqrt{T}}\right)$$
  using oracle/composite spot $S_t$, recorded `priceToBeat` $K$, remaining time $T$, and EWMA realized volatility $\sigma_{\text{EWMA}}$ (accounting for the 60s TWAP averaging effect near expiry). Parameters ($\lambda$) tuned strictly on the discovery split.
- **Metrics**: Brier score and Log-Loss (cross-entropy) vs. Polymarket mid-price; Diebold-Mariano test on market-clustered forecast loss differentials; incremental logistic regression $\text{logit}(Y) \sim \text{logit}(P_{\text{mkt}}) + \text{logit}(P_{\text{model}})$ to test whether the model adds out-of-sample information beyond market price.

### Module G — Volatility Seasonality & Hypothesis Registry
- **Descriptive Metric**: Realized volatility profile by UTC hour and day-of-week (aligning with 00/08/16 UTC funding, CME open/close, US macro releases).
- **Multiple-Testing Discipline**: Directional or calendar trading hypotheses are **prohibited** from being reported without pre-logging in the Hypothesis Registry table below (and extended in the report) with exact test count $M$, Benjamini-Hochberg FDR ($q = 0.05$), and Bonferroni ($\alpha / M$) adjusted $p$-values.

| Hypothesis ID | Description | Tested Asset/Market | Test Statistic | Status |
|---|---|---|---|---|
| `G-01` | Intraday volatility non-uniform across UTC hours | BTC 1m/5m realized vol | Levene / Kruskal-Wallis | Pre-registered |
| `G-02` | Higher Polymarket spread/depth ratio during low-liquidity UTC hours (01–06 UTC) vs US hours (13–20 UTC) | BTC 15m CLOB | Mann-Whitney U (clustered) | Pre-registered |
| *(additional directional hypotheses)* | *(Must be logged BEFORE running test)* | | | |

### Module H — Maker Feasibility
- **Conservative Queue Model**: Assume every passive limit order enters **strictly last in queue** at its price level; a fill occurs only after cumulative traded volume + cancellations ahead of our order exceed resting depth at entry, OR the price trades strictly through our limit price.
- **Metrics**: Simulated fill rate %, post-fill markout at $+1\text{s}, +5\text{s}, +30\text{s}$, and resolution (adverse selection cost), and net maker PnL including 0% maker fee (and separately noting maker rebate as upside sensitivity, not base-case).

### Module I — Track B Check (Options-Implied Digital Pricing)
- **Hypothesis ($H_I$)**: Longer-horizon Polymarket crypto "above X" / range markets diverge from Deribit options-implied digital probabilities (computed from full IV surface with strike skew via Breeden-Litzenberger / call-spread replication) by more than taker fees + spread.
- **Metrics**: $|\text{Poly Mid} - P_{\text{Deribit}}|$ distribution, quoted Polymarket spread and depth at that price, net-of-cost gap size, and feasible capacity.

### Module J — Statistical Power
- **Metrics**: Minimum number of **independent** bets $N_{\text{req}}$ required to detect (a) the empirically observed discovery-set edge and (b) a benchmark $+2.0\text{ pp}$ net edge at $\alpha = 0.05$ (two-sided) and $80\%$ power ($1 - \beta = 0.80$), and calendar days required at feasible bet frequency counting overlapping simultaneous positions as 1 bet.

---

## 4. Decision Thresholds (GO / PIVOT / STOP)

Evaluation is conducted on the **untouched 25% holdout set**:

1. **GO (Proceed to Paper Trading — Specific Market Types Only)**:
   - At least one strategy type (A, F, E, H, or I) achieves:
     - Positive net-of-fee, net-of-slippage, net-of-latency expected return on **both** discovery and untouched holdout sets;
     - Holdout net Sharpe or edge lower 95% confidence bound $> 0$ (or $p_{\text{adj}} < 0.05$ after multiple-testing correction, with sufficient $N_{\text{eff}}$);
     - Realistic capacity $\ge \$100/\text{bet}$ at $< 1\%$ slippage and total monthly theoretical capacity $\ge \$1,000$ without relying on colocation or optimistic maker queue assumptions.
   - **Pre-registered Paper-Trading Kill Criteria** (if GO is selected):
     - Stop immediately if 14-day paper-trading realized fill-adjusted markout falls below 50% of holdout backtest expectation, if realized slippage exceeds model slippage by $> 1.5\times$, or if fee schedule increases erase $> 50\%$ of net edge.

2. **PIVOT (Pivot Scope — e.g., to Track B Longer-Horizon / Maker-Only / Data Product)**:
   - Short-duration (5m/15m) taker strategies fail (net edge $\le 0$ due to latency or `rate * p * (1-p)` fees), **OR** sample size is underpowered for 5m/15m directional edges, **BUT**:
     - Track B (Module I: longer-horizon options-implied vs Polymarket) OR conservative last-in-queue maker quoting (Module H) shows net-of-cost discrepancies $> 2\text{ pp}$ with feasible depth, warranting targeted data collection / modeling on those specific contracts.

3. **STOP (Conclude No Plausible Retail Edge)**:
   - No strategy achieves positive net-of-fee, net-of-slippage, net-of-latency edge in the untouched holdout set (all 95% CIs straddle or lie below zero after realistic costs), **OR** required sample size $N_{\text{req}}$ to confirm the detected edge exceeds 6 months of realistic trading, **OR** measured VPS RTT exceeds Polymarket repricing half-life across all tested regions.
   - Stopping is a **successful, capital-preserving research outcome**.

---

## Amendments

| ID | UTC Date | Git Tag / Ref | Change | Reason |
|---|---|---|---|---|
| Amendment 1 | 2026-12-16 | `prereg-v1.1` (follows `1f82642`) | Added `EXTEND` inconclusive outcome; designated single primary confirmatory hypothesis (Module F BTC 15m executable taker) and single `GO` CI criterion; added Christmas/New Year holiday & volatility regime reporting; fixed mechanical data-quality exclusion rules; mandated executable-price profitability evaluation; added `docs/verification.md`. | Eliminate post-hoc decision ambiguity, prevent underpowered premature `STOP` calls, prevent mid-price profitability bias, and guard against generalizing holiday-regime anomalies before any analysis begins. |
| Amendment 2 | 2026-12-16 | `prereg-v1.2` (follows `a550187`) | Defined frozen Phase 2 discovery cutoff (`T_freeze = 2026-12-16T21:00:00Z`, ~22.5h) and NEW untouched forward holdout (`recv_ts_ns > T_freeze`), physically enforced in code. | User approved proceeding with Phase 2 offline research & simulation on the ~22.5h sample while recording continues; forward holdout preserves strict out-of-sample integrity for any future promotion test. |
| Operational Provenance 1 (`POST-HOC`) | 2026-12-17 | Follows `9ec7523` | Added Recorder Provenance Log covering pre-B2 runs through `04959d0a` (`2026-12-17T02:40:37Z` clean stop) and Phase B2 cutover (`9ec7523`); logged `C3` Module J `N_req` target reconciliation (`4,900` binary / `19,623` ROI vs `400` dashboard pilot bar). No hypothesis, exclusion rule, or holdout threshold altered. | Document software/latency regime transition cleanly for Phase B2 deployment during live forward-holdout collection and clarify power-target arithmetic without changing confirmatory criteria. |
| Operational Provenance 2 (`POST-HOC`) | 2026-12-21 | Main (`> 96412b8`) | Logged & SHA-256 archived the local Windows pre-VPS dataset (`plopp-local-win-pre-vps-20261215-20261221`, `5,484.76 MB` / `153.4M` rows across `203` compacted Parquet files + `155` markets in [data_archive_registry.md](data_archive_registry.md) and [local_win_archive_20261215_20261221.json](manifests/local_win_archive_20261215_20261221.json)). Zero post-freeze PnL evaluation run; formal retirement record enabling safe deletion of local raw files ahead of 24/7 `chrony` Linux VPS recording. | Laptop sleep (`Dec 18–20`) and Windows `w32tm` drift (`>100ms` on `16.4%` of probes / `33%` post-freeze market exclusion) degraded local sample continuity; preserve cryptographic provenance before freeing local SSD space. |

*(Note: `prereg-v1.1` is an annotated Git tag pointing directly to the frozen commit hash of this amendment; because a SHA-1 commit hash depends on file bytes, run `git rev-parse prereg-v1.1` to verify the exact frozen hash.)*

### Amendment 1 — 2026-12-16 (before any analysis)

No exploratory or confirmatory analysis has been executed prior to this amendment. The following six rules bind all subsequent analysis and reporting:

1. **New Outcome: `EXTEND` (Inconclusive)** *(amends Section 4)*:
   - If the untouched holdout is too small to separate net edge from zero — specifically, if the market-clustered 95% confidence interval of net edge includes **both** `0` and the break-even-relevant effect size, **or** realized effective independent sample size $N_{\text{eff}} < N_{\text{req}}$ from Module J — the decision is **`EXTEND`**, **not** `STOP`.
   - **Required Action**: Continue recording and re-evaluate once on a **new** untouched holdout window. The previous holdout is permanently marked **consumed/contaminated** and must be reported separately as such (never pooled into a fresh untouched holdout test).
   - **`STOP`** is valid **only** when (a) the 95% CI is both narrow enough to rule out a practically meaningful edge and non-positive, **or** (b) structural fees, book-walk slippage, or measured RTT latency make any edge structurally impossible regardless of sample size.

2. **Single Primary Confirmatory Hypothesis & Single `GO` Criterion** *(amends Sections 3 & 4)*:
   - **Primary Confirmatory Hypothesis** (the *only* hypothesis that can trigger `GO`): **Module F fair-value benchmark on BTC 15m Up/Down markets using taker execution at the executable ask/bid price, net of recorded API fees and book-walk slippage.**
   - **Single Statistical Criterion for `GO`** (replaces the earlier "Sharpe or edge or $p_{\text{adj}}$" wording in Section 4): on the untouched holdout, the **lower bound of the market-clustered 95% confidence interval of net edge per dollar risked must be $> 0$** (in addition to meeting the discovery-consistency and capacity requirements).
   - **Exploratory Status of All Other Modules**: Modules A, E, H, I, and any other assets or market horizons are strictly **exploratory**. They must be reported in full with **Bonferroni correction across the total count of exploratory tests** conducted, and **cannot trigger `GO` alone** — at most they may support `PIVOT` or a newly pre-registered follow-up study.

3. **Holiday / Regime Caveat**:
   - The recording period overlaps the Christmas and New Year holiday weeks, which typically exhibit abnormal liquidity, spreads, and volatility.
   - Every analysis module MUST report results in three ways:
     - **(a) Overall** (entire evaluation period);
     - **(b) Non-holiday subset** excluding **Dec 24–26** and **Dec 31–Jan 2** (UTC);
     - **(c) By volatility regime**, stratified into **terciles of realized BTC volatility**.
   - Results from this recording window **must not be generalized to normal market periods** without additional out-of-holiday data.

4. **Mechanical Data-Quality Exclusion Rules** *(fixed now, applied mechanically, logged)*:
   - A market window (`condition_id`) is excluded from a module's calculation **if and only if** any of the following holds:
     1. Any feed required by that module has a recorded gap $> 5\text{ s}$ inside the market window;
     2. Local clock drift exceeded $100\text{ ms}$ during the market window;
     3. The order book was unsynchronized at the decision timestamp;
     4. The final resolution outcome could not be verified against the recorded oracle/proxy.
   - Report the exact count and percentage of excluded windows per module. **No other exclusions are permitted.**

5. **Executable-Price Profitability Rule**:
   - Module F may compare model probabilities against Polymarket **mid-price** solely for the informational forecast-skill question (*"does the model add statistical information beyond the market price?"*).
   - **ALL profitability, edge, Sharpe, and break-even claims** MUST be computed exclusively at **executable prices** (best ask and higher levels when buying, best bid and lower levels when selling) incorporating full **book-walk slippage**, the **recorded API fee schedule** at that timestamp, and the **measured latency delay**.

6. **Post-Hoc Governance & Verification Requirement**:
   - Manual primary-source verification items are tracked in [docs/verification.md](verification.md) and must be confirmed by the researcher before relying on fee/oracle assumptions.
   - Any further change to hypotheses, exclusion rules, metrics, or thresholds after the first analysis script is executed MUST be appended as a new numbered amendment with a written reason and MUST be explicitly flagged as **`POST-HOC`**.

### Amendment 2 — 2026-12-16 (Forward Holdout Freeze for Phase 2)

Executed prior to any Phase 2 model fitting or experiment runs:

1. **Discovery Cutoff & New Untouched Forward Holdout**:
   - **Freeze Timestamp (`T_freeze`)**: `2026-12-16T21:00:00Z` (`1797454800000000000` ns UTC).
   - **Discovery Data**: All data recorded with `recv_ts_ns <= T_freeze` (~22.5 hours, 60 BTC 15m markets / 59 resolved). Because no Phase 1 feasibility report was produced on a 28-day window, this entire pre-freeze sample is treated strictly as **discovery data**.
   - **New Untouched Forward Holdout**: All data recorded strictly **after** `T_freeze` (`recv_ts_ns > T_freeze`). Background recording continues untouched; the point-in-time reader (`PointInTimeReader`) physically refuses to return any row after `T_freeze` unless an explicit, one-time, audit-logged `holdout_unlock` flag is invoked for final promotion evaluation.
2. **Sample-Size & Promotion Honesty**:
   - A 22.5-hour discovery sample ($N \le 59$ resolved windows) is severely underpowered relative to Module J ($N_{\text{req}} \approx 400+$ independent markets for a 2 pp edge) and overlaps a single calendar day.
   - Consequently, results on this discovery window validate the Phase 2 simulation/research pipeline and test whether obvious structural costs dominate, **but cannot satisfy the `GO` promotion gate alone** without sufficient forward holdout data and completion of [docs/verification.md](verification.md).

### Operational Provenance & Power Reconciliation — 2026-12-17 (`POST-HOC`)

Approved after [Phase A Code Review](code_review.md) (`2d2812a`) and Phase B1/B2 verification without altering any pre-registered hypothesis, exclusion rule, holdout freeze timestamp (`T_freeze`), or `GO/PIVOT/EXTEND/STOP` threshold:

1. **Module J `N_req` Reconciliation (`C3`)**:
   - `config/default.yaml` (`power_target_markets = 400`) and Amendment 2 (`N_req >= 400`) function solely as an operational UI readiness heuristic (~4.2 days of 15m windows).
   - For formal statistical power (80% power, $\alpha = 0.05$ two-sided) to detect a $+2\text{ pp}$ (`0.02`) edge at baseline $p = 0.50$, the binary outcome formula (`required_sample_size_binary`) yields **$N_{\text{req}} = 4,900$** independent bets (`4,906` exact), and the net-ROI formula (`required_sample_size_roi` at $\text{SD}_{\text{ROI}} \approx 1.0$) yields **$N_{\text{req}} \approx 19,623$**. Formal power/futility reporting uses exact `required_sample_size_roi` / `required_sample_size_binary` in [stats.py](../src/plopp/research/stats.py).

### Operational Provenance 2: Local Windows Pre-VPS Archive Registration — 2026-12-21 (`POST-HOC`)

1. **Archive Registration (`plopp-local-win-pre-vps-20261215-20261221`)**:
   - Recorded `2026-12-15T22:42:45Z` through `2026-12-21T20:26:07Z` (`5,484.76 MB`, `153,418,671` Parquet rows across `203` compacted files + `155` BTC 15m markets / `152` resolved). Full SHA-256 file manifest and mechanical QC ledger archived in [docs/data_archive_registry.md](data_archive_registry.md) and [docs/manifests/local_win_archive_20261215_20261221.json](manifests/local_win_archive_20261215_20261221.json).
   - Strictly **zero strategy PnL or predictive forecast evaluation** was performed on post-`T_freeze` (`> 2026-12-16T21:00:00Z`) rows during archival.
2. **Retirement Rationale Ahead of Linux VPS Migration**:
   - Local Windows recording exhibited `16.4%` clock-drift threshold breaches (`352 / 2,141` probes $> 100\text{ ms}$, max `737.19 ms`) and an unplanned ~`96h` offline/sleep gap (`Dec 18–20`), excluding `33.0%` (`31 / 94`) of post-freeze windows mechanically. Upon deleting local `data/raw/`, this local Windows dataset is formally retired as pre-VPS pilot telemetry, and continuous forward holdout collection restarts cleanly under Linux + `chrony`.

---

## Recorder Provenance Log

Every deployment or configuration shift affecting live feed ingestion, timestamps, or latency must be recorded here. Future analyses evaluating latency or data-quality exclusion rates across the forward holdout (`recv_ts_ns > 2026-12-16T21:00:00Z`) MUST report pre-B2 and post-B2 regimes cleanly.

| Regime / Run Window (UTC) | Git Commit / Ref | Region & Host | Scope & Recorder Changes | Raw Data / Schema / Latency Impact |
| :--- | :--- | :--- | :--- | :--- |
| `2026-12-15T22:42Z` – `2026-12-17T02:40:37Z` (incl. `c1061491`, `04959d0a` clean stop) | Pre-B2 (`v0` – `726f372`) | `eu-north-se-local` (Windows 11, `w32tm`) | Milestone 1 BTC 15m + Binance `BTCUSDT`; inline CLOB REST resyncs, per-item batch top-check, `5s` Parquet flush. | **No schema impact.** Exhibited spurious `book_integrity_mismatch` counts (`99.87%` of gaps), CLOB WS `recv_ts_ns` tails up to `29.9s`, and Windows `w32tm` drift probes (`>100ms` on ~19% of probes). Retain mechanical Amendment 1 §4 exclusions. |
| `2026-12-17T02:41:46Z` – `2026-12-21T20:26Z` (runs `b07a74eb`, `ac214ba9`, `f0c66460`) | Phase B2 (`9ec7523`..`96412b8`) | `eu-north-se-local` (Windows 11, isolated dashboard subprocess + `plopp compact --watch`) | Deployed Phase B2 (`9d4567d`..`9ec7523`) plus lossless ZSTD compaction (`318e5a3`, `96412b8`) consolidating >`136k` part files into `203` verified Parquet files (`RECORDER-AFFECTING: NO`). Logged Dec 18–20 local sleep gap (`~96h`). | **Zero schema break.** Eliminated inline REST `recv_ts_ns` stalls; reduced file count by `>99%`. Remaining local QC degradation driven by Windows `w32tm` drift (`352/2141 > 100ms`). Archived in `plopp-local-win-pre-vps-20261215-20261221` prior to optional local disk cleanup. |

---

### Operational Provenance — Post-Hoc Live Test Exemption (`2026-12-22`, POST-HOC)

- **User Decision (`2026-12-22`)**: User explicitly elected to override the strictly read-only repository charter and Phase 2 Promotion Gate (`N_eff <= 49` vs. `N_req = 4,900`, `promotion_eligible = False`, `PBO = 0.9286`, [docs/verification.md](verification.md) unchecked) to authorize building an **isolated, optional `$25` live execution package (`src/plopp/live/`)** (`plopp live`).
- **Scientific & Data Separation Guarantees**:
  1. All Phase 2 statistical conclusions remain strictly unchanged (`UNDERPOWERED (PILOT - insufficient sample)`, zero promoted strategy).
  2. Core data-collection (`src/plopp/recorder.py`, `src/plopp/feeds/*`, `src/plopp/storage/*`, `requirements-lock.txt` Docker recorder stack) and research modules (`src/plopp/research/*`) remain **100% read-only** with zero wallet imports, zero signing code, and zero writes from `src/plopp/live/` into `data/`.
  3. Live execution writes exclusively to `research_out/live_orders.sqlite`, defaults to `dry_run=True`, requires explicit risk confirmation (`--armed --i-accept-loss-of-funds`), and enforces a persistent hard `$25.00` capital/spend cap.
