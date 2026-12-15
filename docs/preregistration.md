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
