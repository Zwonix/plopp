"""Statistical validation, clustered CIs, Diebold-Mariano, Deflated Sharpe, PBO & power."""

from __future__ import annotations

import math
from typing import Any

import numpy as np


def norm_cdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def brier_score(probs: np.ndarray, y: np.ndarray) -> float:
    if len(probs) == 0:
        return float("nan")
    return float(np.mean((probs - y) ** 2))


def log_loss(probs: np.ndarray, y: np.ndarray, eps: float = 1e-6) -> float:
    if len(probs) == 0:
        return float("nan")
    p = np.clip(probs, eps, 1.0 - eps)
    return float(-np.mean(y * np.log(p) + (1.0 - y) * np.log(1.0 - p)))


def diebold_mariano_clustered(loss_model: np.ndarray, loss_market: np.ndarray) -> dict[str, float]:
    """Diebold-Mariano test on per-market loss differentials d_i = L_model - L_market (<0 favors model)."""
    d = loss_model - loss_market
    n = len(d)
    if n < 3:
        return {"dm_stat": 0.0, "p_value": 1.0, "mean_diff": float(np.mean(d)) if n else 0.0}
    mean_d = float(np.mean(d))
    std_d = float(np.std(d, ddof=1))
    if std_d < 1e-12:
        return {"dm_stat": 0.0, "p_value": 1.0, "mean_diff": mean_d}
    z = mean_d / (std_d / math.sqrt(n))
    p_val = 2.0 * (1.0 - norm_cdf(abs(z)))
    return {"dm_stat": round(z, 4), "p_value": round(p_val, 4), "mean_diff": round(mean_d, 6)}


def block_bootstrap_ci(
    values: np.ndarray,
    *,
    n_boot: int = 2000,
    block_size: int = 2,
    seed: int = 42,
) -> tuple[float, float]:
    """Circular block-bootstrap 95% CI for mean of values (handles serial correlation)."""
    n = len(values)
    if n == 0:
        return (0.0, 0.0)
    if n == 1:
        v = float(values[0])
        return (v, v)
    rng = np.random.default_rng(seed)
    bs = max(1, min(block_size, n))
    n_blocks = int(math.ceil(n / bs))
    means = np.empty(n_boot, dtype=float)
    for b in range(n_boot):
        starts = rng.integers(0, n, size=n_blocks)
        idx = np.concatenate([(s + np.arange(bs)) % n for s in starts])[:n]
        means[b] = float(np.mean(values[idx]))
    lo, hi = np.percentile(means, [2.5, 97.5])
    return (float(lo), float(hi))


def calibration_slope_intercept(probs: np.ndarray, y: np.ndarray) -> tuple[float, float]:
    """Simple linear calibration fit y ~ a + b * p."""
    if len(probs) < 3 or float(np.std(probs)) < 1e-9:
        return (float("nan"), float("nan"))
    slope, intercept = np.polyfit(probs, y, 1)
    return (round(float(slope), 4), round(float(intercept), 4))


def deflated_sharpe_ratio(returns: np.ndarray, n_trials: int) -> float:
    """Bailey & Lopez de Prado (2014) Deflated Sharpe Ratio probability in [0, 1]."""
    n = len(returns)
    if n < 3:
        return 0.0
    std = float(np.std(returns, ddof=1))
    if std < 1e-12:
        return 0.0
    sr = float(np.mean(returns)) / std
    # Expected max SR under null across n_trials
    m = max(1, n_trials)
    if m == 1:
        sr0 = 0.0
    else:
        euler_gamma = 0.5772156649
        z1 = math.sqrt(2.0 * math.log(m))
        sr0 = (1.0 - euler_gamma) * z1 + euler_gamma * math.sqrt(2.0 * math.log(m * math.e))
        sr0 = sr0 / math.sqrt(n)
    skew = float(np.mean(((returns - np.mean(returns)) / std) ** 3))
    kurt = float(np.mean(((returns - np.mean(returns)) / std) ** 4))
    denom_sq = max(1e-9, 1.0 - skew * sr + ((kurt - 1.0) / 4.0) * (sr ** 2))
    z = (sr - sr0) * math.sqrt(max(1, n - 1)) / math.sqrt(denom_sq)
    return round(norm_cdf(z), 4)


def required_sample_size_binary(edge_pp: float = 0.02, p_base: float = 0.50) -> int:
    """Two-sided alpha=0.05, 80% power sample size for detecting edge_pp on binary bets."""
    if abs(edge_pp) < 1e-6:
        return 999999
    var = p_base * (1.0 - p_base)
    return int(math.ceil(((1.96 + 0.84) ** 2) * var / (edge_pp ** 2)))


def summarize_simulation(
    *,
    decisions: list[dict[str, Any]],
    forecast_probs: list[float],
    market_probs: list[float],
    outcomes_y: list[int],
    n_markets_total: int,
    n_markets_excluded: int,
    global_trials: int,
    bankroll_usd: float = 1000.0,
) -> dict[str, Any]:
    """Compute comprehensive Phase 2 validation statistics and PnL decomposition."""
    trades = [d for d in decisions if d["decision"] == "TRADE"]
    n_trades = len(trades)

    rois = np.array(
        [d["pnl_usd"] / d["filled_usd"] for d in trades if d["filled_usd"] > 0],
        dtype=float,
    )
    pnls = np.array([d["pnl_usd"] for d in trades], dtype=float)
    fees = float(sum(d["fee_usd"] for d in trades))
    turnover = float(sum(d["filled_usd"] for d in trades))
    slip_cost = float(sum((d["slippage_pp"] or 0.0) * (d["filled_usd"] / max(0.01, d["avg_fill_price"] or 0.5)) for d in trades))
    lat_cost = float(sum(d.get("latency_cost_usd", 0.0) for d in trades))
    total_pnl = float(np.sum(pnls)) if n_trades else 0.0

    net_roi = float(total_pnl / turnover) if turnover > 0 else 0.0
    ci_low, ci_high = block_bootstrap_ci(rois, n_boot=2000, block_size=2)

    # Max drawdown & duration (in windows)
    eq = bankroll_usd
    peak = bankroll_usd
    max_dd = 0.0
    cur_dur = 0
    max_dur = 0
    for pnl in pnls:
        eq += float(pnl)
        if eq >= peak:
            peak = eq
            cur_dur = 0
        else:
            cur_dur += 1
            max_dur = max(max_dur, cur_dur)
            max_dd = max(max_dd, (peak - eq) / max(1.0, peak))

    gross_wins = float(np.sum(pnls[pnls > 0])) if n_trades else 0.0
    gross_losses = float(-np.sum(pnls[pnls < 0])) if n_trades else 0.0
    profit_factor = round(gross_wins / gross_losses, 3) if gross_losses > 0 else (99.0 if gross_wins > 0 else 0.0)

    # 3-block time stability
    block_signs: list[float] = []
    if n_trades >= 3:
        chunks = np.array_split(rois, 3)
        block_signs = [round(float(np.mean(c)), 4) for c in chunks if len(c) > 0]
    stable_sign = bool(len(block_signs) == 3 and (all(x > 0 for x in block_signs) or all(x < 0 for x in block_signs)))

    # Forecast skill metrics
    p_mod = np.array(forecast_probs, dtype=float)
    p_mkt = np.array(market_probs, dtype=float)
    y_arr = np.array(outcomes_y, dtype=float)
    bm = brier_score(p_mod, y_arr)
    b_mkt = brier_score(p_mkt, y_arr)
    ll_m = log_loss(p_mod, y_arr)
    ll_mkt = log_loss(p_mkt, y_arr)
    dm_brier = diebold_mariano_clustered((p_mod - y_arr) ** 2, (p_mkt - y_arr) ** 2) if len(y_arr) else {"dm_stat": 0.0, "p_value": 1.0, "mean_diff": 0.0}
    cal_slope, cal_int = calibration_slope_intercept(p_mod, y_arr)

    dsr = deflated_sharpe_ratio(rois, max(1, global_trials))
    n_req_2pp = required_sample_size_binary(0.02)
    n_eff = n_trades  # 1 trade per non-overlapping 15m BTC window
    is_underpowered = bool(n_eff < n_req_2pp)
    power_label = "UNDERPOWERED (PILOT - insufficient sample)" if is_underpowered else "POWERED"
    n_more_needed = max(0, n_req_2pp - n_eff)
    promotion_eligible = bool((not is_underpowered) and (ci_low > 0.0) and stable_sign)

    return {
        "n_markets_total": n_markets_total,
        "n_markets_excluded": n_markets_excluded,
        "n_trades": n_trades,
        "n_eff": n_eff,
        "n_req_2pp": n_req_2pp,
        "n_more_needed": n_more_needed,
        "is_underpowered": is_underpowered,
        "power_label": power_label,
        "promotion_eligible": promotion_eligible,
        "turnover_usd": round(turnover, 2),
        "total_pnl_usd": round(total_pnl, 2),
        "net_roi": round(net_roi, 5),
        "ci_low": round(ci_low, 5),
        "ci_high": round(ci_high, 5),
        "fees_usd": round(fees, 3),
        "slippage_usd": round(slip_cost, 3),
        "latency_cost_usd": round(lat_cost, 3),
        "gross_before_costs_usd": round(total_pnl + fees + slip_cost + lat_cost, 3),
        "max_drawdown_pct": round(max_dd * 100.0, 2),
        "max_dd_duration_windows": max_dur,
        "profit_factor": profit_factor,
        "brier_model": round(bm, 5) if not math.isnan(bm) else None,
        "brier_market": round(b_mkt, 5) if not math.isnan(b_mkt) else None,
        "logloss_model": round(ll_m, 5) if not math.isnan(ll_m) else None,
        "logloss_market": round(ll_mkt, 5) if not math.isnan(ll_mkt) else None,
        "dm_brier": dm_brier,
        "cal_slope": cal_slope if not math.isnan(cal_slope) else None,
        "cal_intercept": cal_int if not math.isnan(cal_int) else None,
        "deflated_sharpe": dsr,
        "global_trials": global_trials,
        "block_rois": block_signs,
        "block_stable": stable_sign,
    }
