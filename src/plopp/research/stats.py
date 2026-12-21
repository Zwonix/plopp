"""Statistical validation, clustered CIs, Diebold-Mariano, Deflated Sharpe, PBO & power."""

from __future__ import annotations

import datetime as dt
import itertools
import math
from typing import Any

import numpy as np


def norm_cdf(x: float) -> float:
    if math.isnan(x):
        return float("nan")
    if x < 0.0:
        return 0.5 * math.erfc(-x / math.sqrt(2.0))
    return 1.0 - 0.5 * math.erfc(x / math.sqrt(2.0))


def norm_ppf(p: float) -> float:
    """Inverse standard normal CDF accurate to <1e-14 (Acklam rational approx + Halley refinement)."""
    if math.isnan(p):
        return float("nan")
    if p <= 0.0:
        return float("-inf")
    if p >= 1.0:
        return float("inf")
    if p == 0.5:
        return 0.0

    # Peter J. Acklam's rational approximation
    a = (
        -3.969683028665376e01,
        2.209460984245205e02,
        -2.759285104469687e02,
        1.383577518672690e02,
        -3.066479806614716e01,
        2.506628277459239e00,
    )
    b = (
        -5.447609879822406e01,
        1.615858368580409e02,
        -1.556989798598866e02,
        6.680131188771972e01,
        -1.328068155288572e01,
    )
    c = (
        -7.784894002430293e-03,
        -3.223964580411365e-01,
        -2.400758277161838e00,
        -2.549732539343734e00,
        4.374664141464968e00,
        2.938163982698783e00,
    )
    d = (
        7.784695709041462e-03,
        3.224671290700398e-01,
        2.445134137142996e00,
        3.754408661907416e00,
    )

    p_low = 0.02425
    p_high = 1.0 - p_low
    if p < p_low:
        q = math.sqrt(-2.0 * math.log(p))
        x = (((((c[0] * q + c[1]) * q + c[2]) * q + c[3]) * q + c[4]) * q + c[5]) / (
            (((d[0] * q + d[1]) * q + d[2]) * q + d[3]) * q + 1.0
        )
    elif p <= p_high:
        q = p - 0.5
        r = q * q
        x = (
            (((((a[0] * r + a[1]) * r + a[2]) * r + a[3]) * r + a[4]) * r + a[5])
            * q
            / (((((b[0] * r + b[1]) * r + b[2]) * r + b[3]) * r + b[4]) * r + 1.0)
        )
    else:
        q = math.sqrt(-2.0 * math.log(1.0 - p))
        x = -(((((c[0] * q + c[1]) * q + c[2]) * q + c[3]) * q + c[4]) * q + c[5]) / (
            (((d[0] * q + d[1]) * q + d[2]) * q + d[3]) * q + 1.0
        )

    # Halley refinement using cancellation-free erfc tail evaluation
    inv_sqrt_2pi = 1.0 / math.sqrt(2.0 * math.pi)
    inv_sqrt_2 = 1.0 / math.sqrt(2.0)
    for _ in range(2):
        if x < 0.0:
            err = 0.5 * math.erfc(-x * inv_sqrt_2) - p
        else:
            err = (1.0 - p) - 0.5 * math.erfc(x * inv_sqrt_2)
        pdf = inv_sqrt_2pi * math.exp(-0.5 * x * x)
        if pdf <= 0.0:
            break
        u = err / pdf
        x -= u / (1.0 + 0.5 * x * u)
    return x


def _betacf(a: float, b: float, x: float) -> float:
    """Modified Lentz continued fraction for incomplete beta function I_x(a, b)."""
    max_iter = 200
    eps = 3.0e-14
    fpmin = 1.0e-300
    qab = a + b
    qap = a + 1.0
    qam = a - 1.0
    c = 1.0
    d = 1.0 - qab * x / qap
    if abs(d) < fpmin:
        d = fpmin
    d = 1.0 / d
    h = d
    for m in range(1, max_iter + 1):
        m2 = 2 * m
        aa = m * (b - m) * x / ((qam + m2) * (a + m2))
        d = 1.0 + aa * d
        if abs(d) < fpmin:
            d = fpmin
        c = 1.0 + aa / c
        if abs(c) < fpmin:
            c = fpmin
        d = 1.0 / d
        h *= d * c
        aa = -(a + m) * (qab + m) * x / ((a + m2) * (qap + m2))
        d = 1.0 + aa * d
        if abs(d) < fpmin:
            d = fpmin
        c = 1.0 + aa / c
        if abs(c) < fpmin:
            c = fpmin
        d = 1.0 / d
        delta = d * c
        h *= delta
        if abs(delta - 1.0) < eps:
            break
    return h


def _reg_inc_beta(a: float, b: float, x: float) -> float:
    """Regularized incomplete beta function I_x(a, b) for x in [0, 1]."""
    if x <= 0.0:
        return 0.0
    if x >= 1.0:
        return 1.0
    bt = math.exp(
        math.lgamma(a + b) - math.lgamma(a) - math.lgamma(b) + a * math.log(x) + b * math.log(1.0 - x)
    )
    if x < (a + 1.0) / (a + b + 2.0):
        return bt * _betacf(a, b, x) / a
    return 1.0 - bt * _betacf(b, a, 1.0 - x) / b


def student_t_two_sided_p(t_abs: float, df: int) -> float:
    """Exact two-sided Student-t p-value P(|T_df| >= t_abs)."""
    if math.isnan(t_abs) or df <= 0 or t_abs <= 0.0:
        return 1.0
    if df > 10_000:
        return min(1.0, max(0.0, math.erfc(t_abs / math.sqrt(2.0))))
    x = df / (df + t_abs * t_abs)
    return min(1.0, max(0.0, _reg_inc_beta(0.5 * df, 0.5, x)))


def wilson_ci(successes: int, n: int, alpha: float = 0.05) -> tuple[float, float]:
    """Wilson score confidence interval for binomial proportion k/n."""
    if n <= 0:
        return (0.0, 1.0)
    k = max(0, min(n, int(successes)))
    z = norm_ppf(1.0 - alpha / 2.0)
    phat = k / n
    z2 = z * z
    denom = 1.0 + z2 / n
    center = (phat + z2 / (2.0 * n)) / denom
    half = (z * math.sqrt((phat * (1.0 - phat)) / n + z2 / (4.0 * n * n))) / denom
    return (round(max(0.0, center - half), 5), round(min(1.0, center + half), 5))


def brier_score(probs: np.ndarray | list[float], y: np.ndarray | list[float] | list[int]) -> float:
    p_arr = np.asarray(probs, dtype=float)
    y_arr = np.asarray(y, dtype=float)
    if len(p_arr) == 0:
        return float("nan")
    return float(np.mean((p_arr - y_arr) ** 2))


def log_loss(probs: np.ndarray | list[float], y: np.ndarray | list[float] | list[int], eps: float = 1e-6) -> float:
    p_arr = np.asarray(probs, dtype=float)
    y_arr = np.asarray(y, dtype=float)
    if len(p_arr) == 0:
        return float("nan")
    p = np.clip(p_arr, eps, 1.0 - eps)
    return float(-np.mean(y_arr * np.log(p) + (1.0 - y_arr) * np.log(1.0 - p)))


def diebold_mariano_clustered(
    loss_model: np.ndarray,
    loss_market: np.ndarray,
    *,
    cluster_ids: list[Any] | np.ndarray | None = None,
    max_lag: int | None = None,
) -> dict[str, float]:
    """Cluster-robust / HAC Diebold-Mariano test on d_i = L_model - L_market (<0 favors model).

    When `cluster_ids` is supplied, uses Liang-Zeger / Cameron-Miller cluster-robust SE with t_{G-1}.
    Otherwise, uses Newey-West Bartlett HAC long-run variance with Harvey-Leybourne-Newbold
    finite-sample adjustment and t_{n-1}.
    """
    lm = np.asarray(loss_model, dtype=float)
    lk = np.asarray(loss_market, dtype=float)
    if len(lm) != len(lk):
        raise ValueError("loss_model and loss_market must have equal length")
    if cluster_ids is not None and len(cluster_ids) != len(lm):
        raise ValueError("cluster_ids length must match loss arrays")
    mask = np.isfinite(lm) & np.isfinite(lk)
    d = lm[mask] - lk[mask]
    n = len(d)
    if n < 3:
        return {"dm_stat": 0.0, "p_value": 1.0, "mean_diff": float(np.mean(d)) if n else 0.0}
    mean_d = float(np.mean(d))
    centered = d - mean_d

    if cluster_ids is not None:
        c_filtered = [cid for cid, keep in zip(cluster_ids, mask) if keep]
        cluster_sums: dict[Any, float] = {}
        for cid, val in zip(c_filtered, centered):
            cluster_sums[cid] = cluster_sums.get(cid, 0.0) + float(val)
        g = len(cluster_sums)
        if g < 2:
            return {"dm_stat": 0.0, "p_value": 1.0, "mean_diff": round(mean_d, 6)}
        sum_sq = sum(s * s for s in cluster_sums.values())
        var_mean = (g / (g - 1.0)) * (sum_sq / (n * n))
        df = g - 1
    else:
        lag = max(0, min(n - 2, round(n ** (1.0 / 3.0)) if max_lag is None else int(max_lag)))
        gamma0 = float(np.dot(centered, centered)) / n
        lrv = gamma0
        for k in range(1, lag + 1):
            w = 1.0 - k / (lag + 1.0)
            cov_k = float(np.dot(centered[k:], centered[:-k])) / n
            lrv += 2.0 * w * cov_k
        var_mean = max(0.0, lrv / n)
        # Harvey-Leybourne-Newbold (1997) finite-sample variance adjustment
        h = lag + 1
        hln_adj = (n + 1.0 - 2.0 * h + (h * (h - 1.0)) / n) / n
        if hln_adj > 0.0:
            var_mean = var_mean / hln_adj
        df = n - 1

    se = math.sqrt(max(0.0, var_mean))
    if se < 1e-12:
        return {"dm_stat": 0.0, "p_value": 1.0, "mean_diff": round(mean_d, 6)}
    t_stat = mean_d / se
    p_val = student_t_two_sided_p(abs(t_stat), df)
    return {"dm_stat": round(t_stat, 4), "p_value": round(p_val, 4), "mean_diff": round(mean_d, 6)}


def block_bootstrap_ci(
    values: np.ndarray,
    *,
    n_boot: int = 2000,
    block_size: int = 2,
    seed: int = 42,
) -> tuple[float, float]:
    """Circular block-bootstrap 95% CI for unweighted mean of values."""
    arr = np.asarray(values, dtype=float)
    arr = arr[np.isfinite(arr)]
    n = len(arr)
    if n == 0:
        return (0.0, 0.0)
    if n == 1:
        v = float(arr[0])
        return (v, v)
    rng = np.random.default_rng(seed)
    bs = max(1, min(block_size, n))
    n_blocks = math.ceil(n / bs)
    starts = rng.integers(0, n, size=(n_boot, n_blocks))
    idx = ((starts[:, :, None] + np.arange(bs)[None, None, :]).reshape(n_boot, -1)[:, :n]) % n
    means = np.mean(arr[idx], axis=1)
    lo, hi = np.percentile(means, [2.5, 97.5])
    return (float(lo), float(hi))


def weighted_block_bootstrap_roi_ci(
    pnls: np.ndarray,
    stakes: np.ndarray,
    *,
    n_boot: int = 2000,
    block_size: int = 2,
    seed: int = 42,
) -> tuple[float, float]:
    """Circular block-bootstrap 95% CI for dollar-weighted net ROI = sum(pnl) / sum(stake)."""
    p = np.asarray(pnls, dtype=float)
    s = np.asarray(stakes, dtype=float)
    if len(p) != len(s):
        raise ValueError("pnls and stakes must have equal length")
    mask = np.isfinite(p) & np.isfinite(s)
    p = p[mask]
    s = s[mask]
    n = len(p)
    if n == 0 or float(np.sum(s)) <= 0.0:
        return (0.0, 0.0)
    if n == 1:
        roi = float(p[0] / s[0])
        return (roi, roi)
    rng = np.random.default_rng(seed)
    bs = max(1, min(block_size, n))
    n_blocks = math.ceil(n / bs)
    starts = rng.integers(0, n, size=(n_boot, n_blocks))
    idx = ((starts[:, :, None] + np.arange(bs)[None, None, :]).reshape(n_boot, -1)[:, :n]) % n
    sum_p = np.sum(p[idx], axis=1)
    sum_s = np.sum(s[idx], axis=1)
    rois = np.where(sum_s > 0.0, sum_p / np.where(sum_s > 0.0, sum_s, 1.0), 0.0)
    lo, hi = np.percentile(rois, [2.5, 97.5])
    return (float(lo), float(hi))


def calibration_slope_intercept(probs: np.ndarray, y: np.ndarray) -> tuple[float, float]:
    """Simple linear calibration fit y ~ a + b * p (retained for backwards compatibility)."""
    if len(probs) < 3 or float(np.std(probs)) < 1e-9:
        return (float("nan"), float("nan"))
    slope, intercept = np.polyfit(probs, y, 1)
    return (round(float(slope), 4), round(float(intercept), 4))


def logistic_calibration_slope_intercept(
    probs: np.ndarray, y: np.ndarray, *, eps: float = 1e-6, max_iter: int = 30
) -> tuple[float, float]:
    """Logistic calibration fit logit(Y) ~ a + b * logit(p) via Newton-Raphson IRLS.

    Returns (slope, intercept); well-calibrated binary forecasts yield (1.0, 0.0).
    """
    p_arr = np.clip(np.asarray(probs, dtype=float), eps, 1.0 - eps)
    y_arr = np.asarray(y, dtype=float)
    if len(p_arr) < 3 or float(np.std(p_arr)) < 1e-9 or len(np.unique(y_arr)) < 2:
        return (float("nan"), float("nan"))
    x = np.log(p_arr / (1.0 - p_arr))
    X = np.column_stack([np.ones_like(x), x])
    beta = np.array([0.0, 1.0], dtype=float)
    for _ in range(max_iter):
        eta = np.clip(X @ beta, -20.0, 20.0)
        mu = 1.0 / (1.0 + np.exp(-eta))
        w = np.maximum(mu * (1.0 - mu), 1e-9)
        grad = X.T @ (y_arr - mu)
        hess = (X.T * w) @ X + np.eye(2) * 1e-6
        step = np.linalg.solve(hess, grad)
        beta = beta + step
        if float(np.max(np.abs(step))) < 1e-8:
            break
    return (round(float(beta[1]), 4), round(float(beta[0]), 4))


def deflated_sharpe_ratio(returns: np.ndarray, n_trials: int) -> float:
    """Bailey & Lopez de Prado (2014) Deflated Sharpe Ratio probability in [0, 1]."""
    arr = np.asarray(returns, dtype=float)
    arr = arr[np.isfinite(arr)]
    n = len(arr)
    if n < 3:
        return 0.0
    std = float(np.std(arr, ddof=1))
    if std < 1e-12:
        return 0.0
    sr = float(np.mean(arr)) / std
    m = max(1, int(n_trials))
    if m == 1:
        sr0 = 0.0
    else:
        euler_gamma = 0.5772156649015329
        z1 = norm_ppf(1.0 - 1.0 / m)
        z2 = norm_ppf(1.0 - 1.0 / (m * math.e))
        sr0 = ((1.0 - euler_gamma) * z1 + euler_gamma * z2) / math.sqrt(n)
    centered = arr - float(np.mean(arr))
    skew = float(np.mean((centered / std) ** 3))
    kurt = float(np.mean((centered / std) ** 4))
    denom_sq = max(1e-9, 1.0 - skew * sr + ((kurt - 1.0) / 4.0) * (sr ** 2))
    z = (sr - sr0) * math.sqrt(max(1, n - 1)) / math.sqrt(denom_sq)
    return round(norm_cdf(z), 4)


def compute_pbo_cscv(returns_matrix: np.ndarray, *, n_splits: int = 8) -> dict[str, Any]:
    """Bailey et al. (2017) Probability of Backtest Overfitting via CSCV across time blocks.

    `returns_matrix` has shape (T, N) where rows are contiguous time observations and columns are
    candidate strategies/configurations. Requires N >= 2 and T >= n_splits (even integer).
    """
    mat = np.asarray(returns_matrix, dtype=float)
    if (
        mat.ndim != 2
        or mat.shape[1] < 2
        or n_splits < 4
        or n_splits % 2 != 0
        or mat.shape[0] < n_splits
        or not np.all(np.isfinite(mat))
    ):
        return {"pbo": None, "n_combos": 0, "median_logit": None}

    blocks = np.array_split(mat, n_splits, axis=0)
    half = n_splits // 2
    logits: list[float] = []
    n_overfit = 0
    all_idx = set(range(n_splits))

    for is_idx in itertools.combinations(range(n_splits), half):
        oos_idx = sorted(all_idx.difference(is_idx))
        is_mat = np.vstack([blocks[i] for i in is_idx])
        oos_mat = np.vstack([blocks[i] for i in oos_idx])

        is_std = np.std(is_mat, axis=0, ddof=1)
        is_sr = np.where(is_std > 1e-12, np.mean(is_mat, axis=0) / np.where(is_std > 1e-12, is_std, 1.0), 0.0)
        best_col = int(np.argmax(is_sr))

        oos_std = np.std(oos_mat, axis=0, ddof=1)
        oos_sr = np.where(oos_std > 1e-12, np.mean(oos_mat, axis=0) / np.where(oos_std > 1e-12, oos_std, 1.0), 0.0)
        # Mid-rank handles exact OOS ties fairly while preserving 1 + n_below for distinct values
        target_sr = float(oos_sr[best_col])
        n_below = int(np.sum(oos_sr < target_sr))
        n_equal = int(np.sum(np.abs(oos_sr - target_sr) <= 1e-12))
        rank = 1.0 + n_below + 0.5 * max(0, n_equal - 1)
        n_strats = mat.shape[1]
        w_c = min(0.999999, max(0.000001, rank / (n_strats + 1.0)))
        lam = math.log(w_c / (1.0 - w_c))
        logits.append(lam)
        if lam <= 0.0:
            n_overfit += 1

    n_combos = len(logits)
    return {
        "pbo": round(n_overfit / n_combos, 4) if n_combos else None,
        "n_combos": n_combos,
        "median_logit": round(float(np.median(logits)), 4) if logits else None,
    }


def required_sample_size_binary(edge_pp: float = 0.02, p_base: float = 0.50) -> int:
    """Two-sided alpha=0.05, 80% power sample size for detecting probability edge_pp."""
    if abs(edge_pp) < 1e-6:
        return 999999
    var = p_base * (1.0 - p_base)
    return math.ceil(((1.96 + 0.84) ** 2) * var / (edge_pp ** 2))


def required_sample_size_roi(
    edge_roi: float = 0.02,
    roi_sd: float = 1.0,
    alpha: float = 0.05,
    power: float = 0.80,
) -> int:
    """Required independent bets for detecting net ROI edge_roi given per-bet ROI SD."""
    if not (0.0 < alpha < 1.0) or not (0.0 < power < 1.0):
        raise ValueError("alpha and power must be strictly in (0, 1)")
    if roi_sd <= 0.0:
        return 0
    if abs(edge_roi) < 1e-6:
        return 999999
    z_a = norm_ppf(1.0 - alpha / 2.0)
    z_b = norm_ppf(power)
    return math.ceil(((z_a + z_b) ** 2) * (roi_sd ** 2) / (edge_roi ** 2))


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
    cluster_ids: list[Any] | None = None,
) -> dict[str, Any]:
    """Compute comprehensive Phase 2 validation statistics and PnL decomposition."""
    trades = [d for d in decisions if d["decision"] == "TRADE"]
    n_trades = len(trades)

    valid_trades = [d for d in trades if float(d.get("filled_usd", 0.0)) > 0.0]
    stakes = np.array([float(d["filled_usd"]) for d in valid_trades], dtype=float)
    pnls_valid = np.array([float(d["pnl_usd"]) for d in valid_trades], dtype=float)
    rois = np.array([p / s for p, s in zip(pnls_valid, stakes)], dtype=float)

    pnls = np.array([float(d["pnl_usd"]) for d in trades], dtype=float)
    fees = float(sum(d["fee_usd"] for d in trades))
    turnover = float(sum(d["filled_usd"] for d in trades))
    slip_cost = float(
        sum(
            (d["slippage_pp"] or 0.0) * (d["filled_usd"] / max(0.001, d["avg_fill_price"] or 0.5))
            for d in trades
        )
    )
    lat_cost = float(sum(d.get("latency_cost_usd", 0.0) for d in trades))
    total_pnl = float(np.sum(pnls)) if n_trades else 0.0

    net_roi = float(total_pnl / turnover) if turnover > 0 else 0.0
    ci_low, ci_high = weighted_block_bootstrap_roi_ci(pnls_valid, stakes, n_boot=2000, block_size=2)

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

    # 3-block time stability (dollar-weighted per block)
    block_signs: list[float] = []
    if len(valid_trades) >= 3:
        p_chunks = np.array_split(pnls_valid, 3)
        s_chunks = np.array_split(stakes, 3)
        block_signs = [
            round(float(np.sum(pc) / np.sum(sc)), 4)
            for pc, sc in zip(p_chunks, s_chunks)
            if len(sc) > 0 and float(np.sum(sc)) > 0.0
        ]
    stable_sign = bool(
        len(block_signs) == 3 and (all(x > 0 for x in block_signs) or all(x < 0 for x in block_signs))
    )

    # Forecast skill metrics
    p_mod = np.array(forecast_probs, dtype=float)
    p_mkt = np.array(market_probs, dtype=float)
    y_arr = np.array(outcomes_y, dtype=float)
    bm = brier_score(p_mod, y_arr)
    b_mkt = brier_score(p_mkt, y_arr)
    ll_m = log_loss(p_mod, y_arr)
    ll_mkt = log_loss(p_mkt, y_arr)
    dm_brier = (
        diebold_mariano_clustered((p_mod - y_arr) ** 2, (p_mkt - y_arr) ** 2, cluster_ids=cluster_ids)
        if len(y_arr)
        else {"dm_stat": 0.0, "p_value": 1.0, "mean_diff": 0.0}
    )
    cal_slope, cal_int = calibration_slope_intercept(p_mod, y_arr)
    cal_logit_slope, cal_logit_int = logistic_calibration_slope_intercept(p_mod, y_arr)

    dsr = deflated_sharpe_ratio(rois, max(1, global_trials))
    n_req_2pp = required_sample_size_binary(0.02)
    observed_roi_sd = float(np.std(rois, ddof=1)) if len(rois) >= 10 else 1.0
    n_req_roi_2pp = required_sample_size_roi(0.02, roi_sd=max(0.1, observed_roi_sd))
    if trades and all(d.get("market_slug") is not None for d in trades):
        n_eff = len({str(d["market_slug"]) for d in trades})
    else:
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
        "n_req_roi_2pp": n_req_roi_2pp,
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
        "cal_logit_slope": cal_logit_slope if not math.isnan(cal_logit_slope) else None,
        "cal_logit_intercept": cal_logit_int if not math.isnan(cal_logit_int) else None,
        "deflated_sharpe": dsr,
        "global_trials": global_trials,
        "block_rois": block_signs,
        "block_stable": stable_sign,
    }


_HOLIDAY_MONTH_DAYS = {(12, 24), (12, 25), (12, 26), (12, 31), (1, 1), (1, 2)}


def stratify_amendment1_regimes(decisions: list[dict[str, Any]]) -> dict[str, Any]:
    """Slice executed trades by Amendment 1 §3: overall, non-holiday UTC, and realized vol terciles."""
    trades = [d for d in decisions if d.get("decision") == "TRADE" and float(d.get("filled_usd") or 0.0) > 0.0]

    def _agg(sub: list[dict[str, Any]]) -> dict[str, Any]:
        n = len(sub)
        tot_s = sum(float(d["filled_usd"]) for d in sub)
        tot_p = sum(float(d["pnl_usd"]) for d in sub)
        return {
            "n_trades": n,
            "turnover_usd": round(tot_s, 2),
            "total_pnl_usd": round(tot_p, 2),
            "net_roi": round(tot_p / tot_s, 5) if tot_s > 0.0 else 0.0,
        }

    non_holiday: list[dict[str, Any]] = []
    for d in trades:
        ts_ns = d.get("decision_ts_ns")
        if ts_ns is not None:
            dt_utc = dt.datetime.fromtimestamp(int(ts_ns) // 1_000_000_000, tz=dt.UTC)
            if (dt_utc.month, dt_utc.day) not in _HOLIDAY_MONTH_DAYS:
                non_holiday.append(d)

    vols = [float(d["realized_vol"]) for d in trades if d.get("realized_vol") is not None]
    terciles: dict[str, Any] = {}
    if len(vols) >= 3:
        q33, q67 = np.percentile(vols, [33.333, 66.667])
        terciles["low_vol"] = _agg([d for d in trades if d.get("realized_vol") is not None and float(d["realized_vol"]) <= q33])
        terciles["mid_vol"] = _agg([d for d in trades if d.get("realized_vol") is not None and q33 < float(d["realized_vol"]) <= q67])
        terciles["high_vol"] = _agg([d for d in trades if d.get("realized_vol") is not None and float(d["realized_vol"]) > q67])
    else:
        terciles = {"low_vol": _agg([]), "mid_vol": _agg([]), "high_vol": _agg([])}

    return {
        "overall": _agg(trades),
        "non_holiday": _agg(non_holiday),
        "vol_terciles": terciles,
    }
