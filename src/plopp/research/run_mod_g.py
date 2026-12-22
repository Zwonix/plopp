"""Research Module G / R8: UTC Volatility Seasonality & Multiple-Testing Registry."""

from __future__ import annotations

import argparse
import datetime as dt
import json
import math
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import numpy as np

from plopp.research.pit_reader import (
    DEFAULT_FREEZE_TS_NS,
    HoldoutAccessError,
    PointInTimeReader,
    load_study_bundle,
)
from plopp.research.registry import ExperimentRegistry, get_git_commit, stable_hash
from plopp.research.run_mod_d import compute_depth_within_cents
from plopp.research.simulator import reconstruct_book_asof
from plopp.research.stats import required_sample_size_binary

HYPOTHESIS_ID = "MOD-G-REG"
POWER_LABEL_UNDERPOWERED = "UNDERPOWERED (PILOT - insufficient sample)"
POWER_LABEL_POWERED = "POWERED"

PRE_REGISTERED_HYPOTHESES: tuple[tuple[str, str, str], ...] = (
    (
        "G-01",
        "Intraday BTC realized volatility non-uniform across 24 UTC hours",
        "Kruskal-Wallis H & Brown-Forsythe Levene F across 15m realized-vol blocks by UTC hour",
    ),
    (
        "G-02",
        "Higher Polymarket spread/depth ratio in low-liquidity hours (01-06 UTC) vs US hours (13-20 UTC)",
        "Two-sided Mann-Whitney U on T=300s CLOB spread / 5c-depth ratio across markets",
    ),
    (
        "G-03",
        "BTC realized volatility around perpetual funding (00/08/16 UTC +/- 30m) differs from off-window",
        "Two-sided Mann-Whitney U across 15m realized-vol blocks",
    ),
    (
        "G-04",
        "BTC realized volatility around CME/US equity open (14:30 UTC +/- 30m) differs from off-window",
        "Two-sided Mann-Whitney U across 15m realized-vol blocks",
    ),
    (
        "G-05",
        "BTC realized volatility differs between UTC weekdays (Mon-Fri) and weekends (Sat-Sun)",
        "Two-sided Mann-Whitney U across 15m realized-vol blocks",
    ),
    (
        "G-06",
        "BTC realized volatility differs between US hours (13-20 UTC) and low-liquidity hours (01-06 UTC)",
        "Two-sided Mann-Whitney U across 15m realized-vol blocks",
    ),
    (
        "G-07",
        "Polymarket BTC 15m directional Up-win rate differs between US hours (13-20 UTC) and 01-06 UTC",
        "Two-sided Mann-Whitney U on resolved 15m binary outcomes",
    ),
)

_WEEKDAY_NAMES: tuple[str, ...] = (
    "Monday",
    "Tuesday",
    "Wednesday",
    "Thursday",
    "Friday",
    "Saturday",
    "Sunday",
)


def _gammaincc(a: float, x: float) -> float:
    """Upper regularized incomplete gamma Q(a, x) for a > 0, x >= 0."""
    if x <= 0.0:
        return 1.0
    if a <= 0.0 or not math.isfinite(x):
        return 0.0
    if x < a + 1.0:
        ap = a
        term = 1.0 / a
        summ = term
        for _ in range(600):
            ap += 1.0
            term *= x / ap
            summ += term
            if abs(term) <= abs(summ) * 3e-14:
                break
        p_inc = summ * math.exp(-x + a * math.log(x) - math.lgamma(a))
        return min(1.0, max(0.0, 1.0 - p_inc))

    fpmin = 1e-300
    eps = 3e-14
    b = x + 1.0 - a
    c = 1.0 / fpmin
    d = 1.0 / b if abs(b) >= fpmin else 1.0 / fpmin
    h = d
    for i in range(1, 601):
        an = -i * (i - a)
        b += 2.0
        d = an * d + b
        if abs(d) < fpmin:
            d = fpmin
        c = b + an / c
        if abs(c) < fpmin:
            c = fpmin
        d = 1.0 / d
        delta = d * c
        h *= delta
        if abs(delta - 1.0) < eps:
            break
    q_inc = math.exp(-x + a * math.log(x) - math.lgamma(a)) * h
    return min(1.0, max(0.0, q_inc))


def _betacf(a: float, b: float, x: float) -> float:
    fpmin = 1e-300
    eps = 3e-14
    qab = a + b
    qap = a + 1.0
    qam = a - 1.0
    c = 1.0
    d = 1.0 - qab * x / qap
    if abs(d) < fpmin:
        d = fpmin
    d = 1.0 / d
    h = d
    for m in range(1, 201):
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


def chi2_sf(x: float, df: int) -> float:
    """Survival function P(Chi2_df >= x)."""
    if not math.isfinite(x) or df <= 0 or x <= 0.0:
        return 1.0
    return _gammaincc(0.5 * df, 0.5 * x)


def f_sf(x: float, df1: int, df2: int) -> float:
    """Survival function P(F_{df1, df2} >= x)."""
    if not math.isfinite(x) or df1 <= 0 or df2 <= 0 or x <= 0.0:
        return 1.0
    t = df2 / (df2 + df1 * x)
    return min(1.0, max(0.0, _reg_inc_beta(0.5 * df2, 0.5 * df1, t)))


def _rankdata_with_ties(values: Sequence[float]) -> tuple[np.ndarray, float]:
    """Return average ranks (1-based) and sum(t^3 - t) tie factor."""
    n = len(values)
    if n == 0:
        return np.empty(0, dtype=float), 0.0
    arr = np.asarray(values, dtype=float)
    order = np.argsort(arr, kind="mergesort")
    ranks = np.empty(n, dtype=float)
    tie_sum = 0.0
    i = 0
    while i < n:
        j = i + 1
        while j < n and arr[order[j]] == arr[order[i]]:
            j += 1
        cnt = j - i
        avg_rank = 0.5 * (i + 1 + j)
        for k in range(i, j):
            ranks[order[k]] = avg_rank
        if cnt > 1:
            tie_sum += float(cnt * cnt * cnt - cnt)
        i = j
    return ranks, tie_sum


def kruskal_wallis_test(groups: Sequence[Sequence[float]]) -> dict[str, Any]:
    """Kruskal-Wallis H-test across k >= 2 groups with tie correction."""
    clean_groups = [
        [float(v) for v in g if math.isfinite(float(v))]
        for g in groups
    ]
    clean_groups = [g for g in clean_groups if len(g) > 0]
    k = len(clean_groups)
    n_total = sum(len(g) for g in clean_groups)
    if k < 2 or n_total < 3:
        return {"statistic": 0.0, "df": max(0, k - 1), "p_value": 1.0, "n_groups": k, "n_total": n_total}

    pooled: list[float] = []
    for g in clean_groups:
        pooled.extend(g)
    ranks, tie_sum = _rankdata_with_ties(pooled)
    denom_tie = 1.0 - tie_sum / float(n_total**3 - n_total)
    if denom_tie <= 1e-12:
        return {"statistic": 0.0, "df": k - 1, "p_value": 1.0, "n_groups": k, "n_total": n_total}

    pos = 0
    ss_group_ranks = 0.0
    for g in clean_groups:
        cnt = len(g)
        r_sum = float(np.sum(ranks[pos : pos + cnt]))
        ss_group_ranks += (r_sum * r_sum) / cnt
        pos += cnt

    h_raw = (12.0 / (n_total * (n_total + 1.0))) * ss_group_ranks - 3.0 * (n_total + 1.0)
    h_adj = max(0.0, h_raw / denom_tie)
    df = k - 1
    return {
        "statistic": round(h_adj, 4),
        "df": df,
        "p_value": round(chi2_sf(h_adj, df), 6),
        "n_groups": k,
        "n_total": n_total,
    }


def levene_test(groups: Sequence[Sequence[float]], *, center: str = "median") -> dict[str, Any]:
    """Brown-Forsythe / Levene equality-of-variance F-test across k >= 2 groups."""
    clean_groups = [
        np.asarray([float(v) for v in g if math.isfinite(float(v))], dtype=float)
        for g in groups
    ]
    clean_groups = [g for g in clean_groups if len(g) > 0]
    k = len(clean_groups)
    n_total = sum(len(g) for g in clean_groups)
    if k < 2 or n_total <= k:
        return {"statistic": 0.0, "df1": max(0, k - 1), "df2": max(0, n_total - k), "p_value": 1.0}

    z_groups: list[np.ndarray] = []
    for g in clean_groups:
        c_val = float(np.median(g)) if center == "median" else float(np.mean(g))
        z_groups.append(np.abs(g - c_val))

    all_z = np.concatenate(z_groups)
    grand_mean = float(np.mean(all_z))
    ss_between = sum(len(z) * ((float(np.mean(z)) - grand_mean) ** 2) for z in z_groups)
    ss_within = sum(float(np.sum((z - float(np.mean(z))) ** 2)) for z in z_groups)
    df1 = k - 1
    df2 = n_total - k
    if ss_within <= 1e-18:
        return {"statistic": 0.0, "df1": df1, "df2": df2, "p_value": 1.0}
    f_stat = (ss_between / df1) / (ss_within / df2)
    return {
        "statistic": round(float(f_stat), 4),
        "df1": df1,
        "df2": df2,
        "p_value": round(f_sf(float(f_stat), df1, df2), 6),
    }


def mann_whitney_u_test(x: Sequence[float], y: Sequence[float]) -> dict[str, Any]:
    """Two-sided Mann-Whitney U test with tie correction and continuity adjustment."""
    xa = [float(v) for v in x if math.isfinite(float(v))]
    ya = [float(v) for v in y if math.isfinite(float(v))]
    nx, ny = len(xa), len(ya)
    if nx < 1 or ny < 1 or (nx + ny) < 3:
        return {"u_stat": 0.0, "z_stat": 0.0, "p_value": 1.0, "n_x": nx, "n_y": ny}

    n_tot = nx + ny
    ranks, tie_sum = _rankdata_with_ties(xa + ya)
    r_x = float(np.sum(ranks[:nx]))
    u_x = r_x - nx * (nx + 1.0) / 2.0
    mu_u = nx * ny / 2.0
    var_factor = (n_tot + 1.0) - tie_sum / float(n_tot * (n_tot - 1))
    sigma_u = math.sqrt(max(0.0, (nx * ny / 12.0) * var_factor))
    if sigma_u <= 1e-12:
        return {"u_stat": round(u_x, 3), "z_stat": 0.0, "p_value": 1.0, "n_x": nx, "n_y": ny}

    diff = abs(u_x - mu_u)
    z_abs = max(0.0, diff - 0.5) / sigma_u
    p_val = min(1.0, max(0.0, math.erfc(z_abs / math.sqrt(2.0))))
    z_signed = (u_x - mu_u) / sigma_u
    return {
        "u_stat": round(u_x, 3),
        "z_stat": round(z_signed, 4),
        "p_value": round(p_val, 6),
        "n_x": nx,
        "n_y": ny,
    }


def bonferroni_adjust(p_values: Sequence[float]) -> list[float]:
    """Bonferroni family-wise error adjusted p-values."""
    m = len(p_values)
    if m == 0:
        return []
    return [round(min(1.0, max(0.0, float(p)) * m), 6) for p in p_values]


def benjamini_hochberg_fdr(p_values: Sequence[float]) -> list[float]:
    """Benjamini-Hochberg step-up FDR adjusted p-values (q-values)."""
    m = len(p_values)
    if m == 0:
        return []
    clipped = [min(1.0, max(0.0, float(p))) for p in p_values]
    order = sorted(range(m), key=lambda idx: clipped[idx])
    q_sorted = [0.0] * m
    running_min = 1.0
    for rank_idx in range(m - 1, -1, -1):
        rank = rank_idx + 1
        raw_q = min(1.0, clipped[order[rank_idx]] * m / rank)
        running_min = min(running_min, raw_q)
        q_sorted[rank_idx] = running_min
    out = [0.0] * m
    for rank_idx, orig_idx in enumerate(order):
        out[orig_idx] = round(q_sorted[rank_idx], 6)
    return out


def _is_funding_window(minute_of_day: int, half_width_min: int = 30) -> tuple[bool, str | None]:
    for anchor_h in (0, 8, 16):
        anchor_m = anchor_h * 60
        diff = abs(minute_of_day - anchor_m)
        diff_wrap = min(diff, 1440 - diff)
        if diff_wrap <= half_width_min:
            return True, f"funding_{anchor_h:02d}_utc"
    return False, None


def _is_cme_us_open_window(minute_of_day: int, half_width_min: int = 30) -> bool:
    # 14:30 UTC = 870 minutes
    return abs(minute_of_day - 870) <= half_width_min


def build_realized_vol_blocks(
    spot_ts_ns: np.ndarray,
    spot_mids: np.ndarray,
    *,
    block_seconds: int = 900,
    bar_seconds: int = 60,
    end_ts_ns: int | None = None,
) -> list[dict[str, Any]]:
    """Compute non-overlapping 15m realized volatility blocks from causal 1m spot bars."""
    if len(spot_ts_ns) < 2 or len(spot_mids) < 2:
        return []
    cutoff_ns = int(end_ts_ns) if end_ts_ns is not None else int(spot_ts_ns[-1])
    cut_idx = int(np.searchsorted(spot_ts_ns, cutoff_ns, side="right"))
    ts = spot_ts_ns[:cut_idx]
    px = spot_mids[:cut_idx]
    if len(ts) < 2:
        return []

    block_ns = int(block_seconds) * 1_000_000_000
    bar_ns = int(bar_seconds) * 1_000_000_000
    first_block = (int(ts[0]) // block_ns) * block_ns
    last_block = (int(ts[-1]) // block_ns) * block_ns

    blocks: list[dict[str, Any]] = []
    sec_per_year = 365.25 * 86_400.0

    for b_start in range(first_block, last_block + 1, block_ns):
        b_end = min(cutoff_ns, b_start + block_ns)
        if b_end <= b_start:
            continue
        i0 = int(np.searchsorted(ts, b_start, side="left"))
        i1 = int(np.searchsorted(ts, b_end, side="right"))
        if i1 - i0 < 2:
            continue

        grid = np.arange(b_start, b_end + 1, bar_ns, dtype=np.int64)
        g_idx = np.searchsorted(ts, grid, side="right") - 1
        valid_g = g_idx >= 0
        sq_ret_sum = 0.0
        dt_sum = 0.0
        n_rets = 0

        for k in range(1, len(grid)):
            if not (valid_g[k - 1] and valid_g[k]):
                continue
            ia, ib = int(g_idx[k - 1]), int(g_idx[k])
            if ia == ib:
                continue
            pa, pb = float(px[ia]), float(px[ib])
            dt_s = (int(grid[k]) - int(grid[k - 1])) / 1e9
            if pa > 0.0 and pb > 0.0 and dt_s > 0.0:
                lr = math.log(pb / pa)
                sq_ret_sum += lr * lr
                dt_sum += dt_s
                n_rets += 1

        # Sparse synthetic fallback: use raw spot ticks inside block when 60s bars < 2
        if n_rets < 2:
            sq_ret_sum = 0.0
            dt_sum = 0.0
            n_rets = 0
            for j in range(i0 + 1, i1):
                pa, pb = float(px[j - 1]), float(px[j])
                dt_s = (int(ts[j]) - int(ts[j - 1])) / 1e9
                if pa > 0.0 and pb > 0.0 and dt_s >= 0.5:
                    lr = math.log(pb / pa)
                    sq_ret_sum += lr * lr
                    dt_sum += dt_s
                    n_rets += 1

        if n_rets < 1 or dt_sum <= 0.0:
            continue

        vol_sqrt_s = math.sqrt(sq_ret_sum / dt_sum)
        rv_15m_bps = vol_sqrt_s * math.sqrt(float(block_seconds)) * 10_000.0
        ann_vol_pct = vol_sqrt_s * math.sqrt(sec_per_year) * 100.0

        mid_block_sec = ((b_start + b_end) // 2) // 1_000_000_000
        dt_utc = dt.datetime.fromtimestamp(mid_block_sec, tz=dt.UTC)
        mod_min = dt_utc.hour * 60 + dt_utc.minute
        is_fund, fund_label = _is_funding_window(mod_min)
        is_cme_open = _is_cme_us_open_window(mod_min)
        wday = dt_utc.weekday()

        blocks.append(
            {
                "block_start_ns": b_start,
                "block_end_ns": b_end,
                "utc_hour": dt_utc.hour,
                "weekday": wday,
                "weekday_name": _WEEKDAY_NAMES[wday],
                "is_weekend": wday >= 5,
                "minute_of_day": mod_min,
                "is_funding_window": is_fund,
                "funding_label": fund_label,
                "is_cme_us_open": is_cme_open,
                "n_returns": n_rets,
                "vol_per_sqrt_s": vol_sqrt_s,
                "rv_15m_bps": rv_15m_bps,
                "annualized_vol_pct": ann_vol_pct,
            }
        )
    return blocks


def _summarize_vol_group(blocks: Sequence[dict[str, Any]]) -> dict[str, Any]:
    if not blocks:
        return {
            "n_blocks": 0,
            "mean_vol_per_sqrt_s": None,
            "mean_15m_rv_bps": None,
            "median_15m_rv_bps": None,
            "p25_15m_rv_bps": None,
            "p75_15m_rv_bps": None,
            "p95_15m_rv_bps": None,
            "mean_annualized_vol_pct": None,
        }
    rvs = np.asarray([float(b["rv_15m_bps"]) for b in blocks], dtype=float)
    vols = np.asarray([float(b["vol_per_sqrt_s"]) for b in blocks], dtype=float)
    anns = np.asarray([float(b["annualized_vol_pct"]) for b in blocks], dtype=float)
    p25, p50, p75, p95 = (float(x) for x in np.percentile(rvs, [25, 50, 75, 95]))
    return {
        "n_blocks": len(blocks),
        "mean_vol_per_sqrt_s": round(float(np.mean(vols)), 8),
        "mean_15m_rv_bps": round(float(np.mean(rvs)), 3),
        "median_15m_rv_bps": round(p50, 3),
        "p25_15m_rv_bps": round(p25, 3),
        "p75_15m_rv_bps": round(p75, 3),
        "p95_15m_rv_bps": round(p95, 3),
        "mean_annualized_vol_pct": round(float(np.mean(anns)), 2),
    }


def run_registered_calendar_test(
    *,
    registry: ExperimentRegistry,
    hypothesis_id: str,
    title: str,
    test_method: str,
    group_a: Sequence[float],
    group_b: Sequence[float] | None = None,
    multi_groups: Sequence[Sequence[float]] | None = None,
    group_a_label: str = "target",
    group_b_label: str = "baseline",
) -> dict[str, Any]:
    """Execute one pre-registered calendar/volatility hypothesis test after verifying registration."""
    registry.require_registered(hypothesis_id)

    if test_method == "kruskal_levene":
        groups = multi_groups or []
        non_empty = [g for g in groups if len(g) > 0]
        kw = kruskal_wallis_test(non_empty)
        lev = levene_test(non_empty, center="median")
        n_obs = sum(len(g) for g in non_empty)
        testable = len(non_empty) >= 2 and n_obs >= 4
        raw_p = float(kw["p_value"]) if testable else 1.0
        return {
            "hypothesis_id": hypothesis_id,
            "title": title,
            "test_method": "Kruskal-Wallis + Levene(median)",
            "testable": testable,
            "n_obs": n_obs,
            "n_groups_nonempty": len(non_empty),
            "statistic": kw["statistic"],
            "levene_f_stat": lev["statistic"],
            "levene_p_value": lev["p_value"],
            "raw_p_value": round(raw_p, 6),
        }

    xa = [float(v) for v in group_a if math.isfinite(float(v))]
    xb = [float(v) for v in (group_b or ()) if math.isfinite(float(v))]
    testable = len(xa) >= 2 and len(xb) >= 2
    mw = mann_whitney_u_test(xa, xb) if testable else {"u_stat": 0.0, "z_stat": 0.0, "p_value": 1.0}
    mean_a = float(np.mean(xa)) if xa else None
    mean_b = float(np.mean(xb)) if xb else None
    med_a = float(np.median(xa)) if xa else None
    med_b = float(np.median(xb)) if xb else None
    return {
        "hypothesis_id": hypothesis_id,
        "title": title,
        "test_method": "Mann-Whitney U (two-sided)",
        "testable": testable,
        "group_a_label": group_a_label,
        "group_b_label": group_b_label,
        "n_a": len(xa),
        "n_b": len(xb),
        "mean_a": round(mean_a, 5) if mean_a is not None else None,
        "mean_b": round(mean_b, 5) if mean_b is not None else None,
        "median_a": round(med_a, 5) if med_a is not None else None,
        "median_b": round(med_b, 5) if med_b is not None else None,
        "statistic": mw["u_stat"],
        "z_stat": mw["z_stat"],
        "raw_p_value": round(float(mw["p_value"]), 6),
    }


def compute_volatility_and_hypothesis_registry(
    *,
    registry: ExperimentRegistry,
    markets: Sequence[dict[str, Any]],
    spot_rows: Sequence[dict[str, Any]],
    poly_snaps_by_slug: dict[str, dict[str, list[dict[str, Any]]]],
    poly_deltas_by_slug: dict[str, dict[str, Sequence[dict[str, Any]]]] | None = None,
    end_ts_ns: int | None = None,
) -> dict[str, Any]:
    """Compute UTC intraday & weekday volatility profiles and run FDR-corrected registered tests."""
    cutoff_ns = int(end_ts_ns) if end_ts_ns is not None else None
    valid_spots = [
        (int(r["recv_ts_ns"]), float(r["mid_price"]))
        for r in spot_rows
        if r.get("recv_ts_ns") is not None
        and r.get("mid_price") is not None
        and math.isfinite(float(r["mid_price"]))
        and float(r["mid_price"]) > 0.0
        and (cutoff_ns is None or int(r["recv_ts_ns"]) <= cutoff_ns)
    ]
    valid_spots.sort(key=lambda x: x[0])
    s_ts = np.asarray([x[0] for x in valid_spots], dtype=np.int64)
    s_px = np.asarray([x[1] for x in valid_spots], dtype=np.float64)

    blocks = build_realized_vol_blocks(s_ts, s_px, block_seconds=900, bar_seconds=60, end_ts_ns=cutoff_ns)

    # 1. 24 UTC hour profile
    by_hour: dict[int, list[dict[str, Any]]] = {h: [] for h in range(24)}
    for b in blocks:
        by_hour[int(b["utc_hour"])].append(b)
    utc_hour_profile = {f"{h:02d}": _summarize_vol_group(by_hour[h]) for h in range(24)}

    # 2. Day-of-week profile
    by_wday: dict[int, list[dict[str, Any]]] = {w: [] for w in range(7)}
    for b in blocks:
        by_wday[int(b["weekday"])].append(b)
    day_of_week_profile = {
        _WEEKDAY_NAMES[w]: {"weekday_index": w, **_summarize_vol_group(by_wday[w])}
        for w in range(7)
    }

    # 3. Event windows (funding 00/08/16 UTC, CME/US open 14:30 UTC, sessions)
    overall_mean_rv = float(np.mean([b["rv_15m_bps"] for b in blocks])) if blocks else None

    def _event_entry(sub_blocks: Sequence[dict[str, Any]], window_desc: str) -> dict[str, Any]:
        stats = _summarize_vol_group(sub_blocks)
        m_rv = stats["mean_15m_rv_bps"]
        ratio = (
            round(float(m_rv) / overall_mean_rv, 4)
            if (m_rv is not None and overall_mean_rv is not None and overall_mean_rv > 0.0)
            else None
        )
        return {"window": window_desc, **stats, "ratio_vs_overall": ratio}

    event_windows = {
        "funding_00_utc": _event_entry(
            [b for b in blocks if b["funding_label"] == "funding_00_utc"], "23:30-00:30 UTC"
        ),
        "funding_08_utc": _event_entry(
            [b for b in blocks if b["funding_label"] == "funding_08_utc"], "07:30-08:30 UTC"
        ),
        "funding_16_utc": _event_entry(
            [b for b in blocks if b["funding_label"] == "funding_16_utc"], "15:30-16:30 UTC"
        ),
        "funding_all_00_08_16": _event_entry(
            [b for b in blocks if b["is_funding_window"]], "00/08/16 UTC +/- 30m"
        ),
        "cme_us_equity_open_1430_utc": _event_entry(
            [b for b in blocks if b["is_cme_us_open"]], "14:00-15:00 UTC (14:30 +/- 30m)"
        ),
        "low_liq_01_06_utc": _event_entry(
            [b for b in blocks if 1 <= int(b["utc_hour"]) <= 6], "01:00-06:59 UTC"
        ),
        "us_session_13_20_utc": _event_entry(
            [b for b in blocks if 13 <= int(b["utc_hour"]) <= 20], "13:00-20:59 UTC"
        ),
    }

    # Market-level T=300s spread/depth ratio & binary resolution outcomes for G-02 / G-07
    low_liq_sd_ratios: list[float] = []
    us_sd_ratios: list[float] = []
    low_liq_wins: list[float] = []
    us_wins: list[float] = []

    for m in markets:
        end_raw = m.get("end_ts_ns")
        if end_raw is None:
            continue
        w_end = int(end_raw)
        if cutoff_ns is not None and w_end > cutoff_ns:
            continue
        dec_ts = w_end - 300_000_000_000
        utc_h = dt.datetime.fromtimestamp(dec_ts // 1_000_000_000, tz=dt.UTC).hour
        win_out = m.get("winning_outcome")
        if win_out in ("Up", "Down"):
            y_val = 1.0 if win_out == "Up" else 0.0
            if 1 <= utc_h <= 6:
                low_liq_wins.append(y_val)
            elif 13 <= utc_h <= 20:
                us_wins.append(y_val)

        slug = str(m["slug"])
        up_snaps = poly_snaps_by_slug.get(slug, {}).get("Up", [])
        up_deltas = (poly_deltas_by_slug or {}).get(slug, {}).get("Up", ())
        up_ts = [int(r["recv_ts_ns"]) for r in up_snaps]
        up_d_ts: list[int] | np.ndarray = (
            up_deltas.recv_ts_array()
            if hasattr(up_deltas, "recv_ts_array")
            else [int(r["recv_ts_ns"]) for r in up_deltas]
        )
        up_v = reconstruct_book_asof(
            snaps=up_snaps, snap_ts=up_ts, deltas=up_deltas, delta_ts=up_d_ts, target_ts_ns=dec_ts
        )
        if up_v.synced and up_v.spread is not None and up_v.mid_price is not None:
            d5 = compute_depth_within_cents(up_v, 5)["total_usd"]
            if d5 > 0.0:
                ratio = float(up_v.spread) / d5
                if 1 <= utc_h <= 6:
                    low_liq_sd_ratios.append(ratio)
                elif 13 <= utc_h <= 20:
                    us_sd_ratios.append(ratio)

    # 4. Run ALL pre-registered directional/calendar hypotheses BEFORE multiple-testing adjustment
    hour_groups_rv = [[float(b["rv_15m_bps"]) for b in by_hour[h]] for h in range(24)]
    fund_rv = [float(b["rv_15m_bps"]) for b in blocks if b["is_funding_window"]]
    non_fund_rv = [float(b["rv_15m_bps"]) for b in blocks if not b["is_funding_window"]]
    cme_rv = [float(b["rv_15m_bps"]) for b in blocks if b["is_cme_us_open"]]
    non_cme_rv = [float(b["rv_15m_bps"]) for b in blocks if not b["is_cme_us_open"]]
    wkday_rv = [float(b["rv_15m_bps"]) for b in blocks if not b["is_weekend"]]
    wkend_rv = [float(b["rv_15m_bps"]) for b in blocks if b["is_weekend"]]
    us_rv = [float(b["rv_15m_bps"]) for b in blocks if 13 <= int(b["utc_hour"]) <= 20]
    low_rv = [float(b["rv_15m_bps"]) for b in blocks if 1 <= int(b["utc_hour"]) <= 6]

    desc_map = {hid: title for hid, title, _ in PRE_REGISTERED_HYPOTHESES}
    raw_tests: list[dict[str, Any]] = [
        run_registered_calendar_test(
            registry=registry,
            hypothesis_id="G-01",
            title=desc_map["G-01"],
            test_method="kruskal_levene",
            group_a=(),
            multi_groups=hour_groups_rv,
        ),
        run_registered_calendar_test(
            registry=registry,
            hypothesis_id="G-02",
            title=desc_map["G-02"],
            test_method="mann_whitney_u",
            group_a=low_liq_sd_ratios,
            group_b=us_sd_ratios,
            group_a_label="01-06 UTC",
            group_b_label="13-20 UTC",
        ),
        run_registered_calendar_test(
            registry=registry,
            hypothesis_id="G-03",
            title=desc_map["G-03"],
            test_method="mann_whitney_u",
            group_a=fund_rv,
            group_b=non_fund_rv,
            group_a_label="00/08/16 UTC +/-30m",
            group_b_label="off-funding",
        ),
        run_registered_calendar_test(
            registry=registry,
            hypothesis_id="G-04",
            title=desc_map["G-04"],
            test_method="mann_whitney_u",
            group_a=cme_rv,
            group_b=non_cme_rv,
            group_a_label="14:30 UTC +/-30m",
            group_b_label="off-open",
        ),
        run_registered_calendar_test(
            registry=registry,
            hypothesis_id="G-05",
            title=desc_map["G-05"],
            test_method="mann_whitney_u",
            group_a=wkday_rv,
            group_b=wkend_rv,
            group_a_label="weekdays",
            group_b_label="weekends",
        ),
        run_registered_calendar_test(
            registry=registry,
            hypothesis_id="G-06",
            title=desc_map["G-06"],
            test_method="mann_whitney_u",
            group_a=us_rv,
            group_b=low_rv,
            group_a_label="13-20 UTC",
            group_b_label="01-06 UTC",
        ),
        run_registered_calendar_test(
            registry=registry,
            hypothesis_id="G-07",
            title=desc_map["G-07"],
            test_method="mann_whitney_u",
            group_a=us_wins,
            group_b=low_liq_wins,
            group_a_label="13-20 UTC",
            group_b_label="01-06 UTC",
        ),
    ]

    raw_p_list = [float(t["raw_p_value"]) for t in raw_tests]
    bonf_p_list = bonferroni_adjust(raw_p_list)
    bh_q_list = benjamini_hochberg_fdr(raw_p_list)
    m_tests = len(raw_tests)

    hypothesis_tests: list[dict[str, Any]] = []
    significant_findings: list[dict[str, Any]] = []
    for test_res, bonf_p, bh_q in zip(raw_tests, bonf_p_list, bh_q_list):
        sig_bonf = bool(test_res["testable"] and bonf_p < 0.05)
        sig_fdr = bool(test_res["testable"] and bh_q < 0.05)
        enriched = {
            **test_res,
            "m_tests": m_tests,
            "bonferroni_p_value": bonf_p,
            "bh_fdr_q_value": bh_q,
            "significant_bonferroni_05": sig_bonf,
            "significant_bh_fdr_05": sig_fdr,
        }
        hypothesis_tests.append(enriched)
        if sig_fdr or sig_bonf:
            significant_findings.append(enriched)

    n_eff = len(blocks)
    n_req_2pp = required_sample_size_binary(0.02)
    is_underpowered = n_eff < n_req_2pp
    power_label = POWER_LABEL_UNDERPOWERED if is_underpowered else POWER_LABEL_POWERED

    n_fdr_sig = sum(1 for t in hypothesis_tests if t["significant_bh_fdr_05"])
    n_bonf_sig = sum(1 for t in hypothesis_tests if t["significant_bonferroni_05"])

    if significant_findings:
        sig_ids = ", ".join(f["hypothesis_id"] for f in significant_findings)
        verdict = (
            f"Tested M={m_tests} pre-registered hypotheses across {n_eff} non-overlapping 15m blocks: "
            f"{n_fdr_sig} survive BH-FDR (q<0.05) and {n_bonf_sig} survive Bonferroni (alpha/M): [{sig_ids}]. "
            f"Uncorrected patterns are suppressed. Sample status: {power_label}."
        )
    else:
        verdict = (
            f"NO calendar or volatility pattern survives multiple-testing correction across M={m_tests} "
            f"pre-registered hypotheses (BH-FDR significant={n_fdr_sig}, Bonferroni significant={n_bonf_sig}; "
            f"uncorrected raw-p patterns are suppressed). Sample status: {power_label} (N_eff_blocks={n_eff}/{n_req_2pp})."
        )

    return {
        "n_blocks_15m": n_eff,
        "n_eff": n_eff,
        "n_req_2pp": n_req_2pp,
        "n_more_needed": max(0, n_req_2pp - n_eff),
        "is_underpowered": is_underpowered,
        "power_label": power_label,
        "promotion_eligible": False,
        "exploratory_only": True,
        "uncorrected_patterns_suppressed": True,
        "n_tests_total": m_tests,
        "n_fdr_significant": n_fdr_sig,
        "n_bonferroni_significant": n_bonf_sig,
        "utc_hour_profile": utc_hour_profile,
        "day_of_week_profile": day_of_week_profile,
        "event_windows": event_windows,
        "hypothesis_tests": hypothesis_tests,
        "significant_findings": significant_findings,
        "verdict": verdict,
    }


def run_mod_g_study(
    metadata_db: Path = Path("data/metadata.sqlite"),
    raw_dir: Path = Path("data/raw"),
    cache_dir: Path = Path("research_out/cache"),
    out_dir: Path = Path("research_out"),
    freeze_ts_ns: int = DEFAULT_FREEZE_TS_NS,
    end_ts_ns: int | None = None,
) -> dict[str, Any]:
    """Run Research Module G / R8 (Volatility Seasonality & FDR Registry) with holdout_unlock=False."""
    metadata_db = Path(metadata_db)
    raw_dir = Path(raw_dir)
    cache_dir = Path(cache_dir)
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    effective_end = freeze_ts_ns if end_ts_ns is None else int(end_ts_ns)
    if freeze_ts_ns > DEFAULT_FREEZE_TS_NS or effective_end > freeze_ts_ns:
        raise HoldoutAccessError(
            f"Refused end_ts_ns={effective_end} > freeze_ts_ns={freeze_ts_ns} (DEFAULT_FREEZE_TS_NS={DEFAULT_FREEZE_TS_NS}); "
            "Module G enforces holdout_unlock=False on discovery data."
        )

    registry = ExperimentRegistry(out_dir / "experiments.sqlite")
    try:
        # Pre-register module hypothesis AND all directional calendar hypotheses BEFORE testing
        registry.register_hypothesis(
            hypothesis_id=HYPOTHESIS_ID,
            title="Module G / R8: Volatility Seasonality & Hypothesis Registry",
            module="G",
            description=(
                "24-hour UTC & day-of-week realized volatility seasonality, funding/CME open event windows, "
                "and Bonferroni + Benjamini-Hochberg FDR multiple-testing correction."
            ),
            is_primary=False,
        )
        for hid, title, desc in PRE_REGISTERED_HYPOTHESES:
            registry.register_hypothesis(
                hypothesis_id=hid,
                title=title,
                module="G",
                description=desc,
                is_primary=False,
            )
        registry.require_registered(HYPOTHESIS_ID)

        reader = PointInTimeReader(
            raw_dir=raw_dir,
            metadata_db_path=metadata_db,
            cache_dir=cache_dir,
            registry=registry,
            freeze_ts_ns=freeze_ts_ns,
        )
        bundle = load_study_bundle(
            reader,
            end_ts_ns=effective_end,
            caller="run_mod_g",
            trade_intervals_offsets_s=((305.0, 295.0),),
        )
        meta = bundle["meta"]
        excl = reader.evaluate_exclusions(
            markets=meta["markets"],
            gaps=meta["gaps"],
            clock_drifts=meta["clock_drift"],
            books_by_slug=bundle["up_books_by_slug"],
            down_books_by_slug=bundle["down_books_by_slug"],
            decision_offset_from_end_s=300.0,
        )
        included = excl.included_markets

        analysis = compute_volatility_and_hypothesis_registry(
            registry=registry,
            markets=included,
            spot_rows=bundle["spot_rows"],
            poly_snaps_by_slug=bundle["poly_snaps_by_slug"],
            poly_deltas_by_slug=bundle["poly_deltas_by_slug"],
            end_ts_ns=effective_end,
        )

        git_commit = get_git_commit()
        data_hash = stable_hash([m["slug"] for m in included])
        n_total = len(meta["markets"])
        n_excl = len(excl.excluded_markets)

        # Record each pre-registered hypothesis test in ExperimentRegistry
        for test_res in analysis["hypothesis_tests"]:
            t_num = registry.increment_trial_counter()
            h_id = str(test_res["hypothesis_id"])
            cfg_h = stable_hash({"module": "G", "hypothesis_id": h_id, "m_tests": analysis["n_tests_total"]})
            registry.record_experiment(
                experiment_id=f"{h_id}-t{t_num:04d}-{cfg_h[:6]}",
                hypothesis_id=h_id,
                trial_number=t_num,
                git_commit=git_commit,
                config_hash=cfg_h,
                data_window_hash=data_hash,
                status="completed",
                metrics={
                    "n_markets_total": n_total,
                    "n_markets_excluded": n_excl,
                    "n_trades": 0,
                    **test_res,
                },
            )

        mod_trial = registry.increment_trial_counter()
        mod_cfg_h = stable_hash({"module": "G", "n_tests": analysis["n_tests_total"]})
        mod_exp_id = f"{HYPOTHESIS_ID}-t{mod_trial:04d}-{mod_cfg_h[:6]}"
        registry.record_experiment(
            experiment_id=mod_exp_id,
            hypothesis_id=HYPOTHESIS_ID,
            trial_number=mod_trial,
            git_commit=git_commit,
            config_hash=mod_cfg_h,
            data_window_hash=data_hash,
            status="completed",
            metrics={
                "n_markets_total": n_total,
                "n_markets_excluded": n_excl,
                "n_trades": 0,
                **analysis,
            },
        )

        summary = {
            "generated_utc": dt.datetime.now(dt.UTC).isoformat(),
            "git_commit": git_commit,
            "hypothesis_id": HYPOTHESIS_ID,
            "experiment_id": mod_exp_id,
            "trial_number": mod_trial,
            "global_trials": registry.get_trial_count(),
            "freeze_ts_ns": freeze_ts_ns,
            "effective_end_ts_ns": effective_end,
            "holdout_unlock": False,
            "n_markets_total": n_total,
            "n_markets_included": len(included),
            "n_markets_excluded": n_excl,
            "exclusion_counts": excl.counts_by_reason,
            **analysis,
        }
        (out_dir / "mod_g_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
        return summary
    finally:
        registry.close()


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for Research Module G / R8."""
    parser = argparse.ArgumentParser(
        description="Run Research Module G / R8: Volatility Seasonality & FDR Hypothesis Registry."
    )
    parser.add_argument("--metadata-db", type=Path, default=Path("data/metadata.sqlite"))
    parser.add_argument("--raw-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--cache-dir", type=Path, default=Path("research_out/cache"))
    parser.add_argument("--out-dir", type=Path, default=Path("research_out"))
    parser.add_argument("--freeze-ts-ns", type=int, default=DEFAULT_FREEZE_TS_NS)
    parser.add_argument("--end-ts-ns", type=int, default=None)
    args = parser.parse_args(list(argv) if argv is not None else None)

    summary = run_mod_g_study(
        metadata_db=args.metadata_db,
        raw_dir=args.raw_dir,
        cache_dir=args.cache_dir,
        out_dir=args.out_dir,
        freeze_ts_ns=args.freeze_ts_ns,
        end_ts_ns=args.end_ts_ns,
    )
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
