"""Phase 2 R3 Study: Market Calibration, Reliability Diagrams, and Favorite-Longshot Bias."""

from __future__ import annotations

import argparse
import bisect
import datetime as dt
import json
import math
from collections.abc import Sequence
from pathlib import Path
from typing import Any, Literal

import numpy as np

from plopp.research.fees import TimeVersionedFeeEngine
from plopp.research.pit_reader import (
    DEFAULT_FREEZE_TS_NS,
    ExclusionReport,
    HoldoutAccessError,
    PointInTimeReader,
    extract_pit_features_asof,
    find_asof_row,
    load_study_bundle,
)
from plopp.research.registry import ExperimentRegistry, get_git_commit, stable_hash
from plopp.research.risk import RiskConfig
from plopp.research.runner import Always50Strategy, ExperimentRunner
from plopp.research.simulator import (
    SimulationConfig,
    reconstruct_book_asof,
    settle_binary_position,
    walk_book_taker,
)
from plopp.research.stats import (
    brier_score,
    calibration_slope_intercept,
    diebold_mariano_clustered,
    log_loss,
    logistic_calibration_slope_intercept,
    norm_ppf,
    required_sample_size_binary,
    required_sample_size_roi,
    stratify_amendment1_regimes,
    student_t_two_sided_p,
    weighted_block_bootstrap_roi_ci,
)
from plopp.research.strategy import DecisionContext, OrderIntent, Strategy

CALIBRATION_BUCKET_EDGES: tuple[float, ...] = (
    0.02,
    0.10,
    0.20,
    0.30,
    0.40,
    0.50,
    0.60,
    0.70,
    0.80,
    0.90,
    0.98,
)
R3_HORIZONS_S: tuple[float, ...] = (750.0, 300.0, 180.0, 60.0)
POWER_LABEL_UNDERPOWERED = "UNDERPOWERED (PILOT - insufficient sample)"
POWER_LABEL_POWERED = "POWERED"


def _finite_or_none(val: float | None, digits: int = 5) -> float | None:
    if val is None or not math.isfinite(float(val)):
        return None
    return round(float(val), digits)


def student_t_critical(df: int, alpha: float = 0.05) -> float:
    """Two-sided Student-t critical value t_{df, 1-alpha/2} via bisection on exact incomplete beta."""
    if df <= 0 or df > 10_000:
        return norm_ppf(1.0 - alpha / 2.0)
    lo = 0.0
    hi = 250.0
    for _ in range(56):
        mid = 0.5 * (lo + hi)
        if student_t_two_sided_p(mid, df) > alpha:
            lo = mid
        else:
            hi = mid
    return 0.5 * (lo + hi)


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


def clustered_mean_ci(
    values: Sequence[float] | np.ndarray,
    cluster_ids: Sequence[Any] | None = None,
    alpha: float = 0.05,
) -> dict[str, Any]:
    """Cameron-Miller cluster-robust mean, SE, 95% CI, and two-sided p-value against 0."""
    arr = np.asarray(values, dtype=float)
    n = len(arr)
    if n == 0:
        return {
            "mean": None,
            "se": None,
            "ci_low": None,
            "ci_high": None,
            "p_value": None,
            "n_obs": 0,
            "n_clusters": 0,
        }

    mean_val = float(np.mean(arr))
    cids = list(range(n)) if cluster_ids is None else list(cluster_ids)
    if len(cids) != n:
        raise ValueError("cluster_ids length must match values length")

    cluster_sums: dict[Any, float] = {}
    for cid, val in zip(cids, arr - mean_val):
        cluster_sums[cid] = cluster_sums.get(cid, 0.0) + float(val)
    g = len(cluster_sums)
    if g < 2 or n < 2:
        return {
            "mean": round(mean_val, 5),
            "se": 0.0,
            "ci_low": round(mean_val, 5),
            "ci_high": round(mean_val, 5),
            "p_value": 1.0,
            "n_obs": n,
            "n_clusters": g,
        }

    sum_sq = sum(s * s for s in cluster_sums.values())
    var_mean = (g / (g - 1.0)) * (sum_sq / (n * n))
    se = math.sqrt(max(0.0, var_mean))
    df = g - 1
    t_crit = student_t_critical(df, alpha=alpha)
    ci_low = mean_val - t_crit * se
    ci_high = mean_val + t_crit * se
    p_val = student_t_two_sided_p(abs(mean_val) / se, df) if se > 1e-12 else 1.0
    return {
        "mean": round(mean_val, 5),
        "se": round(se, 5),
        "ci_low": round(ci_low, 5),
        "ci_high": round(ci_high, 5),
        "p_value": round(p_val, 4),
        "n_obs": n,
        "n_clusters": g,
    }


def _assign_bucket_index(prob: float, edges: Sequence[float]) -> int:
    n_buckets = len(edges) - 1
    if prob < edges[0]:
        return 0
    idx = bisect.bisect_right(edges, prob) - 1
    return max(0, min(n_buckets - 1, idx))


def compute_calibration_buckets(
    probs: Sequence[float],
    outcomes: Sequence[int],
    *,
    bucket_edges: Sequence[float] = CALIBRATION_BUCKET_EDGES,
    cluster_ids: Sequence[Any] | None = None,
) -> dict[str, Any]:
    """Compute binned reliability table, Wilson 95% CIs, ECE, slope/intercept, and clustered stats."""
    if len(probs) != len(outcomes):
        raise ValueError("probs and outcomes must have equal length")
    if len(bucket_edges) < 2:
        raise ValueError("bucket_edges must contain at least two boundaries")
    if cluster_ids is not None and len(cluster_ids) != len(probs):
        raise ValueError("cluster_ids length must match probs length")

    n_buckets = len(bucket_edges) - 1
    grouped_p: list[list[float]] = [[] for _ in range(n_buckets)]
    grouped_y: list[list[int]] = [[] for _ in range(n_buckets)]
    grouped_c: list[list[Any]] = [[] for _ in range(n_buckets)]

    raw_cids = list(range(len(probs))) if cluster_ids is None else list(cluster_ids)
    valid_p: list[float] = []
    valid_y: list[int] = []
    valid_c: list[Any] = []
    for p_val, y_val, cid in zip(probs, outcomes, raw_cids):
        p_f = float(p_val)
        if not math.isfinite(p_f):
            continue
        y_i = 1 if int(y_val) > 0 else 0
        b_idx = _assign_bucket_index(p_f, bucket_edges)
        grouped_p[b_idx].append(p_f)
        grouped_y[b_idx].append(y_i)
        grouped_c[b_idx].append(cid)
        valid_p.append(p_f)
        valid_y.append(y_i)
        valid_c.append(cid)

    n_obs = len(valid_y)
    n_eff = len(set(valid_c)) if n_obs > 0 else 0
    n_req_2pp = required_sample_size_binary(0.02)
    is_underpowered = n_eff < n_req_2pp
    power_label = POWER_LABEL_UNDERPOWERED if is_underpowered else POWER_LABEL_POWERED

    buckets: list[dict[str, Any]] = []
    ece_acc = 0.0
    mce_val = 0.0
    for idx in range(n_buckets):
        lo = float(bucket_edges[idx])
        hi = float(bucket_edges[idx + 1])
        is_last = idx == (n_buckets - 1)
        label = f"[{lo:.2f}, {hi:.2f}{']' if is_last else ')'}"
        bp = grouped_p[idx]
        by = grouped_y[idx]
        bc = grouped_c[idx]
        cnt = len(by)
        if cnt == 0:
            buckets.append(
                {
                    "bucket_index": idx,
                    "bucket_low": lo,
                    "bucket_high": hi,
                    "label": label,
                    "n": 0,
                    "n_clusters": 0,
                    "n_wins": 0,
                    "mean_implied_prob": None,
                    "realized_rate": None,
                    "bias_pp": None,
                    "wilson_ci_low": None,
                    "wilson_ci_high": None,
                    "clustered_ci_low": None,
                    "clustered_ci_high": None,
                }
            )
            continue

        wins = int(sum(by))
        mean_p = sum(bp) / cnt
        rate = wins / cnt
        bias = rate - mean_p
        w_lo, w_hi = wilson_ci(wins, cnt)
        c_stats = clustered_mean_ci(by, bc)
        c_lo = max(0.0, float(c_stats["ci_low"])) if c_stats["n_clusters"] >= 2 else w_lo
        c_hi = min(1.0, float(c_stats["ci_high"])) if c_stats["n_clusters"] >= 2 else w_hi
        ece_acc += (cnt / max(1, n_obs)) * abs(bias)
        mce_val = max(mce_val, abs(bias))
        buckets.append(
            {
                "bucket_index": idx,
                "bucket_low": lo,
                "bucket_high": hi,
                "label": label,
                "n": cnt,
                "n_clusters": c_stats["n_clusters"],
                "n_wins": wins,
                "mean_implied_prob": round(mean_p, 5),
                "realized_rate": round(rate, 5),
                "bias_pp": round(bias, 5),
                "wilson_ci_low": w_lo,
                "wilson_ci_high": w_hi,
                "clustered_ci_low": round(c_lo, 5),
                "clustered_ci_high": round(c_hi, 5),
            }
        )

    if n_obs == 0:
        return {
            "n_obs": 0,
            "n_eff": 0,
            "n_req_2pp": n_req_2pp,
            "n_more_needed": n_req_2pp,
            "is_underpowered": True,
            "power_label": POWER_LABEL_UNDERPOWERED,
            "ece": None,
            "mce": None,
            "mean_implied_prob": None,
            "realized_rate": None,
            "mean_bias_pp": None,
            "brier": None,
            "log_loss": None,
            "cal_slope": None,
            "cal_intercept": None,
            "cal_logit_slope": None,
            "cal_logit_intercept": None,
            "clustered_bias_ci": clustered_mean_ci([]),
            "dm_vs_uniform_50": {"dm_stat": 0.0, "p_value": 1.0, "mean_diff": 0.0},
            "buckets": buckets,
        }

    p_arr = np.asarray(valid_p, dtype=float)
    y_arr = np.asarray(valid_y, dtype=float)
    lin_s, lin_i = calibration_slope_intercept(p_arr, y_arr)
    log_s, log_i = logistic_calibration_slope_intercept(p_arr, y_arr)
    bias_ci = clustered_mean_ci(y_arr - p_arr, valid_c)
    dm_50 = diebold_mariano_clustered(
        (p_arr - y_arr) ** 2,
        (0.5 - y_arr) ** 2,
        cluster_ids=valid_c,
    )

    return {
        "n_obs": n_obs,
        "n_eff": n_eff,
        "n_req_2pp": n_req_2pp,
        "n_more_needed": max(0, n_req_2pp - n_eff),
        "is_underpowered": is_underpowered,
        "power_label": power_label,
        "ece": round(ece_acc, 5),
        "mce": round(mce_val, 5),
        "mean_implied_prob": round(float(np.mean(p_arr)), 5),
        "realized_rate": round(float(np.mean(y_arr)), 5),
        "mean_bias_pp": round(float(np.mean(y_arr - p_arr)), 5),
        "brier": _finite_or_none(brier_score(p_arr, y_arr)),
        "log_loss": _finite_or_none(log_loss(p_arr, y_arr)),
        "cal_slope": _finite_or_none(lin_s, 4),
        "cal_intercept": _finite_or_none(lin_i, 4),
        "cal_logit_slope": _finite_or_none(log_s, 4),
        "cal_logit_intercept": _finite_or_none(log_i, 4),
        "clustered_bias_ci": bias_ci,
        "dm_vs_uniform_50": dm_50,
        "buckets": buckets,
    }


def _summarize_taker_records(records: list[dict[str, Any]], n_eff: int) -> dict[str, Any]:
    n_attempts = len(records)
    filled = [r for r in records if r["filled"] and float(r.get("filled_usd") or 0.0) > 0.0]
    n_filled = len(filled)
    n_req_2pp = required_sample_size_binary(0.02)
    is_underpowered = n_eff < n_req_2pp
    power_label = POWER_LABEL_UNDERPOWERED if is_underpowered else POWER_LABEL_POWERED

    if n_attempts == 0:
        return {
            "n_attempts": 0,
            "n_filled": 0,
            "n_eff": n_eff,
            "n_req_2pp": n_req_2pp,
            "n_req_roi_2pp": required_sample_size_roi(0.02, 1.0),
            "n_more_needed": max(0, n_req_2pp - n_eff),
            "is_underpowered": is_underpowered,
            "power_label": power_label,
            "mean_implied_prob": None,
            "mean_exec_price": None,
            "realized_win_rate": None,
            "wilson_ci_low": None,
            "wilson_ci_high": None,
            "bias_vs_mid_pp": None,
            "bias_vs_exec_pp": None,
            "turnover_usd": 0.0,
            "total_pnl_usd": 0.0,
            "net_roi": 0.0,
            "ci_low": 0.0,
            "ci_high": 0.0,
            "fees_usd": 0.0,
            "avg_slippage_pp": 0.0,
        }

    mids = [float(r["mid_prob"]) for r in records]
    wins_all = [int(r["won"]) for r in records]
    w_lo, w_hi = wilson_ci(sum(wins_all), n_attempts)
    mean_mid = sum(mids) / n_attempts
    win_rate = sum(wins_all) / n_attempts

    if n_filled == 0:
        return {
            "n_attempts": n_attempts,
            "n_filled": 0,
            "n_eff": n_eff,
            "n_req_2pp": n_req_2pp,
            "n_req_roi_2pp": required_sample_size_roi(0.02, 1.0),
            "n_more_needed": max(0, n_req_2pp - n_eff),
            "is_underpowered": is_underpowered,
            "power_label": power_label,
            "mean_implied_prob": round(mean_mid, 5),
            "mean_exec_price": None,
            "realized_win_rate": round(win_rate, 5),
            "wilson_ci_low": w_lo,
            "wilson_ci_high": w_hi,
            "bias_vs_mid_pp": round(win_rate - mean_mid, 5),
            "bias_vs_exec_pp": None,
            "turnover_usd": 0.0,
            "total_pnl_usd": 0.0,
            "net_roi": 0.0,
            "ci_low": 0.0,
            "ci_high": 0.0,
            "fees_usd": 0.0,
            "avg_slippage_pp": 0.0,
        }

    stakes = np.array([float(r["filled_usd"]) for r in filled], dtype=float)
    pnls = np.array([float(r["pnl_usd"]) for r in filled], dtype=float)
    rois = np.array([p / s for p, s in zip(pnls, stakes)], dtype=float)
    turnover = float(np.sum(stakes))
    total_pnl = float(np.sum(pnls))
    net_roi = total_pnl / turnover if turnover > 0.0 else 0.0
    ci_lo, ci_hi = weighted_block_bootstrap_roi_ci(pnls, stakes, n_boot=2000, block_size=2)
    obs_sd = float(np.std(rois, ddof=1)) if len(rois) >= 10 else 1.0
    n_req_roi = required_sample_size_roi(0.02, roi_sd=max(0.1, obs_sd))

    mean_exec = sum(float(r["exec_price"]) for r in filled) / n_filled
    filled_win_rate = sum(int(r["won"]) for r in filled) / n_filled
    fees = sum(float(r["fee_usd"]) for r in filled)
    avg_slip = sum(float(r["slippage_pp"]) for r in filled) / n_filled

    return {
        "n_attempts": n_attempts,
        "n_filled": n_filled,
        "n_eff": n_eff,
        "n_req_2pp": n_req_2pp,
        "n_req_roi_2pp": n_req_roi,
        "n_more_needed": max(0, n_req_2pp - n_eff),
        "is_underpowered": is_underpowered,
        "power_label": power_label,
        "mean_implied_prob": round(mean_mid, 5),
        "mean_exec_price": round(mean_exec, 5),
        "realized_win_rate": round(win_rate, 5),
        "wilson_ci_low": w_lo,
        "wilson_ci_high": w_hi,
        "bias_vs_mid_pp": round(win_rate - mean_mid, 5),
        "bias_vs_exec_pp": round(filled_win_rate - mean_exec, 5),
        "turnover_usd": round(turnover, 2),
        "total_pnl_usd": round(total_pnl, 2),
        "net_roi": round(net_roi, 5),
        "ci_low": round(ci_lo, 5),
        "ci_high": round(ci_hi, 5),
        "fees_usd": round(fees, 3),
        "avg_slippage_pp": round(avg_slip, 5),
    }


def _summarize_executable_buckets(
    side_records: list[dict[str, Any]],
    bucket_edges: Sequence[float] = CALIBRATION_BUCKET_EDGES,
) -> list[dict[str, Any]]:
    n_buckets = len(bucket_edges) - 1
    by_bucket: list[list[dict[str, Any]]] = [[] for _ in range(n_buckets)]
    for r in side_records:
        idx = _assign_bucket_index(float(r["mid_prob"]), bucket_edges)
        by_bucket[idx].append(r)

    rows: list[dict[str, Any]] = []
    for idx in range(n_buckets):
        lo = float(bucket_edges[idx])
        hi = float(bucket_edges[idx + 1])
        is_last = idx == (n_buckets - 1)
        label = f"[{lo:.2f}, {hi:.2f}{']' if is_last else ')'}"
        recs = by_bucket[idx]
        n_eff = len({r["slug"] for r in recs})
        agg = _summarize_taker_records(recs, n_eff=n_eff)
        rows.append({"bucket_index": idx, "bucket_low": lo, "bucket_high": hi, "label": label, **agg})
    return rows


_DATA_INVALID_REASONS: frozenset[str] = frozenset(
    {"unverified_resolution_or_strike", "feed_gap_gt_5s", "clock_drift_gt_100ms"}
)
_BOOK_EXCLUSION_REASONS: frozenset[str] = frozenset(
    {"unsynced_or_missing_book", "unsynced_or_crossed_book"}
)


def _build_slug_book_index(
    poly_snaps_by_slug: dict[str, dict[str, list[dict[str, Any]]]],
    poly_deltas_by_slug: dict[str, dict[str, list[dict[str, Any]]]] | None,
) -> dict[str, dict[str, tuple[list[dict[str, Any]], list[int], list[dict[str, Any]], list[int]]]]:
    """Precompute snapshot and delta timestamp lists once per (slug, outcome)."""
    index: dict[str, dict[str, tuple[list[dict[str, Any]], list[int], list[dict[str, Any]], list[int]]]] = {}
    all_slugs = set(poly_snaps_by_slug.keys()) | set((poly_deltas_by_slug or {}).keys())
    for slug in all_slugs:
        s_snaps = poly_snaps_by_slug.get(slug, {})
        s_deltas = (poly_deltas_by_slug or {}).get(slug, {})
        out_map: dict[str, tuple[list[dict[str, Any]], list[int], list[dict[str, Any]], list[int]]] = {}
        for outc in ("Up", "Down"):
            snaps = s_snaps.get(outc, [])
            deltas = s_deltas.get(outc, [])
            out_map[outc] = (
                snaps,
                [int(r["recv_ts_ns"]) for r in snaps],
                deltas,
                [int(r["recv_ts_ns"]) for r in deltas],
            )
        index[slug] = out_map
    return index


def _classify_exclusion_report(excl: ExclusionReport) -> tuple[int, int]:
    """Split excluded markets disjointly into (data_invalid, untradable_one_sided)."""
    n_data_invalid = 0
    n_untradable = 0
    for m in excl.excluded_markets:
        reasons = set(m.get("exclusion_reasons") or ())
        if reasons & _DATA_INVALID_REASONS:
            n_data_invalid += 1
        elif reasons & _BOOK_EXCLUSION_REASONS:
            n_untradable += 1
        else:
            n_data_invalid += 1
    return n_data_invalid, n_untradable


def _classify_book_pair_issue(
    up_view: Any,
    dn_view: Any,
    has_up_snap: bool,
    has_dn_snap: bool,
) -> str:
    if up_view.synced and not has_dn_snap:
        return "only_up_quotes"
    if dn_view.synced and not has_up_snap:
        return "only_down_quotes"
    if not has_up_snap and not has_dn_snap:
        return "both_missing"
    return "one_sided_or_crossed"


def evaluate_calibration_and_flb_at_horizon(
    *,
    markets: list[dict[str, Any]],
    poly_snaps_by_slug: dict[str, dict[str, list[dict[str, Any]]]],
    fee_engine: TimeVersionedFeeEngine,
    horizon_s: float,
    bucket_edges: Sequence[float] = CALIBRATION_BUCKET_EDGES,
    probe_size_usd: float = 50.0,
    poly_deltas_by_slug: dict[str, dict[str, list[dict[str, Any]]]] | None = None,
    book_index: dict[str, dict[str, tuple[list[dict[str, Any]], list[int], list[dict[str, Any]], list[int]]]] | None = None,
) -> dict[str, Any]:
    """Evaluate implied-vs-realized calibration and favorite/longshot executable taker ROI at `horizon_s`."""
    b_idx = book_index if book_index is not None else _build_slug_book_index(poly_snaps_by_slug, poly_deltas_by_slug)

    up_probs: list[float] = []
    up_outcomes: list[int] = []
    up_clusters: list[str] = []

    side_probs: list[float] = []
    side_outcomes: list[int] = []
    side_clusters: list[str] = []
    side_records: list[dict[str, Any]] = []
    fav_records: list[dict[str, Any]] = []
    long_records: list[dict[str, Any]] = []

    n_untradable_one_sided = 0
    n_data_invalid_inline = 0
    untradable_breakdown: dict[str, int] = {
        "only_up_quotes": 0,
        "only_down_quotes": 0,
        "both_missing": 0,
        "one_sided_or_crossed": 0,
    }

    for m in markets:
        win_out = m.get("winning_outcome")
        if win_out not in ("Up", "Down"):
            n_data_invalid_inline += 1
            continue
        slug = m["slug"]
        w_end = int(m["end_ts_ns"])
        dec_ts = w_end - int(horizon_s * 1_000_000_000)

        slug_idx = b_idx.get(slug)
        if slug_idx is None:
            n_untradable_one_sided += 1
            untradable_breakdown["both_missing"] += 1
            continue
        up_rows, up_ts, up_d, up_d_ts = slug_idx["Up"]
        dn_rows, dn_ts, dn_d, dn_d_ts = slug_idx["Down"]

        up_view = reconstruct_book_asof(
            snaps=up_rows,
            snap_ts=up_ts,
            deltas=up_d,
            delta_ts=up_d_ts,
            target_ts_ns=dec_ts,
        )
        dn_view = reconstruct_book_asof(
            snaps=dn_rows,
            snap_ts=dn_ts,
            deltas=dn_d,
            delta_ts=dn_d_ts,
            target_ts_ns=dec_ts,
        )
        if (
            not up_view.synced
            or not dn_view.synced
            or up_view.mid_price is None
            or dn_view.mid_price is None
        ):
            n_untradable_one_sided += 1
            has_up = find_asof_row(up_rows, up_ts, dec_ts) is not None
            has_dn = find_asof_row(dn_rows, dn_ts, dec_ts) is not None
            issue = _classify_book_pair_issue(up_view, dn_view, has_up, has_dn)
            untradable_breakdown[issue] += 1
            continue

        win_out_str = str(win_out)
        up_mid = float(up_view.mid_price)
        dn_mid = float(dn_view.mid_price)
        y_up = 1 if win_out_str == "Up" else 0
        y_dn = 1 if win_out_str == "Down" else 0

        up_probs.append(up_mid)
        up_outcomes.append(y_up)
        up_clusters.append(slug)

        sched = fee_engine.get_schedule_asof(dec_ts)
        tick_size = float(m.get("tick_size") or 0.01)
        min_order_size = float(m.get("min_order_size") or 5.0)

        fav_outcome = "Up" if up_mid >= dn_mid else "Down"
        for outcome, book, mid_p, y_side in (
            ("Up", up_view, up_mid, y_up),
            ("Down", dn_view, dn_mid, y_dn),
        ):
            fill = walk_book_taker(
                book=book,
                side="BUY",
                size_usd=probe_size_usd,
                tick_size=tick_size,
                min_order_size=min_order_size,
                fee_schedule=sched,
            )
            pnl = (
                settle_binary_position(
                    outcome_bought=outcome,
                    side="BUY",
                    filled_shares=fill.filled_shares,
                    filled_usd=fill.filled_usd,
                    fee_usd=fill.fee_usd,
                    winning_outcome=win_out_str,
                )
                if fill.filled
                else 0.0
            )
            rec = {
                "slug": slug,
                "horizon_s": horizon_s,
                "outcome": outcome,
                "mid_prob": mid_p,
                "won": y_side,
                "filled": fill.filled,
                "filled_usd": fill.filled_usd,
                "exec_price": fill.avg_fill_price,
                "fee_usd": fill.fee_usd,
                "slippage_pp": fill.slippage_pp,
                "pnl_usd": pnl,
            }
            side_probs.append(mid_p)
            side_outcomes.append(y_side)
            side_clusters.append(slug)
            side_records.append(rec)
            if outcome == fav_outcome:
                fav_records.append(rec)
            else:
                long_records.append(rec)

    n_valid = len(up_clusters)
    cal = compute_calibration_buckets(
        up_probs,
        up_outcomes,
        bucket_edges=bucket_edges,
        cluster_ids=up_clusters,
    )
    folded_cal = compute_calibration_buckets(
        side_probs,
        side_outcomes,
        bucket_edges=bucket_edges,
        cluster_ids=side_clusters,
    )
    fav_stats = _summarize_taker_records(fav_records, n_eff=n_valid)
    long_stats = _summarize_taker_records(long_records, n_eff=n_valid)
    exec_buckets = _summarize_executable_buckets(side_records, bucket_edges=bucket_edges)

    return {
        "horizon_s": horizon_s,
        "n_valid": n_valid,
        "n_untradable_one_sided": n_untradable_one_sided,
        "n_data_invalid_inline": n_data_invalid_inline,
        "untradable_breakdown": untradable_breakdown,
        "calibration": cal,
        "folded_side_calibration": folded_cal,
        "favorite_executable": fav_stats,
        "longshot_executable": long_stats,
        "fav_minus_long_roi_pp": round(fav_stats["net_roi"] - long_stats["net_roi"], 5),
        "executable_buckets": exec_buckets,
        "_raw": {
            "up_probs": up_probs,
            "up_outcomes": up_outcomes,
            "up_clusters": up_clusters,
            "side_probs": side_probs,
            "side_outcomes": side_outcomes,
            "side_clusters": side_clusters,
            "side_records": side_records,
            "fav_records": fav_records,
            "long_records": long_records,
        },
    }


class FavoriteLongshotTakerStrategy(Strategy):
    """Taker strategy selecting favorite or longshot side by implied mid-price threshold."""

    version = "1.0"

    def __init__(
        self,
        *,
        name: str,
        mode: Literal["favorite", "longshot"],
        prob_threshold: float,
        assumed_edge_pp: float = 0.08,
        requested_usd: float = 50.0,
    ) -> None:
        self.name = name
        self._mode = mode
        self._prob_threshold = float(prob_threshold)
        self._assumed_edge_pp = float(assumed_edge_pp)
        self._requested_usd = float(requested_usd)

    def params_dict(self) -> dict[str, Any]:
        return {
            "mode": self._mode,
            "prob_threshold": self._prob_threshold,
            "assumed_edge_pp": self._assumed_edge_pp,
            "requested_usd": self._requested_usd,
        }

    def on_decision(self, ctx: DecisionContext) -> OrderIntent | None:
        up_mid = ctx.up_book.mid_price
        dn_mid = ctx.down_book.mid_price
        up_ask = ctx.up_book.best_ask
        dn_ask = ctx.down_book.best_ask
        if up_mid is None or dn_mid is None or up_ask is None or dn_ask is None:
            return None

        if self._mode == "favorite":
            if up_mid >= dn_mid:
                outcome, p_side, ask_px = "Up", up_mid, up_ask
            else:
                outcome, p_side, ask_px = "Down", dn_mid, dn_ask
            if p_side < self._prob_threshold:
                return None
        else:
            if up_mid <= dn_mid:
                outcome, p_side, ask_px = "Up", up_mid, up_ask
            else:
                outcome, p_side, ask_px = "Down", dn_mid, dn_ask
            if p_side > self._prob_threshold:
                return None

        model_p = min(0.98, p_side + self._assumed_edge_pp)
        return OrderIntent(
            outcome=outcome,
            side="BUY",
            order_type="TAKER",
            limit_price=ask_px,
            requested_usd=self._requested_usd,
            model_prob=model_p,
            market_price=p_side,
            raw_edge=model_p - ask_px,
            reason=f"{self.name}:{self._mode}",
            features=dict(ctx.features),
        )


def _extract_market_probs(
    *,
    markets: list[dict[str, Any]],
    spot_rows: list[dict[str, Any]],
    poly_snaps_by_slug: dict[str, dict[str, list[dict[str, Any]]]],
    poly_deltas_by_slug: dict[str, dict[str, list[dict[str, Any]]]],
    horizon_s: float,
    spot_ts: list[int] | None = None,
    book_index: dict[str, dict[str, tuple[list[dict[str, Any]], list[int], list[dict[str, Any]], list[int]]]] | None = None,
) -> dict[str, float]:
    s_ts = spot_ts if spot_ts is not None else [int(r["recv_ts_ns"]) for r in spot_rows]
    b_idx = book_index if book_index is not None else _build_slug_book_index(poly_snaps_by_slug, poly_deltas_by_slug)
    m_probs: dict[str, float] = {}
    for m in markets:
        slug = m["slug"]
        dec_ts = int(m["end_ts_ns"]) - int(horizon_s * 1_000_000_000)
        s_end = bisect.bisect_right(s_ts, dec_ts)
        if s_end == 0:
            continue
        slug_idx = b_idx.get(slug)
        if slug_idx is None:
            continue
        up_rows, up_ts, up_d, up_d_ts = slug_idx["Up"]
        dn_rows, dn_ts, dn_d, dn_d_ts = slug_idx["Down"]
        up_v = reconstruct_book_asof(
            snaps=up_rows,
            snap_ts=up_ts,
            deltas=up_d,
            delta_ts=up_d_ts,
            target_ts_ns=dec_ts,
        )
        dn_v = reconstruct_book_asof(
            snaps=dn_rows,
            snap_ts=dn_ts,
            deltas=dn_d,
            delta_ts=dn_d_ts,
            target_ts_ns=dec_ts,
        )
        if up_v.synced and dn_v.synced and up_v.mid_price is not None and dn_v.mid_price is not None:
            up_row = find_asof_row(up_rows, up_ts, dec_ts)
            feats = extract_pit_features_asof(
                decision_ts_ns=dec_ts,
                spot_rows=spot_rows[max(0, s_end - 120) : s_end],
                poly_up_books=[up_row] if up_row is not None else [],
                poly_trades=[],
                binance_trades=[],
            )
            if feats["spot_price"] is not None:
                m_probs[slug] = float(up_v.mid_price)
    return m_probs


def _slice_bt_for_horizon(
    markets: list[dict[str, Any]],
    binance_trades: list[dict[str, Any]],
    bt_ts: list[int],
    horizon_s: float,
) -> list[dict[str, Any]]:
    if not markets or not binance_trades:
        return []
    off_ns = int(horizon_s * 1_000_000_000)
    intervals = sorted((int(m["end_ts_ns"]) - off_ns - 35_000_000_000, int(m["end_ts_ns"]) - off_ns) for m in markets)
    merged: list[tuple[int, int]] = []
    for lo, hi in intervals:
        if not merged or lo > merged[-1][1]:
            merged.append((lo, hi))
        else:
            merged[-1] = (merged[-1][0], max(merged[-1][1], hi))
    sliced: list[dict[str, Any]] = []
    for lo, hi in merged:
        i0 = bisect.bisect_left(bt_ts, lo)
        i1 = bisect.bisect_right(bt_ts, hi)
        if i1 > i0:
            sliced.extend(binance_trades[i0:i1])
    return sliced


def run_r3_study(
    metadata_db: Path = Path("data/metadata.sqlite"),
    raw_dir: Path = Path("data/raw"),
    cache_dir: Path = Path("research_out/cache"),
    out_dir: Path = Path("research_out"),
    freeze_ts_ns: int = DEFAULT_FREEZE_TS_NS,
    horizons_s: Sequence[float] = R3_HORIZONS_S,
    probe_size_usd: float = 50.0,
    end_ts_ns: int | None = None,
) -> dict[str, Any]:
    """Run Phase 2 R3 calibration & favorite-longshot bias study with holdout_unlock=False."""
    metadata_db = Path(metadata_db)
    raw_dir = Path(raw_dir)
    cache_dir = Path(cache_dir)
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    effective_end = freeze_ts_ns if end_ts_ns is None else int(end_ts_ns)
    if freeze_ts_ns > DEFAULT_FREEZE_TS_NS or effective_end > freeze_ts_ns:
        raise HoldoutAccessError(
            f"Refused end_ts_ns={effective_end} > freeze_ts_ns={freeze_ts_ns} (DEFAULT_FREEZE_TS_NS={DEFAULT_FREEZE_TS_NS}); "
            "R3 enforces holdout_unlock=False on discovery data."
        )

    registry = ExperimentRegistry(out_dir / "experiments.sqlite")
    try:
        reader = PointInTimeReader(
            raw_dir=raw_dir,
            metadata_db_path=metadata_db,
            cache_dir=cache_dir,
            registry=registry,
            freeze_ts_ns=freeze_ts_ns,
        )
        fee_engine = TimeVersionedFeeEngine.from_sqlite(metadata_db)
        # Strictly enforce holdout_unlock=False; slice Binance trades only around simulated horizons (750s, 300s)
        bundle = load_study_bundle(
            reader,
            end_ts_ns=effective_end,
            caller="run_r3",
            trade_intervals_offsets_s=((785.0, 745.0), (335.0, 295.0)),
        )
        meta = bundle["meta"]
        spot_rows = bundle["spot_rows"]
        bt_rows = bundle["bt_rows"]
        poly_snaps_by_slug = bundle["poly_snaps_by_slug"]
        poly_deltas_by_slug = bundle["poly_deltas_by_slug"]
        up_books_by_slug = bundle["up_books_by_slug"]
        down_books_by_slug = bundle["down_books_by_slug"]
        poly_trades_by_slug = bundle["poly_trades_by_slug"]

        spot_ts = [int(r["recv_ts_ns"]) for r in spot_rows]
        bt_ts = [int(r["recv_ts_ns"]) for r in bt_rows]
        book_index = _build_slug_book_index(poly_snaps_by_slug, poly_deltas_by_slug)

        clob_rtts = sorted(
            float(p["rtt_ms"])
            for p in meta["latency_probes"]
            if p["target"] == "polymarket_clob" and p.get("rtt_ms") is not None
        )
        rtt_p50 = float(np.percentile(clob_rtts, 50)) if clob_rtts else 65.0
        rtt_p95 = float(np.percentile(clob_rtts, 95)) if clob_rtts else 115.0

        # Pre-register ALL R3 hypotheses BEFORE running any experiment
        hyp_specs = [
            (
                "R3-CAL",
                "R3 Implied Probability Calibration & Reliability",
                "R3",
                "Multi-horizon calibration reliability diagram, Wilson 95% CIs, ECE, slope/intercept, and clustered metrics",
                False,
            ),
            (
                "R3-FAV-T300",
                "R3 Favorite Executable Taker (p >= 0.55, T=300s)",
                "R3",
                "Buy favorite outcome via walk_book_taker at T=300s when implied mid >= 0.55",
                False,
            ),
            (
                "R3-LONG-T300",
                "R3 Longshot Executable Taker (p <= 0.45, T=300s)",
                "R3",
                "Buy longshot outcome via walk_book_taker at T=300s when implied mid <= 0.45",
                False,
            ),
            (
                "R3-FAV-EXT-T300",
                "R3 Extreme Favorite Taker (p >= 0.70, T=300s)",
                "R3",
                "Buy strong favorite outcome via walk_book_taker at T=300s when implied mid >= 0.70",
                False,
            ),
            (
                "R3-LONG-EXT-T300",
                "R3 Extreme Longshot Taker (p <= 0.30, T=300s)",
                "R3",
                "Buy strong longshot outcome via walk_book_taker at T=300s when implied mid <= 0.30",
                False,
            ),
            (
                "R3-FAV-T750",
                "R3 Early Favorite Taker (p >= 0.55, T=750s)",
                "R3",
                "Buy favorite outcome via walk_book_taker at T=750s when implied mid >= 0.55",
                False,
            ),
            (
                "R3-LONG-T750",
                "R3 Early Longshot Taker (p <= 0.45, T=750s)",
                "R3",
                "Buy longshot outcome via walk_book_taker at T=750s when implied mid <= 0.45",
                False,
            ),
        ]
        for hid, title, mod, desc, is_p in hyp_specs:
            registry.register_hypothesis(
                hypothesis_id=hid,
                title=title,
                module=mod,
                description=desc,
                is_primary=is_p,
            )

        n_total = len(meta["markets"])
        excl_by_horizon: dict[float, Any] = {}
        calibration_by_horizon: dict[str, Any] = {}

        pooled_up_p: list[float] = []
        pooled_up_y: list[int] = []
        pooled_up_c: list[str] = []
        pooled_side_p: list[float] = []
        pooled_side_y: list[int] = []
        pooled_side_c: list[str] = []
        pooled_side_recs: list[dict[str, Any]] = []
        pooled_fav_recs: list[dict[str, Any]] = []
        pooled_long_recs: list[dict[str, Any]] = []

        for h in horizons_s:
            h_f = float(h)
            excl = reader.evaluate_exclusions(
                markets=meta["markets"],
                gaps=meta["gaps"],
                clock_drifts=meta["clock_drift"],
                books_by_slug=up_books_by_slug,
                down_books_by_slug=down_books_by_slug,
                decision_offset_from_end_s=h_f,
            )
            excl_by_horizon[h_f] = excl
            n_data_invalid, n_untradable_excl = _classify_exclusion_report(excl)
            h_eval = evaluate_calibration_and_flb_at_horizon(
                markets=excl.included_markets,
                poly_snaps_by_slug=poly_snaps_by_slug,
                fee_engine=fee_engine,
                horizon_s=h_f,
                bucket_edges=CALIBRATION_BUCKET_EDGES,
                probe_size_usd=probe_size_usd,
                poly_deltas_by_slug=poly_deltas_by_slug,
                book_index=book_index,
            )
            raw = h_eval.pop("_raw")
            h_eval["n_markets_total"] = n_total
            h_eval["n_markets_included"] = len(excl.included_markets)
            h_eval["n_markets_excluded"] = len(excl.excluded_markets)
            h_eval["n_data_invalid"] = n_data_invalid + int(h_eval.get("n_data_invalid_inline", 0))
            h_eval["n_untradable_one_sided"] = n_untradable_excl + int(h_eval.get("n_untradable_one_sided", 0))
            h_eval["exclusion_counts"] = excl.counts_by_reason
            calibration_by_horizon[f"{int(h_f)}s"] = h_eval

            pooled_up_p.extend(raw["up_probs"])
            pooled_up_y.extend(raw["up_outcomes"])
            pooled_up_c.extend(raw["up_clusters"])
            pooled_side_p.extend(raw["side_probs"])
            pooled_side_y.extend(raw["side_outcomes"])
            pooled_side_c.extend(raw["side_clusters"])
            pooled_side_recs.extend(raw["side_records"])
            pooled_fav_recs.extend(raw["fav_records"])
            pooled_long_recs.extend(raw["long_records"])

        pooled_n_eff = len(set(pooled_up_c))
        pooled_cal = compute_calibration_buckets(
            pooled_up_p,
            pooled_up_y,
            bucket_edges=CALIBRATION_BUCKET_EDGES,
            cluster_ids=pooled_up_c,
        )
        pooled_folded_cal = compute_calibration_buckets(
            pooled_side_p,
            pooled_side_y,
            bucket_edges=CALIBRATION_BUCKET_EDGES,
            cluster_ids=pooled_side_c,
        )
        pooled_fav = _summarize_taker_records(pooled_fav_recs, n_eff=pooled_n_eff)
        pooled_long = _summarize_taker_records(pooled_long_recs, n_eff=pooled_n_eff)
        pooled_exec_buckets = _summarize_executable_buckets(
            pooled_side_recs,
            bucket_edges=CALIBRATION_BUCKET_EDGES,
        )

        # Ensure T=300s and T=750s exclusions exist for registered executable simulations
        for req_h in (300.0, 750.0):
            if req_h not in excl_by_horizon:
                excl_by_horizon[req_h] = reader.evaluate_exclusions(
                    markets=meta["markets"],
                    gaps=meta["gaps"],
                    clock_drifts=meta["clock_drift"],
                    books_by_slug=up_books_by_slug,
                    down_books_by_slug=down_books_by_slug,
                    decision_offset_from_end_s=req_h,
                )

        runner = ExperimentRunner(registry=registry, max_trials_per_run=25)
        risk_cfg = RiskConfig()

        m_probs_300 = _extract_market_probs(
            markets=excl_by_horizon[300.0].included_markets,
            spot_rows=spot_rows,
            poly_snaps_by_slug=poly_snaps_by_slug,
            poly_deltas_by_slug=poly_deltas_by_slug,
            horizon_s=300.0,
            spot_ts=spot_ts,
            book_index=book_index,
        )
        m_probs_750 = _extract_market_probs(
            markets=excl_by_horizon[750.0].included_markets,
            spot_rows=spot_rows,
            poly_snaps_by_slug=poly_snaps_by_slug,
            poly_deltas_by_slug=poly_deltas_by_slug,
            horizon_s=750.0,
            spot_ts=spot_ts,
            book_index=book_index,
        )

        exp_runs: list[tuple[str, Strategy, float, dict[str, float]]] = [
            ("R3-CAL", Always50Strategy(), 300.0, m_probs_300),
            (
                "R3-FAV-T300",
                FavoriteLongshotTakerStrategy(
                    name="R3-FAV-T300",
                    mode="favorite",
                    prob_threshold=0.55,
                    requested_usd=probe_size_usd,
                ),
                300.0,
                m_probs_300,
            ),
            (
                "R3-LONG-T300",
                FavoriteLongshotTakerStrategy(
                    name="R3-LONG-T300",
                    mode="longshot",
                    prob_threshold=0.45,
                    requested_usd=probe_size_usd,
                ),
                300.0,
                m_probs_300,
            ),
            (
                "R3-FAV-EXT-T300",
                FavoriteLongshotTakerStrategy(
                    name="R3-FAV-EXT-T300",
                    mode="favorite",
                    prob_threshold=0.70,
                    requested_usd=probe_size_usd,
                ),
                300.0,
                m_probs_300,
            ),
            (
                "R3-LONG-EXT-T300",
                FavoriteLongshotTakerStrategy(
                    name="R3-LONG-EXT-T300",
                    mode="longshot",
                    prob_threshold=0.30,
                    requested_usd=probe_size_usd,
                ),
                300.0,
                m_probs_300,
            ),
            (
                "R3-FAV-T750",
                FavoriteLongshotTakerStrategy(
                    name="R3-FAV-T750",
                    mode="favorite",
                    prob_threshold=0.55,
                    requested_usd=probe_size_usd,
                ),
                750.0,
                m_probs_750,
            ),
            (
                "R3-LONG-T750",
                FavoriteLongshotTakerStrategy(
                    name="R3-LONG-T750",
                    mode="longshot",
                    prob_threshold=0.45,
                    requested_usd=probe_size_usd,
                ),
                750.0,
                m_probs_750,
            ),
        ]

        bt_by_h: dict[float, list[dict[str, Any]]] = {}
        n_exploratory_tests = len(exp_runs) + len(horizons_s)
        strategy_results: dict[str, Any] = {}
        for hid, strat, h_s, m_map in exp_runs:
            excl_h = excl_by_horizon[h_s]
            inc_h = excl_h.included_markets
            if h_s not in bt_by_h:
                bt_by_h[h_s] = _slice_bt_for_horizon(inc_h, bt_rows, bt_ts, h_s)
            out = runner.run_experiment(
                hypothesis_id=hid,
                strategy=strat,
                markets=inc_h,
                n_markets_total=n_total,
                n_markets_excluded=len(excl_h.excluded_markets),
                spot_rows=spot_rows,
                poly_snaps_by_slug=poly_snaps_by_slug,
                poly_deltas_by_slug=poly_deltas_by_slug,
                poly_trades_by_slug=poly_trades_by_slug,
                binance_trades=bt_by_h[h_s],
                fee_engine=fee_engine,
                risk_config=risk_cfg,
                sim_config=SimulationConfig(decision_offset_from_end_s=h_s, latency_ms=rtt_p50),
                forecast_probs_by_slug=m_map,
                market_probs_by_slug=m_map,
                data_window_hash=stable_hash([m["slug"] for m in inc_h]),
            )
            metrics = dict(out["metrics"])
            metrics["experiment_id"] = out["experiment_id"]
            metrics["regime_slices"] = stratify_amendment1_regimes(out["decisions"])
            metrics["exploratory_only"] = True
            dm_p = float(metrics.get("dm_brier", {}).get("p_value", 1.0))
            metrics["bonferroni_p_value"] = round(min(1.0, dm_p * n_exploratory_tests), 4)
            strategy_results[hid] = metrics

        summary = {
            "generated_utc": dt.datetime.now(dt.UTC).isoformat(),
            "git_commit": get_git_commit(),
            "freeze_ts_ns": freeze_ts_ns,
            "effective_end_ts_ns": effective_end,
            "holdout_unlock": False,
            "bucket_edges": list(CALIBRATION_BUCKET_EDGES),
            "horizons_s": [float(h) for h in horizons_s],
            "n_markets_total": n_total,
            "rtt_p50_ms": round(rtt_p50, 2),
            "rtt_p95_ms": round(rtt_p95, 2),
            "global_trials": registry.get_trial_count(),
            "n_exploratory_tests": n_exploratory_tests,
            "n_eff": pooled_n_eff,
            "n_req_2pp": required_sample_size_binary(0.02),
            "is_underpowered": pooled_cal["is_underpowered"],
            "power_label": pooled_cal["power_label"],
            "promotion_eligible": False,
            "calibration_by_horizon": calibration_by_horizon,
            "pooled_clustered_calibration": pooled_cal,
            "pooled_folded_side_calibration": pooled_folded_cal,
            "pooled_favorite_vs_longshot": {
                "favorite": pooled_fav,
                "longshot": pooled_long,
                "fav_minus_long_roi_pp": round(pooled_fav["net_roi"] - pooled_long["net_roi"], 5),
                "executable_buckets": pooled_exec_buckets,
            },
            "strategy_results": strategy_results,
        }
        (out_dir / "r3_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
        return summary
    finally:
        registry.close()


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for Phase 2 R3 calibration and favorite-longshot bias study."""
    parser = argparse.ArgumentParser(description="Run Phase 2 R3 Calibration & Favorite-Longshot study.")
    parser.add_argument("--metadata-db", type=Path, default=Path("data/metadata.sqlite"))
    parser.add_argument("--raw-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--cache-dir", type=Path, default=Path("research_out/cache"))
    parser.add_argument("--out-dir", type=Path, default=Path("research_out"))
    parser.add_argument("--freeze-ts-ns", type=int, default=DEFAULT_FREEZE_TS_NS)
    parser.add_argument("--end-ts-ns", type=int, default=None)
    parser.add_argument("--probe-size-usd", type=float, default=50.0)
    args = parser.parse_args(list(argv) if argv is not None else None)

    summary = run_r3_study(
        metadata_db=args.metadata_db,
        raw_dir=args.raw_dir,
        cache_dir=args.cache_dir,
        out_dir=args.out_dir,
        freeze_ts_ns=args.freeze_ts_ns,
        probe_size_usd=args.probe_size_usd,
        end_ts_ns=args.end_ts_ns,
    )
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
