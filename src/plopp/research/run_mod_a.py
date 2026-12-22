"""Research Module A: Spot-to-Polymarket Latency & Lead-Lag Cross-Correlation."""

from __future__ import annotations

import argparse
import datetime as dt
import itertools
import json
import math
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl

from plopp.orderbook import L2OrderBook
from plopp.research.fees import TimeVersionedFeeEngine
from plopp.research.pit_reader import (
    DEFAULT_FREEZE_TS_NS,
    ColumnarDeltaList,
    HoldoutAccessError,
    PointInTimeReader,
    load_study_bundle,
)
from plopp.research.registry import ExperimentRegistry, get_git_commit, stable_hash
from plopp.research.stats import required_sample_size_binary, student_t_two_sided_p

HYPOTHESIS_ID = "MOD-A-LEADLAG"
LEAD_LAG_MS: tuple[int, ...] = (-500, -250, -100, -50, -25, 0, 25, 50, 100, 250, 500, 1000, 2000)
RETAIL_VPS_RTT_BENCHMARKS_MS: tuple[float, ...] = (10.0, 25.0, 50.0)
ORDER_REACTION_BUDGET_MS = 50.0
IMPULSE_HORIZONS_MS: tuple[int, ...] = (0, 25, 50, 100, 250, 500, 1000, 2000)
POWER_LABEL_UNDERPOWERED = "UNDERPOWERED (PILOT - insufficient sample)"
POWER_LABEL_POWERED = "POWERED"


def compute_effective_sample_size(markets: Sequence[dict[str, Any]]) -> int:
    """Count non-overlapping time-block clusters per preregistration Section 2."""
    intervals: list[tuple[int, int]] = []
    for m in markets:
        s = m.get("start_ts_ns")
        e = m.get("end_ts_ns")
        if s is None or e is None:
            continue
        s_i, e_i = int(s), int(e)
        if e_i <= s_i:
            e_i = s_i + 1
        intervals.append((s_i, e_i))
    if not intervals:
        return 0
    intervals.sort()
    clusters = 0
    cur_end = -1
    for lo, hi in intervals:
        if clusters == 0 or lo >= cur_end:
            clusters += 1
            cur_end = hi
        else:
            cur_end = max(cur_end, hi)
    return clusters


def _cluster_mean_test(values: Sequence[float], cluster_ids: Sequence[Any]) -> dict[str, Any]:
    """Cameron-Miller cluster-robust mean, SE, and two-sided t-test against 0."""
    n = len(values)
    if n == 0:
        return {"mean": None, "se": None, "t_stat": 0.0, "p_value": 1.0, "n_clusters": 0}
    arr = np.asarray(values, dtype=float)
    mean_v = float(np.mean(arr))
    sums: dict[Any, float] = {}
    for cid, v in zip(cluster_ids, arr - mean_v):
        sums[cid] = sums.get(cid, 0.0) + float(v)
    g = len(sums)
    if g < 2 or n < 2:
        return {
            "mean": round(mean_v, 6),
            "se": None,
            "t_stat": 0.0,
            "p_value": 1.0,
            "n_clusters": g,
        }
    sum_sq = sum(s * s for s in sums.values())
    var_mean = (g / (g - 1.0)) * (sum_sq / (n * n))
    se = math.sqrt(max(0.0, var_mean))
    if se < 1e-12:
        return {
            "mean": round(mean_v, 6),
            "se": 0.0,
            "t_stat": 0.0,
            "p_value": 1.0,
            "n_clusters": g,
        }
    t_stat = mean_v / se
    p_val = student_t_two_sided_p(abs(t_stat), g - 1)
    return {
        "mean": round(mean_v, 6),
        "se": round(se, 6),
        "t_stat": round(t_stat, 4),
        "p_value": round(p_val, 5),
        "n_clusters": g,
    }


def _extract_snap_mid_spread(row: dict[str, Any]) -> tuple[float | None, float | None]:
    """Extract valid two-sided mid and spread from a Polymarket snapshot or BBA row."""
    bb_raw = row.get("best_bid")
    ba_raw = row.get("best_ask")
    if bb_raw is None or ba_raw is None:
        bids = row.get("bids") or []
        asks = row.get("asks") or []
        if bids and asks:
            bb_raw = max(float(x["price"]) for x in bids if float(x["size"]) > 0.0) if any(
                float(x["size"]) > 0.0 for x in bids
            ) else None
            ba_raw = min(float(x["price"]) for x in asks if float(x["size"]) > 0.0) if any(
                float(x["size"]) > 0.0 for x in asks
            ) else None
    if bb_raw is None or ba_raw is None:
        return None, None
    bb, ba = float(bb_raw), float(ba_raw)
    if not (math.isfinite(bb) and math.isfinite(ba)) or bb <= 0.0 or ba >= 1.0 or bb >= ba:
        return None, None
    return 0.5 * (bb + ba), ba - bb


def _build_poly_mid_series(
    *,
    snaps: Sequence[dict[str, Any]],
    deltas: Sequence[dict[str, Any]] | None,
    bba_rows: Sequence[dict[str, Any]] | None,
    end_ts_ns: int,
) -> tuple[np.ndarray, np.ndarray, list[float]]:
    """Build strictly causal (recv_ts_ns, mid_price) series and spreads using recv_ts_ns <= end_ts_ns."""
    ts_list: list[int] = []
    mid_list: list[float] = []
    spreads: list[float] = []

    snap_events: list[dict[str, Any]] = [
        r for r in snaps if int(r["recv_ts_ns"]) <= end_ts_ns
    ]
    snap_events.sort(key=lambda r: int(r["recv_ts_ns"]))

    has_deltas = deltas is not None and len(deltas) > 0
    if has_deltas and snap_events:
        # Interleave snapshots and deltas in strict recv_ts_ns order
        delta_items: list[tuple[int, int | None, str, float, float]] = []
        if isinstance(deltas, ColumnarDeltaList):
            ts_arr = deltas._ts_ns
            n_d = len(ts_arr)
            cut = int(np.searchsorted(ts_arr, end_ts_ns, side="right"))
            for i in range(min(n_d, cut)):
                ex_v = (
                    int(deltas._ex_ms[i])
                    if deltas._ex_ms is not None
                    and (deltas._ex_valid is None or bool(deltas._ex_valid[i]))
                    else None
                )
                s_str = (
                    ("SELL" if int(deltas._side_codes[i]) == 1 else "BUY")
                    if deltas._side_codes is not None
                    else (deltas._side_extra[i] if deltas._side_extra is not None else "")
                )
                delta_items.append(
                    (int(ts_arr[i]), ex_v, s_str, float(deltas._price[i]), float(deltas._size[i]))
                )
        else:
            assert deltas is not None
            for d in deltas:
                dts = int(d["recv_ts_ns"])
                if dts > end_ts_ns:
                    continue
                dex = int(d["exchange_ts_ms"]) if d.get("exchange_ts_ms") is not None else None
                delta_items.append(
                    (dts, dex, str(d.get("side", "")), float(d["price"]), float(d["size"]))
                )
        delta_items.sort(key=lambda x: x[0])

        l2 = L2OrderBook()
        snap_idx = 0
        delta_idx = 0
        snap_ex_ms: int | None = None
        synced = False
        while snap_idx < len(snap_events) or delta_idx < len(delta_items):
            take_snap = delta_idx >= len(delta_items) or (
                snap_idx < len(snap_events)
                and int(snap_events[snap_idx]["recv_ts_ns"]) <= delta_items[delta_idx][0]
            )
            if take_snap:
                sr = snap_events[snap_idx]
                snap_idx += 1
                s_ts = int(sr["recv_ts_ns"])
                s_ex = sr.get("exchange_ts_ms")
                snap_ex_ms = int(s_ex) if s_ex is not None else None
                init_bids = ((float(x["price"]), float(x["size"])) for x in (sr.get("bids") or []))
                init_asks = ((float(x["price"]), float(x["size"])) for x in (sr.get("asks") or []))
                l2.apply_snapshot(init_bids, init_asks)
                synced = True
                mid = l2.mid_price()
                spr = l2.spread()
                bb_v, ba_v = l2.best_bid(), l2.best_ask()
                if (
                    mid is not None
                    and spr is not None
                    and bb_v is not None
                    and ba_v is not None
                    and 0.0 < bb_v < ba_v < 1.0
                ):
                    ts_list.append(s_ts)
                    mid_list.append(mid)
                    spreads.append(spr)
            else:
                dts, dex, side_str, px, sz = delta_items[delta_idx]
                delta_idx += 1
                if not synced:
                    continue
                if snap_ex_ms is not None and dex is not None and dex < snap_ex_ms:
                    continue
                if side_str.upper() not in ("BUY", "BID", "BIDS", "SELL", "ASK", "ASKS"):
                    continue
                l2.apply_level(side_str, px, sz)
                mid = l2.mid_price()
                spr = l2.spread()
                bb_v, ba_v = l2.best_bid(), l2.best_ask()
                if (
                    mid is not None
                    and spr is not None
                    and bb_v is not None
                    and ba_v is not None
                    and 0.0 < bb_v < ba_v < 1.0
                ):
                    ts_list.append(dts)
                    mid_list.append(mid)
                    spreads.append(spr)
    else:
        events: list[tuple[int, float, float]] = []
        for sr in snap_events:
            mid, spr = _extract_snap_mid_spread(sr)
            if mid is not None and spr is not None:
                events.append((int(sr["recv_ts_ns"]), mid, spr))
        if bba_rows:
            for br in bba_rows:
                bts = int(br["recv_ts_ns"])
                if bts > end_ts_ns:
                    continue
                mid, spr = _extract_snap_mid_spread(br)
                if mid is not None and spr is not None:
                    events.append((bts, mid, spr))
        events.sort(key=lambda x: x[0])
        for ts_v, mid_v, spr_v in events:
            ts_list.append(ts_v)
            mid_list.append(mid_v)
            spreads.append(spr_v)

    if not ts_list:
        return np.empty(0, dtype=np.int64), np.empty(0, dtype=np.float64), []

    # Collapse identical timestamps keeping the last state observed at recv_ts_ns
    dedup_ts: list[int] = []
    dedup_mid: list[float] = []
    for t_v, m_v in zip(ts_list, mid_list):
        if dedup_ts and dedup_ts[-1] == t_v:
            dedup_mid[-1] = m_v
        else:
            dedup_ts.append(t_v)
            dedup_mid.append(m_v)

    return np.asarray(dedup_ts, dtype=np.int64), np.asarray(dedup_mid, dtype=np.float64), spreads


def _sample_causal_series(
    src_ts_ns: np.ndarray,
    src_vals: np.ndarray,
    grid_ts_ns: np.ndarray,
) -> np.ndarray | None:
    """Previous-tick causal lookup (strictly recv_ts_ns <= grid_ts_ns) on a uniform grid."""
    if len(src_ts_ns) == 0 or len(grid_ts_ns) == 0:
        return None
    idx = np.searchsorted(src_ts_ns, grid_ts_ns, side="right") - 1
    valid = idx >= 0
    if not bool(np.any(valid)):
        return None
    first_valid = int(np.argmax(valid))
    if first_valid > 0:
        idx[:first_valid] = idx[first_valid]
    return src_vals[idx]


def _ccf_across_lags(
    *,
    market_series: list[tuple[str, int, int, np.ndarray, np.ndarray]],
    src_ts_ns: np.ndarray,
    src_prices: np.ndarray,
    lags_ms: Sequence[int],
    grid_step_ms: int,
    return_window_ms: int,
    cluster_by_slug: dict[str, int],
) -> tuple[list[dict[str, Any]], int | None, float]:
    """Compute pooled & cluster-robust cross-correlation across lags using causal grids."""
    step_ns = int(grid_step_ms) * 1_000_000
    w_steps = max(1, round(return_window_ms / grid_step_ms))
    min_lag_ms = min(lags_ms)
    max_lag_ms = max(lags_ms)
    left_pad_steps = w_steps + max(0, math.ceil(-min_lag_ms / grid_step_ms))
    right_pad_steps = max(0, math.ceil(max_lag_ms / grid_step_ms))

    lag_steps = {int(lag): round(lag / grid_step_ms) for lag in lags_ms}
    pooled: dict[int, list[float]] = {
        int(lag): [0.0, 0.0, 0.0, 0.0, 0.0, 0.0] for lag in lags_ms
    }  # n, sx, sy, sxx, syy, sxy
    cluster_corrs: dict[int, dict[int, list[float]]] = {int(lag): {} for lag in lags_ms}

    for slug, w_start, w_end, p_ts, p_mids in market_series:
        if len(p_ts) < 2:
            continue
        first_valid_ns = max(w_start, int(src_ts_ns[0]), int(p_ts[0]))
        if w_end - first_valid_ns < (left_pad_steps + right_pad_steps + 4) * step_ns:
            continue
        grid_ts = np.arange(first_valid_ns, w_end + 1, step_ns, dtype=np.int64)
        n_grid = len(grid_ts)
        if n_grid <= left_pad_steps + right_pad_steps + 2:
            continue

        s_grid = _sample_causal_series(src_ts_ns, src_prices, grid_ts)
        p_grid = _sample_causal_series(p_ts, p_mids, grid_ts)
        if s_grid is None or p_grid is None:
            continue

        with np.errstate(divide="ignore", invalid="ignore"):
            s_ret = np.log(np.where(s_grid[w_steps:] > 0.0, s_grid[w_steps:], np.nan) / np.where(s_grid[:-w_steps] > 0.0, s_grid[:-w_steps], np.nan))
        p_chg = p_grid[w_steps:] - p_grid[:-w_steps]

        i_lo = left_pad_steps - w_steps
        i_hi = len(s_ret) - right_pad_steps
        if i_hi <= i_lo + 1:
            continue

        x = s_ret[i_lo:i_hi]
        cid = cluster_by_slug[slug]

        for lag in lags_ms:
            lag_i = int(lag)
            k = lag_steps[lag_i]
            y = p_chg[i_lo + k : i_hi + k]
            mask = np.isfinite(x) & np.isfinite(y)
            cnt = int(np.sum(mask))
            if cnt < 3:
                continue
            xm = x[mask]
            ym = y[mask]
            sx = float(np.sum(xm))
            sy = float(np.sum(ym))
            sxx = float(np.dot(xm, xm))
            syy = float(np.dot(ym, ym))
            sxy = float(np.dot(xm, ym))

            acc = pooled[lag_i]
            acc[0] += cnt
            acc[1] += sx
            acc[2] += sy
            acc[3] += sxx
            acc[4] += syy
            acc[5] += sxy

            mx = sx / cnt
            my = sy / cnt
            vx = sxx - cnt * mx * mx
            vy = syy - cnt * my * my
            if vx > 1e-18 and vy > 1e-18:
                r_m = (sxy - cnt * mx * my) / math.sqrt(vx * vy)
                if math.isfinite(r_m):
                    cluster_corrs[lag_i].setdefault(cid, []).append(r_m)

    ccf_rows: list[dict[str, Any]] = []
    peak_lag_ms: int | None = None
    peak_corr = -1.0

    for lag in lags_ms:
        lag_i = int(lag)
        n_obs, sx, sy, sxx, syy, sxy = pooled[lag_i]
        corr = 0.0
        if n_obs >= 3:
            mx = sx / n_obs
            my = sy / n_obs
            vx = sxx - n_obs * mx * mx
            vy = syy - n_obs * my * my
            if vx > 1e-18 and vy > 1e-18:
                corr = (sxy - n_obs * mx * my) / math.sqrt(vx * vy)

        c_vals: list[float] = []
        c_ids: list[int] = []
        for cid, r_list in sorted(cluster_corrs[lag_i].items()):
            c_vals.append(float(sum(r_list) / len(r_list)))
            c_ids.append(cid)
        c_test = _cluster_mean_test(c_vals, c_ids)

        if corr > peak_corr and n_obs >= 3:
            peak_corr = corr
            peak_lag_ms = lag_i

        ccf_rows.append(
            {
                "lag_ms": lag_i,
                "pooled_corr": round(float(corr), 5),
                "n_grid_obs": int(n_obs),
                "cluster_mean_corr": c_test["mean"],
                "cluster_se": c_test["se"],
                "cluster_t_stat": c_test["t_stat"],
                "cluster_p_value": c_test["p_value"],
                "n_clusters": c_test["n_clusters"],
            }
        )

    return ccf_rows, peak_lag_ms, (0.0 if peak_lag_ms is None else float(peak_corr))


def _compute_impulse_response(
    *,
    market_series: list[tuple[str, int, int, np.ndarray, np.ndarray]],
    spot_ts_ns: np.ndarray,
    spot_prices: np.ndarray,
    cluster_by_slug: dict[str, int],
    return_window_ms: int = 250,
    min_spacing_ms: int = 2000,
) -> dict[str, Any]:
    """Measure Polymarket signed mid-price response following non-overlapping Binance spot jumps."""
    if len(spot_ts_ns) < 2 or not market_series:
        return {
            "n_impulses": 0,
            "impulse_threshold_bps": None,
            "mean_spot_impulse_bps": None,
            "total_poly_move_pp": None,
            "post_impulse_move_2000ms_pp": None,
            "impulse_halflife_ms": None,
            "beta_pp_per_10bps": None,
            "by_horizon_ms": {},
        }

    w_ns = int(return_window_ms) * 1_000_000
    spacing_ns = int(min_spacing_ms) * 1_000_000
    max_h_ns = max(IMPULSE_HORIZONS_MS) * 1_000_000

    # Estimate spot return scale strictly from windows covered by market_series
    sample_rets_bps: list[float] = []
    for _slug, w_start, w_end, _pt, _pm in market_series:
        i0 = int(np.searchsorted(spot_ts_ns, w_start, side="left"))
        i1 = int(np.searchsorted(spot_ts_ns, w_end, side="right"))
        if i1 - i0 < 4:
            continue
        sub_ts = spot_ts_ns[i0:i1]
        sub_px = spot_prices[i0:i1]
        step_ts = np.arange(int(sub_ts[0]) + w_ns, int(sub_ts[-1]), w_ns, dtype=np.int64)
        if len(step_ts) < 2:
            continue
        s_now = _sample_causal_series(sub_ts, sub_px, step_ts)
        s_prev = _sample_causal_series(sub_ts, sub_px, step_ts - w_ns)
        if s_now is not None and s_prev is not None:
            valid = (s_now > 0.0) & (s_prev > 0.0)
            rets = np.abs(np.log(s_now[valid] / s_prev[valid])) * 10_000.0
            sample_rets_bps.extend(float(r) for r in rets[rets > 0.0])

    if not sample_rets_bps:
        return {
            "n_impulses": 0,
            "impulse_threshold_bps": None,
            "mean_spot_impulse_bps": None,
            "total_poly_move_pp": None,
            "post_impulse_move_2000ms_pp": None,
            "impulse_halflife_ms": None,
            "beta_pp_per_10bps": None,
            "by_horizon_ms": {},
        }

    nonzero_arr = np.asarray(sample_rets_bps, dtype=float)
    thr_bps = max(2.0, float(np.percentile(nonzero_arr, 90)))

    signed_total: list[float] = []
    spot_mag_bps: list[float] = []
    beta_ratios: list[float] = []
    cids: list[int] = []
    post_by_h: dict[int, list[float]] = {h: [] for h in IMPULSE_HORIZONS_MS}
    cum_by_h: dict[int, list[float]] = {h: [] for h in IMPULSE_HORIZONS_MS}

    for slug, w_start, w_end, p_ts, p_mids in market_series:
        if len(p_ts) < 2:
            continue
        t_min = max(w_start + w_ns, int(spot_ts_ns[0]) + w_ns, int(p_ts[0]) + w_ns)
        t_max = w_end - max_h_ns
        if t_max <= t_min:
            continue
        i0 = int(np.searchsorted(spot_ts_ns, t_min, side="left"))
        i1 = int(np.searchsorted(spot_ts_ns, t_max, side="right"))
        last_imp_ts = -10**18
        cid = cluster_by_slug[slug]

        for idx in range(i0, i1):
            t0 = int(spot_ts_ns[idx])
            if t0 - last_imp_ts < spacing_ns:
                continue
            s_cur_px = float(spot_prices[idx])
            j_prev = int(np.searchsorted(spot_ts_ns, t0 - w_ns, side="right")) - 1
            if j_prev < 0:
                continue
            s_prev_px = float(spot_prices[j_prev])
            if s_cur_px <= 0.0 or s_prev_px <= 0.0:
                continue
            ret_bps = math.log(s_cur_px / s_prev_px) * 10_000.0
            if abs(ret_bps) < thr_bps - 1e-9:
                continue

            # Require Polymarket quote before impulse window and at t0
            p_base_idx = int(np.searchsorted(p_ts, t0 - w_ns, side="right")) - 1
            p_t0_idx = int(np.searchsorted(p_ts, t0, side="right")) - 1
            if p_base_idx < 0 or p_t0_idx < 0:
                continue
            p_base = float(p_mids[p_base_idx])
            p_t0 = float(p_mids[p_t0_idx])
            sgn = 1.0 if ret_bps > 0.0 else -1.0
            last_imp_ts = t0

            p_end_idx = int(np.searchsorted(p_ts, t0 + max_h_ns, side="right")) - 1
            p_end = float(p_mids[p_end_idx]) if p_end_idx >= 0 else p_t0

            tot_pp = sgn * (p_end - p_base)
            signed_total.append(tot_pp)
            spot_mag_bps.append(abs(ret_bps))
            beta_ratios.append((sgn * (p_end - p_base)) * (10.0 / abs(ret_bps)))
            cids.append(cid)

            for h_ms in IMPULSE_HORIZONS_MS:
                h_idx = int(np.searchsorted(p_ts, t0 + h_ms * 1_000_000, side="right")) - 1
                p_h = float(p_mids[h_idx]) if h_idx >= 0 else p_t0
                post_by_h[h_ms].append(sgn * (p_h - p_t0))
                cum_by_h[h_ms].append(sgn * (p_h - p_base))

    n_imp = len(signed_total)
    if n_imp == 0:
        return {
            "n_impulses": 0,
            "impulse_threshold_bps": round(thr_bps, 2),
            "mean_spot_impulse_bps": None,
            "total_poly_move_pp": None,
            "post_impulse_move_2000ms_pp": None,
            "impulse_halflife_ms": None,
            "beta_pp_per_10bps": None,
            "by_horizon_ms": {},
        }

    mean_tot = float(np.mean(signed_total))
    mean_post_2000 = float(np.mean(post_by_h[2000]))
    by_h: dict[str, Any] = {}
    halflife_ms: int | None = None
    target_post = 0.5 * mean_post_2000 if mean_post_2000 > 1e-6 else None
    for h_ms in IMPULSE_HORIZONS_MS:
        m_post = float(np.mean(post_by_h[h_ms]))
        m_cum = float(np.mean(cum_by_h[h_ms]))
        if target_post is not None and halflife_ms is None and h_ms > 0 and m_post >= target_post:
            halflife_ms = h_ms
        by_h[str(h_ms)] = {
            "post_impulse_move_pp": round(m_post, 5),
            "cumulative_move_pp": round(m_cum, 5),
        }

    tot_test = _cluster_mean_test(signed_total, cids)
    return {
        "n_impulses": n_imp,
        "impulse_threshold_bps": round(thr_bps, 2),
        "mean_spot_impulse_bps": round(float(np.mean(spot_mag_bps)), 2),
        "total_poly_move_pp": round(mean_tot, 5),
        "total_poly_move_cluster_p": tot_test["p_value"],
        "post_impulse_move_2000ms_pp": round(mean_post_2000, 5),
        "impulse_halflife_ms": halflife_ms,
        "beta_pp_per_10bps": round(float(np.mean(beta_ratios)), 5),
        "by_horizon_ms": by_h,
    }


def _interp_post_impulse_move(by_horizon_ms: dict[str, Any], target_ms: float) -> float:
    """Linearly interpolate expected already-repriced move (pp) at `target_ms` post-impulse."""
    if not by_horizon_ms:
        return 0.0
    pts = sorted((int(k), float(v["post_impulse_move_pp"])) for k, v in by_horizon_ms.items())
    if target_ms <= pts[0][0]:
        return pts[0][1]
    if target_ms >= pts[-1][0]:
        return pts[-1][1]
    for (t0, y0), (t1, y1) in itertools.pairwise(pts):
        if t0 <= target_ms <= t1:
            frac = (target_ms - t0) / max(1e-9, t1 - t0)
            return y0 + frac * (y1 - y0)
    return pts[-1][1]


def compute_lead_lag_ccf(
    *,
    markets: Sequence[dict[str, Any]],
    spot_ts_ns: np.ndarray,
    spot_prices: np.ndarray,
    poly_snaps_by_slug: dict[str, dict[str, list[dict[str, Any]]]],
    poly_deltas_by_slug: dict[str, dict[str, Sequence[dict[str, Any]]]] | None = None,
    poly_bba_by_slug: dict[str, list[dict[str, Any]]] | None = None,
    lags_ms: Sequence[int] = LEAD_LAG_MS,
    grid_step_ms: int = 25,
    return_window_ms: int = 250,
    rtt_p50_ms: float = 65.0,
    rtt_p95_ms: float = 115.0,
    rtt_source: str = "fallback_default",
    fee_engine: TimeVersionedFeeEngine | None = None,
    trade_ts_ns: np.ndarray | None = None,
    trade_prices: np.ndarray | None = None,
    end_ts_ns: int | None = None,
) -> dict[str, Any]:
    """Compute zero-lookahead spot-vs-Polymarket cross-correlation, impulse response, and exploitability."""
    cutoff_ns = int(end_ts_ns) if end_ts_ns is not None else None
    ordered_lags = sorted(int(lag) for lag in lags_ms)

    # Strict point-in-time cutoff on Binance streams
    if cutoff_ns is not None and len(spot_ts_ns) > 0:
        s_cut = int(np.searchsorted(spot_ts_ns, cutoff_ns, side="right"))
        s_ts = spot_ts_ns[:s_cut]
        s_px = spot_prices[:s_cut]
    else:
        s_ts = spot_ts_ns
        s_px = spot_prices

    if trade_ts_ns is not None and trade_prices is not None and len(trade_ts_ns) > 0:
        if cutoff_ns is not None:
            t_cut = int(np.searchsorted(trade_ts_ns, cutoff_ns, side="right"))
            t_ts = trade_ts_ns[:t_cut]
            t_px = trade_prices[:t_cut]
        else:
            t_ts = trade_ts_ns
            t_px = trade_prices
    else:
        t_ts = np.empty(0, dtype=np.int64)
        t_px = np.empty(0, dtype=np.float64)

    # Filter markets strictly <= cutoff_ns and assign non-overlapping time clusters
    eligible_markets = [
        m
        for m in markets
        if m.get("start_ts_ns") is not None
        and m.get("end_ts_ns") is not None
        and (cutoff_ns is None or int(m["end_ts_ns"]) <= cutoff_ns)
    ]
    eligible_markets.sort(key=lambda m: (int(m["start_ts_ns"]), int(m["end_ts_ns"])))

    cluster_by_slug: dict[str, int] = {}
    cur_cid = -1
    cur_end = -1
    for m in eligible_markets:
        s_ns, e_ns = int(m["start_ts_ns"]), int(m["end_ts_ns"])
        if cur_cid < 0 or s_ns >= cur_end:
            cur_cid += 1
            cur_end = e_ns
        else:
            cur_end = max(cur_end, e_ns)
        cluster_by_slug[str(m["slug"])] = cur_cid

    market_series: list[tuple[str, int, int, np.ndarray, np.ndarray]] = []
    all_spreads: list[float] = []
    fee_samples: list[float] = []

    for m in eligible_markets:
        slug = str(m["slug"])
        w_start = int(m["start_ts_ns"])
        w_end = int(m["end_ts_ns"])
        up_snaps = poly_snaps_by_slug.get(slug, {}).get("Up", [])
        up_deltas = (poly_deltas_by_slug or {}).get(slug, {}).get("Up")
        up_bba = (poly_bba_by_slug or {}).get(slug)
        p_ts, p_mids, spreads = _build_poly_mid_series(
            snaps=up_snaps,
            deltas=up_deltas,
            bba_rows=up_bba,
            end_ts_ns=min(w_end, cutoff_ns) if cutoff_ns is not None else w_end,
        )
        if len(p_ts) >= 2:
            market_series.append((slug, w_start, w_end, p_ts, p_mids))
            all_spreads.extend(spreads)
            if fee_engine is not None:
                sched = fee_engine.get_schedule_asof(w_start)
                mid_med = float(np.median(p_mids))
                fee_samples.append(
                    TimeVersionedFeeEngine.compute_fee_usd(
                        shares=1.0,
                        price=min(0.99, max(0.01, mid_med)),
                        is_maker=False,
                        schedule=sched,
                    )
                )

    n_eff = len({cluster_by_slug[s] for s, *_ in market_series})
    n_req_2pp = required_sample_size_binary(0.02)
    is_underpowered = n_eff < n_req_2pp
    power_label = POWER_LABEL_UNDERPOWERED if is_underpowered else POWER_LABEL_POWERED

    if len(s_ts) >= 2 and market_series:
        ccf_rows, peak_lag_ms, peak_corr = _ccf_across_lags(
            market_series=market_series,
            src_ts_ns=s_ts,
            src_prices=s_px,
            lags_ms=ordered_lags,
            grid_step_ms=grid_step_ms,
            return_window_ms=return_window_ms,
            cluster_by_slug=cluster_by_slug,
        )
    else:
        ccf_rows = [
            {
                "lag_ms": lag,
                "pooled_corr": 0.0,
                "n_grid_obs": 0,
                "cluster_mean_corr": None,
                "cluster_se": None,
                "cluster_t_stat": 0.0,
                "cluster_p_value": 1.0,
                "n_clusters": 0,
            }
            for lag in ordered_lags
        ]
        peak_lag_ms = None
        peak_corr = 0.0

    trade_ccf_rows: list[dict[str, Any]] | None = None
    trade_peak_lag_ms: int | None = None
    trade_peak_corr: float | None = None
    if len(t_ts) >= 2 and market_series:
        trade_ccf_rows, trade_peak_lag_ms, t_pk = _ccf_across_lags(
            market_series=market_series,
            src_ts_ns=t_ts,
            src_prices=t_px,
            lags_ms=ordered_lags,
            grid_step_ms=grid_step_ms,
            return_window_ms=return_window_ms,
            cluster_by_slug=cluster_by_slug,
        )
        trade_peak_corr = round(t_pk, 5)

    pos_rows = [r for r in ccf_rows if r["lag_ms"] > 0 and r["n_grid_obs"] > 0]
    if pos_rows:
        best_pos = max(pos_rows, key=lambda r: r["pooled_corr"])
        pos_peak_lag_ms: int | None = int(best_pos["lag_ms"])
        pos_peak_corr = float(best_pos["pooled_corr"])
    else:
        pos_peak_lag_ms = None
        pos_peak_corr = 0.0

    impulse = _compute_impulse_response(
        market_series=market_series,
        spot_ts_ns=s_ts,
        spot_prices=s_px,
        cluster_by_slug=cluster_by_slug,
        return_window_ms=return_window_ms,
    )

    med_spread_pp = float(np.median(all_spreads)) if all_spreads else 0.02
    med_fee_pp = (
        float(np.median(fee_samples))
        if fee_samples
        else TimeVersionedFeeEngine.compute_fee_usd(
            shares=1.0, price=0.50, is_maker=False, schedule=TimeVersionedFeeEngine([]).get_schedule_asof(0)
        )
    )
    est_roundtrip_cost_pp = 0.5 * med_spread_pp + med_fee_pp

    post_2000 = impulse["post_impulse_move_2000ms_pp"]
    by_h = impulse["by_horizon_ms"]

    def _eval_rtt(label: str, rtt_ms: float) -> dict[str, Any]:
        eff_budget = rtt_ms + ORDER_REACTION_BUDGET_MS
        lag_gt_rtt = peak_lag_ms is not None and peak_lag_ms > rtt_ms
        lag_gt_budget = peak_lag_ms is not None and peak_lag_ms > eff_budget
        if post_2000 is not None and by_h:
            repriced_at_rtt = _interp_post_impulse_move(by_h, rtt_ms)
            unrepriced_pp = max(0.0, float(post_2000) - repriced_at_rtt)
        else:
            unrepriced_pp = 0.0
        net_capture_pp = unrepriced_pp - est_roundtrip_cost_pp
        feasible = bool(lag_gt_budget and peak_corr > 0.0 and net_capture_pp > 0.0)
        return {
            "benchmark": label,
            "rtt_ms": round(float(rtt_ms), 2),
            "order_reaction_budget_ms": ORDER_REACTION_BUDGET_MS,
            "total_reaction_window_ms": round(eff_budget, 2),
            "lag_exceeds_rtt": lag_gt_rtt,
            "lag_exceeds_rtt_plus_budget": lag_gt_budget,
            "unrepriced_residual_pp": round(unrepriced_pp, 5),
            "est_taker_cost_pp": round(est_roundtrip_cost_pp, 5),
            "net_capture_after_cost_pp": round(net_capture_pp, 5),
            "structurally_feasible": feasible,
        }

    rtt_comparisons = {
        "measured_clob_p50": _eval_rtt("measured_clob_p50", rtt_p50_ms),
        "measured_clob_p95": _eval_rtt("measured_clob_p95", rtt_p95_ms),
        **{
            f"retail_vps_{int(b)}ms": _eval_rtt(f"retail_vps_{int(b)}ms", b)
            for b in RETAIL_VPS_RTT_BENCHMARKS_MS
        },
    }

    measured_p95_eval = rtt_comparisons["measured_clob_p95"]
    is_exploitable_non_colocated = bool(measured_p95_eval["structurally_feasible"])

    if peak_lag_ms is None or not market_series:
        verdict = (
            "Insufficient overlapping spot and Polymarket book updates to estimate lead-lag; "
            "latency arbitrage is NOT exploitable."
        )
    elif not is_exploitable_non_colocated:
        verdict = (
            f"NOT EXPLOITABLE for non-colocated execution: peak spot->Polymarket repricing lag "
            f"is {peak_lag_ms} ms (corr={peak_corr:.4f}) vs measured CLOB RTT p50={rtt_p50_ms:.1f} ms / "
            f"p95={rtt_p95_ms:.1f} ms (+{ORDER_REACTION_BUDGET_MS:.0f} ms reaction budget) and "
            f"estimated taker cost={est_roundtrip_cost_pp * 100:.2f} pp (net capture="
            f"{measured_p95_eval['net_capture_after_cost_pp'] * 100:+.2f} pp). "
            f"Sample status: {power_label} (N_eff={n_eff}/{n_req_2pp})."
        )
    else:
        verdict = (
            f"STRUCTURAL LEAD-LAG DETECTED in pilot sample (peak lag={peak_lag_ms} ms, corr={peak_corr:.4f} > "
            f"RTT p95+{ORDER_REACTION_BUDGET_MS:.0f}ms={rtt_p95_ms + ORDER_REACTION_BUDGET_MS:.1f} ms, "
            f"net residual capture={measured_p95_eval['net_capture_after_cost_pp'] * 100:+.2f} pp), "
            f"but exploratory-only and {power_label} (N_eff={n_eff}/{n_req_2pp})."
        )

    return {
        "n_markets_analyzed": len(market_series),
        "n_eff": n_eff,
        "n_req_2pp": n_req_2pp,
        "n_more_needed": max(0, n_req_2pp - n_eff),
        "is_underpowered": is_underpowered,
        "power_label": power_label,
        "promotion_eligible": False,
        "exploratory_only": True,
        "grid_step_ms": grid_step_ms,
        "return_window_ms": return_window_ms,
        "lags_ms": ordered_lags,
        "repricing_lag_ms": peak_lag_ms,
        "peak_corr": round(peak_corr, 5) if peak_lag_ms is not None else None,
        "positive_lag_peak_ms": pos_peak_lag_ms,
        "positive_lag_peak_corr": round(pos_peak_corr, 5) if pos_peak_lag_ms is not None else None,
        "ccf_by_lag_ms": ccf_rows,
        "trade_ccf_available": trade_ccf_rows is not None,
        "trade_repricing_lag_ms": trade_peak_lag_ms,
        "trade_peak_corr": trade_peak_corr,
        "trade_ccf_by_lag_ms": trade_ccf_rows,
        "impulse_response": impulse,
        "median_spread_pp": round(med_spread_pp, 5),
        "median_taker_fee_pp": round(med_fee_pp, 5),
        "est_taker_cost_pp": round(est_roundtrip_cost_pp, 5),
        "rtt_source": rtt_source,
        "rtt_p50_ms": round(rtt_p50_ms, 2),
        "rtt_p95_ms": round(rtt_p95_ms, 2),
        "retail_vps_benchmarks_ms": list(RETAIL_VPS_RTT_BENCHMARKS_MS),
        "rtt_comparison": rtt_comparisons,
        "is_exploitable_non_colocated": is_exploitable_non_colocated,
        "verdict": verdict,
    }


def _load_spot_and_trade_arrays(
    reader: PointInTimeReader,
    *,
    spot_rows: list[dict[str, Any]],
    markets: list[dict[str, Any]],
    end_ts_ns: int,
    caller: str,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    if spot_rows:
        s_ts = np.asarray([int(r["recv_ts_ns"]) for r in spot_rows], dtype=np.int64)
        s_px = np.asarray(
            [float(r["mid_price"]) if r.get("mid_price") is not None else float("nan") for r in spot_rows],
            dtype=np.float64,
        )
        valid_s = np.isfinite(s_px) & (s_px > 0.0)
        s_ts = s_ts[valid_s]
        s_px = s_px[valid_s]
    else:
        s_ts = np.empty(0, dtype=np.int64)
        s_px = np.empty(0, dtype=np.float64)

    if markets:
        min_start = min(int(m["start_ts_ns"]) for m in markets)
        max_end = min(end_ts_ns, max(int(m["end_ts_ns"]) for m in markets))
        df_tr = reader.load_table(
            source="binance",
            table="binance_trades",
            start_ts_ns=min_start if min_start <= max_end else end_ts_ns,
            end_ts_ns=max_end if min_start <= max_end else end_ts_ns,
            caller=caller,
            columns=["recv_ts_ns", "price"],
            filter_expr=None if min_start <= max_end else pl.lit(False),
        )
    else:
        df_tr = pl.DataFrame()

    if df_tr.height > 0 and "price" in df_tr.columns:
        t_ts = df_tr["recv_ts_ns"].to_numpy().astype(np.int64, copy=False)
        t_px = df_tr["price"].to_numpy().astype(np.float64, copy=False)
        valid_t = np.isfinite(t_px) & (t_px > 0.0)
        t_ts = t_ts[valid_t]
        t_px = t_px[valid_t]
    else:
        t_ts = np.empty(0, dtype=np.int64)
        t_px = np.empty(0, dtype=np.float64)

    return s_ts, s_px, t_ts, t_px


def _load_bba_by_slug(
    reader: PointInTimeReader,
    *,
    known_slugs: list[str],
    end_ts_ns: int,
    caller: str,
) -> dict[str, list[dict[str, Any]]]:
    if not known_slugs:
        return {}
    df_bba = reader.load_table(
        source="polymarket",
        table="polymarket_best_bid_ask",
        end_ts_ns=end_ts_ns,
        caller=caller,
        columns=["recv_ts_ns", "market_slug", "outcome", "best_bid", "best_ask", "spread"],
        filter_expr=pl.col("market_slug").is_in(known_slugs) & (pl.col("outcome") == "Up"),
    )
    if df_bba.height == 0:
        return {}
    out: dict[str, list[dict[str, Any]]] = {}
    for key, sub in df_bba.partition_by("market_slug", as_dict=True, maintain_order=True).items():
        slug_key = str(key[0] if isinstance(key, tuple) else key)
        out[slug_key] = sub.to_dicts()
    return out


def run_mod_a_study(
    metadata_db: Path = Path("data/metadata.sqlite"),
    raw_dir: Path = Path("data/raw"),
    cache_dir: Path = Path("research_out/cache"),
    out_dir: Path = Path("research_out"),
    freeze_ts_ns: int = DEFAULT_FREEZE_TS_NS,
    end_ts_ns: int | None = None,
    grid_step_ms: int = 25,
    return_window_ms: int = 250,
) -> dict[str, Any]:
    """Run Research Module A (Latency & Lead-Lag) with holdout_unlock=False."""
    metadata_db = Path(metadata_db)
    raw_dir = Path(raw_dir)
    cache_dir = Path(cache_dir)
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    effective_end = freeze_ts_ns if end_ts_ns is None else int(end_ts_ns)
    if freeze_ts_ns > DEFAULT_FREEZE_TS_NS or effective_end > freeze_ts_ns:
        raise HoldoutAccessError(
            f"Refused end_ts_ns={effective_end} > freeze_ts_ns={freeze_ts_ns} (DEFAULT_FREEZE_TS_NS={DEFAULT_FREEZE_TS_NS}); "
            "Module A enforces holdout_unlock=False on discovery data."
        )

    registry = ExperimentRegistry(out_dir / "experiments.sqlite")
    try:
        # Register MOD-A-LEADLAG BEFORE running
        registry.register_hypothesis(
            hypothesis_id=HYPOTHESIS_ID,
            title="Module A: Spot-to-Polymarket Latency & Lead-Lag",
            module="A",
            description=(
                "Cross-correlate Binance spot mid/trade returns vs Polymarket Up mid-price changes "
                "across millisecond lags using local recv_ts_ns and compare against CLOB & VPS RTT."
            ),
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
        fee_engine = TimeVersionedFeeEngine.from_sqlite(metadata_db, end_ts_ns=effective_end)
        bundle = load_study_bundle(
            reader,
            end_ts_ns=effective_end,
            caller="run_mod_a",
            trade_intervals_offsets_s=((335.0, 295.0),),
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
        known_slugs = sorted({str(m["slug"]) for m in included if m.get("slug")})

        clob_rtts = sorted(
            float(p["rtt_ms"])
            for p in meta["latency_probes"]
            if p.get("target") == "polymarket_clob" and p.get("rtt_ms") is not None
        )
        rtt_source = "latency_probes" if clob_rtts else "fallback_default"
        rtt_p50 = float(np.percentile(clob_rtts, 50)) if clob_rtts else 65.0
        rtt_p95 = float(np.percentile(clob_rtts, 95)) if clob_rtts else 115.0

        s_ts, s_px, t_ts, t_px = _load_spot_and_trade_arrays(
            reader,
            spot_rows=bundle["spot_rows"],
            markets=included,
            end_ts_ns=effective_end,
            caller="run_mod_a",
        )
        poly_bba_by_slug = _load_bba_by_slug(
            reader,
            known_slugs=known_slugs,
            end_ts_ns=effective_end,
            caller="run_mod_a",
        )

        analysis = compute_lead_lag_ccf(
            markets=included,
            spot_ts_ns=s_ts,
            spot_prices=s_px,
            poly_snaps_by_slug=bundle["poly_snaps_by_slug"],
            poly_deltas_by_slug=bundle["poly_deltas_by_slug"],
            poly_bba_by_slug=poly_bba_by_slug,
            lags_ms=LEAD_LAG_MS,
            grid_step_ms=grid_step_ms,
            return_window_ms=return_window_ms,
            rtt_p50_ms=rtt_p50,
            rtt_p95_ms=rtt_p95,
            rtt_source=rtt_source,
            fee_engine=fee_engine,
            trade_ts_ns=t_ts,
            trade_prices=t_px,
            end_ts_ns=effective_end,
        )

        trial_num = registry.increment_trial_counter()
        git_commit = get_git_commit()
        cfg_hash = stable_hash(
            {
                "module": "A",
                "lags_ms": list(LEAD_LAG_MS),
                "grid_step_ms": grid_step_ms,
                "return_window_ms": return_window_ms,
            }
        )
        data_hash = stable_hash([m["slug"] for m in included])
        exp_id = f"{HYPOTHESIS_ID}-t{trial_num:04d}-{cfg_hash[:6]}"

        n_total = len(meta["markets"])
        n_excl = len(excl.excluded_markets)
        exp_metrics: dict[str, Any] = {
            "n_markets_total": n_total,
            "n_markets_excluded": n_excl,
            "n_trades": 0,
            **analysis,
        }
        registry.record_experiment(
            experiment_id=exp_id,
            hypothesis_id=HYPOTHESIS_ID,
            trial_number=trial_num,
            git_commit=git_commit,
            config_hash=cfg_hash,
            data_window_hash=data_hash,
            status="completed",
            metrics=exp_metrics,
        )

        summary = {
            "generated_utc": dt.datetime.now(dt.UTC).isoformat(),
            "git_commit": git_commit,
            "hypothesis_id": HYPOTHESIS_ID,
            "experiment_id": exp_id,
            "trial_number": trial_num,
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
        (out_dir / "mod_a_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
        return summary
    finally:
        registry.close()


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for Research Module A (Latency & Lead-Lag)."""
    parser = argparse.ArgumentParser(description="Run Research Module A: Latency & Lead-Lag.")
    parser.add_argument("--metadata-db", type=Path, default=Path("data/metadata.sqlite"))
    parser.add_argument("--raw-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--cache-dir", type=Path, default=Path("research_out/cache"))
    parser.add_argument("--out-dir", type=Path, default=Path("research_out"))
    parser.add_argument("--freeze-ts-ns", type=int, default=DEFAULT_FREEZE_TS_NS)
    parser.add_argument("--end-ts-ns", type=int, default=None)
    parser.add_argument("--grid-step-ms", type=int, default=25)
    parser.add_argument("--return-window-ms", type=int, default=250)
    args = parser.parse_args(list(argv) if argv is not None else None)

    summary = run_mod_a_study(
        metadata_db=args.metadata_db,
        raw_dir=args.raw_dir,
        cache_dir=args.cache_dir,
        out_dir=args.out_dir,
        freeze_ts_ns=args.freeze_ts_ns,
        end_ts_ns=args.end_ts_ns,
        grid_step_ms=args.grid_step_ms,
        return_window_ms=args.return_window_ms,
    )
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
