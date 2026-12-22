"""Research Module B: Oracle Basis & Near-Strike Threshold Flip Rate."""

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

from plopp.research.pit_reader import (
    DEFAULT_FREEZE_TS_NS,
    HoldoutAccessError,
    PointInTimeReader,
    load_study_bundle,
)
from plopp.research.registry import ExperimentRegistry, get_git_commit, stable_hash
from plopp.research.stats import required_sample_size_binary, wilson_ci

HYPOTHESIS_ID = "MOD-B-BASIS"
NEAR_STRIKE_BPS_THRESHOLDS: tuple[int, ...] = (10, 25, 50)
POWER_LABEL_UNDERPOWERED = "UNDERPOWERED (PILOT - insufficient sample)"
POWER_LABEL_POWERED = "POWERED"


def _dist_summary(values: Sequence[float], digits: int = 4) -> dict[str, Any]:
    arr = np.asarray([float(v) for v in values if math.isfinite(float(v))], dtype=float)
    n = len(arr)
    if n == 0:
        return {
            "n": 0,
            "mean": None,
            "std": None,
            "min": None,
            "p05": None,
            "p25": None,
            "p50": None,
            "p75": None,
            "p95": None,
            "max": None,
            "iqr": None,
        }
    p05, p25, p50, p75, p95 = (float(x) for x in np.percentile(arr, [5, 25, 50, 75, 95]))
    std = float(np.std(arr, ddof=1)) if n >= 2 else 0.0
    return {
        "n": n,
        "mean": round(float(np.mean(arr)), digits),
        "std": round(std, digits),
        "min": round(float(np.min(arr)), digits),
        "p05": round(p05, digits),
        "p25": round(p25, digits),
        "p50": round(p50, digits),
        "p75": round(p75, digits),
        "p95": round(p95, digits),
        "max": round(float(np.max(arr)), digits),
        "iqr": round(p75 - p25, digits),
    }


def _compute_effective_sample_size(markets: Sequence[dict[str, Any]]) -> int:
    intervals: list[tuple[int, int]] = []
    for m in markets:
        s, e = m.get("start_ts_ns"), m.get("end_ts_ns")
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


def compute_time_weighted_average(
    ts_ns: Sequence[int] | np.ndarray,
    prices: Sequence[float] | np.ndarray,
    window_start_ns: int,
    window_end_ns: int,
) -> float | None:
    """Compute exact step-function TWAP over [window_start_ns, window_end_ns] with zero lookahead."""
    if window_end_ns <= window_start_ns or len(ts_ns) == 0:
        return None
    ts_arr = np.asarray(ts_ns, dtype=np.int64)
    px_arr = np.asarray(prices, dtype=np.float64)

    end_idx = int(np.searchsorted(ts_arr, window_end_ns, side="right"))
    if end_idx == 0:
        return None

    start_idx = int(np.searchsorted(ts_arr, window_start_ns, side="right")) - 1
    if start_idx >= 0:
        cur_t = window_start_ns
        cur_p = float(px_arr[start_idx])
        iter_start = start_idx + 1
    else:
        first_in = int(np.searchsorted(ts_arr, window_start_ns, side="left"))
        if first_in >= end_idx:
            return None
        cur_t = int(ts_arr[first_in])
        cur_p = float(px_arr[first_in])
        iter_start = first_in + 1

    if not math.isfinite(cur_p) or cur_p <= 0.0:
        return None

    weighted_sum = 0.0
    total_dur = 0.0
    for idx in range(iter_start, end_idx):
        nxt_t = min(window_end_ns, int(ts_arr[idx]))
        nxt_p = float(px_arr[idx])
        if nxt_t > cur_t and math.isfinite(cur_p) and cur_p > 0.0:
            dt_ns = float(nxt_t - cur_t)
            weighted_sum += cur_p * dt_ns
            total_dur += dt_ns
        cur_t = nxt_t
        if math.isfinite(nxt_p) and nxt_p > 0.0:
            cur_p = nxt_p

    if window_end_ns > cur_t and math.isfinite(cur_p) and cur_p > 0.0:
        dt_ns = float(window_end_ns - cur_t)
        weighted_sum += cur_p * dt_ns
        total_dur += dt_ns

    if total_dur <= 0.0:
        return cur_p if math.isfinite(cur_p) and cur_p > 0.0 else None
    return weighted_sum / total_dur


def _cadence_stats(intervals_ms: Sequence[float]) -> dict[str, Any]:
    if not intervals_ms:
        return {
            "n_intervals": 0,
            "mean_ms": None,
            "p25_ms": None,
            "p50_ms": None,
            "p75_ms": None,
            "p95_ms": None,
            "updates_per_sec": None,
        }
    arr = np.asarray(intervals_ms, dtype=float)
    p25, p50, p75, p95 = (float(x) for x in np.percentile(arr, [25, 50, 75, 95]))
    mean_ms = float(np.mean(arr))
    return {
        "n_intervals": len(arr),
        "mean_ms": round(mean_ms, 2),
        "p25_ms": round(p25, 2),
        "p50_ms": round(p50, 2),
        "p75_ms": round(p75, 2),
        "p95_ms": round(p95, 2),
        "updates_per_sec": round(1000.0 / mean_ms, 3) if mean_ms > 0.0 else None,
    }


def _extract_poly_mid(row: dict[str, Any]) -> float | None:
    mid_raw = row.get("mid_price")
    bb_raw, ba_raw = row.get("best_bid"), row.get("best_ask")
    if bb_raw is not None and ba_raw is not None:
        bb, ba = float(bb_raw), float(ba_raw)
        if math.isfinite(bb) and math.isfinite(ba) and 0.0 < bb < ba < 1.0:
            return 0.5 * (bb + ba)
    if mid_raw is not None:
        mid_f = float(mid_raw)
        if math.isfinite(mid_f) and 0.0 < mid_f < 1.0:
            return mid_f
    return None


def analyze_oracle_basis(
    *,
    markets: Sequence[dict[str, Any]],
    spot_rows: Sequence[dict[str, Any]],
    poly_snaps_by_slug: dict[str, dict[str, list[dict[str, Any]]]],
    direct_chainlink_rtds_available: bool = False,
    chainlink_ticks: Sequence[dict[str, Any]] | None = None,
    twap_window_s: float = 60.0,
    near_expiry_cadence_s: float = 60.0,
    end_ts_ns: int | None = None,
) -> dict[str, Any]:
    """Compare Chainlink resolution + Binance 60s TWAP / spot close proxy against strike."""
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
    spot_ts = np.asarray([x[0] for x in valid_spots], dtype=np.int64)
    spot_px = np.asarray([x[1] for x in valid_spots], dtype=np.float64)

    twap_ns = int(twap_window_s * 1_000_000_000)
    cadence_ns = int(near_expiry_cadence_s * 1_000_000_000)

    spot_minus_strike_usd: list[float] = []
    spot_minus_strike_bps: list[float] = []
    twap_minus_spot_usd: list[float] = []
    twap_minus_spot_bps: list[float] = []
    twap_minus_strike_bps: list[float] = []
    final_minus_spot_bps: list[float] = []
    final_minus_twap_bps: list[float] = []

    spot_cadence_ms: list[float] = []
    poly_cadence_ms: list[float] = []
    poly_mid_change_cadence_ms: list[float] = []
    chainlink_cadence_ms: list[float] = []

    per_market: list[dict[str, Any]] = []
    valid_markets: list[dict[str, Any]] = []

    for m in markets:
        win_out = m.get("winning_outcome")
        strike_raw = m.get("price_to_beat")
        end_raw = m.get("end_ts_ns")
        if (
            win_out not in ("Up", "Down")
            or strike_raw is None
            or end_raw is None
            or not math.isfinite(float(strike_raw))
            or float(strike_raw) <= 0.0
        ):
            continue
        w_end = int(end_raw)
        if cutoff_ns is not None and w_end > cutoff_ns:
            continue
        strike = float(strike_raw)
        if len(spot_ts) == 0:
            continue

        close_idx = int(np.searchsorted(spot_ts, w_end, side="right")) - 1
        if close_idx < 0:
            continue
        spot_close = float(spot_px[close_idx])
        twap_60s = compute_time_weighted_average(spot_ts, spot_px, w_end - twap_ns, w_end)
        if twap_60s is None:
            twap_60s = spot_close

        dist_strike_bps = ((spot_close - strike) / strike) * 10_000.0
        basis_twap_spot_usd = twap_60s - spot_close
        basis_twap_spot_bps = (basis_twap_spot_usd / spot_close) * 10_000.0
        basis_twap_strike_bps = ((twap_60s - strike) / strike) * 10_000.0

        spot_implied = "Up" if spot_close >= strike else "Down"
        twap_implied = "Up" if twap_60s >= strike else "Down"
        oracle_out = str(win_out)

        flip_spot_vs_oracle = spot_implied != oracle_out
        flip_twap_vs_oracle = twap_implied != oracle_out
        flip_twap_vs_spot = twap_implied != spot_implied

        spot_minus_strike_usd.append(spot_close - strike)
        spot_minus_strike_bps.append(dist_strike_bps)
        twap_minus_spot_usd.append(basis_twap_spot_usd)
        twap_minus_spot_bps.append(basis_twap_spot_bps)
        twap_minus_strike_bps.append(basis_twap_strike_bps)

        final_px_raw = m.get("final_price")
        if final_px_raw is not None and math.isfinite(float(final_px_raw)) and float(final_px_raw) > 0.0:
            fp = float(final_px_raw)
            final_minus_spot_bps.append(((fp - spot_close) / spot_close) * 10_000.0)
            final_minus_twap_bps.append(((fp - twap_60s) / twap_60s) * 10_000.0)

        # Near-expiry update cadence for spot vs Polymarket midpoint
        c_lo = w_end - cadence_ns
        s0 = int(np.searchsorted(spot_ts, c_lo, side="left"))
        s1 = int(np.searchsorted(spot_ts, w_end, side="right"))
        if s1 - s0 >= 2:
            diffs = np.diff(spot_ts[s0:s1]) / 1e6
            spot_cadence_ms.extend(float(d) for d in diffs if d > 0.0)

        slug = str(m["slug"])
        up_snaps = poly_snaps_by_slug.get(slug, {}).get("Up", [])
        poly_pts: list[tuple[int, float]] = []
        for sr in up_snaps:
            ts_v = int(sr["recv_ts_ns"])
            if c_lo <= ts_v <= w_end:
                mv = _extract_poly_mid(sr)
                if mv is not None:
                    poly_pts.append((ts_v, mv))
        poly_pts.sort(key=lambda x: x[0])
        if len(poly_pts) >= 2:
            for (t_a, _m_a), (t_b, _m_b) in itertools.pairwise(poly_pts):
                if t_b > t_a:
                    poly_cadence_ms.append((t_b - t_a) / 1e6)
            last_chg_ts, last_mid = poly_pts[0]
            for t_v, m_v in poly_pts[1:]:
                if abs(m_v - last_mid) > 1e-9 and t_v > last_chg_ts:
                    poly_mid_change_cadence_ms.append((t_v - last_chg_ts) / 1e6)
                    last_chg_ts = t_v
                    last_mid = m_v

        valid_markets.append(m)
        per_market.append(
            {
                "slug": slug,
                "end_ts_ns": w_end,
                "strike": round(strike, 2),
                "winning_outcome": oracle_out,
                "spot_close_proxy": round(spot_close, 2),
                "binance_twap_60s_proxy": round(twap_60s, 2),
                "spot_minus_strike_bps": round(dist_strike_bps, 3),
                "twap_60s_minus_spot_bps": round(basis_twap_spot_bps, 3),
                "spot_implied_outcome": spot_implied,
                "twap_60s_implied_outcome": twap_implied,
                "flip_spot_vs_oracle": flip_spot_vs_oracle,
                "flip_twap_vs_oracle": flip_twap_vs_oracle,
                "flip_twap_vs_spot": flip_twap_vs_spot,
            }
        )

    if direct_chainlink_rtds_available and chainlink_ticks:
        cl_ts = sorted(
            int(r["recv_ts_ns"])
            for r in chainlink_ticks
            if r.get("recv_ts_ns") is not None
            and (cutoff_ns is None or int(r["recv_ts_ns"]) <= cutoff_ns)
        )
        for a, b in itertools.pairwise(cl_ts):
            if b > a:
                chainlink_cadence_ms.append((b - a) / 1e6)

    n_valid = len(per_market)
    n_eff = _compute_effective_sample_size(valid_markets)
    n_req_2pp = required_sample_size_binary(0.02)
    is_underpowered = n_eff < n_req_2pp
    power_label = POWER_LABEL_UNDERPOWERED if is_underpowered else POWER_LABEL_POWERED

    def _flip_block(rows: Sequence[dict[str, Any]]) -> dict[str, Any]:
        cnt = len(rows)
        if cnt == 0:
            return {
                "n": 0,
                "n_flips_spot_vs_oracle": 0,
                "flip_rate_spot_vs_oracle": None,
                "wilson_ci_low": None,
                "wilson_ci_high": None,
                "n_flips_twap_vs_oracle": 0,
                "flip_rate_twap_vs_oracle": None,
                "n_flips_twap_vs_spot": 0,
                "flip_rate_twap_vs_spot": None,
            }
        f_so = sum(1 for r in rows if r["flip_spot_vs_oracle"])
        f_to = sum(1 for r in rows if r["flip_twap_vs_oracle"])
        f_ts = sum(1 for r in rows if r["flip_twap_vs_spot"])
        w_lo, w_hi = wilson_ci(f_so, cnt)
        return {
            "n": cnt,
            "n_flips_spot_vs_oracle": f_so,
            "flip_rate_spot_vs_oracle": round(f_so / cnt, 5),
            "wilson_ci_low": w_lo,
            "wilson_ci_high": w_hi,
            "n_flips_twap_vs_oracle": f_to,
            "flip_rate_twap_vs_oracle": round(f_to / cnt, 5),
            "n_flips_twap_vs_spot": f_ts,
            "flip_rate_twap_vs_spot": round(f_ts / cnt, 5),
        }

    near_strike: dict[str, Any] = {}
    for thr in NEAR_STRIKE_BPS_THRESHOLDS:
        sub = [r for r in per_market if abs(float(r["spot_minus_strike_bps"])) <= thr]
        near_strike[f"le_{thr}bps"] = _flip_block(sub)

    twap_spot_dist = _dist_summary(twap_minus_spot_bps)
    sigma_basis_bps = twap_spot_dist["std"] or 0.0
    n_within_2sigma = (
        sum(1 for r in per_market if abs(float(r["spot_minus_strike_bps"])) < 2.0 * sigma_basis_bps)
        if sigma_basis_bps > 0.0
        else 0
    )

    overall_flips = _flip_block(per_market)
    proxy_note = (
        "Direct Chainlink RTDS tick stream available."
        if direct_chainlink_rtds_available
        else "PROXY WARNING: Direct Chainlink RTDS ticks are unavailable in the recorder; "
        "binance_twap_60s and spot_close are Binance BTCUSDT spot proxies compared against "
        "Polymarket's settled Chainlink 60s TWAP winning_outcome."
    )

    flip_rate_str = (
        f"{overall_flips['flip_rate_spot_vs_oracle'] * 100:.1f}%"
        if overall_flips["flip_rate_spot_vs_oracle"] is not None
        else "N/A"
    )
    verdict = (
        f"Oracle basis ({'direct RTDS' if direct_chainlink_rtds_available else 'Binance 60s TWAP proxy'}): "
        f"{overall_flips['n_flips_spot_vs_oracle']}/{n_valid} ({flip_rate_str}) windows flipped between "
        f"Binance spot close and official Chainlink winning_outcome "
        f"(near-strike <=25bps: {near_strike['le_25bps']['n_flips_spot_vs_oracle']}/{near_strike['le_25bps']['n']}). "
        f"Sample status: {power_label} (N_eff={n_eff}/{n_req_2pp})."
    )

    return {
        "oracle_data_mode": "direct_rtds" if direct_chainlink_rtds_available else "proxy",
        "direct_chainlink_rtds_available": direct_chainlink_rtds_available,
        "binance_twap_60s_is_proxy": not direct_chainlink_rtds_available,
        "binance_spot_close_is_proxy": not direct_chainlink_rtds_available,
        "proxy_disclaimer": proxy_note,
        "twap_window_s": twap_window_s,
        "near_expiry_cadence_s": near_expiry_cadence_s,
        "n_valid_markets": n_valid,
        "n_eff": n_eff,
        "n_req_2pp": n_req_2pp,
        "n_more_needed": max(0, n_req_2pp - n_eff),
        "is_underpowered": is_underpowered,
        "power_label": power_label,
        "promotion_eligible": False,
        "exploratory_only": True,
        "basis_distributions": {
            "spot_close_minus_strike_usd": _dist_summary(spot_minus_strike_usd, digits=2),
            "spot_close_minus_strike_bps": _dist_summary(spot_minus_strike_bps, digits=3),
            "binance_twap_60s_minus_spot_close_usd_proxy": _dist_summary(twap_minus_spot_usd, digits=2),
            "binance_twap_60s_minus_spot_close_bps_proxy": twap_spot_dist,
            "binance_twap_60s_minus_strike_bps_proxy": _dist_summary(twap_minus_strike_bps, digits=3),
            "final_price_minus_spot_close_bps": _dist_summary(final_minus_spot_bps, digits=3)
            if final_minus_spot_bps
            else None,
            "final_price_minus_twap_60s_bps": _dist_summary(final_minus_twap_bps, digits=3)
            if final_minus_twap_bps
            else None,
        },
        "frac_within_2sigma_basis": round(n_within_2sigma / n_valid, 5) if n_valid > 0 else None,
        "flip_rate_overall": overall_flips,
        "flip_rate_near_strike": near_strike,
        "update_cadence_near_expiry": {
            "binance_spot_mid": _cadence_stats(spot_cadence_ms),
            "polymarket_up_snapshot": _cadence_stats(poly_cadence_ms),
            "polymarket_up_mid_change": _cadence_stats(poly_mid_change_cadence_ms),
            "chainlink_rtds": _cadence_stats(chainlink_cadence_ms)
            if direct_chainlink_rtds_available
            else {
                "status": "unavailable_proxy_only",
                "n_intervals": 0,
                "p50_ms": None,
                "p95_ms": None,
            },
        },
        "per_market_basis": per_market,
        "verdict": verdict,
    }


def _check_chainlink_rtds(
    reader: PointInTimeReader,
    *,
    end_ts_ns: int,
    caller: str,
) -> tuple[bool, list[dict[str, Any]]]:
    for source, table in (
        ("chainlink", "chainlink_rtds"),
        ("chainlink", "chainlink_prices"),
        ("polymarket", "chainlink_rtds"),
    ):
        df = reader.load_table(source=source, table=table, end_ts_ns=end_ts_ns, caller=caller)
        if df.height > 0:
            return True, df.to_dicts()
    return False, []


def run_mod_b_study(
    metadata_db: Path = Path("data/metadata.sqlite"),
    raw_dir: Path = Path("data/raw"),
    cache_dir: Path = Path("research_out/cache"),
    out_dir: Path = Path("research_out"),
    freeze_ts_ns: int = DEFAULT_FREEZE_TS_NS,
    end_ts_ns: int | None = None,
    twap_window_s: float = 60.0,
) -> dict[str, Any]:
    """Run Research Module B (Oracle Basis) with holdout_unlock=False."""
    metadata_db = Path(metadata_db)
    raw_dir = Path(raw_dir)
    cache_dir = Path(cache_dir)
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    effective_end = freeze_ts_ns if end_ts_ns is None else int(end_ts_ns)
    if freeze_ts_ns > DEFAULT_FREEZE_TS_NS or effective_end > freeze_ts_ns:
        raise HoldoutAccessError(
            f"Refused end_ts_ns={effective_end} > freeze_ts_ns={freeze_ts_ns} (DEFAULT_FREEZE_TS_NS={DEFAULT_FREEZE_TS_NS}); "
            "Module B enforces holdout_unlock=False on discovery data."
        )

    registry = ExperimentRegistry(out_dir / "experiments.sqlite")
    try:
        # Register MOD-B-BASIS BEFORE running
        registry.register_hypothesis(
            hypothesis_id=HYPOTHESIS_ID,
            title="Module B: Oracle Basis & Near-Strike Flip Rate",
            module="B",
            description=(
                "Compare Chainlink resolution outcome + final 60s Binance TWAP/spot proxy vs strike "
                "price_to_beat; measure basis dispersion, near-strike flip rates, and update cadence."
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
        bundle = load_study_bundle(
            reader,
            end_ts_ns=effective_end,
            caller="run_mod_b",
            trade_intervals_offsets_s=((65.0, 0.0),),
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
        cl_avail, cl_ticks = _check_chainlink_rtds(
            reader, end_ts_ns=effective_end, caller="run_mod_b"
        )

        analysis = analyze_oracle_basis(
            markets=included,
            spot_rows=bundle["spot_rows"],
            poly_snaps_by_slug=bundle["poly_snaps_by_slug"],
            direct_chainlink_rtds_available=cl_avail,
            chainlink_ticks=cl_ticks,
            twap_window_s=twap_window_s,
            end_ts_ns=effective_end,
        )

        trial_num = registry.increment_trial_counter()
        git_commit = get_git_commit()
        cfg_hash = stable_hash({"module": "B", "twap_window_s": twap_window_s})
        data_hash = stable_hash([m["slug"] for m in included])
        exp_id = f"{HYPOTHESIS_ID}-t{trial_num:04d}-{cfg_hash[:6]}"

        n_total = len(meta["markets"])
        n_excl = len(excl.excluded_markets)
        exp_metrics = {
            "n_markets_total": n_total,
            "n_markets_excluded": n_excl,
            "n_trades": 0,
            **{k: v for k, v in analysis.items() if k != "per_market_basis"},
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
        (out_dir / "mod_b_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
        return summary
    finally:
        registry.close()


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for Research Module B (Oracle Basis)."""
    parser = argparse.ArgumentParser(description="Run Research Module B: Oracle Basis.")
    parser.add_argument("--metadata-db", type=Path, default=Path("data/metadata.sqlite"))
    parser.add_argument("--raw-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--cache-dir", type=Path, default=Path("research_out/cache"))
    parser.add_argument("--out-dir", type=Path, default=Path("research_out"))
    parser.add_argument("--freeze-ts-ns", type=int, default=DEFAULT_FREEZE_TS_NS)
    parser.add_argument("--end-ts-ns", type=int, default=None)
    parser.add_argument("--twap-window-s", type=float, default=60.0)
    args = parser.parse_args(list(argv) if argv is not None else None)

    summary = run_mod_b_study(
        metadata_db=args.metadata_db,
        raw_dir=args.raw_dir,
        cache_dir=args.cache_dir,
        out_dir=args.out_dir,
        freeze_ts_ns=args.freeze_ts_ns,
        end_ts_ns=args.end_ts_ns,
        twap_window_s=args.twap_window_s,
    )
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
