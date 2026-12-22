"""Full Amendment 1 Sensitivity Grid, PBO/CSCV & $25 Real-Capital Feasibility Study."""

from __future__ import annotations

import argparse
import datetime as dt
import json
import math
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

import numpy as np

from plopp.research.adaptivity import (
    CusumDriftDetector,
    RollingLossMonitor,
    simulate_adaptivity_vs_equal,
)
from plopp.research.fees import (
    DEFAULT_FEE_SCHEDULE,
    FeeSchedule,
    TimeVersionedFeeEngine,
)
from plopp.research.pit_reader import (
    DEFAULT_FREEZE_TS_NS,
    ColumnarDeltaList,
    HoldoutAccessError,
    PointInTimeReader,
    load_study_bundle,
)
from plopp.research.registry import ExperimentRegistry, get_git_commit, stable_hash
from plopp.research.risk import RiskConfig, binary_kelly_fraction
from plopp.research.runner import (
    BuyFavoriteStrategy,
    FairValueTakerStrategy,
)
from plopp.research.simulator import (
    SimulationConfig,
    reconstruct_book_asof,
    run_replay_simulation,
    walk_book_taker,
)
from plopp.research.stats import (
    compute_pbo_cscv,
    stratify_amendment1_regimes,
    summarize_simulation,
    weighted_block_bootstrap_roi_ci,
)
from plopp.research.strategy import Strategy

FEE_MULTIPLIERS: tuple[float, ...] = (0.5, 1.0, 1.5)
SLIPPAGE_MULTIPLIERS: tuple[float, ...] = (1.0, 1.5)
DEFAULT_BANKROLLS_USD: tuple[float, ...] = (25.0, 100.0, 250.0, 1000.0)
DEFAULT_PRICE_BUCKETS: tuple[float, ...] = (0.10, 0.20, 0.30, 0.40, 0.50, 0.60, 0.70, 0.80, 0.90)
_HOLIDAY_MONTH_DAYS: frozenset[tuple[int, int]] = frozenset(
    {(12, 24), (12, 25), (12, 26), (12, 31), (1, 1), (1, 2)}
)
_UTC_HOUR_BLOCKS: tuple[tuple[str, int, int], ...] = (
    ("00-08", 0, 8),
    ("08-16", 8, 16),
    ("16-24", 16, 24),
)


def _resolve_strategy(strategy: Strategy | Callable[[], Strategy]) -> Strategy:
    if isinstance(strategy, Strategy):
        return strategy
    return strategy()


def _sort_markets_chronologically(markets: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    return sorted(
        markets,
        key=lambda m: (int(m.get("end_ts_ns") or 0), str(m.get("slug") or "")),
    )


def _aggregate_trade_slice(trades: Sequence[dict[str, Any]]) -> dict[str, Any]:
    n = len(trades)
    if n == 0:
        return {
            "n_trades": 0,
            "turnover_usd": 0.0,
            "total_pnl_usd": 0.0,
            "net_roi": 0.0,
            "ci_low": 0.0,
            "ci_high": 0.0,
        }
    pnls = np.array([float(d["pnl_usd"]) for d in trades], dtype=float)
    stakes = np.array([float(d["filled_usd"]) for d in trades], dtype=float)
    turnover = float(np.sum(stakes))
    total_pnl = float(np.sum(pnls))
    net_roi = (total_pnl / turnover) if turnover > 0.0 else 0.0
    ci_lo, ci_hi = weighted_block_bootstrap_roi_ci(pnls, stakes, n_boot=2000, block_size=2)
    return {
        "n_trades": n,
        "turnover_usd": round(turnover, 2),
        "total_pnl_usd": round(total_pnl, 2),
        "net_roi": round(net_roi, 5),
        "ci_low": round(ci_lo, 5),
        "ci_high": round(ci_hi, 5),
    }


def _extract_utc_hour(dec: dict[str, Any]) -> int | None:
    raw_h = dec.get("utc_hour")
    if raw_h is not None:
        return int(raw_h) % 24
    ts_ns = dec.get("decision_ts_ns")
    if ts_ns is not None:
        return dt.datetime.fromtimestamp(int(ts_ns) // 1_000_000_000, tz=dt.UTC).hour
    return None


def compute_amendment1_slices(decisions: Sequence[dict[str, Any]]) -> dict[str, Any]:
    """Compute all Amendment 1 stratification slices: holiday, realized vol terciles, UTC blocks & 3-block."""
    dec_list = list(decisions)
    base_regimes = stratify_amendment1_regimes(dec_list)
    trades = [
        d for d in dec_list if d.get("decision") == "TRADE" and float(d.get("filled_usd") or 0.0) > 0.0
    ]

    non_holiday: list[dict[str, Any]] = []
    holiday_only: list[dict[str, Any]] = []
    for d in trades:
        ts_ns = d.get("decision_ts_ns")
        if ts_ns is not None:
            dt_utc = dt.datetime.fromtimestamp(int(ts_ns) // 1_000_000_000, tz=dt.UTC)
            if (dt_utc.month, dt_utc.day) in _HOLIDAY_MONTH_DAYS:
                holiday_only.append(d)
            else:
                non_holiday.append(d)

    utc_blocks: dict[str, Any] = {}
    for label, h_lo, h_hi in _UTC_HOUR_BLOCKS:
        sub = [
            d
            for d in trades
            if (h := _extract_utc_hour(d)) is not None and h_lo <= h < h_hi
        ]
        utc_blocks[label] = _aggregate_trade_slice(sub)

    chron_blocks: list[dict[str, Any]] = []
    if len(trades) >= 3:
        idx_chunks = np.array_split(np.arange(len(trades)), 3)
        for b_num, idxs in enumerate(idx_chunks, start=1):
            sub = [trades[int(i)] for i in idxs]
            chron_blocks.append({"block": b_num, **_aggregate_trade_slice(sub)})
    block_rois = [float(b["net_roi"]) for b in chron_blocks if b["n_trades"] > 0]
    block_stable = bool(
        len(block_rois) == 3
        and (all(x > 0.0 for x in block_rois) or all(x < 0.0 for x in block_rois))
    )

    vols = [float(d["realized_vol"]) for d in trades if d.get("realized_vol") is not None]
    vol_terciles_ci: dict[str, Any] = {}
    if len(vols) >= 3:
        q33, q67 = np.percentile(vols, [33.333, 66.667])
        vol_terciles_ci["low_vol"] = _aggregate_trade_slice(
            [d for d in trades if d.get("realized_vol") is not None and float(d["realized_vol"]) <= q33]
        )
        vol_terciles_ci["mid_vol"] = _aggregate_trade_slice(
            [d for d in trades if d.get("realized_vol") is not None and q33 < float(d["realized_vol"]) <= q67]
        )
        vol_terciles_ci["high_vol"] = _aggregate_trade_slice(
            [d for d in trades if d.get("realized_vol") is not None and float(d["realized_vol"]) > q67]
        )
    else:
        vol_terciles_ci = {
            "low_vol": _aggregate_trade_slice([]),
            "mid_vol": _aggregate_trade_slice([]),
            "high_vol": _aggregate_trade_slice([]),
        }

    return {
        "holiday_slice": {
            "all": _aggregate_trade_slice(trades),
            "excluding_holidays": _aggregate_trade_slice(non_holiday),
            "holidays_only": _aggregate_trade_slice(holiday_only),
            "excluded_dates": ["Dec 24-26", "Dec 31-Jan 2"],
            "stats_regimes": base_regimes,
        },
        "volatility_terciles": vol_terciles_ci,
        "utc_hour_blocks": utc_blocks,
        "chronological_3block": {
            "blocks": chron_blocks,
            "block_rois": block_rois,
            "block_stable": block_stable,
            "all_positive": bool(len(block_rois) == 3 and all(x > 0.0 for x in block_rois)),
        },
    }


def _decisions_to_market_roi_vector(
    markets: Sequence[dict[str, Any]],
    decisions: Sequence[dict[str, Any]],
) -> np.ndarray:
    """Align per-market realized ROI vector chronologically across `markets`."""
    by_slug: dict[str, tuple[float, float]] = {}
    for d in decisions:
        slug = str(d.get("market_slug") or "")
        if not slug:
            continue
        is_trade = str(d.get("decision", "")).upper() == "TRADE"
        filled = float(d.get("filled_usd") or 0.0) if is_trade else 0.0
        pnl = float(d.get("pnl_usd") or 0.0) if (is_trade and filled > 0.0) else 0.0
        prev_p, prev_s = by_slug.get(slug, (0.0, 0.0))
        by_slug[slug] = (prev_p + pnl, prev_s + filled)

    rois = np.zeros(len(markets), dtype=float)
    for i, m in enumerate(markets):
        slug = str(m.get("slug") or "")
        p_tot, s_tot = by_slug.get(slug, (0.0, 0.0))
        rois[i] = (p_tot / s_tot) if s_tot > 0.0 else 0.0
    return rois


def _extract_forecast_and_market_maps(
    markets: Sequence[dict[str, Any]],
    decisions: Sequence[dict[str, Any]],
) -> tuple[list[float], list[float], list[int], list[str]]:
    """Build aligned forecast_probs, market_probs, outcomes_y, cluster_ids from simulation logs."""
    by_slug = {str(d.get("market_slug") or ""): d for d in decisions}
    f_probs: list[float] = []
    m_probs: list[float] = []
    y_list: list[int] = []
    c_ids: list[str] = []
    for m in markets:
        slug = str(m.get("slug") or "")
        win_out = m.get("winning_outcome")
        dec = by_slug.get(slug)
        if dec is None or win_out not in ("Up", "Down"):
            continue
        mp = dec.get("market_price")
        if mp is None:
            continue
        mp_f = float(mp)
        fp = dec.get("model_prob")
        if fp is None:
            fp_f = mp_f
        elif str(dec.get("outcome") or "Up") == "Down":
            fp_f = 1.0 - float(fp)
        else:
            fp_f = float(fp)
        if math.isfinite(fp_f) and math.isfinite(mp_f):
            f_probs.append(fp_f)
            m_probs.append(mp_f)
            y_list.append(1 if win_out == "Up" else 0)
            c_ids.append(slug)
    return f_probs, m_probs, y_list, c_ids


def run_sensitivity_grid(
    *,
    strategy: Strategy | Callable[[], Strategy],
    markets: Sequence[dict[str, Any]],
    spot_rows: list[dict[str, Any]],
    poly_snaps_by_slug: dict[str, dict[str, list[dict[str, Any]]]],
    poly_trades_by_slug: dict[str, list[dict[str, Any]]],
    binance_trades: list[dict[str, Any]],
    fee_engine: TimeVersionedFeeEngine,
    risk_config: RiskConfig,
    rtt_p50_ms: float = 70.0,
    rtt_p95_ms: float = 120.0,
    decision_offset_from_end_s: float = 300.0,
    poly_deltas_by_slug: Mapping[str, Mapping[str, Sequence[dict[str, Any]]]] | None = None,
    n_markets_total: int | None = None,
    n_markets_excluded: int = 0,
    global_trials: int = 1,
    seed: int = 42,
    git_commit: str = "unknown",
    candidate_strategies: Sequence[Strategy | Callable[[], Strategy]] | None = None,
    pbo_n_splits: int = 8,
    registry: ExperimentRegistry | None = None,
    hypothesis_id: str | None = None,
    data_window_hash: str = "grid",
) -> dict[str, Any]:
    """Run Full Amendment 1 sensitivity grid, regime slices, PBO/CSCV, and Promotion Gate #1."""
    ordered_markets = _sort_markets_chronologically(markets)
    n_total = len(ordered_markets) if n_markets_total is None else int(n_markets_total)

    latency_levels: tuple[tuple[str, float], ...] = (
        ("p50", float(rtt_p50_ms)),
        ("p95", float(rtt_p95_ms)),
        ("2xp95", 2.0 * float(rtt_p95_ms)),
    )

    grid_cells: dict[str, dict[str, Any]] = {}
    grid_roi_columns: list[np.ndarray] = []
    base_decisions: list[dict[str, Any]] = []
    pess_decisions: list[dict[str, Any]] = []
    pess_metrics: dict[str, Any] = {}

    if registry is not None and hypothesis_id is not None:
        registry.require_registered(hypothesis_id)

    for fee_m in FEE_MULTIPLIERS:
        for lat_label, lat_ms in latency_levels:
            for slip_m in SLIPPAGE_MULTIPLIERS:
                cell_key = f"fee_{fee_m:.1f}x__lat_{lat_label}__slip_{slip_m:.1f}x"
                strat = _resolve_strategy(strategy)
                sim_cfg = SimulationConfig(
                    decision_offset_from_end_s=decision_offset_from_end_s,
                    latency_ms=lat_ms,
                    fee_multiplier=fee_m,
                    slippage_multiplier=slip_m,
                    seed=seed,
                )
                cfg_hash = stable_hash(
                    {
                        "strategy": strat.name,
                        "version": strat.version,
                        "params": strat.params_dict(),
                        "risk": risk_config.model_dump(),
                        "cell": cell_key,
                        "sim": {
                            "offset": decision_offset_from_end_s,
                            "latency_ms": lat_ms,
                            "fee_mult": fee_m,
                            "slip_mult": slip_m,
                            "seed": seed,
                        },
                    }
                )
                sim_out = run_replay_simulation(
                    strategy=strat,
                    markets=ordered_markets,
                    spot_rows=spot_rows,
                    poly_snaps_by_slug=poly_snaps_by_slug,
                    poly_deltas_by_slug=poly_deltas_by_slug,
                    poly_trades_by_slug=poly_trades_by_slug,
                    binance_trades=binance_trades,
                    fee_engine=fee_engine,
                    risk_config=risk_config,
                    sim_config=sim_cfg,
                    git_commit=git_commit,
                    config_hash=cfg_hash,
                )

                trial_num = (
                    registry.increment_trial_counter() if registry is not None else max(1, global_trials)
                )
                f_probs, m_probs, y_list, c_ids = _extract_forecast_and_market_maps(
                    ordered_markets, sim_out["decisions"]
                )
                metrics = summarize_simulation(
                    decisions=sim_out["decisions"],
                    forecast_probs=f_probs,
                    market_probs=m_probs,
                    outcomes_y=y_list,
                    n_markets_total=n_total,
                    n_markets_excluded=n_markets_excluded,
                    global_trials=trial_num,
                    bankroll_usd=risk_config.bankroll_usd,
                    cluster_ids=c_ids or None,
                )
                metrics["risk_triggers"] = sim_out["risk_triggers"]
                metrics["final_equity_usd"] = sim_out["final_equity_usd"]
                metrics["cell_params"] = {
                    "fee_multiplier": fee_m,
                    "latency_label": lat_label,
                    "latency_ms": round(lat_ms, 2),
                    "slippage_multiplier": slip_m,
                }
                grid_cells[cell_key] = metrics
                grid_roi_columns.append(
                    _decisions_to_market_roi_vector(ordered_markets, sim_out["decisions"])
                )

                is_base = fee_m == 1.0 and lat_label == "p50" and slip_m == 1.0
                is_pess = fee_m == 1.5 and lat_label == "2xp95" and slip_m == 1.5
                if is_base:
                    base_decisions = sim_out["decisions"]
                if is_pess:
                    pess_decisions = sim_out["decisions"]
                    pess_metrics = metrics

                if registry is not None and hypothesis_id is not None:
                    exp_id = f"{hypothesis_id}-{cell_key}-t{trial_num:04d}"
                    registry.record_experiment(
                        experiment_id=exp_id,
                        hypothesis_id=hypothesis_id,
                        trial_number=trial_num,
                        git_commit=git_commit,
                        config_hash=cfg_hash,
                        data_window_hash=data_window_hash,
                        status="completed",
                        metrics=metrics,
                    )
                    if is_base or is_pess:
                        registry.record_decisions(exp_id, sim_out["decisions"])

    # Marginal slices + Pessimistic corner view
    marginals = {
        "base": grid_cells["fee_1.0x__lat_p50__slip_1.0x"],
        "fees": {
            f"{fm:.1f}x": grid_cells[f"fee_{fm:.1f}x__lat_p50__slip_1.0x"]
            for fm in FEE_MULTIPLIERS
        },
        "latency": {
            lat_label: grid_cells[f"fee_1.0x__lat_{lat_label}__slip_1.0x"]
            for lat_label, _ in latency_levels
        },
        "slippage": {
            f"{sm:.1f}x": grid_cells[f"fee_1.0x__lat_p50__slip_{sm:.1f}x"]
            for sm in SLIPPAGE_MULTIPLIERS
        },
        "pessimistic_corner": grid_cells["fee_1.5x__lat_2xp95__slip_1.5x"],
    }

    base_slices = compute_amendment1_slices(base_decisions)
    pess_slices = compute_amendment1_slices(pess_decisions)

    # PBO via CSCV (Bailey et al. 2017)
    pbo_basis = "grid_configs"
    pbo_names: list[str] = list(grid_cells.keys())
    pbo_cols = grid_roi_columns
    candidate_decisions: dict[str, list[dict[str, Any]]] = {}

    if candidate_strategies is not None and len(candidate_strategies) >= 2:
        pbo_basis = "candidate_strategies"
        pbo_names = []
        pbo_cols = []
        base_sim = SimulationConfig(
            decision_offset_from_end_s=decision_offset_from_end_s,
            latency_ms=float(rtt_p50_ms),
            fee_multiplier=1.0,
            slippage_multiplier=1.0,
            seed=seed,
        )
        base_strat = _resolve_strategy(strategy)
        for cand_spec in candidate_strategies:
            cand = _resolve_strategy(cand_spec)
            if (
                cand.name == base_strat.name
                and cand.version == base_strat.version
                and cand.params_dict() == base_strat.params_dict()
                and base_decisions
            ):
                decs_c = base_decisions
            else:
                cand_cfg_hash = stable_hash({"cand": cand.name, "params": cand.params_dict()})
                sim_c = run_replay_simulation(
                    strategy=cand,
                    markets=ordered_markets,
                    spot_rows=spot_rows,
                    poly_snaps_by_slug=poly_snaps_by_slug,
                    poly_deltas_by_slug=poly_deltas_by_slug,
                    poly_trades_by_slug=poly_trades_by_slug,
                    binance_trades=binance_trades,
                    fee_engine=fee_engine,
                    risk_config=risk_config,
                    sim_config=base_sim,
                    git_commit=git_commit,
                    config_hash=cand_cfg_hash,
                )
                decs_c = sim_c["decisions"]
                if registry is not None and hypothesis_id is not None:
                    c_trial = registry.increment_trial_counter()
                    cf_p, cm_p, cy_l, cc_i = _extract_forecast_and_market_maps(ordered_markets, decs_c)
                    c_metrics = summarize_simulation(
                        decisions=decs_c,
                        forecast_probs=cf_p,
                        market_probs=cm_p,
                        outcomes_y=cy_l,
                        n_markets_total=n_total,
                        n_markets_excluded=n_markets_excluded,
                        global_trials=c_trial,
                        bankroll_usd=risk_config.bankroll_usd,
                        cluster_ids=cc_i or None,
                    )
                    registry.record_experiment(
                        experiment_id=f"{hypothesis_id}-cand-{cand.name}-t{c_trial:04d}",
                        hypothesis_id=hypothesis_id,
                        trial_number=c_trial,
                        git_commit=git_commit,
                        config_hash=cand_cfg_hash,
                        data_window_hash=data_window_hash,
                        status="completed",
                        metrics=c_metrics,
                    )
            pbo_names.append(cand.name)
            pbo_cols.append(_decisions_to_market_roi_vector(ordered_markets, decs_c))
            candidate_decisions[cand.name] = decs_c

    if pbo_cols and len(ordered_markets) > 0:
        returns_mat = np.column_stack(pbo_cols)
        pbo_res = compute_pbo_cscv(returns_mat, n_splits=pbo_n_splits)
    else:
        pbo_res = {"pbo": None, "n_combos": 0, "median_logit": None}
    pbo_res["basis"] = pbo_basis
    pbo_res["n_candidates"] = len(pbo_names)
    pbo_res["candidate_names"] = pbo_names

    # Promotion Gate #1: lower 95% CI > 0 at pessimistic corner (plus power & stability context)
    pess_n_trades = int(pess_metrics.get("n_trades", 0))
    pess_ci_low = float(pess_metrics.get("ci_low", 0.0))
    pess_ci_high = float(pess_metrics.get("ci_high", 0.0))
    gate1_ci_pass = bool(pess_n_trades > 0 and pess_ci_low > 0.0)
    promotion_gate_1 = {
        "gate_name": "Promotion Gate #1 (Pessimistic Corner Lower 95% CI > 0)",
        "passed": gate1_ci_pass,
        "pessimistic_n_trades": pess_n_trades,
        "pessimistic_net_roi": pess_metrics.get("net_roi", 0.0),
        "pessimistic_ci_low": pess_ci_low,
        "pessimistic_ci_high": pess_ci_high,
        "is_underpowered": bool(pess_metrics.get("is_underpowered", True)),
        "power_label": pess_metrics.get("power_label"),
        "block_stable_base": base_slices["chronological_3block"]["block_stable"],
        "block_stable_pessimistic": pess_slices["chronological_3block"]["block_stable"],
        "full_promotion_eligible": bool(
            gate1_ci_pass
            and (not bool(pess_metrics.get("is_underpowered", True)))
            and base_slices["chronological_3block"]["block_stable"]
        ),
    }

    return {
        "n_markets": len(ordered_markets),
        "n_grid_cells": len(grid_cells),
        "rtt_p50_ms": round(float(rtt_p50_ms), 2),
        "rtt_p95_ms": round(float(rtt_p95_ms), 2),
        "grid_cells": grid_cells,
        "marginals": marginals,
        "slices_base": base_slices,
        "slices_pessimistic": pess_slices,
        "pbo_cscv": pbo_res,
        "promotion_gate_1": promotion_gate_1,
        "_base_decisions": base_decisions,
        "_candidate_decisions": candidate_decisions,
    }


def _resolve_bucket_metric(val: float | Mapping[float, float], price: float) -> float:
    if isinstance(val, Mapping):
        if price in val:
            return max(0.0, float(val[price]))
        rounded = round(price, 2)
        if rounded in val:
            return max(0.0, float(val[rounded]))
        if val:
            nearest = min(val.keys(), key=lambda k: abs(float(k) - price))
            return max(0.0, float(val[nearest]))
        return 0.0
    return max(0.0, float(val))


def analyze_bankroll_feasibility(
    *,
    bankrolls_usd: Sequence[float] = DEFAULT_BANKROLLS_USD,
    price_buckets: Sequence[float] = DEFAULT_PRICE_BUCKETS,
    min_order_size: float = 5.0,
    max_kelly_fraction: float = 0.25,
    uncertainty_shrink: float = 0.50,
    max_bet_pct: float = 0.10,
    fee_schedule: FeeSchedule = DEFAULT_FEE_SCHEDULE,
    fee_multiplier: float = 1.0,
    median_spread: float | Mapping[float, float] = 0.02,
    median_slippage: float | Mapping[float, float] = 0.005,
    assumed_raw_edges: Sequence[float] = (0.02, 0.05, 0.10, 0.15),
    target_net_edge: float = 0.02,
) -> dict[str, Any]:
    """Analyze Polymarket CLOB break-even edge & $25..$1000 feasibility under min_order_size=5 & 0.25x Kelly."""
    if min_order_size <= 0.0:
        raise ValueError("min_order_size must be > 0")
    if not (0.0 < max_kelly_fraction <= 0.25):
        raise ValueError("max_kelly_fraction must lie in (0, 0.25]")
    if not (0.0 < uncertainty_shrink <= 1.0):
        raise ValueError("uncertainty_shrink must lie in (0, 1]")
    if not (0.0 < max_bet_pct <= 1.0):
        raise ValueError("max_bet_pct must lie in (0, 1]")

    bucket_specs: list[dict[str, Any]] = []
    for raw_p in price_buckets:
        p = round(float(raw_p), 4)
        spread_pp = _resolve_bucket_metric(median_spread, p)
        half_spread_pp = 0.5 * spread_pp
        slip_pp = _resolve_bucket_metric(median_slippage, p)

        # Canonical repo fee formula: rate * p * (1 - p)^exp * fee_multiplier
        fee_per_share = TimeVersionedFeeEngine.compute_fee_usd(
            shares=1.0,
            price=p,
            is_maker=False,
            schedule=fee_schedule,
            fee_multiplier=fee_multiplier,
        )
        # Symmetric min(p, 1-p)^exp variant reported transparently for reference
        min_p_fee = (
            float(fee_schedule.rate)
            * (min(p, 1.0 - p) ** float(fee_schedule.exponent))
            * max(0.0, float(fee_multiplier))
            if fee_schedule.fees_enabled
            else 0.0
        )

        break_even_ask = fee_per_share + slip_pp
        break_even_mid = fee_per_share + half_spread_pp + slip_pp
        break_even_round_trip = fee_per_share + spread_pp + slip_pp
        eff_cost = min(0.999, p + break_even_mid)
        eff_cost_fee_only = min(0.999, p + fee_per_share)
        min_order_usd = min_order_size * p
        min_bankroll_kelly = (min_order_usd * (1.0 - eff_cost)) / (
            max_kelly_fraction * max(1e-6, target_net_edge)
        )
        min_bankroll_cap = min_order_usd / max_bet_pct
        min_bankroll_combined = max(min_bankroll_kelly, min_bankroll_cap)

        bucket_specs.append(
            {
                "price": p,
                "min_order_size": min_order_size,
                "min_order_usd": round(min_order_usd, 4),
                "taker_fee_per_share_usd": round(fee_per_share, 6),
                "min_p_fee_reference_usd": round(min_p_fee, 6),
                "median_spread_pp": round(spread_pp, 5),
                "half_spread_pp": round(half_spread_pp, 5),
                "median_slippage_pp": round(slip_pp, 5),
                "break_even_edge_vs_ask": round(break_even_ask, 6),
                "break_even_edge_vs_mid": round(break_even_mid, 6),
                "break_even_edge_round_trip": round(break_even_round_trip, 6),
                "effective_cost_per_share": round(eff_cost, 6),
                "effective_cost_fee_only": round(eff_cost_fee_only, 6),
                "min_bankroll_kelly_at_target_edge_usd": round(min_bankroll_kelly, 2),
                "min_bankroll_risk_cap_usd": round(min_bankroll_cap, 2),
                "min_bankroll_required_usd": round(min_bankroll_combined, 2),
            }
        )

    bankroll_reports: dict[str, Any] = {}
    for raw_b in bankrolls_usd:
        bankroll = float(raw_b)
        max_bet_usd = bankroll * max_bet_pct
        per_bucket: list[dict[str, Any]] = []
        feasible_cap_prices: list[float] = []
        feasible_kelly_prices: list[float] = []

        for bspec in bucket_specs:
            p = float(bspec["price"])
            min_usd = float(bspec["min_order_usd"])
            eff_cost = float(bspec["effective_cost_per_share"])
            be_mid = float(bspec["break_even_edge_vs_mid"])

            clears_risk_cap = min_usd <= max_bet_usd + 1e-9
            min_shrunk_edge = (min_usd * max(0.0, 1.0 - eff_cost)) / (
                bankroll * max_kelly_fraction
            )
            min_raw_edge_above_cost = min_shrunk_edge / uncertainty_shrink
            min_raw_edge_above_mid = (be_mid + min_shrunk_edge) / uncertainty_shrink
            required_model_prob = p + min_raw_edge_above_mid

            # Check whether any valid binary forecast p_model <= 1.0 can reach min_usd
            max_p_shrunk = p + uncertainty_shrink * (1.0 - p)
            max_full_k = binary_kelly_fraction(max_p_shrunk, eff_cost)
            max_kelly_usd = bankroll * min(max_kelly_fraction, max_full_k * max_kelly_fraction)
            clears_kelly_max = max_kelly_usd + 1e-9 >= min_usd and required_model_prob <= 1.0 + 1e-9

            feasible = clears_risk_cap and clears_kelly_max
            if clears_risk_cap:
                feasible_cap_prices.append(p)
            if feasible:
                feasible_kelly_prices.append(p)

            edge_scenarios: dict[str, Any] = {}
            for raw_edge in assumed_raw_edges:
                p_model = min(0.999, p + float(raw_edge))
                p_shrunk = p + uncertainty_shrink * (p_model - p)
                net_edge = p_shrunk - eff_cost
                full_k = binary_kelly_fraction(p_shrunk, eff_cost)
                frac_k = min(max_kelly_fraction, full_k * max_kelly_fraction)
                kelly_usd = bankroll * frac_k
                capped_usd = min(kelly_usd, max_bet_usd)
                shares = capped_usd / p
                edge_scenarios[f"edge_{round(raw_edge * 100)}pp"] = {
                    "raw_edge": round(float(raw_edge), 4),
                    "shrunk_net_edge": round(net_edge, 5),
                    "kelly_usd": round(kelly_usd, 4),
                    "capped_usd": round(capped_usd, 4),
                    "shares": round(shares, 3),
                    "clears_min_order_size": bool(shares + 1e-9 >= min_order_size and net_edge > 0.0),
                }

            per_bucket.append(
                {
                    "price": p,
                    "min_order_usd": round(min_usd, 4),
                    "max_bet_usd": round(max_bet_usd, 4),
                    "max_possible_kelly_usd": round(max_kelly_usd, 4),
                    "clears_risk_cap": clears_risk_cap,
                    "clears_kelly_theoretical_max": clears_kelly_max,
                    "feasible": feasible,
                    "min_shrunk_net_edge_for_5_shares": round(min_shrunk_edge, 6),
                    "min_raw_edge_above_cost_for_5_shares": round(min_raw_edge_above_cost, 6),
                    "min_raw_edge_above_mid_for_5_shares": round(min_raw_edge_above_mid, 6),
                    "required_model_prob": round(required_model_prob, 6),
                    "edge_scenarios": edge_scenarios,
                }
            )

        p50_row = min(per_bucket, key=lambda r: abs(float(r["price"]) - 0.50))
        key = f"${int(bankroll)}" if bankroll.is_integer() else f"${bankroll:g}"
        bankroll_reports[key] = {
            "bankroll_usd": bankroll,
            "max_bet_usd": round(max_bet_usd, 2),
            "max_bet_pct": max_bet_pct,
            "n_buckets_total": len(per_bucket),
            "n_buckets_clearing_risk_cap": len(feasible_cap_prices),
            "n_buckets_feasible": len(feasible_kelly_prices),
            "feasible_prices": feasible_kelly_prices,
            "infeasible_prices": [float(r["price"]) for r in per_bucket if not r["feasible"]],
            "at_p50": {
                "min_order_usd": p50_row["min_order_usd"],
                "min_shrunk_net_edge_for_5_shares": p50_row["min_shrunk_net_edge_for_5_shares"],
                "min_raw_edge_above_mid_for_5_shares": p50_row["min_raw_edge_above_mid_for_5_shares"],
                "required_model_prob": p50_row["required_model_prob"],
            },
            "buckets": per_bucket,
        }

    return {
        "parameters": {
            "min_order_size_shares": min_order_size,
            "max_kelly_fraction": max_kelly_fraction,
            "uncertainty_shrink": uncertainty_shrink,
            "max_bet_pct": max_bet_pct,
            "target_net_edge": target_net_edge,
            "fee_rate": fee_schedule.rate,
            "fee_exponent": fee_schedule.exponent,
            "fees_enabled": fee_schedule.fees_enabled,
            "fee_multiplier": fee_multiplier,
        },
        "price_buckets": bucket_specs,
        "bankrolls": bankroll_reports,
    }


def _estimate_empirical_microstructure(
    *,
    markets: Sequence[dict[str, Any]],
    poly_snaps_by_slug: dict[str, dict[str, list[dict[str, Any]]]],
    poly_deltas_by_slug: Mapping[str, Mapping[str, Sequence[dict[str, Any]]]] | None,
    fee_engine: TimeVersionedFeeEngine,
    decision_offset_from_end_s: float,
    probe_size_usd: float = 25.0,
) -> dict[str, Any]:
    """Measure empirical median spread and book-walk slippage overall and per price bucket."""
    all_spreads: list[float] = []
    all_slips: list[float] = []
    spreads_by_bucket: dict[float, list[float]] = {p: [] for p in DEFAULT_PRICE_BUCKETS}
    slips_by_bucket: dict[float, list[float]] = {p: [] for p in DEFAULT_PRICE_BUCKETS}

    for m in markets:
        slug = str(m.get("slug") or "")
        w_end = int(m.get("end_ts_ns") or 0)
        dec_ts = w_end - int(decision_offset_from_end_s * 1_000_000_000)
        s_books = poly_snaps_by_slug.get(slug, {})
        up_rows = s_books.get("Up", [])
        if not up_rows:
            continue
        up_ts = [int(r["recv_ts_ns"]) for r in up_rows]
        up_deltas = (poly_deltas_by_slug or {}).get(slug, {}).get("Up", ())
        up_d_ts: Sequence[int] | np.ndarray = (
            up_deltas.recv_ts_array()
            if isinstance(up_deltas, ColumnarDeltaList)
            else [int(r["recv_ts_ns"]) for r in up_deltas]
        )
        view = reconstruct_book_asof(
            snaps=up_rows, snap_ts=up_ts, deltas=up_deltas, delta_ts=up_d_ts, target_ts_ns=dec_ts
        )
        if not view.synced or view.mid_price is None or view.spread is None:
            continue
        mid = float(view.mid_price)
        sp = float(view.spread)
        all_spreads.append(sp)

        nearest_b = min(DEFAULT_PRICE_BUCKETS, key=lambda b: abs(b - mid))
        spreads_by_bucket[nearest_b].append(sp)

        sched = fee_engine.get_schedule_asof(dec_ts)
        fill = walk_book_taker(
            book=view,
            side="BUY",
            size_usd=probe_size_usd,
            tick_size=float(m.get("tick_size") or 0.01),
            min_order_size=float(m.get("min_order_size") or 5.0),
            fee_schedule=sched,
        )
        if fill.filled:
            all_slips.append(float(fill.slippage_pp))
            slips_by_bucket[nearest_b].append(float(fill.slippage_pp))

    med_spread = float(np.median(all_spreads)) if all_spreads else 0.02
    med_slip = float(np.median(all_slips)) if all_slips else 0.005
    bucket_spreads = {
        p: float(np.median(vals)) if vals else med_spread
        for p, vals in spreads_by_bucket.items()
    }
    bucket_slips = {
        p: float(np.median(vals)) if vals else med_slip
        for p, vals in slips_by_bucket.items()
    }
    return {
        "n_books_measured": len(all_spreads),
        "median_spread_pp": med_spread,
        "median_slippage_pp": med_slip,
        "bucket_spreads": bucket_spreads,
        "bucket_slips": bucket_slips,
    }


def _evaluate_drift_and_loss_on_decisions(decisions: Sequence[dict[str, Any]]) -> dict[str, Any]:
    """Run CusumDriftDetector and RollingLossMonitor chronologically over discovery decisions."""
    cusum = CusumDriftDetector(rolling_window=1, min_samples=10)
    loss_mon = RollingLossMonitor(window=50, min_samples=10)

    ordered = sorted(
        decisions,
        key=lambda d: (int(d.get("decision_ts_ns") or 0), str(d.get("market_slug") or "")),
    )
    for idx, dec in enumerate(ordered):
        win_out = dec.get("realized_outcome")
        mp = dec.get("market_price")
        fp = dec.get("model_prob")
        if win_out in ("Up", "Down") and mp is not None and fp is not None:
            outcome_str = str(dec.get("outcome") or "Up")
            y_val = 1 if win_out == outcome_str else 0
            fp_f = float(fp)
            mp_f = float(mp)
            loss_mon.update(fp_f, y_val, baseline_prob=mp_f)
            brier_diff = ((fp_f - y_val) ** 2) - ((mp_f - y_val) ** 2)
        else:
            brier_diff = None

        is_trade = str(dec.get("decision") or "").upper() == "TRADE"
        filled = float(dec.get("filled_usd") or 0.0)
        if is_trade and filled > 0.0:
            roi_real = float(dec.get("pnl_usd") or 0.0) / filled
            exp_roi = float(dec.get("edge") or 0.0)
            roi_res: float | None = roi_real - exp_roi
        else:
            roi_res = None

        if brier_diff is not None or roi_res is not None:
            cusum.update(brier_diff=brier_diff, roi_residual=roi_res, step_index=idx)

    return {
        "cusum_drift": cusum.summary(),
        "rolling_loss": loss_mon.summary(),
    }


def run_sensitivity_study(
    metadata_db: Path = Path("data/metadata.sqlite"),
    raw_dir: Path = Path("data/raw"),
    cache_dir: Path = Path("research_out/cache"),
    out_dir: Path = Path("research_out"),
    freeze_ts_ns: int = DEFAULT_FREEZE_TS_NS,
    decision_offset_from_end_s: float = 300.0,
    end_ts_ns: int | None = None,
) -> dict[str, Any]:
    """Run full Amendment 1 sensitivity grid, adaptivity test, and $25 feasibility analysis."""
    metadata_db = Path(metadata_db)
    raw_dir = Path(raw_dir)
    cache_dir = Path(cache_dir)
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    effective_end = freeze_ts_ns if end_ts_ns is None else int(end_ts_ns)
    if freeze_ts_ns > DEFAULT_FREEZE_TS_NS or effective_end > freeze_ts_ns:
        raise HoldoutAccessError(
            f"Refused end_ts_ns={effective_end} > freeze_ts_ns={freeze_ts_ns} "
            f"(DEFAULT_FREEZE_TS_NS={DEFAULT_FREEZE_TS_NS}); sensitivity study enforces holdout_unlock=False."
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
        bt_lo = decision_offset_from_end_s + 35.0
        bt_hi = max(0.0, decision_offset_from_end_s - 5.0)
        bundle = load_study_bundle(
            reader,
            end_ts_ns=effective_end,
            caller="run_sensitivity",
            trade_intervals_offsets_s=((bt_lo, bt_hi),),
        )
        meta = bundle["meta"]
        spot_rows = bundle["spot_rows"]
        bt_rows = bundle["bt_rows"]
        poly_snaps_by_slug = bundle["poly_snaps_by_slug"]
        poly_deltas_by_slug = bundle["poly_deltas_by_slug"]
        poly_trades_by_slug = bundle["poly_trades_by_slug"]

        excl = reader.evaluate_exclusions(
            markets=meta["markets"],
            gaps=meta["gaps"],
            clock_drifts=meta["clock_drift"],
            books_by_slug=bundle["up_books_by_slug"],
            down_books_by_slug=bundle["down_books_by_slug"],
            decision_offset_from_end_s=decision_offset_from_end_s,
        )
        included = _sort_markets_chronologically(excl.included_markets)
        n_total = len(meta["markets"])
        n_excluded = len(excl.excluded_markets)

        clob_rtts = sorted(
            float(p["rtt_ms"])
            for p in meta["latency_probes"]
            if p.get("target") == "polymarket_clob" and p.get("rtt_ms") is not None
        )
        rtt_p50 = float(np.percentile(clob_rtts, 50)) if clob_rtts else 70.0
        rtt_p95 = float(np.percentile(clob_rtts, 95)) if clob_rtts else 120.0

        # Pre-register ALL study hypotheses BEFORE running any trial
        hyp_specs = [
            (
                "SENS-GRID",
                "Amendment 1 Full Sensitivity Grid (Fees x Latency x Slippage)",
                "sensitivity",
                "Evaluate R1 FairValueTaker across 3x3x2 fee/latency/slippage grid, slices, PBO/CSCV & Gate #1",
                True,
            ),
            (
                "SENS-ADAPT",
                "Causal Bayesian Thompson Adaptivity vs Equal-Weight",
                "adaptivity",
                "Step-by-step OOS Bayesian Thompson sampling vs equal-weight baseline on discovery decisions",
                False,
            ),
            (
                "SENS-FEASIBILITY",
                "$25-$1000 Real-Capital Microstructure Feasibility",
                "feasibility",
                "Break-even edge and 5-share min-order feasibility under 0.25x Kelly and 50% uncertainty shrink",
                False,
            ),
        ]
        for hid, title, mod, desc, is_p in hyp_specs:
            registry.register_hypothesis(
                hypothesis_id=hid, title=title, module=mod, description=desc, is_primary=is_p
            )

        primary_strategy = FairValueTakerStrategy(
            name="R1-0_naive_phi", twap_correction=False, min_edge=0.015
        )
        candidates: list[Strategy] = [
            primary_strategy,
            FairValueTakerStrategy(name="R1-TWAP_phi", twap_correction=True, min_edge=0.015),
            FairValueTakerStrategy(name="R1-TWAP_edge025", twap_correction=True, min_edge=0.025),
            BuyFavoriteStrategy(),
        ]
        risk_cfg = RiskConfig()
        data_hash = stable_hash([m["slug"] for m in included])
        git_commit = get_git_commit()

        grid_out = run_sensitivity_grid(
            strategy=primary_strategy,
            markets=included,
            spot_rows=spot_rows,
            poly_snaps_by_slug=poly_snaps_by_slug,
            poly_deltas_by_slug=poly_deltas_by_slug,
            poly_trades_by_slug=poly_trades_by_slug,
            binance_trades=bt_rows,
            fee_engine=fee_engine,
            risk_config=risk_cfg,
            rtt_p50_ms=rtt_p50,
            rtt_p95_ms=rtt_p95,
            decision_offset_from_end_s=decision_offset_from_end_s,
            n_markets_total=n_total,
            n_markets_excluded=n_excluded,
            git_commit=git_commit,
            candidate_strategies=candidates,
            pbo_n_splits=8,
            registry=registry,
            hypothesis_id="SENS-GRID",
            data_window_hash=data_hash,
        )

        base_decisions = grid_out.pop("_base_decisions")
        candidate_decisions = grid_out.pop("_candidate_decisions")

        adaptivity_out = simulate_adaptivity_vs_equal(
            candidate_decisions,
            min_samples_per_arm=20,
            include_history=False,
        )
        drift_out = _evaluate_drift_and_loss_on_decisions(base_decisions)

        micro = _estimate_empirical_microstructure(
            markets=included,
            poly_snaps_by_slug=poly_snaps_by_slug,
            poly_deltas_by_slug=poly_deltas_by_slug,
            fee_engine=fee_engine,
            decision_offset_from_end_s=decision_offset_from_end_s,
            probe_size_usd=25.0,
        )
        latest_sched = fee_engine.get_schedule_asof(effective_end)
        feasibility = analyze_bankroll_feasibility(
            fee_schedule=latest_sched,
            median_spread=micro["bucket_spreads"],
            median_slippage=micro["bucket_slips"],
        )
        feasibility["empirical_microstructure"] = {
            "n_books_measured": micro["n_books_measured"],
            "overall_median_spread_pp": round(micro["median_spread_pp"], 5),
            "overall_median_slippage_pp": round(micro["median_slippage_pp"], 5),
        }

        summary: dict[str, Any] = {
            "generated_utc": dt.datetime.now(dt.UTC).isoformat(),
            "git_commit": git_commit,
            "freeze_ts_ns": freeze_ts_ns,
            "effective_end_ts_ns": effective_end,
            "holdout_unlock": False,
            "decision_offset_from_end_s": decision_offset_from_end_s,
            "n_markets_total": n_total,
            "n_markets_included": len(included),
            "n_markets_excluded": n_excluded,
            "exclusion_counts": excl.counts_by_reason,
            "global_trials": registry.get_trial_count(),
            "sensitivity_grid": grid_out,
            "adaptivity_study": adaptivity_out,
            "drift_monitoring": drift_out,
            "bankroll_feasibility": feasibility,
        }
        (out_dir / "sensitivity_summary.json").write_text(
            json.dumps(summary, indent=2), encoding="utf-8"
        )
        return summary
    finally:
        registry.close()


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for Phase 2 Amendment 1 Sensitivity, Adaptivity & $25 Feasibility study."""
    parser = argparse.ArgumentParser(
        description="Run Amendment 1 Sensitivity Grid, Adaptivity & $25 Capital Feasibility study."
    )
    parser.add_argument("--metadata-db", type=Path, default=Path("data/metadata.sqlite"))
    parser.add_argument("--raw-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--cache-dir", type=Path, default=Path("research_out/cache"))
    parser.add_argument("--out-dir", type=Path, default=Path("research_out"))
    parser.add_argument("--freeze-ts-ns", type=int, default=DEFAULT_FREEZE_TS_NS)
    parser.add_argument("--end-ts-ns", type=int, default=None)
    parser.add_argument("--decision-offset-s", type=float, default=300.0)
    args = parser.parse_args(list(argv) if argv is not None else None)

    summary = run_sensitivity_study(
        metadata_db=args.metadata_db,
        raw_dir=args.raw_dir,
        cache_dir=args.cache_dir,
        out_dir=args.out_dir,
        freeze_ts_ns=args.freeze_ts_ns,
        decision_offset_from_end_s=args.decision_offset_s,
        end_ts_ns=args.end_ts_ns,
    )
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
