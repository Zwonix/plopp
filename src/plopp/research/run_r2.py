"""Phase 2 R2 Study: Time-to-expiry, cost vs. informativeness curve, hazard of decided outcome, and fixed vs. signal-triggered entry."""

from __future__ import annotations

import bisect
import datetime as dt
import json
import math
from pathlib import Path
from typing import Any

import numpy as np

from plopp.research.fees import TimeVersionedFeeEngine
from plopp.research.pit_reader import (
    DEFAULT_FREEZE_TS_NS,
    PointInTimeReader,
    book_row_to_view,
    extract_pit_features_asof,
    find_asof_row,
    load_study_bundle,
)
from plopp.research.registry import ExperimentRegistry, get_git_commit, stable_hash
from plopp.research.risk import PortfolioState, RiskConfig, RiskManager
from plopp.research.runner import ExperimentRunner, FairValueTakerStrategy, naive_phi_prob
from plopp.research.simulator import (
    FillResult,
    ReplayAdapter,
    SimulationConfig,
    reconstruct_book_asof,
    settle_binary_position,
    walk_book_taker,
)
from plopp.research.stats import (
    brier_score,
    diebold_mariano_clustered,
    log_loss,
    stratify_amendment1_regimes,
    summarize_simulation,
)
from plopp.research.strategy import DecisionContext, OrderIntent

FIXED_HORIZONS_S = [750.0, 600.0, 450.0, 300.0, 180.0, 120.0, 60.0, 30.0]


def evaluate_hazard_and_cost_at_horizon(
    *,
    markets: list[dict[str, Any]],
    spot_rows: list[dict[str, Any]],
    poly_snaps_by_slug: dict[str, dict[str, list[dict[str, Any]]]],
    fee_engine: TimeVersionedFeeEngine,
    horizon_s: float,
    probe_size_usd: float = 50.0,
) -> dict[str, Any]:
    """Measure informativeness, decided-outcome hazard, and executable cost at `horizon_s` before expiry."""
    spot_ts = [int(r["recv_ts_ns"]) for r in spot_rows]
    p_mkt_list: list[float] = []
    p_phi_list: list[float] = []
    p_twap_list: list[float] = []
    y_list: list[int] = []
    spreads: list[float] = []
    fee_pps: list[float] = []
    slip_pps: list[float] = []
    decided_90 = 0
    decided_95 = 0

    for m in markets:
        slug = m["slug"]
        w_start = int(m["start_ts_ns"])
        w_end = int(m["end_ts_ns"])
        dec_ts = w_end - int(horizon_s * 1e9)

        s_end = bisect.bisect_right(spot_ts, dec_ts)
        if s_end == 0:
            continue
        pit_spots = spot_rows[max(0, s_end - 120) : s_end]

        up_rows = poly_snaps_by_slug.get(slug, {}).get("Up", [])
        dn_rows = poly_snaps_by_slug.get(slug, {}).get("Down", [])
        up_row = find_asof_row(up_rows, [int(r["recv_ts_ns"]) for r in up_rows], dec_ts)
        dn_row = find_asof_row(dn_rows, [int(r["recv_ts_ns"]) for r in dn_rows], dec_ts)
        up_view = book_row_to_view(up_row)
        dn_view = book_row_to_view(dn_row)
        if not up_view.synced or not dn_view.synced or up_view.mid_price is None or up_view.best_ask is None:
            continue

        feats = extract_pit_features_asof(
            decision_ts_ns=dec_ts,
            spot_rows=pit_spots,
            poly_up_books=[up_row] if up_row else [],
            poly_trades=[],
            binance_trades=[],
        )
        if feats["spot_price"] is None:
            continue

        sched = fee_engine.get_schedule_asof(dec_ts)
        ctx = DecisionContext(
            decision_ts_ns=dec_ts,
            market_slug=slug,
            condition_id=str(m["condition_id"]),
            asset="btc",
            strike_price=float(m["price_to_beat"]),
            window_start_ts_ns=w_start,
            window_end_ts_ns=w_end,
            seconds_to_expiry=horizon_s,
            tick_size=float(m.get("tick_size") or 0.01),
            min_order_size=float(m.get("min_order_size") or 5.0),
            fee_schedule=sched,
            spot_price=float(feats["spot_price"]),
            spot_recv_ts_ns=int(feats["spot_recv_ts_ns"]),
            realized_vol_per_sqrt_s=float(feats["vol_per_sqrt_s"]),
            up_book=up_view,
            down_book=dn_view,
            features=feats,
        )

        pm = float(up_view.mid_price)
        p_phi = naive_phi_prob(ctx, twap_correction=False)
        p_twap = naive_phi_prob(ctx, twap_correction=True)
        y = 1 if m["winning_outcome"] == "Up" else 0

        p_mkt_list.append(pm)
        p_phi_list.append(p_phi)
        p_twap_list.append(p_twap)
        y_list.append(y)

        if max(pm, 1.0 - pm) >= 0.90:
            decided_90 += 1
        if max(pm, 1.0 - pm) >= 0.95:
            decided_95 += 1

        if up_view.spread is not None:
            spreads.append(float(up_view.spread))
        fee_per_sh = TimeVersionedFeeEngine.compute_fee_usd(
            shares=1.0, price=up_view.best_ask, is_maker=False, schedule=sched
        )
        fee_pps.append(fee_per_sh)
        fill_probe = walk_book_taker(
            book=up_view,
            side="BUY",
            size_usd=probe_size_usd,
            tick_size=ctx.tick_size,
            min_order_size=ctx.min_order_size,
            fee_schedule=sched,
        )
        if fill_probe.filled:
            slip_pps.append(fill_probe.slippage_pp)

    n = len(y_list)
    if n == 0:
        return {"horizon_s": horizon_s, "n_valid": 0}

    pm_arr = np.array(p_mkt_list, dtype=float)
    phi_arr = np.array(p_phi_list, dtype=float)
    tw_arr = np.array(p_twap_list, dtype=float)
    y_arr = np.array(y_list, dtype=float)

    dm_phi = diebold_mariano_clustered((phi_arr - y_arr) ** 2, (pm_arr - y_arr) ** 2)
    dm_tw = diebold_mariano_clustered((tw_arr - y_arr) ** 2, (pm_arr - y_arr) ** 2)

    med_spread = float(np.median(spreads)) if spreads else 0.0
    med_fee = float(np.median(fee_pps)) if fee_pps else 0.0
    med_slip = float(np.median(slip_pps)) if slip_pps else 0.0

    return {
        "horizon_s": horizon_s,
        "n_valid": n,
        "hazard_decided_90_pct": round((decided_90 / n) * 100.0, 1),
        "hazard_decided_95_pct": round((decided_95 / n) * 100.0, 1),
        "brier_market": round(brier_score(pm_arr, y_arr), 5),
        "brier_phi": round(brier_score(phi_arr, y_arr), 5),
        "brier_twap": round(brier_score(tw_arr, y_arr), 5),
        "logloss_market": round(log_loss(pm_arr, y_arr), 5),
        "logloss_phi": round(log_loss(phi_arr, y_arr), 5),
        "logloss_twap": round(log_loss(tw_arr, y_arr), 5),
        "dm_phi_p": dm_phi["p_value"],
        "dm_twap_p": dm_tw["p_value"],
        "median_spread_pp": round(med_spread, 4),
        "median_fee_pp": round(med_fee, 4),
        "median_slip_50usd_pp": round(med_slip, 4),
        "total_cost_50usd_pp": round(0.5 * med_spread + med_fee + med_slip, 4),
    }


def run_signal_triggered_replay(
    *,
    markets: list[dict[str, Any]],
    spot_rows: list[dict[str, Any]],
    poly_snaps_by_slug: dict[str, dict[str, list[dict[str, Any]]]],
    poly_trades_by_slug: dict[str, list[dict[str, Any]]],
    binance_trades: list[dict[str, Any]],
    fee_engine: TimeVersionedFeeEngine,
    risk_config: RiskConfig,
    latency_ms: float,
    fee_multiplier: float = 1.0,
    slippage_multiplier: float = 1.0,
    min_edge: float = 0.02,
    hazard_cap_prob: float = 0.90,
    scan_step_s: float = 15.0,
    start_horizon_s: float = 750.0,
    stop_horizon_s: float = 60.0,
    twap_correction: bool = True,
    git_commit: str = "unknown",
    config_hash: str = "r2trig",
    poly_deltas_by_slug: dict[str, dict[str, list[dict[str, Any]]]] | None = None,
) -> dict[str, Any]:
    """Signal-triggered entry: scans point-in-time every `scan_step_s` and enters first qualifying signal."""
    import random

    rng = random.Random(42)
    risk_mgr = RiskManager(risk_config)
    portfolio = PortfolioState(
        equity_usd=risk_config.bankroll_usd,
        peak_equity_usd=risk_config.bankroll_usd,
    )
    spot_ts = [int(r["recv_ts_ns"]) for r in spot_rows]
    bt_ts = [int(r["recv_ts_ns"]) for r in binance_trades]

    decisions: list[dict[str, Any]] = []
    f_probs: list[float] = []
    m_probs: list[float] = []
    y_list: list[int] = []
    entry_horizons: list[float] = []

    for m in markets:
        slug = m["slug"]
        w_start = int(m["start_ts_ns"])
        w_end = int(m["end_ts_ns"])
        up_rows = poly_snaps_by_slug.get(slug, {}).get("Up", [])
        dn_rows = poly_snaps_by_slug.get(slug, {}).get("Down", [])
        up_ts = [int(r["recv_ts_ns"]) for r in up_rows]
        dn_ts = [int(r["recv_ts_ns"]) for r in dn_rows]
        slug_deltas = (poly_deltas_by_slug or {}).get(slug, {})
        up_deltas = slug_deltas.get("Up", [])
        dn_deltas = slug_deltas.get("Down", [])
        up_d_ts = [int(r["recv_ts_ns"]) for r in up_deltas]
        dn_d_ts = [int(r["recv_ts_ns"]) for r in dn_deltas]
        slug_trades = poly_trades_by_slug.get(slug, [])
        trades_by_out = {
            outc: [tr for tr in slug_trades if tr.get("outcome") in (outc, None)]
            for outc in ("Up", "Down")
        }

        entered = False
        last_reason = "no_trigger_in_window"
        last_ctx_p = None
        last_mkt_p = None
        h = start_horizon_s

        while h >= stop_horizon_s:
            dec_ts = w_end - int(h * 1_000_000_000)
            h -= scan_step_s
            day_utc = dt.datetime.fromtimestamp(dec_ts // 1_000_000_000, tz=dt.timezone.utc).strftime("%Y-%m-%d")
            utc_hour = dt.datetime.fromtimestamp(dec_ts // 1_000_000_000, tz=dt.timezone.utc).hour
            portfolio.reset_day_if_needed(day_utc)

            s_end = bisect.bisect_right(spot_ts, dec_ts)
            if s_end == 0:
                continue
            pit_spots = spot_rows[max(0, s_end - 120) : s_end]
            up_row = find_asof_row(up_rows, up_ts, dec_ts)
            up_view = reconstruct_book_asof(
                snaps=up_rows, snap_ts=up_ts, deltas=up_deltas, delta_ts=up_d_ts, target_ts_ns=dec_ts
            )
            dn_view = reconstruct_book_asof(
                snaps=dn_rows, snap_ts=dn_ts, deltas=dn_deltas, delta_ts=dn_d_ts, target_ts_ns=dec_ts
            )
            if not up_view.synced or not dn_view.synced or up_view.mid_price is None:
                continue

            # Hazard-of-decided-outcome filter: skip once outcome is effectively locked in
            if max(up_view.mid_price, 1.0 - up_view.mid_price) >= hazard_cap_prob:
                last_reason = "hazard_decided_outcome_filter"
                continue

            bt_end = bisect.bisect_right(bt_ts, dec_ts)
            bt_start = bisect.bisect_left(bt_ts, dec_ts - 35_000_000_000, 0, bt_end)
            pit_pt = [r for r in poly_trades_by_slug.get(slug, []) if int(r["recv_ts_ns"]) <= dec_ts]
            feats = extract_pit_features_asof(
                decision_ts_ns=dec_ts,
                spot_rows=pit_spots,
                poly_up_books=[up_row] if up_row else [],
                poly_trades=pit_pt,
                binance_trades=binance_trades[bt_start:bt_end],
            )
            if feats["spot_price"] is None:
                continue

            sched = fee_engine.get_schedule_asof(dec_ts)
            ctx = DecisionContext(
                decision_ts_ns=dec_ts,
                market_slug=slug,
                condition_id=str(m["condition_id"]),
                asset="btc",
                strike_price=float(m["price_to_beat"]),
                window_start_ts_ns=w_start,
                window_end_ts_ns=w_end,
                seconds_to_expiry=h + scan_step_s,
                tick_size=float(m.get("tick_size") or 0.01),
                min_order_size=float(m.get("min_order_size") or 5.0),
                fee_schedule=sched,
                spot_price=float(feats["spot_price"]),
                spot_recv_ts_ns=int(feats["spot_recv_ts_ns"]),
                realized_vol_per_sqrt_s=float(feats["vol_per_sqrt_s"]),
                up_book=up_view,
                down_book=dn_view,
                features=feats,
            )

            p_up = naive_phi_prob(ctx, twap_correction=twap_correction)
            p_dn = 1.0 - p_up
            last_ctx_p = p_up
            last_mkt_p = up_view.mid_price

            up_ask = up_view.best_ask
            dn_ask = dn_view.best_ask
            if up_ask is None or dn_ask is None:
                continue
            edge_up = p_up - up_ask
            edge_dn = p_dn - dn_ask
            if edge_up >= edge_dn and edge_up >= min_edge:
                intent = OrderIntent("Up", "BUY", "TAKER", up_ask, 100.0, p_up, up_view.mid_price, edge_up, "r2_trig_up", feats)
            elif edge_dn > edge_up and edge_dn >= min_edge:
                intent = OrderIntent("Down", "BUY", "TAKER", dn_ask, 100.0, p_dn, dn_view.mid_price or (1.0 - up_view.mid_price), edge_dn, "r2_trig_dn", feats)
            else:
                continue

            rdec = risk_mgr.evaluate_and_size(intent, ctx, portfolio, fee_multiplier=fee_multiplier)
            if not rdec.approved:
                last_reason = f"risk:{rdec.reason}"
                if rdec.reason in ("max_drawdown_breaker", "daily_loss_limit", "losing_streak_cooldown"):
                    # Portfolio-level halt: do not keep scanning every 15s tick in this window
                    break
                continue

            lat_ms = max(1.0, latency_ms * rng.uniform(0.85, 1.15))
            adapter = ReplayAdapter(
                books_by_outcome={"Up": (up_rows, up_ts), "Down": (dn_rows, dn_ts)},
                deltas_by_outcome={"Up": (up_deltas, up_d_ts), "Down": (dn_deltas, dn_d_ts)},
                trades_by_outcome=trades_by_out,
                latency_ns=int(lat_ms * 1_000_000),
                fee_multiplier=fee_multiplier,
                slippage_multiplier=slippage_multiplier,
            )
            exec_res = adapter.execute(intent, rdec.sized_usd, ctx)
            fill: FillResult = exec_res["fill"]
            if not fill.filled:
                last_reason = f"fill:{fill.reason}"
                continue

            portfolio.open_exposure_usd += fill.filled_usd
            portfolio.exposure_by_asset["btc"] += fill.filled_usd
            portfolio.exposure_by_window[slug] += fill.filled_usd
            pnl_usd = settle_binary_position(
                outcome_bought=intent.outcome,
                side="BUY",
                filled_shares=fill.filled_shares,
                filled_usd=fill.filled_usd,
                fee_usd=fill.fee_usd,
                winning_outcome=m["winning_outcome"],
            )
            portfolio.record_settlement(
                pnl_usd, "btc", slug, fill.filled_usd, risk_config.losing_streak_limit, risk_config.cooldown_windows
            )
            arrival_ba = exec_res.get("arrival_best_ask")
            lat_cost = max(0.0, (float(arrival_ba) - intent.limit_price) * fill.filled_shares) if arrival_ba is not None else 0.0

            decisions.append(
                {
                    "market_slug": slug,
                    "decision_ts_ns": dec_ts,
                    "model_prob": intent.model_prob,
                    "market_price": intent.market_price,
                    "edge": intent.raw_edge,
                    "decision": "TRADE",
                    "skip_reason": None,
                    "side": "BUY",
                    "outcome": intent.outcome,
                    "filled_usd": fill.filled_usd,
                    "avg_fill_price": fill.avg_fill_price,
                    "fee_usd": fill.fee_usd,
                    "slippage_pp": fill.slippage_pp,
                    "realized_outcome": m["winning_outcome"],
                    "pnl_usd": pnl_usd,
                    "latency_cost_usd": lat_cost,
                    "git_commit": git_commit,
                    "config_hash": config_hash,
                    "model_version": "R2-TRIG:1.0",
                    "features": feats,
                    "utc_hour": utc_hour,
                    "realized_vol": feats["vol_per_sqrt_s"],
                }
            )
            f_probs.append(p_up)
            m_probs.append(float(up_view.mid_price))
            y_list.append(1 if m["winning_outcome"] == "Up" else 0)
            entry_horizons.append(ctx.seconds_to_expiry)
            entered = True
            break

        if not entered:
            decisions.append(
                {
                    "market_slug": slug,
                    "decision_ts_ns": w_end - int(stop_horizon_s * 1e9),
                    "model_prob": last_ctx_p,
                    "market_price": last_mkt_p,
                    "edge": None,
                    "decision": "SKIP",
                    "skip_reason": last_reason,
                    "side": None,
                    "outcome": None,
                    "filled_usd": 0.0,
                    "avg_fill_price": None,
                    "fee_usd": 0.0,
                    "slippage_pp": 0.0,
                    "realized_outcome": m["winning_outcome"],
                    "pnl_usd": 0.0,
                    "latency_cost_usd": 0.0,
                    "git_commit": git_commit,
                    "config_hash": config_hash,
                    "model_version": "R2-TRIG:1.0",
                    "features": {},
                }
            )
            if last_ctx_p is not None and last_mkt_p is not None:
                f_probs.append(float(last_ctx_p))
                m_probs.append(float(last_mkt_p))
                y_list.append(1 if m["winning_outcome"] == "Up" else 0)

    return {
        "decisions": decisions,
        "f_probs": f_probs,
        "m_probs": m_probs,
        "y_list": y_list,
        "entry_horizons_s": entry_horizons,
        "risk_triggers": dict(risk_mgr.trigger_counts),
        "final_equity_usd": round(portfolio.equity_usd, 2),
    }


def run_r2_study() -> dict[str, Any]:
    registry = ExperimentRegistry(Path("research_out/experiments.sqlite"))
    reader = PointInTimeReader(
        raw_dir=Path("data/raw"),
        metadata_db_path=Path("data/metadata.sqlite"),
        cache_dir=Path("research_out/cache"),
        registry=registry,
        freeze_ts_ns=DEFAULT_FREEZE_TS_NS,
    )
    fee_engine = TimeVersionedFeeEngine.from_sqlite(Path("data/metadata.sqlite"))

    bundle = load_study_bundle(
        reader,
        end_ts_ns=DEFAULT_FREEZE_TS_NS,
        caller="run_r2",
        trade_intervals_offsets_s=((800.0, 25.0),),
    )
    meta = bundle["meta"]
    spot_rows = bundle["spot_rows"]
    bt_rows = bundle["bt_rows"]
    poly_snaps_by_slug = bundle["poly_snaps_by_slug"]
    poly_deltas_by_slug = bundle["poly_deltas_by_slug"]
    books_flat_by_slug = bundle["up_books_by_slug"]
    down_books_by_slug = bundle["down_books_by_slug"]
    poly_trades_by_slug = bundle["poly_trades_by_slug"]

    clob_rtts = sorted(float(p["rtt_ms"]) for p in meta["latency_probes"] if p["target"] == "polymarket_clob")
    rtt_p50 = float(np.percentile(clob_rtts, 50)) if clob_rtts else 65.0
    rtt_p95 = float(np.percentile(clob_rtts, 95)) if clob_rtts else 115.0

    # Register R2 hypotheses BEFORE running
    for h in FIXED_HORIZONS_S:
        registry.register_hypothesis(
            hypothesis_id=f"R2-T{int(h)}",
            title=f"R2 Fixed Horizon T={int(h)}s",
            module="R2",
            description=f"Evaluate informativeness, hazard, cost, and TWAP-Phi taker ROI at {int(h)}s before expiry",
            is_primary=False,
        )
    registry.register_hypothesis(
        hypothesis_id="R2-TRIG",
        title="R2 Signal-Triggered Entry with Hazard Filter",
        module="R2",
        description="Point-in-time 15s scan from 750s to 60s before expiry entering first net-edge signal with max_p < 0.90 hazard cap",
        is_primary=False,
    )

    runner = ExperimentRunner(registry=registry, max_trials_per_run=25)
    risk_cfg = RiskConfig()
    n_total = len(meta["markets"])

    horizon_curve: list[dict[str, Any]] = []
    fixed_results: dict[str, Any] = {}

    for h in FIXED_HORIZONS_S:
        excl = reader.evaluate_exclusions(
            markets=meta["markets"],
            gaps=meta["gaps"],
            clock_drifts=meta["clock_drift"],
            books_by_slug=books_flat_by_slug,
            down_books_by_slug=down_books_by_slug,
            decision_offset_from_end_s=h,
        )
        inc = excl.included_markets
        curve_pt = evaluate_hazard_and_cost_at_horizon(
            markets=inc,
            spot_rows=spot_rows,
            poly_snaps_by_slug=poly_snaps_by_slug,
            fee_engine=fee_engine,
            horizon_s=h,
        )
        curve_pt["n_excluded"] = len(excl.excluded_markets)
        horizon_curve.append(curve_pt)

        # Build forecast maps at horizon h
        f_map: dict[str, float] = {}
        m_map: dict[str, float] = {}
        spot_ts = [int(r["recv_ts_ns"]) for r in spot_rows]
        for m in inc:
            slug = m["slug"]
            dec_ts = int(m["end_ts_ns"]) - int(h * 1e9)
            s_end = bisect.bisect_right(spot_ts, dec_ts)
            if s_end == 0:
                continue
            up_rows = poly_snaps_by_slug.get(slug, {}).get("Up", [])
            dn_rows = poly_snaps_by_slug.get(slug, {}).get("Down", [])
            up_row = find_asof_row(up_rows, [int(r["recv_ts_ns"]) for r in up_rows], dec_ts)
            dn_row = find_asof_row(dn_rows, [int(r["recv_ts_ns"]) for r in dn_rows], dec_ts)
            up_v = book_row_to_view(up_row)
            dn_v = book_row_to_view(dn_row)
            if not up_v.synced or up_v.mid_price is None:
                continue
            feats = extract_pit_features_asof(
                decision_ts_ns=dec_ts,
                spot_rows=spot_rows[max(0, s_end - 120) : s_end],
                poly_up_books=[up_row] if up_row else [],
                poly_trades=[],
                binance_trades=[],
            )
            if feats["spot_price"] is None:
                continue
            ctx = DecisionContext(
                decision_ts_ns=dec_ts,
                market_slug=slug,
                condition_id=str(m["condition_id"]),
                asset="btc",
                strike_price=float(m["price_to_beat"]),
                window_start_ts_ns=int(m["start_ts_ns"]),
                window_end_ts_ns=int(m["end_ts_ns"]),
                seconds_to_expiry=h,
                tick_size=float(m.get("tick_size") or 0.01),
                min_order_size=float(m.get("min_order_size") or 5.0),
                fee_schedule=fee_engine.get_schedule_asof(dec_ts),
                spot_price=float(feats["spot_price"]),
                spot_recv_ts_ns=int(feats["spot_recv_ts_ns"]),
                realized_vol_per_sqrt_s=float(feats["vol_per_sqrt_s"]),
                up_book=up_v,
                down_book=dn_v,
                features=feats,
            )
            f_map[slug] = naive_phi_prob(ctx, twap_correction=True)
            m_map[slug] = float(up_v.mid_price)

        hid = f"R2-T{int(h)}"
        out = runner.run_experiment(
            hypothesis_id=hid,
            strategy=FairValueTakerStrategy(name=f"{hid}_twap_phi", twap_correction=True, min_edge=0.015),
            markets=inc,
            n_markets_total=n_total,
            n_markets_excluded=len(excl.excluded_markets),
            spot_rows=spot_rows,
            poly_snaps_by_slug=poly_snaps_by_slug,
            poly_deltas_by_slug=poly_deltas_by_slug,
            poly_trades_by_slug=poly_trades_by_slug,
            binance_trades=bt_rows,
            fee_engine=fee_engine,
            risk_config=risk_cfg,
            sim_config=SimulationConfig(decision_offset_from_end_s=h, latency_ms=rtt_p50),
            forecast_probs_by_slug=f_map,
            market_probs_by_slug=m_map,
            data_window_hash=stable_hash([m["slug"] for m in inc]),
        )
        fixed_results[hid] = out["metrics"]

    # Signal-triggered entry (R2-TRIG) on markets passing base 300s exclusion check
    excl_trig = reader.evaluate_exclusions(
        markets=meta["markets"],
        gaps=meta["gaps"],
        clock_drifts=meta["clock_drift"],
        books_by_slug=books_flat_by_slug,
        down_books_by_slug=down_books_by_slug,
        decision_offset_from_end_s=300.0,
    )
    inc_trig = excl_trig.included_markets
    git_commit = get_git_commit()
    trial_num = registry.increment_trial_counter()
    trig_out = run_signal_triggered_replay(
        markets=inc_trig,
        spot_rows=spot_rows,
        poly_snaps_by_slug=poly_snaps_by_slug,
        poly_deltas_by_slug=poly_deltas_by_slug,
        poly_trades_by_slug=poly_trades_by_slug,
        binance_trades=bt_rows,
        fee_engine=fee_engine,
        risk_config=risk_cfg,
        latency_ms=rtt_p50,
        git_commit=git_commit,
    )
    trig_metrics = summarize_simulation(
        decisions=trig_out["decisions"],
        forecast_probs=trig_out["f_probs"],
        market_probs=trig_out["m_probs"],
        outcomes_y=trig_out["y_list"],
        n_markets_total=n_total,
        n_markets_excluded=len(excl_trig.excluded_markets),
        global_trials=trial_num,
        bankroll_usd=risk_cfg.bankroll_usd,
    )
    trig_metrics["risk_triggers"] = trig_out["risk_triggers"]
    trig_metrics["regime_slices"] = stratify_amendment1_regimes(trig_out["decisions"])
    trig_metrics["median_entry_horizon_s"] = (
        round(float(np.median(trig_out["entry_horizons_s"])), 1)
        if trig_out["entry_horizons_s"]
        else None
    )
    registry.record_experiment(
        experiment_id=f"R2-TRIG-t{trial_num:04d}",
        hypothesis_id="R2-TRIG",
        trial_number=trial_num,
        git_commit=git_commit,
        config_hash="r2trig",
        data_window_hash=stable_hash([m["slug"] for m in inc_trig]),
        status="completed",
        metrics=trig_metrics,
    )
    registry.record_decisions(f"R2-TRIG-t{trial_num:04d}", trig_out["decisions"])

    # Pessimistic corner sensitivity on R2-TRIG (must also count toward global trials!)
    pess_trial = registry.increment_trial_counter()
    pess_out = run_signal_triggered_replay(
        markets=inc_trig,
        spot_rows=spot_rows,
        poly_snaps_by_slug=poly_snaps_by_slug,
        poly_deltas_by_slug=poly_deltas_by_slug,
        poly_trades_by_slug=poly_trades_by_slug,
        binance_trades=bt_rows,
        fee_engine=fee_engine,
        risk_config=risk_cfg,
        latency_ms=2.0 * rtt_p95,
        fee_multiplier=1.5,
        slippage_multiplier=1.5,
        git_commit=git_commit,
        config_hash="r2trig_pess",
    )
    pess_metrics = summarize_simulation(
        decisions=pess_out["decisions"],
        forecast_probs=pess_out["f_probs"],
        market_probs=pess_out["m_probs"],
        outcomes_y=pess_out["y_list"],
        n_markets_total=n_total,
        n_markets_excluded=len(excl_trig.excluded_markets),
        global_trials=pess_trial,
        bankroll_usd=risk_cfg.bankroll_usd,
    )
    registry.record_experiment(
        experiment_id=f"R2-TRIG-PESS-t{pess_trial:04d}",
        hypothesis_id="R2-TRIG",
        trial_number=pess_trial,
        git_commit=git_commit,
        config_hash="r2trig_pess",
        data_window_hash=stable_hash([m["slug"] for m in inc_trig]),
        status="completed",
        metrics=pess_metrics,
    )

    summary = {
        "generated_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        "git_commit": git_commit,
        "global_trials": registry.get_trial_count(),
        "rtt_p50_ms": round(rtt_p50, 2),
        "rtt_p95_ms": round(rtt_p95, 2),
        "horizon_curve": horizon_curve,
        "fixed_results": fixed_results,
        "signal_triggered_R2_TRIG": trig_metrics,
        "signal_triggered_pessimistic": {
            "n_trades": pess_metrics["n_trades"],
            "net_roi": pess_metrics["net_roi"],
            "ci_low": pess_metrics["ci_low"],
            "ci_high": pess_metrics["ci_high"],
            "total_pnl_usd": pess_metrics["total_pnl_usd"],
            "fees_usd": pess_metrics["fees_usd"],
        },
    }
    Path("research_out/r2_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    registry.close()
    return summary


if __name__ == "__main__":
    print(json.dumps(run_r2_study(), indent=2))
