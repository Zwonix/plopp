"""Executable Phase 2 R1 Primary Fair-Value Study on the frozen discovery dataset."""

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
    extract_pit_features_asof,
    find_asof_row,
    load_study_bundle,
)
from plopp.research.registry import ExperimentRegistry, get_git_commit, stable_hash
from plopp.research.risk import RiskConfig
from plopp.research.runner import (
    Always50Strategy,
    BuyFavoriteStrategy,
    ExperimentRunner,
    FairValueTakerStrategy,
    GLMFairValueStrategy,
    RandomBaselineStrategy,
    fit_l2_logistic,
    logit,
    naive_phi_prob,
    purged_kfold_splits,
)
from plopp.research.simulator import SimulationConfig, reconstruct_book_asof, run_replay_simulation
from plopp.research.stats import stratify_amendment1_regimes, summarize_simulation
from plopp.research.strategy import DecisionContext


def _build_feature_table(
    *,
    markets: list[dict[str, Any]],
    spot_rows: list[dict[str, Any]],
    poly_snaps_by_slug: dict[str, dict[str, list[dict[str, Any]]]],
    poly_trades_by_slug: dict[str, list[dict[str, Any]]],
    binance_trades: list[dict[str, Any]],
    fee_engine: TimeVersionedFeeEngine,
    decision_offset_s: float = 300.0,
    poly_deltas_by_slug: dict[str, dict[str, list[dict[str, Any]]]] | None = None,
) -> list[dict[str, Any]]:
    """Extract strictly point-in-time feature rows for each included market window."""
    spot_ts = [int(r["recv_ts_ns"]) for r in spot_rows]
    bt_ts = [int(r["recv_ts_ns"]) for r in binance_trades]
    rows: list[dict[str, Any]] = []

    for m in markets:
        slug = m["slug"]
        w_start = int(m["start_ts_ns"])
        w_end = int(m["end_ts_ns"])
        dec_ts = w_end - int(decision_offset_s * 1_000_000_000)

        s_end_idx = bisect.bisect_right(spot_ts, dec_ts)
        if s_end_idx == 0:
            continue
        pit_spots = spot_rows[max(0, s_end_idx - 120) : s_end_idx]

        bt_end_idx = bisect.bisect_right(bt_ts, dec_ts)
        bt_start_idx = bisect.bisect_left(bt_ts, dec_ts - 35_000_000_000, 0, bt_end_idx)
        pit_bt = binance_trades[bt_start_idx:bt_end_idx]

        up_rows = poly_snaps_by_slug.get(slug, {}).get("Up", [])
        dn_rows = poly_snaps_by_slug.get(slug, {}).get("Down", [])
        up_ts = [int(r["recv_ts_ns"]) for r in up_rows]
        dn_ts = [int(r["recv_ts_ns"]) for r in dn_rows]

        s_deltas = (poly_deltas_by_slug or {}).get(slug, {})
        up_d = s_deltas.get("Up", [])
        dn_d = s_deltas.get("Down", [])

        up_row = find_asof_row(up_rows, up_ts, dec_ts)
        up_view = reconstruct_book_asof(
            snaps=up_rows,
            snap_ts=up_ts,
            deltas=up_d,
            delta_ts=[int(r["recv_ts_ns"]) for r in up_d],
            target_ts_ns=dec_ts,
        )
        dn_view = reconstruct_book_asof(
            snaps=dn_rows,
            snap_ts=dn_ts,
            deltas=dn_d,
            delta_ts=[int(r["recv_ts_ns"]) for r in dn_d],
            target_ts_ns=dec_ts,
        )
        if not up_view.synced or not dn_view.synced or up_view.mid_price is None:
            continue

        pit_pt = [r for r in poly_trades_by_slug.get(slug, []) if int(r["recv_ts_ns"]) <= dec_ts]
        feats = extract_pit_features_asof(
            decision_ts_ns=dec_ts,
            spot_rows=pit_spots,
            poly_up_books=[up_row] if up_row else [],
            poly_trades=pit_pt,
            binance_trades=pit_bt,
        )
        if feats["spot_price"] is None:
            continue

        utc_h = dt.datetime.fromtimestamp(dec_ts // 1_000_000_000, tz=dt.timezone.utc).hour
        ctx = DecisionContext(
            decision_ts_ns=dec_ts,
            market_slug=slug,
            condition_id=str(m["condition_id"]),
            asset="btc",
            strike_price=float(m["price_to_beat"]),
            window_start_ts_ns=w_start,
            window_end_ts_ns=w_end,
            seconds_to_expiry=decision_offset_s,
            tick_size=float(m.get("tick_size") or 0.01),
            min_order_size=float(m.get("min_order_size") or 5.0),
            fee_schedule=fee_engine.get_schedule_asof(dec_ts),
            spot_price=float(feats["spot_price"]),
            spot_recv_ts_ns=int(feats["spot_recv_ts_ns"]),
            realized_vol_per_sqrt_s=float(feats["vol_per_sqrt_s"]),
            up_book=up_view,
            down_book=dn_view,
            features=feats,
        )

        p_phi = naive_phi_prob(ctx, twap_correction=False)
        p_phi_twap = naive_phi_prob(ctx, twap_correction=True)
        mkt_p = float(up_view.mid_price)

        rows.append(
            {
                "slug": slug,
                "y": 1 if m["winning_outcome"] == "Up" else 0,
                "mkt_p": mkt_p,
                "logit_mkt": logit(mkt_p),
                "p_phi": p_phi,
                "logit_phi": logit(p_phi),
                "p_phi_twap": p_phi_twap,
                "logit_phi_twap": logit(p_phi_twap),
                "ob_imbalance": float(feats["ob_imbalance"]),
                "trade_flow_imb": float(feats["trade_flow_imb"]),
                "ret_5s_bps": float(feats["ret_5s"]) * 10000.0,
                "vol_ratio": float(feats["vol_ratio"]) - 1.0,
                "hour_sin": math.sin(2.0 * math.pi * utc_h / 24.0),
                "hour_cos": math.cos(2.0 * math.pi * utc_h / 24.0),
                "realized_vol": float(feats["vol_per_sqrt_s"]),
                "utc_hour": utc_h,
            }
        )
    return rows


def run_purged_glm_oos(
    *,
    hypothesis_id: str,
    feature_cols: list[str],
    feat_rows: list[dict[str, Any]],
    markets_by_slug: dict[str, dict[str, Any]],
    registry: ExperimentRegistry,
    spot_rows: list[dict[str, Any]],
    poly_snaps_by_slug: dict[str, dict[str, list[dict[str, Any]]]],
    poly_deltas_by_slug: dict[str, dict[str, list[dict[str, Any]]]],
    poly_trades_by_slug: dict[str, list[dict[str, Any]]],
    binance_trades: list[dict[str, Any]],
    fee_engine: TimeVersionedFeeEngine,
    risk_config: RiskConfig,
    sim_config: SimulationConfig,
    n_markets_total: int,
    n_markets_excluded: int,
    data_window_hash: str,
    l2: float = 2.0,
) -> dict[str, Any]:
    """Train L2 logistic weights per purged CV train fold and run live-parity strategy on OOS folds."""
    registry.require_registered(hypothesis_id)
    trial_num = registry.increment_trial_counter()
    git_commit = get_git_commit()
    cfg_hash = stable_hash(
        {
            "strategy": f"{hypothesis_id}_glm",
            "feature_cols": feature_cols,
            "l2": l2,
            "risk": risk_config.model_dump(),
            "sim": {
                "offset": sim_config.decision_offset_from_end_s,
                "latency_ms": sim_config.latency_ms,
                "fee_mult": sim_config.fee_multiplier,
                "slip_mult": sim_config.slippage_multiplier,
                "seed": sim_config.seed,
            },
        }
    )
    exp_id = f"{hypothesis_id}-t{trial_num:04d}-{cfg_hash[:6]}"

    n = len(feat_rows)
    oos_decisions: list[dict[str, Any]] = []
    f_probs: list[float] = []
    m_probs: list[float] = []
    y_list: list[int] = []

    if n >= 6:
        X = np.array([[1.0, *[float(r[c]) for c in feature_cols]] for r in feat_rows], dtype=float)
        y = np.array([int(r["y"]) for r in feat_rows], dtype=float)

        for train_idx, test_idx in purged_kfold_splits(n, k=5, embargo=1):
            mu = np.mean(X[train_idx, 1:], axis=0)
            sd = np.std(X[train_idx, 1:], axis=0)
            sd[sd < 1e-8] = 1.0
            X_tr = X[train_idx].copy()
            X_tr[:, 1:] = (X_tr[:, 1:] - mu) / sd
            w = fit_l2_logistic(X_tr, y[train_idx], l2=l2)

            strat = GLMFairValueStrategy(
                name=f"{hypothesis_id}_glm",
                feature_cols=feature_cols,
                mu=mu.tolist(),
                sd=sd.tolist(),
                weights=w.tolist(),
            )
            test_markets = [
                markets_by_slug[feat_rows[i]["slug"]]
                for i in test_idx
                if feat_rows[i]["slug"] in markets_by_slug
            ]
            sim_fold = run_replay_simulation(
                strategy=strat,
                markets=test_markets,
                spot_rows=spot_rows,
                poly_snaps_by_slug=poly_snaps_by_slug,
                poly_deltas_by_slug=poly_deltas_by_slug,
                poly_trades_by_slug=poly_trades_by_slug,
                binance_trades=binance_trades,
                fee_engine=fee_engine,
                risk_config=risk_config,
                sim_config=sim_config,
                git_commit=git_commit,
                config_hash=cfg_hash,
            )
            oos_decisions.extend(sim_fold["decisions"])

            X_te = X[test_idx].copy()
            X_te[:, 1:] = (X_te[:, 1:] - mu) / sd
            p_te = 1.0 / (1.0 + np.exp(-np.clip(X_te @ w, -12.0, 12.0)))
            for j, i in enumerate(test_idx):
                f_probs.append(max(0.02, min(0.98, float(p_te[j]))))
                m_probs.append(float(feat_rows[i]["mkt_p"]))
                y_list.append(int(feat_rows[i]["y"]))

    metrics = summarize_simulation(
        decisions=oos_decisions,
        forecast_probs=f_probs,
        market_probs=m_probs,
        outcomes_y=y_list,
        n_markets_total=n_markets_total,
        n_markets_excluded=n_markets_excluded,
        global_trials=trial_num,
        bankroll_usd=risk_config.bankroll_usd,
    )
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
    registry.record_decisions(exp_id, oos_decisions)
    return {"experiment_id": exp_id, "trial_number": trial_num, "metrics": metrics, "decisions": oos_decisions}


def run_r1_study() -> dict[str, Any]:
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
        caller="run_r1",
        trade_intervals_offsets_s=((335.0, 295.0),),
    )
    meta = bundle["meta"]
    spot_rows = bundle["spot_rows"]
    bt_rows = bundle["bt_rows"]
    poly_snaps_by_slug = bundle["poly_snaps_by_slug"]
    poly_deltas_by_slug = bundle["poly_deltas_by_slug"]
    poly_trades_by_slug = bundle["poly_trades_by_slug"]

    # Mechanical Amendment 1 exclusions (checking BOTH Up & Down books)
    excl = reader.evaluate_exclusions(
        markets=meta["markets"],
        gaps=meta["gaps"],
        clock_drifts=meta["clock_drift"],
        books_by_slug=bundle["up_books_by_slug"],
        down_books_by_slug=bundle["down_books_by_slug"],
        decision_offset_from_end_s=300.0,
    )
    included = excl.included_markets
    n_total = len(meta["markets"])
    n_excluded = len(excl.excluded_markets)

    # Measured empirical RTT from recorded latency_probes
    clob_rtts = sorted(float(p["rtt_ms"]) for p in meta["latency_probes"] if p["target"] == "polymarket_clob")
    rtt_p50 = float(np.percentile(clob_rtts, 50)) if clob_rtts else 70.0
    rtt_p95 = float(np.percentile(clob_rtts, 95)) if clob_rtts else 120.0

    feat_rows = _build_feature_table(
        markets=included,
        spot_rows=spot_rows,
        poly_snaps_by_slug=poly_snaps_by_slug,
        poly_trades_by_slug=poly_trades_by_slug,
        binance_trades=bt_rows,
        fee_engine=fee_engine,
        decision_offset_s=300.0,
        poly_deltas_by_slug=poly_deltas_by_slug,
    )
    mkt_probs = {r["slug"]: r["mkt_p"] for r in feat_rows}
    markets_by_slug = {m["slug"]: m for m in included}
    data_hash = stable_hash([m["slug"] for m in included])

    # Register ALL hypotheses BEFORE running any experiment
    specs = [
        ("BASE-50", "Baseline: Always 50%", "baseline", "Constant 0.50 forecast benchmark", False),
        ("BASE-RAND", "Baseline: Random Taker", "baseline", "Random Up/Down taker execution benchmark", False),
        ("BASE-MKT", "Baseline: Market Price Forecast", "baseline", "Polymarket mid-price as forecast", False),
        ("BASE-FAV", "Baseline: Buy Favorite", "baseline", "Always buy higher-probability outcome", False),
        ("R1-0", "R1 Primary: Naive Phi Fair Value", "R1", "Frozen Phi(ln(S/K)/(sigma*sqrt(T))) taker at executable ask", True),
        ("R1-1", "R1 + TWAP-60s Variance Correction", "R1", "Calibrated logit(mkt) + TWAP-adjusted Phi", True),
        ("R1-2", "R1 + Order-Book Imbalance", "R1", "Calibrated logit(mkt) + Phi + L2 top-5 imbalance", True),
        ("R1-3", "R1 + Trade-Flow Imbalance", "R1", "Calibrated logit(mkt) + Phi + 30s Binance flow imbalance", True),
        ("R1-4", "R1 + Lead-Lag 5s Spot Return", "R1", "Calibrated logit(mkt) + Phi + 5s spot return", True),
        ("R1-5", "R1 + Jump / Vol-of-Vol Ratio", "R1", "Calibrated logit(mkt) + Phi + short/long vol ratio", True),
        ("R1-6", "R1 + Intraday Vol Seasonality", "R1", "Calibrated logit(mkt) + Phi + UTC hour sin/cos", True),
    ]
    for hid, title, mod, desc, is_p in specs:
        registry.register_hypothesis(
            hypothesis_id=hid, title=title, module=mod, description=desc, is_primary=is_p
        )

    runner = ExperimentRunner(registry=registry, max_trials_per_run=30)
    risk_cfg = RiskConfig()
    base_sim = SimulationConfig(decision_offset_from_end_s=300.0, latency_ms=rtt_p50)

    results: dict[str, Any] = {}

    def _run(hid: str, strat, f_probs: dict[str, float], sim_cfg: SimulationConfig | None = None):
        out = runner.run_experiment(
            hypothesis_id=hid,
            strategy=strat,
            markets=included,
            n_markets_total=n_total,
            n_markets_excluded=n_excluded,
            spot_rows=spot_rows,
            poly_snaps_by_slug=poly_snaps_by_slug,
            poly_deltas_by_slug=poly_deltas_by_slug,
            poly_trades_by_slug=poly_trades_by_slug,
            binance_trades=bt_rows,
            fee_engine=fee_engine,
            risk_config=risk_cfg,
            sim_config=sim_cfg or base_sim,
            forecast_probs_by_slug=f_probs,
            market_probs_by_slug=mkt_probs,
            data_window_hash=data_hash,
        )
        results[hid] = out["metrics"]
        return out

    # 1. Baselines (BASE-FAV expresses implied P(Up) aligned with Up resolution)
    _run("BASE-50", Always50Strategy(), {r["slug"]: 0.5 for r in feat_rows})
    _run("BASE-RAND", RandomBaselineStrategy(seed=42), {r["slug"]: 0.5 for r in feat_rows})
    _run("BASE-MKT", Always50Strategy(), mkt_probs)
    fav_probs_up = {
        r["slug"]: (min(0.98, r["mkt_p"] + 0.04) if r["mkt_p"] >= 0.5 else max(0.02, r["mkt_p"] - 0.04))
        for r in feat_rows
    }
    _run("BASE-FAV", BuyFavoriteStrategy(), fav_probs_up)

    # 2. R1-0 Frozen Naive Phi computed inside Strategy.on_decision(ctx)
    phi_probs = {r["slug"]: r["p_phi"] for r in feat_rows}
    r1_0_out = _run("R1-0", FairValueTakerStrategy(name="R1-0_naive_phi", twap_correction=False), phi_probs)
    regime_slices_r1_0 = stratify_amendment1_regimes(r1_0_out["decisions"])

    # 3. R1-1 .. R1-6 One-at-a-time GLM additions running strictly via GLMFairValueStrategy.on_decision(ctx)
    ablation_cols = {
        "R1-1": ["logit_mkt", "logit_phi_twap"],
        "R1-2": ["logit_mkt", "logit_phi", "ob_imbalance"],
        "R1-3": ["logit_mkt", "logit_phi", "trade_flow_imb"],
        "R1-4": ["logit_mkt", "logit_phi", "ret_5s_bps"],
        "R1-5": ["logit_mkt", "logit_phi", "vol_ratio"],
        "R1-6": ["logit_mkt", "logit_phi", "hour_sin", "hour_cos"],
    }
    for hid, cols in ablation_cols.items():
        glm_out = run_purged_glm_oos(
            hypothesis_id=hid,
            feature_cols=cols,
            feat_rows=feat_rows,
            markets_by_slug=markets_by_slug,
            registry=registry,
            spot_rows=spot_rows,
            poly_snaps_by_slug=poly_snaps_by_slug,
            poly_deltas_by_slug=poly_deltas_by_slug,
            poly_trades_by_slug=poly_trades_by_slug,
            binance_trades=bt_rows,
            fee_engine=fee_engine,
            risk_config=risk_cfg,
            sim_config=base_sim,
            n_markets_total=n_total,
            n_markets_excluded=n_excluded,
            data_window_hash=data_hash,
            l2=2.0,
        )
        results[hid] = glm_out["metrics"]

    # 4. Sensitivity Grid on primary R1-0
    grid_cases = [
        ("base_p50", SimulationConfig(latency_ms=rtt_p50, fee_multiplier=1.0, slippage_multiplier=1.0)),
        ("fee_minus_50pct", SimulationConfig(latency_ms=rtt_p50, fee_multiplier=0.5, slippage_multiplier=1.0)),
        ("fee_plus_50pct", SimulationConfig(latency_ms=rtt_p50, fee_multiplier=1.5, slippage_multiplier=1.0)),
        ("latency_p95", SimulationConfig(latency_ms=rtt_p95, fee_multiplier=1.0, slippage_multiplier=1.0)),
        ("latency_2x_p95", SimulationConfig(latency_ms=2.0 * rtt_p95, fee_multiplier=1.0, slippage_multiplier=1.0)),
        ("slippage_plus_50pct", SimulationConfig(latency_ms=rtt_p50, fee_multiplier=1.0, slippage_multiplier=1.5)),
        ("pessimistic_corner", SimulationConfig(latency_ms=2.0 * rtt_p95, fee_multiplier=1.5, slippage_multiplier=1.5)),
    ]
    sensitivity: dict[str, Any] = {}
    for label, scfg in grid_cases:
        out = runner.run_experiment(
            hypothesis_id="R1-0",
            strategy=FairValueTakerStrategy(name=f"R1-0_{label}", twap_correction=False),
            markets=included,
            n_markets_total=n_total,
            n_markets_excluded=n_excluded,
            spot_rows=spot_rows,
            poly_snaps_by_slug=poly_snaps_by_slug,
            poly_deltas_by_slug=poly_deltas_by_slug,
            poly_trades_by_slug=poly_trades_by_slug,
            binance_trades=bt_rows,
            fee_engine=fee_engine,
            risk_config=risk_cfg,
            sim_config=scfg,
            forecast_probs_by_slug=phi_probs,
            market_probs_by_slug=mkt_probs,
            data_window_hash=data_hash,
        )
        sensitivity[label] = {
            "n_trades": out["metrics"]["n_trades"],
            "net_roi": out["metrics"]["net_roi"],
            "ci_low": out["metrics"]["ci_low"],
            "ci_high": out["metrics"]["ci_high"],
            "total_pnl_usd": out["metrics"]["total_pnl_usd"],
            "fees_usd": out["metrics"]["fees_usd"],
            "latency_cost_usd": out["metrics"]["latency_cost_usd"],
        }

    summary = {
        "generated_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        "git_commit": get_git_commit(),
        "freeze_ts_ns": DEFAULT_FREEZE_TS_NS,
        "n_markets_total": n_total,
        "n_markets_included": len(included),
        "n_markets_excluded": n_excluded,
        "exclusion_counts": excl.counts_by_reason,
        "rtt_p50_ms": round(rtt_p50, 2),
        "rtt_p95_ms": round(rtt_p95, 2),
        "global_trials": registry.get_trial_count(),
        "results": results,
        "regime_slices_R1_0": regime_slices_r1_0,
        "sensitivity_R1_0": sensitivity,
    }
    Path("research_out/r1_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    registry.close()
    return summary


if __name__ == "__main__":
    out = run_r1_study()
    print(json.dumps(out, indent=2))
