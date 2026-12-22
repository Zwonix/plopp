"""Comprehensive tests for adaptivity, Amendment 1 sensitivity grid, PBO/CSCV & $25 feasibility."""

from __future__ import annotations

import datetime as dt
import json
import math
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from plopp.research.adaptivity import (
    BayesianThompsonAllocator,
    CusumDriftDetector,
    RollingLossMonitor,
    simulate_adaptivity_vs_equal,
)
from plopp.research.fees import FeeSchedule, TimeVersionedFeeEngine
from plopp.research.pit_reader import DEFAULT_FREEZE_TS_NS, HoldoutAccessError
from plopp.research.registry import ExperimentRegistry
from plopp.research.risk import PortfolioState, RiskConfig, RiskManager
from plopp.research.run_sensitivity import (
    DEFAULT_BANKROLLS_USD,
    DEFAULT_PRICE_BUCKETS,
    analyze_bankroll_feasibility,
    run_sensitivity_grid,
    run_sensitivity_study,
)
from plopp.research.run_sensitivity import main as sensitivity_main
from plopp.research.runner import BuyFavoriteStrategy, FairValueTakerStrategy
from plopp.research.stats import brier_score, log_loss
from plopp.research.strategy import (
    DecisionContext,
    OrderBookView,
    OrderIntent,
    Strategy,
)
from plopp.storage.metadata_db import MetadataDB
from plopp.storage.schemas import SCHEMAS


def _ns_to_iso(ts_ns: int) -> str:
    sec, rem_ns = divmod(ts_ns, 1_000_000_000)
    base = dt.datetime.fromtimestamp(sec, tz=dt.UTC) + dt.timedelta(microseconds=rem_ns // 1_000)
    return base.strftime("%Y-%m-%dT%H:%M:%SZ")


def _write_pq(raw_dir: Path, source: str, table: str, rows: list[dict[str, Any]]) -> None:
    part_dir = raw_dir / f"source={source}" / f"table={table}" / "date=2026-12-16"
    part_dir.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows, schema=SCHEMAS[table]), part_dir / "part-0.parquet")


def test_cusum_drift_detector_two_sided_warmup_and_stationarity() -> None:
    """Verify two-sided Page-Hinkley/CUSUM triggers upward/downward and stays calm on stationary series."""
    with pytest.raises(ValueError):
        CusumDriftDetector(brier_threshold=0.0)
    with pytest.raises(ValueError):
        CusumDriftDetector(brier_delta=-0.01)
    with pytest.raises(ValueError):
        CusumDriftDetector(rolling_window=0)

    # 1. Stationary series around non-zero mean must NOT false-alarm
    det_stat = CusumDriftDetector(
        brier_threshold=0.30,
        brier_delta=0.015,
        roi_threshold=4.5,
        roi_delta=0.25,
        min_samples=10,
    )
    rng = np.random.default_rng(123)
    for idx in range(80):
        res = det_stat.update(
            brier_diff=-0.02 + float(rng.normal(0.0, 0.008)),
            roi_residual=0.05 + float(rng.normal(0.0, 0.15)),
            step_index=idx,
        )
        assert res["drift_detected"] is False
    assert det_stat.summary()["any_drift_detected"] is False

    # 2. Upward shift in brier_diff (skill loss) triggers after warmup only
    det_up = CusumDriftDetector(brier_threshold=0.25, brier_delta=0.01, min_samples=10)
    for idx in range(10):
        # Even a huge spike during warmup must not alarm before min_samples
        s = det_up.update(brier_diff=0.0 if idx < 9 else 0.5, step_index=idx)
        assert s["drift_detected"] is False
    det_up.reset()
    for idx in range(15):
        assert det_up.update(brier_diff=-0.02, step_index=idx)["drift_detected"] is False
    triggered_up = False
    for idx in range(15, 35):
        st = det_up.update(brier_diff=0.06, step_index=idx)
        if st["drift_detected"]:
            triggered_up = True
            assert st["brier_diff"]["direction"] == "up"
            assert "brier_diff" in st["drifted_channels"]
            break
    assert triggered_up is True

    # 3. Downward shift in roi_residual + reset_on_drift + NaN resilience
    det_down = CusumDriftDetector(
        roi_threshold=2.0,
        roi_delta=0.10,
        min_samples=5,
        reset_on_drift=True,
    )
    for idx in range(10):
        assert det_down.update(roi_residual=0.10, step_index=idx)["drift_detected"] is False
    # NaN ignored gracefully
    nan_state = det_down.update(brier_diff=float("nan"), roi_residual=float("inf"))
    assert nan_state["roi_residual"]["n_samples"] == 10

    alarms = 0
    for idx in range(10, 25):
        st = det_down.update(roi_residual=-0.90, step_index=idx)
        if st["drift_detected"]:
            alarms += 1
            assert st["roi_residual"]["direction"] == "down"
            assert "roi_residual" in st["drifted_channels"]
    assert alarms >= 1
    assert det_down.summary()["roi_residual"]["n_alarms"] == alarms

    # 4. Downward brier_diff shift + rolling_window smoothing
    det_brier_dn = CusumDriftDetector(
        brier_threshold=0.20,
        brier_delta=0.01,
        rolling_window=3,
        min_samples=6,
    )
    for idx in range(10):
        assert det_brier_dn.update(brier_diff=0.04, step_index=idx)["drift_detected"] is False
    dn_triggered = False
    for idx in range(10, 28):
        st = det_brier_dn.update(brier_diff=-0.05, step_index=idx)
        if st["drift_detected"]:
            dn_triggered = True
            assert st["brier_diff"]["direction"] == "down"
            break
    assert dn_triggered is True


def test_rolling_loss_monitor_matches_brier_and_log_loss() -> None:
    """Verify RollingLossMonitor tracks rolling Brier & Log Loss exactly vs stats.py and flags degradation."""
    with pytest.raises(ValueError):
        RollingLossMonitor(window=0)

    mon = RollingLossMonitor(window=5, alert_brier_excess=0.05, alert_logloss_excess=0.10, min_samples=4)
    assert mon.summary()["n_samples"] == 0

    m_probs = [0.7, 0.3, 0.8, 0.2, 0.6, 0.9, 0.85]
    b_probs = [0.5, 0.5, 0.5, 0.5, 0.5, 0.5, 0.5]
    ys = [1, 0, 1, 0, 1, 0, 0]  # last 2 predictions strongly wrong -> degraded rolling loss

    last_out: dict[str, Any] = {}
    for pm, pb, y in zip(m_probs, b_probs, ys):
        last_out = mon.update(pm, y, baseline_prob=pb)

    assert last_out["n_samples"] == 7
    assert last_out["rolling_n"] == 5
    exp_b_m = brier_score(m_probs[-5:], ys[-5:])
    exp_b_b = brier_score(b_probs[-5:], ys[-5:])
    exp_ll_m = log_loss(m_probs[-5:], ys[-5:])
    exp_ll_b = log_loss(b_probs[-5:], ys[-5:])

    assert last_out["rolling_brier_model"] == pytest.approx(exp_b_m, abs=1e-6)
    assert last_out["rolling_brier_baseline"] == pytest.approx(exp_b_b, abs=1e-6)
    assert last_out["rolling_logloss_model"] == pytest.approx(exp_ll_m, abs=1e-6)
    assert last_out["rolling_logloss_baseline"] == pytest.approx(exp_ll_b, abs=1e-6)
    assert last_out["alert"] is True
    assert last_out["brier_degraded"] is True
    assert last_out["logloss_degraded"] is True

    # Self-baseline mode (baseline_prob=None) tracks analytical expected calibration baseline
    mon_cal = RollingLossMonitor(window=10, min_samples=3)
    cal_out = mon_cal.update(0.8, 1)
    assert cal_out["rolling_brier_baseline"] == pytest.approx(0.8 * 0.2, abs=1e-6)
    assert cal_out["rolling_logloss_baseline"] == pytest.approx(
        -(0.8 * math.log(0.8) + 0.2 * math.log(0.2)), abs=1e-6
    )


def test_bayesian_thompson_allocator_and_causal_oos_simulation() -> None:
    """Verify min_samples_per_arm lock, Bayesian shrinkage, causality, and OOS comparison vs equal-weight."""
    with pytest.raises(ValueError):
        BayesianThompsonAllocator(arms=[])
    with pytest.raises(ValueError):
        BayesianThompsonAllocator(arms=["a", "a"])

    alloc = BayesianThompsonAllocator(
        arms=["strong", "weak"],
        min_samples_per_arm=15,
        prior_mean=0.0,
        prior_strength=20.0,
        prior_std=0.25,
        seed=7,
    )
    # Before min_samples_per_arm is met on BOTH arms, weights stay strictly equal (0.5 / 0.5)
    for i in range(15):
        alloc.update("strong", 0.40)
        if i < 14:
            alloc.update("weak", -0.40)
        assert alloc.is_warmed_up is False
        assert alloc.weights() == {"strong": pytest.approx(0.5), "weak": pytest.approx(0.5)}
    # Once the 15th sample arrives for "weak", warmup completes and weights shift to "strong"
    alloc.update("weak", -0.40)
    assert alloc.is_warmed_up is True
    w_post = alloc.weights()
    assert w_post["strong"] > 0.90
    assert w_post["strong"] + w_post["weak"] == pytest.approx(1.0, abs=1e-9)

    # Bayesian shrinkage keeps posterior mean shrunk between prior_mean (0.0) and sample mean (0.40)
    post_strong_mu, _ = alloc.posterior_params()["strong"]
    expected_mu = (20.0 * 0.0 + 15.0 * 0.40) / (20.0 + 15.0)
    assert post_strong_mu == pytest.approx(expected_mu, abs=1e-9)

    # Step-by-step discovery decision simulation: one profitable strategy vs one losing strategy
    t0 = 1_795_000_000_000_000_000
    good_decs = [
        {
            "market_slug": f"m-{i}",
            "decision_ts_ns": t0 + i * 900_000_000_000,
            "decision": "TRADE",
            "filled_usd": 20.0,
            "pnl_usd": 4.0 if i % 5 != 0 else -1.0,  # +15% net ROI
        }
        for i in range(60)
    ]
    bad_decs = [
        {
            "market_slug": f"m-{i}",
            "decision_ts_ns": t0 + i * 900_000_000_000,
            "decision": "TRADE",
            "filled_usd": 20.0,
            "pnl_usd": -3.0 if i % 4 != 0 else 1.0,  # -10% net ROI
        }
        for i in range(60)
    ]
    sim_res = simulate_adaptivity_vs_equal(
        {"good": good_decs, "bad": bad_decs},
        min_samples_per_arm=15,
        prior_std=0.3,
        seed=42,
    )
    assert sim_res["n_steps"] == 60
    assert sim_res["n_warmup_steps"] == 15
    assert sim_res["n_post_warmup_steps"] == 45
    assert sim_res["helps_out_of_sample"] is True
    assert sim_res["delta_pnl_usd"] > 0.0
    assert sim_res["delta_net_roi"] > 0.0
    for step_w in sim_res["weight_history"][:15]:
        assert step_w == {"good": 0.5, "bad": 0.5}

    # Causality check: mutating future decisions (i >= 30) cannot alter weight_history[:30]
    good_mut = [dict(d) for d in good_decs]
    bad_mut = [dict(d) for d in bad_decs]
    for i in range(30, 60):
        good_mut[i]["pnl_usd"] = -19.0
        bad_mut[i]["pnl_usd"] = 19.0
    sim_mut = simulate_adaptivity_vs_equal(
        {"good": good_mut, "bad": bad_mut},
        min_samples_per_arm=15,
        prior_std=0.3,
        seed=42,
    )
    assert sim_mut["weight_history"][:30] == sim_res["weight_history"][:30]

    # Empty / single-arm edge cases never help OOS
    assert simulate_adaptivity_vs_equal({})["helps_out_of_sample"] is False
    assert simulate_adaptivity_vs_equal({"only": good_decs})["helps_out_of_sample"] is False

    # select_arm() enforces least-sampled exploration during warmup & max_weight capping afterward
    capped_alloc = BayesianThompsonAllocator(
        arms=["a", "b", "c"],
        min_samples_per_arm=2,
        max_weight=0.60,
        prior_std=0.15,
        seed=11,
    )
    picks_warmup = []
    for _ in range(6):
        arm = capped_alloc.select_arm()
        picks_warmup.append(arm)
        capped_alloc.update(arm, 0.5 if arm == "a" else -0.2)
    assert set(picks_warmup) == {"a", "b", "c"}
    assert capped_alloc.is_warmed_up is True
    w_capped = capped_alloc.weights()
    assert all(w <= 0.60 + 1e-9 for w in w_capped.values())
    assert sum(w_capped.values()) == pytest.approx(1.0, abs=1e-9)


class _AlwaysBuyUpTestStrategy(Strategy):
    """Deterministic strategy buying Up when ask <= max_ask for testing sensitivity grid axes."""

    name = "test_up_buyer"
    version = "1.0"

    def __init__(self, *, model_prob: float = 0.85, max_ask: float = 0.70, name_suffix: str = "") -> None:
        self.name = f"test_up_buyer{name_suffix}"
        self._model_prob = model_prob
        self._max_ask = max_ask

    def params_dict(self) -> dict[str, Any]:
        return {"model_prob": self._model_prob, "max_ask": self._max_ask}

    def on_decision(self, ctx: DecisionContext) -> OrderIntent | None:
        ba = ctx.up_book.best_ask
        mid = ctx.up_book.mid_price
        if ba is None or mid is None or ba > self._max_ask:
            return None
        return OrderIntent(
            outcome="Up",
            side="BUY",
            order_type="TAKER",
            limit_price=ba,
            requested_usd=40.0,
            model_prob=self._model_prob,
            market_price=mid,
            raw_edge=self._model_prob - ba,
            reason="test_up",
            features=dict(ctx.features),
        )


def _build_grid_fixtures() -> dict[str, Any]:
    """Construct 24 chronological synthetic markets covering UTC blocks, holidays, vol terciles & latency deltas."""
    # Mix of non-holiday and holiday dates (Dec 24, Dec 25, Dec 31, Jan 1) across 00-08, 08-16, 16-24 UTC
    timestamps_dt = [
        dt.datetime(2026, 12, 18, 2, 0, tzinfo=dt.UTC),
        dt.datetime(2026, 12, 18, 4, 0, tzinfo=dt.UTC),
        dt.datetime(2026, 12, 18, 10, 0, tzinfo=dt.UTC),
        dt.datetime(2026, 12, 18, 12, 0, tzinfo=dt.UTC),
        dt.datetime(2026, 12, 18, 18, 0, tzinfo=dt.UTC),
        dt.datetime(2026, 12, 18, 20, 0, tzinfo=dt.UTC),
        dt.datetime(2026, 12, 19, 3, 0, tzinfo=dt.UTC),
        dt.datetime(2026, 12, 19, 11, 0, tzinfo=dt.UTC),
        dt.datetime(2026, 12, 19, 19, 0, tzinfo=dt.UTC),
        dt.datetime(2026, 12, 20, 5, 0, tzinfo=dt.UTC),
        dt.datetime(2026, 12, 20, 13, 0, tzinfo=dt.UTC),
        dt.datetime(2026, 12, 20, 21, 0, tzinfo=dt.UTC),
        dt.datetime(2026, 12, 21, 6, 0, tzinfo=dt.UTC),
        dt.datetime(2026, 12, 21, 14, 0, tzinfo=dt.UTC),
        dt.datetime(2026, 12, 21, 22, 0, tzinfo=dt.UTC),
        dt.datetime(2026, 12, 22, 7, 0, tzinfo=dt.UTC),
        dt.datetime(2026, 12, 22, 15, 0, tzinfo=dt.UTC),
        dt.datetime(2026, 12, 22, 23, 0, tzinfo=dt.UTC),
        # Holiday windows (must be excluded in holiday_slice["excluding_holidays"])
        dt.datetime(2026, 12, 24, 10, 0, tzinfo=dt.UTC),
        dt.datetime(2026, 12, 25, 14, 0, tzinfo=dt.UTC),
        dt.datetime(2026, 12, 26, 18, 0, tzinfo=dt.UTC),
        dt.datetime(2026, 12, 31, 9, 0, tzinfo=dt.UTC),
        dt.datetime(2027, 1, 1, 12, 0, tzinfo=dt.UTC),
        dt.datetime(2027, 1, 2, 20, 0, tzinfo=dt.UTC),
    ]

    markets: list[dict[str, Any]] = []
    spot_rows: list[dict[str, Any]] = []
    poly_snaps: dict[str, dict[str, list[dict[str, Any]]]] = {}
    poly_deltas: dict[str, dict[str, list[dict[str, Any]]]] = {}

    for idx, dec_dt in enumerate(timestamps_dt):
        dec_ts = int(dec_dt.timestamp()) * 1_000_000_000
        w_end = dec_ts + 300_000_000_000
        w_start = w_end - 900_000_000_000
        slug = f"grid-mkt-{idx:02d}"
        # Every market wins Up on non-holidays and loses on 2 holidays so holiday slice diverges cleanly
        win_out = "Down" if idx in (19, 22) else "Up"
        markets.append(
            {
                "slug": slug,
                "condition_id": f"0xc{idx}",
                "asset": "btc",
                "start_ts_ns": w_start,
                "end_ts_ns": w_end,
                "price_to_beat": 90000.0,
                "winning_outcome": win_out,
                "tick_size": 0.01,
                "min_order_size": 5.0,
            }
        )

        # Vary spot price oscillation across windows to populate Low / Mid / High realized vol terciles
        vol_amp = [2.0, 40.0, 200.0][idx % 3]
        for step in range(5):
            st = dec_ts - (5 - step) * 2_000_000_000
            px = 90000.0 + ((-1) ** step) * vol_amp
            spot_rows.append({"recv_ts_ns": st, "mid_price": px})
        spot_rows.append({"recv_ts_ns": dec_ts - 500_000_000, "mid_price": 90050.0})

        # Multi-level book: small top ask at 0.48 ($9.60) + deeper ask at 0.54 -> slippage scales with 1.5x!
        poly_snaps[slug] = {
            "Up": [
                {
                    "recv_ts_ns": dec_ts - 1_000_000_000,
                    "exchange_ts_ms": (dec_ts - 1_000_000_000) // 1_000_000,
                    "bids": [{"price": 0.46, "size": 200.0}],
                    "asks": [{"price": 0.48, "size": 20.0}, {"price": 0.54, "size": 500.0}],
                }
            ],
            "Down": [
                {
                    "recv_ts_ns": dec_ts - 1_000_000_000,
                    "exchange_ts_ms": (dec_ts - 1_000_000_000) // 1_000_000,
                    "bids": [{"price": 0.50, "size": 200.0}],
                    "asks": [{"price": 0.52, "size": 200.0}],
                }
            ],
        }
        # Book delta arriving at dec_ts + 160ms worsens ask to 0.60 at 2*p95 latency (240ms > 160ms),
        # while p50 (60ms) and p95 (120ms) still fill at 0.48/0.54!
        d_ts = dec_ts + 160_000_000
        poly_deltas[slug] = {
            "Up": [
                {
                    "recv_ts_ns": d_ts,
                    "exchange_ts_ms": d_ts // 1_000_000,
                    "side": "SELL",
                    "price": 0.48,
                    "size": 0.0,
                },
                {
                    "recv_ts_ns": d_ts,
                    "exchange_ts_ms": d_ts // 1_000_000,
                    "side": "SELL",
                    "price": 0.54,
                    "size": 0.0,
                },
                {
                    "recv_ts_ns": d_ts,
                    "exchange_ts_ms": d_ts // 1_000_000,
                    "side": "SELL",
                    "price": 0.60,
                    "size": 500.0,
                },
            ],
            "Down": [],
        }

    return {
        "markets": markets,
        "spot_rows": spot_rows,
        "poly_snaps": poly_snaps,
        "poly_deltas": poly_deltas,
        "fee_engine": TimeVersionedFeeEngine([FeeSchedule(0, "t", 0.05, 1.0, True, 0.2)]),
    }


def test_full_amendment1_sensitivity_grid_pbo_slices_and_gate1() -> None:
    """Verify 3x3x2 sensitivity grid, latency/fee/slippage axes, slices, PBO/CSCV & Promotion Gate #1."""
    fix = _build_grid_fixtures()
    # Pass intentionally reversed market order to verify internal chronological sorting
    reversed_markets = list(reversed(fix["markets"]))

    strat = _AlwaysBuyUpTestStrategy(model_prob=0.85, max_ask=0.70)
    candidates = [
        strat,
        _AlwaysBuyUpTestStrategy(model_prob=0.85, max_ask=0.50, name_suffix="_tight"),
        BuyFavoriteStrategy(),
    ]
    res = run_sensitivity_grid(
        strategy=strat,
        markets=reversed_markets,
        spot_rows=fix["spot_rows"],
        poly_snaps_by_slug=fix["poly_snaps"],
        poly_deltas_by_slug=fix["poly_deltas"],
        poly_trades_by_slug={},
        binance_trades=[],
        fee_engine=fix["fee_engine"],
        risk_config=RiskConfig(max_bet_usd=40.0, daily_loss_limit_usd=500.0, max_drawdown_pct=0.90),
        rtt_p50_ms=60.0,
        rtt_p95_ms=120.0,
        candidate_strategies=candidates,
        pbo_n_splits=8,
    )

    # 3 fees x 3 latencies x 2 slippages = 18 grid cells
    assert res["n_grid_cells"] == 18
    assert len(res["grid_cells"]) == 18

    marg = res["marginals"]
    assert marg["fees"]["0.5x"]["fees_usd"] < marg["fees"]["1.0x"]["fees_usd"] < marg["fees"]["1.5x"]["fees_usd"]
    assert marg["fees"]["0.5x"]["net_roi"] > marg["fees"]["1.5x"]["net_roi"]
    assert marg["slippage"]["1.5x"]["slippage_usd"] > marg["slippage"]["1.0x"]["slippage_usd"]
    assert marg["latency"]["2xp95"]["net_roi"] < marg["latency"]["p50"]["net_roi"]

    pess = marg["pessimistic_corner"]
    assert pess["cell_params"] == {
        "fee_multiplier": 1.5,
        "latency_label": "2xp95",
        "latency_ms": 240.0,
        "slippage_multiplier": 1.5,
    }
    assert pess["net_roi"] < marg["base"]["net_roi"]

    # Holiday slice excludes Dec 24-26 & Dec 31-Jan 2
    hol = res["slices_base"]["holiday_slice"]
    assert hol["all"]["n_trades"] == 24
    assert hol["excluding_holidays"]["n_trades"] == 18
    assert hol["holidays_only"]["n_trades"] == 6
    assert hol["excluding_holidays"]["net_roi"] > hol["all"]["net_roi"]

    # Realized vol terciles all populated
    vols = res["slices_base"]["volatility_terciles"]
    assert vols["low_vol"]["n_trades"] > 0
    assert vols["mid_vol"]["n_trades"] > 0
    assert vols["high_vol"]["n_trades"] > 0

    # UTC hour blocks 00-08, 08-16, 16-24 all populated and partition the 24 trades
    utc_b = res["slices_base"]["utc_hour_blocks"]
    assert set(utc_b.keys()) == {"00-08", "08-16", "16-24"}
    assert sum(utc_b[k]["n_trades"] for k in utc_b) == 24
    assert all(utc_b[k]["n_trades"] >= 6 for k in utc_b)

    # Chronological 3-block stability populated
    c3 = res["slices_base"]["chronological_3block"]
    assert len(c3["blocks"]) == 3
    assert c3["block_stable"] is True
    assert c3["all_positive"] is True

    # PBO/CSCV computed across candidate strategies
    pbo = res["pbo_cscv"]
    assert pbo["basis"] == "candidate_strategies"
    assert pbo["n_candidates"] == 3
    assert pbo["n_combos"] == math.comb(8, 4)
    assert 0.0 <= pbo["pbo"] <= 1.0

    # Promotion Gate #1 passes on pessimistic corner CI > 0 (while n_eff < 4900 remains underpowered)
    gate1 = res["promotion_gate_1"]
    assert gate1["passed"] is True
    assert gate1["pessimistic_ci_low"] > 0.0
    assert gate1["is_underpowered"] is True
    assert gate1["full_promotion_eligible"] is False

    # Unprofitable strategy fails Promotion Gate #1
    res_lose = run_sensitivity_grid(
        strategy=BuyFavoriteStrategy(),
        markets=fix["markets"],
        spot_rows=fix["spot_rows"],
        poly_snaps_by_slug=fix["poly_snaps"],
        poly_deltas_by_slug=fix["poly_deltas"],
        poly_trades_by_slug={},
        binance_trades=[],
        fee_engine=fix["fee_engine"],
        risk_config=RiskConfig(max_bet_usd=40.0, daily_loss_limit_usd=500.0, max_drawdown_pct=0.90),
        rtt_p50_ms=60.0,
        rtt_p95_ms=120.0,
    )
    assert res_lose["promotion_gate_1"]["passed"] is False


def test_bankroll_feasibility_exact_clob_breakeven_and_risk_manager_parity() -> None:
    """Verify CLOB break-even edges per bucket, $25..$1000 scaling, and exact RiskManager parity."""
    sched = FeeSchedule(0, "crypto", rate=0.05, exponent=1.0, taker_only=True, rebate_rate=0.2)
    feas = analyze_bankroll_feasibility(
        bankrolls_usd=DEFAULT_BANKROLLS_USD,
        price_buckets=DEFAULT_PRICE_BUCKETS,
        min_order_size=5.0,
        max_kelly_fraction=0.25,
        uncertainty_shrink=0.50,
        max_bet_pct=0.10,
        fee_schedule=sched,
        median_spread=0.02,
        median_slippage=0.005,
    )

    assert len(feas["price_buckets"]) == 9
    assert [b["price"] for b in feas["price_buckets"]] == list(DEFAULT_PRICE_BUCKETS)
    assert set(feas["bankrolls"].keys()) == {"$25", "$100", "$250", "$1000"}

    # Exact Polymarket fee formula match & break-even cost
    b50 = next(b for b in feas["price_buckets"] if b["price"] == 0.50)
    exact_fee_50 = TimeVersionedFeeEngine.compute_fee_usd(shares=1.0, price=0.50, is_maker=False, schedule=sched)
    assert b50["taker_fee_per_share_usd"] == pytest.approx(exact_fee_50, abs=1e-6)
    assert b50["break_even_edge_vs_mid"] == pytest.approx(exact_fee_50 + 0.01 + 0.005, abs=1e-6)
    assert b50["break_even_edge_vs_ask"] == pytest.approx(exact_fee_50 + 0.005, abs=1e-6)
    assert b50["min_order_usd"] == pytest.approx(2.50, abs=1e-6)

    # $25 bankroll with 10% max_bet ($2.50) cannot clear 5 shares for ANY price > 0.50
    rep25 = feas["bankrolls"]["$25"]
    assert rep25["max_bet_usd"] == 2.50
    for row in rep25["buckets"]:
        if row["price"] > 0.50:
            assert row["clears_risk_cap"] is False
            assert row["feasible"] is False

    # Higher bankroll monotonically increases feasible bucket coverage and lowers required edge at p=0.50
    counts = [feas["bankrolls"][k]["n_buckets_feasible"] for k in ("$25", "$100", "$250", "$1000")]
    assert counts == sorted(counts)
    assert counts[0] < counts[-1]
    edges_p50 = [
        feas["bankrolls"][k]["at_p50"]["min_shrunk_net_edge_for_5_shares"]
        for k in ("$25", "$100", "$250", "$1000")
    ]
    assert edges_p50 == sorted(edges_p50, reverse=True)

    # Exact parity check against RiskManager at $100 bankroll, p=0.50 (spread=0, slip=0)
    feas_no_slip = analyze_bankroll_feasibility(
        bankrolls_usd=(100.0,),
        price_buckets=(0.50,),
        min_order_size=5.0,
        max_kelly_fraction=0.25,
        uncertainty_shrink=0.50,
        max_bet_pct=0.10,
        fee_schedule=sched,
        median_spread=0.0,
        median_slippage=0.0,
    )
    req_raw_edge = feas_no_slip["bankrolls"]["$100"]["buckets"][0]["min_raw_edge_above_mid_for_5_shares"]
    cfg = RiskConfig(
        bankroll_usd=100.0,
        max_kelly_fraction=0.25,
        uncertainty_shrink=0.50,
        max_bet_usd=10.0,
        min_net_edge=0.001,
        max_spread=0.08,
        min_top_depth_usd=1.0,
    )
    mgr = RiskManager(cfg)
    t_now = 10_000_000_000
    book = OrderBookView(bids=((0.49, 500.0),), asks=((0.50, 500.0),), recv_ts_ns=t_now - 1_000_000_000, synced=True)
    ctx = DecisionContext(
        decision_ts_ns=t_now,
        market_slug="btc-15m-feas",
        condition_id="0x1",
        asset="btc",
        strike_price=90000.0,
        window_start_ts_ns=0,
        window_end_ts_ns=t_now + 300_000_000_000,
        seconds_to_expiry=300.0,
        tick_size=0.01,
        min_order_size=5.0,
        fee_schedule=sched,
        spot_price=90000.0,
        spot_recv_ts_ns=t_now - 1_000_000_000,
        realized_vol_per_sqrt_s=0.0002,
        up_book=book,
        down_book=book,
    )
    port = PortfolioState(equity_usd=100.0, peak_equity_usd=100.0)

    below = mgr.evaluate_and_size(
        OrderIntent("Up", "BUY", "TAKER", 0.50, 10.0, 0.50 + req_raw_edge - 0.01, 0.50, req_raw_edge - 0.01),
        ctx,
        port,
    )
    above = mgr.evaluate_and_size(
        OrderIntent("Up", "BUY", "TAKER", 0.50, 10.0, 0.50 + req_raw_edge + 0.01, 0.50, req_raw_edge + 0.01),
        ctx,
        port,
    )
    assert below.approved is False
    assert below.reason == "exposure_or_min_size_cap"
    assert above.approved is True
    assert (above.sized_usd / 0.50) >= 5.0


@pytest.mark.asyncio
async def test_run_sensitivity_study_holdout_guard_and_cli_e2e(tmp_path: Path) -> None:
    """Verify holdout_unlock=False guard, hypothesis registration, global_trials & sensitivity_summary.json."""
    raw_dir = tmp_path / "raw"
    cache_dir = tmp_path / "cache"
    out_dir = tmp_path / "out"
    meta_db = tmp_path / "metadata.sqlite"

    freeze_ts = DEFAULT_FREEZE_TS_NS - 1_800_000_000_000
    t_base = freeze_ts - 14_400_000_000_000

    db = MetadataDB(meta_db)
    await db.connect()

    poly_snaps: list[dict[str, Any]] = []
    spot_rows: list[dict[str, Any]] = []
    seq = 1
    # 10 pre-freeze discovery markets + 1 post-freeze holdout market (must be excluded)
    for idx in range(11):
        w_end = freeze_ts - (9 - idx) * 900_000_000_000 if idx < 10 else freeze_ts + 900_000_000_000
        w_start = w_end - 900_000_000_000
        res_ts = w_end + 5_000_000_000 if idx < 9 else w_end + 10_000_000_000
        slug = f"btc-updown-15m-s{idx}"
        cid = f"0xs{idx}"
        win = "Up" if idx % 2 == 0 else "Down"
        spot_px = 90300.0 if win == "Up" else 89700.0
        up_bb, up_ba = (0.55, 0.57) if win == "Up" else (0.43, 0.45)
        dn_bb, dn_ba = (0.43, 0.45) if win == "Up" else (0.55, 0.57)

        await db.upsert_market(
            {
                "condition_id": cid,
                "market_id": f"ms{idx}",
                "slug": slug,
                "asset": "btc",
                "timeframe": "15m",
                "question": f"BTC {idx}",
                "description": "test",
                "resolution_source": "chainlink",
                "price_to_beat": 90000.0,
                "final_price": spot_px,
                "event_start_time": _ns_to_iso(w_start),
                "end_date": _ns_to_iso(w_end),
                "outcomes": ["Up", "Down"],
                "clob_token_ids": [f"u{idx}", f"d{idx}"],
                "tick_size": 0.01,
                "min_order_size": 5.0,
                "fees_enabled": True,
                "fee_type": "crypto_btc_5m_15m_fees",
                "closed": True,
                "resolution_status": "resolved",
                "winning_outcome": win,
                "discovered_ts_ns": min(w_start, t_base),
                "resolved_ts_ns": res_ts,
                "updated_ts_ns": res_ts,
                "raw_json": "{}",
            }
        )

        dec_ts = w_end - 300_000_000_000
        for dt_s, px in ((-10, 90000.0), (-5, 90010.0), (-2, spot_px), (0, spot_px)):
            st = dec_ts + dt_s * 1_000_000_000
            spot_rows.append(
                {
                    "recv_ts_ns": st,
                    "monotonic_ns": st,
                    "exchange_ts_ms": st // 1_000_000,
                    "local_seq": seq,
                    "symbol": "BTCUSDT",
                    "last_update_id": seq,
                    "source_kind": "ws",
                    "bids": [{"price": px - 1.0, "size": 5.0}],
                    "asks": [{"price": px + 1.0, "size": 5.0}],
                    "best_bid": px - 1.0,
                    "best_ask": px + 1.0,
                    "mid_price": px,
                    "spread": 2.0,
                }
            )
            seq += 1

        snap_ts = dec_ts - 1_000_000_000
        for outc, bb, ba in (("Up", up_bb, up_ba), ("Down", dn_bb, dn_ba)):
            poly_snaps.append(
                {
                    "recv_ts_ns": snap_ts,
                    "monotonic_ns": snap_ts,
                    "exchange_ts_ms": snap_ts // 1_000_000,
                    "local_seq": seq,
                    "market_slug": slug,
                    "condition_id": cid,
                    "asset_id": f"{outc}_{idx}",
                    "outcome": outc,
                    "source_kind": "ws",
                    "book_hash": "h",
                    "bids": [{"price": bb, "size": 200.0}],
                    "asks": [{"price": ba, "size": 200.0}],
                    "best_bid": bb,
                    "best_ask": ba,
                    "mid_price": round((bb + ba) / 2.0, 4),
                    "spread": round(ba - bb, 4),
                    "tick_size": 0.01,
                }
            )
            seq += 1

    await db.insert_fee_snapshot(
        {
            "captured_ts_ns": t_base,
            "market_slug": "btc-updown-15m-s0",
            "condition_id": "0xs0",
            "token_id": "u0",
            "fee_type": "crypto_btc_5m_15m_fees",
            "taker_base_fee": 1000.0,
            "maker_base_fee": 0.0,
            "rebates_share_bps": 2000.0,
            "clob_base_fee": 1000.0,
            "fee_schedule_json": json.dumps({"rate": 0.05, "exponent": 1.0, "takerOnly": True, "rebateRate": 0.2}),
        }
    )
    await db.insert_latency_probe(
        {
            "ts_ns": t_base + 1_000_000_000,
            "region": "eu-north-se-local",
            "target": "polymarket_clob",
            "rtt_ms": 60.0,
            "status_code": 200,
        }
    )
    await db.close()

    _write_pq(raw_dir, "polymarket", "polymarket_book_snapshots", poly_snaps)
    _write_pq(raw_dir, "binance", "binance_book_snapshots", spot_rows)

    # 1. Holdout guard refusal
    with pytest.raises(HoldoutAccessError):
        run_sensitivity_study(
            metadata_db=meta_db,
            raw_dir=raw_dir,
            cache_dir=cache_dir,
            out_dir=out_dir,
            freeze_ts_ns=DEFAULT_FREEZE_TS_NS + 1,
        )
    with pytest.raises(HoldoutAccessError):
        run_sensitivity_study(
            metadata_db=meta_db,
            raw_dir=raw_dir,
            cache_dir=cache_dir,
            out_dir=out_dir,
            freeze_ts_ns=freeze_ts,
            end_ts_ns=freeze_ts + 1,
        )

    # 2. End-to-end CLI execution
    rc = sensitivity_main(
        [
            "--metadata-db",
            str(meta_db),
            "--raw-dir",
            str(raw_dir),
            "--cache-dir",
            str(cache_dir),
            "--out-dir",
            str(out_dir),
            "--freeze-ts-ns",
            str(freeze_ts),
        ]
    )
    assert rc == 0

    summary_path = out_dir / "sensitivity_summary.json"
    assert summary_path.is_file()
    summary = json.loads(summary_path.read_text(encoding="utf-8"))

    assert summary["holdout_unlock"] is False
    assert summary["n_markets_total"] == 10  # post-freeze holdout market idx=10 excluded
    assert summary["n_markets_included"] == 9  # boundary idx=9 has resolved_ts_ns > freeze_ts -> stripped & excluded
    assert summary["global_trials"] == 21  # 18 grid cells + 3 non-primary candidate strategies
    assert summary["sensitivity_grid"]["n_grid_cells"] == 18
    assert summary["sensitivity_grid"]["pbo_cscv"]["n_combos"] == math.comb(8, 4)
    assert "promotion_gate_1" in summary["sensitivity_grid"]
    assert "helps_out_of_sample" in summary["adaptivity_study"]
    assert "cusum_drift" in summary["drift_monitoring"]
    assert "rolling_loss" in summary["drift_monitoring"]
    assert set(summary["bankroll_feasibility"]["bankrolls"].keys()) == {"$25", "$100", "$250", "$1000"}

    reg = ExperimentRegistry(out_dir / "experiments.sqlite")
    try:
        assert reg.is_registered("SENS-GRID")
        assert reg.is_registered("SENS-ADAPT")
        assert reg.is_registered("SENS-FEASIBILITY")
        assert reg.summary()["experiments_count"] == 21
    finally:
        reg.close()


def test_sensitivity_grid_empty_markets_edge_case() -> None:
    """Verify run_sensitivity_grid handles empty markets cleanly without crashing."""
    res = run_sensitivity_grid(
        strategy=FairValueTakerStrategy(name="empty_test"),
        markets=[],
        spot_rows=[],
        poly_snaps_by_slug={},
        poly_trades_by_slug={},
        binance_trades=[],
        fee_engine=TimeVersionedFeeEngine([]),
        risk_config=RiskConfig(),
    )
    assert res["n_markets"] == 0
    assert res["n_grid_cells"] == 18
    assert res["pbo_cscv"]["pbo"] is None
    assert res["promotion_gate_1"]["passed"] is False
