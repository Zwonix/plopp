"""Unit tests for Phase 2 research architecture: lookahead, holdout guard, fills, fees, risk, registry."""

import random

import pytest
from pydantic import ValidationError

from plopp.research.fees import FeeSchedule, TimeVersionedFeeEngine
from plopp.research.pit_reader import (
    HoldoutAccessError,
    HoldoutConsumedError,
    PointInTimeReader,
    extract_pit_features_asof,
)
from plopp.research.registry import (
    ComputeBudgetExceededError,
    ExperimentRegistry,
    UnregisteredHypothesisError,
)
from plopp.research.risk import (
    PortfolioState,
    RiskConfig,
    RiskManager,
    binary_kelly_fraction,
)
from plopp.research.runner import Always50Strategy, ExperimentRunner
from plopp.research.simulator import (
    SimulationConfig,
    settle_binary_position,
    simulate_maker_fill,
    walk_book_taker,
)
from plopp.research.strategy import DecisionContext, OrderBookView, OrderIntent


def test_no_lookahead_when_future_data_shuffled():
    """Shuffling and mutating all rows with recv_ts_ns > t must not change features at t."""
    t_dec = 1_000_000_000_000
    past_spots = [
        {"recv_ts_ns": t_dec - 10_000_000_000, "mid_price": 90000.0},
        {"recv_ts_ns": t_dec - 5_000_000_000, "mid_price": 90050.0},
        {"recv_ts_ns": t_dec - 1_000_000_000, "mid_price": 90100.0},
    ]
    future_spots = [
        {"recv_ts_ns": t_dec + 1_000_000_000, "mid_price": 95000.0},
        {"recv_ts_ns": t_dec + 5_000_000_000, "mid_price": 80000.0},
        {"recv_ts_ns": t_dec + 9_000_000_000, "mid_price": 99999.0},
    ]
    past_books = [
        {"recv_ts_ns": t_dec - 500_000_000, "bids": [{"price": 0.55, "size": 100.0}], "asks": [{"price": 0.56, "size": 50.0}]}
    ]
    future_books = [
        {"recv_ts_ns": t_dec + 500_000_000, "bids": [{"price": 0.90, "size": 9999.0}], "asks": [{"price": 0.91, "size": 1.0}]}
    ]
    past_bt = [{"recv_ts_ns": t_dec - 2_000_000_000, "quantity": 1.5, "is_buyer_maker": False}]
    future_bt = [{"recv_ts_ns": t_dec + 2_000_000_000, "quantity": 500.0, "is_buyer_maker": True}]

    f1 = extract_pit_features_asof(
        decision_ts_ns=t_dec,
        spot_rows=past_spots + future_spots,
        poly_up_books=past_books + future_books,
        poly_trades=[],
        binance_trades=past_bt + future_bt,
    )

    shuffled_future = list(future_spots)
    random.Random(7).shuffle(shuffled_future)
    for row in shuffled_future:
        row["mid_price"] *= 2.0

    f2 = extract_pit_features_asof(
        decision_ts_ns=t_dec,
        spot_rows=past_spots + shuffled_future,
        poly_up_books=past_books + list(reversed(future_books)),
        poly_trades=[],
        binance_trades=past_bt + [{"recv_ts_ns": t_dec + 1, "quantity": 9999.0, "is_buyer_maker": True}],
    )
    assert f1 == f2
    assert f1["spot_price"] == 90100.0


def test_holdout_guard_refuses_and_consumes_once(tmp_path):
    reg = ExperimentRegistry(tmp_path / "exp.sqlite")
    freeze = 1_000_000
    reader = PointInTimeReader(
        raw_dir=tmp_path / "raw",
        metadata_db_path=tmp_path / "missing.sqlite",
        cache_dir=tmp_path / "cache",
        registry=reg,
        freeze_ts_ns=freeze,
    )

    # Discovery access <= freeze succeeds
    meta = reader.load_metadata(end_ts_ns=freeze, caller="unit")
    assert meta["markets"] == []

    # Holdout access without unlock raises HoldoutAccessError
    with pytest.raises(HoldoutAccessError):
        reader.load_metadata(end_ts_ns=freeze + 1, caller="unit")

    # One-time unlock succeeds and marks holdout consumed
    meta2 = reader.load_metadata(end_ts_ns=freeze + 1, caller="unit", holdout_unlock=True, unlock_reason="final_test")
    assert meta2["markets"] == []
    assert reg.is_holdout_consumed("forward_holdout_v1.2") is True

    # Second attempt even WITH unlock fails permanently
    with pytest.raises(HoldoutConsumedError):
        reader.load_metadata(end_ts_ns=freeze + 1, caller="unit", holdout_unlock=True, unlock_reason="retry")
    reg.close()


def test_amendment1_mechanical_exclusions():
    markets = [
        {"slug": "ok", "start_ts_ns": 1000, "end_ts_ns": 901_000_000_000, "winning_outcome": "Up", "price_to_beat": 90000.0},
        {"slug": "bad_gap", "start_ts_ns": 1_000_000_000_000, "end_ts_ns": 1_900_000_000_000, "winning_outcome": "Down", "price_to_beat": 90000.0},
        {"slug": "bad_drift", "start_ts_ns": 2_000_000_000_000, "end_ts_ns": 2_900_000_000_000, "winning_outcome": "Up", "price_to_beat": 90000.0},
        {"slug": "bad_book", "start_ts_ns": 3_000_000_000_000, "end_ts_ns": 3_900_000_000_000, "winning_outcome": "Up", "price_to_beat": 90000.0},
    ]
    books = {
        "ok": [{"recv_ts_ns": 500_000_000_000, "best_bid": 0.49, "best_ask": 0.51}],
        "bad_gap": [{"recv_ts_ns": 1_500_000_000_000, "best_bid": 0.49, "best_ask": 0.51}],
        "bad_drift": [{"recv_ts_ns": 2_500_000_000_000, "best_bid": 0.49, "best_ask": 0.51}],
        "bad_book": [{"recv_ts_ns": 3_500_000_000_000, "best_bid": 0.55, "best_ask": 0.50}],  # crossed!
    }
    report = PointInTimeReader.evaluate_exclusions(
        markets=markets,
        gaps=[{"recv_ts_ns": 1_200_000_000_000, "gap_duration_ms": 6500.0}],
        clock_drifts=[{"ts_ns": 2_200_000_000_000, "offset_ms": 145.0}],
        books_by_slug=books,
        decision_offset_from_end_s=300.0,
    )
    assert [m["slug"] for m in report.included_markets] == ["ok"]
    assert len(report.excluded_markets) == 3
    assert report.counts_by_reason["feed_gap_gt_5s"] == 1
    assert report.counts_by_reason["clock_drift_gt_100ms"] == 1
    assert report.counts_by_reason["unsynced_or_crossed_book"] == 1


def test_time_versioned_fee_engine():
    s1 = FeeSchedule(captured_ts_ns=100, fee_type="v1", rate=0.05, exponent=1.0, taker_only=True, rebate_rate=0.2)
    s2 = FeeSchedule(captured_ts_ns=500, fee_type="v2", rate=0.10, exponent=1.0, taker_only=True, rebate_rate=0.2)
    eng = TimeVersionedFeeEngine([s2, s1])

    assert eng.get_schedule_asof(200).fee_type == "v1"
    assert eng.get_schedule_asof(600).fee_type == "v2"

    # At p=0.50, 100 shares: fee = 100 * 0.05 * 0.25 = $1.25
    fee_v1 = eng.compute_fee_usd(shares=100.0, price=0.50, is_maker=False, schedule=s1)
    assert abs(fee_v1 - 1.25) < 1e-9
    # Base case maker pays 0.0 (no rebate)
    assert eng.compute_fee_usd(shares=100.0, price=0.50, is_maker=True, schedule=s1) == 0.0
    # Sensitivity with rebate enabled returns negative cost
    assert eng.compute_fee_usd(shares=100.0, price=0.50, is_maker=True, schedule=s1, include_rebate=True) < 0.0


def test_conservative_taker_and_maker_fills_and_settlement():
    sched = FeeSchedule(0, "t", 0.05, 1.0, True, 0.2)
    book = OrderBookView(
        bids=((0.49, 100.0),),
        asks=((0.50, 40.0), (0.52, 100.0)),  # 40*0.50 = $20 at 0.50, rest at 0.52
        recv_ts_ns=1000,
        synced=True,
    )
    fill = walk_book_taker(
        book=book,
        side="BUY",
        size_usd=46.0,  # $20 at 0.50 (40 sh) + $26 at 0.52 (50 sh) = 90 sh, avg ~0.5111
        tick_size=0.01,
        min_order_size=5.0,
        fee_schedule=sched,
    )
    assert fill.filled is True
    assert fill.partial is False
    assert abs(fill.filled_shares - 90.0) < 1e-6
    assert fill.slippage_pp > 0.01

    # Settlement on win vs loss
    pnl_win = settle_binary_position(
        outcome_bought="Up", side="BUY", filled_shares=90.0, filled_usd=46.0, fee_usd=fill.fee_usd, winning_outcome="Up"
    )
    pnl_loss = settle_binary_position(
        outcome_bought="Up", side="BUY", filled_shares=90.0, filled_usd=46.0, fee_usd=fill.fee_usd, winning_outcome="Down"
    )
    assert pnl_win > 40.0
    assert pnl_loss < -46.0

    # Maker last-in-queue: 100 ahead, only 80 traded at 0.50 -> UNFILLED
    unfilled = simulate_maker_fill(
        side="BUY",
        limit_price=0.50,
        size_shares=20.0,
        resting_depth_ahead=100.0,
        future_trades=[{"recv_ts_ns": 2000, "price": 0.50, "size": 80.0}],
        entry_ts_ns=1000,
        expiry_ts_ns=5000,
        fee_schedule=sched,
        queue_mode="base",
    )
    assert unfilled.filled is False

    # 115 traded at 0.50 -> partial fill of 15 shares
    part = simulate_maker_fill(
        side="BUY",
        limit_price=0.50,
        size_shares=20.0,
        resting_depth_ahead=100.0,
        future_trades=[{"recv_ts_ns": 2000, "price": 0.50, "size": 115.0}],
        entry_ts_ns=1000,
        expiry_ts_ns=5000,
        fee_schedule=sched,
        queue_mode="base",
    )
    assert part.filled is True
    assert part.partial is True
    assert abs(part.filled_shares - 15.0) < 1e-6


def test_adversarial_risk_and_kelly_hard_limits():
    # Hard Kelly cap > 0.25 must raise ValidationError
    with pytest.raises(ValidationError):
        RiskConfig(max_kelly_fraction=0.50)

    assert abs(binary_kelly_fraction(0.60, 0.50) - 0.20) < 1e-9

    cfg = RiskConfig(max_bet_usd=50.0, daily_loss_limit_usd=100.0, max_spread=0.05)
    mgr = RiskManager(cfg)
    sched = FeeSchedule(0, "t", 0.05, 1.0, True, 0.2)
    good_book = OrderBookView(bids=((0.49, 200.0),), asks=((0.51, 200.0),), recv_ts_ns=1000_000_000, synced=True)
    ctx = DecisionContext(
        decision_ts_ns=1000_500_000,
        market_slug="btc-15m-1",
        condition_id="0x1",
        asset="btc",
        strike_price=90000.0,
        window_start_ts_ns=0,
        window_end_ts_ns=900_000_000_000,
        seconds_to_expiry=300.0,
        tick_size=0.01,
        min_order_size=5.0,
        fee_schedule=sched,
        spot_price=90100.0,
        spot_recv_ts_ns=1000_400_000,
        realized_vol_per_sqrt_s=0.0002,
        up_book=good_book,
        down_book=good_book,
    )
    port = PortfolioState(equity_usd=1000.0, peak_equity_usd=1000.0)

    # 1. Adversarial strategy requests $9999 -> clamped to <= max_bet_usd ($50)
    big_intent = OrderIntent("Up", "BUY", "TAKER", 0.51, 9999.0, 0.70, 0.50, 0.19)
    d1 = mgr.evaluate_and_size(big_intent, ctx, port)
    assert d1.approved is True
    assert d1.sized_usd <= 50.0
    assert mgr.trigger_counts["max_bet_clamped"] == 1

    # 2. Fat-finger price 0.995 -> rejected
    ff_intent = OrderIntent("Up", "BUY", "TAKER", 0.995, 20.0, 0.999, 0.99, 0.004)
    assert mgr.evaluate_and_size(ff_intent, ctx, port).reason == "fat_finger_price_bounds"

    # 3. Daily loss limit breached -> rejected
    port.daily_pnl_usd = -120.0
    assert mgr.evaluate_and_size(big_intent, ctx, port).reason == "daily_loss_limit"


def test_registry_refuses_unregistered_and_enforces_budget(tmp_path):
    reg = ExperimentRegistry(tmp_path / "exp.sqlite")
    runner = ExperimentRunner(registry=reg, max_trials_per_run=1)
    fe = TimeVersionedFeeEngine([])

    with pytest.raises(UnregisteredHypothesisError):
        runner.run_experiment(
            hypothesis_id="UNREGISTERED-1",
            strategy=Always50Strategy(),
            markets=[],
            n_markets_total=0,
            n_markets_excluded=0,
            spot_rows=[],
            poly_snaps_by_slug={},
            poly_trades_by_slug={},
            binance_trades=[],
            fee_engine=fe,
            risk_config=RiskConfig(),
            sim_config=SimulationConfig(),
            forecast_probs_by_slug={},
            market_probs_by_slug={},
            data_window_hash="abc",
        )

    reg.register_hypothesis(hypothesis_id="H1", title="Test", module="R1", description="d")
    out = runner.run_experiment(
        hypothesis_id="H1",
        strategy=Always50Strategy(),
        markets=[],
        n_markets_total=0,
        n_markets_excluded=0,
        spot_rows=[],
        poly_snaps_by_slug={},
        poly_trades_by_slug={},
        binance_trades=[],
        fee_engine=fe,
        risk_config=RiskConfig(),
        sim_config=SimulationConfig(),
        forecast_probs_by_slug={},
        market_probs_by_slug={},
        data_window_hash="abc",
    )
    assert out["trial_number"] == 1
    assert reg.get_trial_count() == 1

    # Second run exceeds max_trials_per_run=1
    with pytest.raises(ComputeBudgetExceededError):
        runner.run_experiment(
            hypothesis_id="H1",
            strategy=Always50Strategy(),
            markets=[],
            n_markets_total=0,
            n_markets_excluded=0,
            spot_rows=[],
            poly_snaps_by_slug={},
            poly_trades_by_slug={},
            binance_trades=[],
            fee_engine=fe,
            risk_config=RiskConfig(),
            sim_config=SimulationConfig(),
            forecast_probs_by_slug={},
            market_probs_by_slug={},
            data_window_hash="abc",
        )
    reg.close()


def test_r2_hazard_and_cost_at_horizon():
    from plopp.research.run_r2 import evaluate_hazard_and_cost_at_horizon

    fe = TimeVersionedFeeEngine([])
    w_start = 1_700_000_000_000_000_000
    w_end = w_start + 900 * 1_000_000_000
    dec_ts = w_end - 300 * 1_000_000_000

    markets = [
        {
            "slug": "m-decided",
            "condition_id": "c1",
            "start_ts_ns": w_start,
            "end_ts_ns": w_end,
            "price_to_beat": 100_000.0,
            "winning_outcome": "Up",
            "tick_size": 0.01,
            "min_order_size": 5.0,
        },
        {
            "slug": "m-open",
            "condition_id": "c2",
            "start_ts_ns": w_start,
            "end_ts_ns": w_end,
            "price_to_beat": 100_000.0,
            "winning_outcome": "Down",
            "tick_size": 0.01,
            "min_order_size": 5.0,
        },
    ]
    spot_rows = [
        {"recv_ts_ns": dec_ts - 10_000_000_000, "mid_price": 100_000.0},
        {"recv_ts_ns": dec_ts - 1_000_000_000, "mid_price": 100_100.0},
    ]
    poly_snaps = {
        "m-decided": {
            "Up": [
                {
                    "recv_ts_ns": dec_ts - 500_000_000,
                    "best_bid": 0.94,
                    "best_ask": 0.95,
                    "mid_price": 0.945,
                    "spread": 0.01,
                    "bids": [{"price": 0.94, "size": 500.0}],
                    "asks": [{"price": 0.95, "size": 500.0}],
                }
            ],
            "Down": [
                {
                    "recv_ts_ns": dec_ts - 500_000_000,
                    "best_bid": 0.05,
                    "best_ask": 0.06,
                    "mid_price": 0.055,
                    "spread": 0.01,
                    "bids": [{"price": 0.05, "size": 500.0}],
                    "asks": [{"price": 0.06, "size": 500.0}],
                }
            ],
        },
        "m-open": {
            "Up": [
                {
                    "recv_ts_ns": dec_ts - 500_000_000,
                    "best_bid": 0.50,
                    "best_ask": 0.51,
                    "mid_price": 0.505,
                    "spread": 0.01,
                    "bids": [{"price": 0.50, "size": 500.0}],
                    "asks": [{"price": 0.51, "size": 500.0}],
                }
            ],
            "Down": [
                {
                    "recv_ts_ns": dec_ts - 500_000_000,
                    "best_bid": 0.49,
                    "best_ask": 0.50,
                    "mid_price": 0.495,
                    "spread": 0.01,
                    "bids": [{"price": 0.49, "size": 500.0}],
                    "asks": [{"price": 0.50, "size": 500.0}],
                }
            ],
        },
    }

    res = evaluate_hazard_and_cost_at_horizon(
        markets=markets,
        spot_rows=spot_rows,
        poly_snaps_by_slug=poly_snaps,
        fee_engine=fe,
        horizon_s=300.0,
    )
    assert res["n_valid"] == 2
    assert res["hazard_decided_90_pct"] == 50.0
    assert res["hazard_decided_95_pct"] == 0.0
    assert res["median_spread_pp"] == pytest.approx(0.01, abs=1e-6)
    assert res["total_cost_50usd_pp"] > 0.005


def test_r2_signal_triggered_respects_hazard_cap():
    from plopp.research.run_r2 import run_signal_triggered_replay

    fe = TimeVersionedFeeEngine([])
    w_start = 1_700_000_000_000_000_000
    w_end = w_start + 900 * 1_000_000_000
    t_early = w_end - 750 * 1_000_000_000

    markets = [
        {
            "slug": "m-locked",
            "condition_id": "c1",
            "start_ts_ns": w_start,
            "end_ts_ns": w_end,
            "price_to_beat": 100_000.0,
            "winning_outcome": "Up",
            "tick_size": 0.01,
            "min_order_size": 5.0,
        }
    ]
    spot_rows = [
        {"recv_ts_ns": t_early - 10_000_000_000, "mid_price": 100_000.0},
        {"recv_ts_ns": t_early - 1_000_000_000, "mid_price": 100_500.0},
    ]
    # Book is already at 0.96 -> exceeds hazard_cap_prob=0.90, must be skipped
    poly_snaps = {
        "m-locked": {
            "Up": [
                {
                    "recv_ts_ns": t_early - 500_000_000,
                    "best_bid": 0.95,
                    "best_ask": 0.96,
                    "mid_price": 0.955,
                    "spread": 0.01,
                    "bids": [{"price": 0.95, "size": 500.0}],
                    "asks": [{"price": 0.96, "size": 500.0}],
                }
            ],
            "Down": [
                {
                    "recv_ts_ns": t_early - 500_000_000,
                    "best_bid": 0.04,
                    "best_ask": 0.05,
                    "mid_price": 0.045,
                    "spread": 0.01,
                    "bids": [{"price": 0.04, "size": 500.0}],
                    "asks": [{"price": 0.05, "size": 500.0}],
                }
            ],
        }
    }

    out = run_signal_triggered_replay(
        markets=markets,
        spot_rows=spot_rows,
        poly_snaps_by_slug=poly_snaps,
        poly_trades_by_slug={},
        binance_trades=[],
        fee_engine=fe,
        risk_config=RiskConfig(),
        latency_ms=50.0,
        hazard_cap_prob=0.90,
        scan_step_s=60.0,
        start_horizon_s=750.0,
        stop_horizon_s=600.0,
    )
    assert len(out["decisions"]) == 1
    assert out["decisions"][0]["decision"] == "SKIP"
    assert out["decisions"][0]["skip_reason"] == "hazard_decided_outcome_filter"


def test_r2_drawdown_breaker_fires_at_most_once_per_window():
    """Regression test: a halted portfolio must break out of the 15s scan loop per window (<=1 trigger/window, not 47x)."""
    from plopp.research.run_r2 import run_signal_triggered_replay

    fe = TimeVersionedFeeEngine([])
    w0 = 1_700_000_000_000_000_000
    markets = []
    spot_rows = []
    poly_snaps = {}

    # Market 1 loses >= 20% drawdown (bankroll=200, max_bet=50 -> 25% loss), then Markets 2 & 3 must each fire <= 1 breaker
    for idx in range(3):
        ws = w0 + idx * 900 * 1_000_000_000
        we = ws + 900 * 1_000_000_000
        t_scan = we - 750 * 1_000_000_000
        slug = f"m-dd-{idx}"
        markets.append(
            {
                "slug": slug,
                "condition_id": f"c{idx}",
                "start_ts_ns": ws,
                "end_ts_ns": we,
                "price_to_beat": 100_000.0,
                "winning_outcome": "Down",  # Force Up buyer to lose 100% of stake
                "tick_size": 0.01,
                "min_order_size": 5.0,
            }
        )
        spot_rows.append({"recv_ts_ns": t_scan - 10_000_000_000, "mid_price": 100_000.0})
        spot_rows.append({"recv_ts_ns": t_scan - 1_000_000_000, "mid_price": 101_000.0})
        # Create snapshots across the full 750s -> 60s scan range (every 15s = 47 ticks!)
        up_snaps = []
        dn_snaps = []
        for step in range(47):
            ts = t_scan + step * 15 * 1_000_000_000
            spot_rows.append({"recv_ts_ns": ts - 1_000_000_000, "mid_price": 101_000.0})
            up_snaps.append(
                {
                    "recv_ts_ns": ts - 500_000_000,
                    "best_bid": 0.50,
                    "best_ask": 0.51,
                    "mid_price": 0.505,
                    "spread": 0.01,
                    "bids": [{"price": 0.50, "size": 500.0}],
                    "asks": [{"price": 0.51, "size": 500.0}],
                }
            )
            dn_snaps.append(
                {
                    "recv_ts_ns": ts - 500_000_000,
                    "best_bid": 0.49,
                    "best_ask": 0.50,
                    "mid_price": 0.495,
                    "spread": 0.01,
                    "bids": [{"price": 0.49, "size": 500.0}],
                    "asks": [{"price": 0.50, "size": 500.0}],
                }
            )
        poly_snaps[slug] = {"Up": up_snaps, "Down": dn_snaps}

    cfg = RiskConfig(bankroll_usd=200.0, max_bet_usd=50.0, max_drawdown_pct=0.05, daily_loss_limit_usd=500.0)
    out = run_signal_triggered_replay(
        markets=markets,
        spot_rows=spot_rows,
        poly_snaps_by_slug=poly_snaps,
        poly_trades_by_slug={},
        binance_trades=[],
        fee_engine=fe,
        risk_config=cfg,
        latency_ms=50.0,
        scan_step_s=15.0,
        start_horizon_s=750.0,
        stop_horizon_s=60.0,
    )
    # Market 0 trades and loses > 5% DD, Markets 1 & 2 each trigger max_drawdown_breaker ONCE (total 2, not 94)
    assert out["risk_triggers"].get("max_drawdown_breaker", 0) == 2
    assert sum(1 for d in out["decisions"] if d["decision"] == "TRADE") == 1


def test_underpowered_gate_in_runner_and_dashboard(tmp_path):
    """Verify UNDERPOWERED gate flags insufficient sample in both ExperimentRunner and Dashboard summary."""
    from plopp.dashboard.quality import _load_research_summary

    db_path = tmp_path / "exp.sqlite"
    reg = ExperimentRegistry(db_path)
    reg.register_hypothesis(hypothesis_id="H-PILOT", title="Pilot", module="R1", description="pilot test")
    runner = ExperimentRunner(registry=reg, max_trials_per_run=5)
    out = runner.run_experiment(
        hypothesis_id="H-PILOT",
        strategy=Always50Strategy(),
        markets=[],
        n_markets_total=10,
        n_markets_excluded=0,
        spot_rows=[],
        poly_snaps_by_slug={},
        poly_trades_by_slug={},
        binance_trades=[],
        fee_engine=TimeVersionedFeeEngine([]),
        risk_config=RiskConfig(),
        sim_config=SimulationConfig(),
        forecast_probs_by_slug={},
        market_probs_by_slug={},
        data_window_hash="pilot",
    )
    reg.close()

    assert out["is_underpowered"] is True
    assert "PILOT - insufficient sample" in out["power_label"]
    assert out["promotion_eligible"] is False
    assert out["metrics"]["n_more_needed"] == 4900

    dash = _load_research_summary(db_path)
    assert dash["is_underpowered"] is True
    assert "PILOT - insufficient sample" in dash["power_label"]
    assert dash["n_req_2pp"] == 4900


def test_c3_stats_weighted_ci_clustered_dm_dsr_pbo_and_logit_cal():
    """Verify dollar-weighted ROI CI containment, clustered DM invariance, exact DSR, PBO & logit cal."""
    import math

    import numpy as np

    from plopp.research.stats import (
        compute_pbo_cscv,
        deflated_sharpe_ratio,
        diebold_mariano_clustered,
        logistic_calibration_slope_intercept,
        norm_ppf,
        required_sample_size_roi,
        student_t_two_sided_p,
        summarize_simulation,
    )

    # 1. Dollar-weighted net_roi must stay inside weighted block-bootstrap CI even with skewed sizes
    decs = [
        {"decision": "TRADE", "filled_usd": 100.0, "pnl_usd": -90.0, "fee_usd": 0.0, "slippage_pp": 0.0, "avg_fill_price": 0.5, "latency_cost_usd": 0.0},
    ] + [
        {"decision": "TRADE", "filled_usd": 1.0, "pnl_usd": 0.125, "fee_usd": 0.0, "slippage_pp": 0.0, "avg_fill_price": 0.5, "latency_cost_usd": 0.0}
        for _ in range(5)
    ]
    sm = summarize_simulation(
        decisions=decs,
        forecast_probs=[0.5, 0.5],
        market_probs=[0.5, 0.5],
        outcomes_y=[1, 0],
        n_markets_total=6,
        n_markets_excluded=0,
        global_trials=1,
    )
    assert sm["ci_low"] <= sm["net_roi"] <= sm["ci_high"]
    assert sm["n_req_roi_2pp"] == required_sample_size_roi(0.02, 1.0)
    assert sm["n_req_roi_2pp"] > 19000

    # 2. Cluster-robust DM stat must stay invariant when identical observations share cluster_ids
    d = np.array([0.05, 0.03, 0.04, 0.02, 0.06, 0.03])
    cids = ["w1", "w2", "w3", "w4", "w5", "w6"]
    dm1 = diebold_mariano_clustered(d, np.zeros_like(d), cluster_ids=cids)
    dm_rep = diebold_mariano_clustered(np.repeat(d, 4), np.zeros(len(d) * 4), cluster_ids=np.repeat(cids, 4))
    assert dm1["dm_stat"] == pytest.approx(dm_rep["dm_stat"], abs=1e-4)
    assert dm1["p_value"] == pytest.approx(dm_rep["p_value"], abs=1e-4)

    # 3. Acklam+Halley norm_ppf & student_t_two_sided_p symmetry/identities
    assert norm_ppf(0.975) == pytest.approx(1.9599639845, abs=1e-7)
    assert norm_ppf(0.0025) == pytest.approx(-2.807033768, abs=1e-6)
    assert student_t_two_sided_p(12.706204736, df=1) == pytest.approx(0.05, abs=1e-6)

    # 4. Deflated Sharpe uses norm_ppf(1 - 1/m) rather than sqrt(2*ln(m)): test boundary near sr0
    rng = np.random.default_rng(7)
    r = rng.normal(0.05, 1.0, size=50)
    dsr_18 = deflated_sharpe_ratio(r, 18)
    assert 0.0 <= dsr_18 <= 1.0
    # At n=50, M=18 exact E[max SR] is ~0.2622 vs buggy sqrt(2*ln(M)) ~0.3715:
    # construct returns with sample SR = 0.30 (between 0.2622 and 0.3715) -> DSR must exceed 0.50!
    base = np.array([1.0, -1.0] * 25, dtype=float)
    target_r = base + 0.30 * float(np.std(base, ddof=1))
    assert deflated_sharpe_ratio(target_r, 18) > 0.50

    # 5. CSCV Probability of Backtest Overfitting detects pure noise strategies
    noise_mat = np.random.default_rng(99).normal(0.0, 1.0, size=(80, 6))
    pbo_res = compute_pbo_cscv(noise_mat, n_splits=8)
    assert pbo_res["n_combos"] == math.comb(8, 4)
    assert 0.0 <= pbo_res["pbo"] <= 1.0

    # 6. Logistic calibration fit recovers (~1.0 slope, ~0.0 intercept) on calibrated probs
    probs_exact = np.tile(np.array([0.2] * 5 + [0.8] * 5), 10)
    y_exact = np.tile(np.array([1.0, 0.0, 0.0, 0.0, 0.0, 1.0, 1.0, 1.0, 1.0, 0.0]), 10)
    s_log, i_log = logistic_calibration_slope_intercept(probs_exact, y_exact)
    assert s_log == pytest.approx(1.0, abs=1e-2)
    assert i_log == pytest.approx(0.0, abs=1e-2)


@pytest.mark.asyncio
async def test_c4_exclusions_and_h3_holdout_metadata_guard_locks(tmp_path):
    """Verify silent outage exclusions, holdout registry lock, post-cutoff outcome stripping & ns precision."""
    from plopp.research.pit_reader import _parse_iso_ns
    from plopp.storage.metadata_db import MetadataDB

    # 1. Exact integer-ns parsing (zero float64 truncation)
    t0 = _parse_iso_ns("2026-12-16T21:00:00Z")
    t1 = _parse_iso_ns("2026-12-16T21:00:00.000001Z")
    assert t0 == 1_797_454_800_000_000_000
    assert (t1 - t0) == 1_000

    # 2. registry=None cannot bypass holdout lock even when holdout_unlock=True
    pit_no_reg = PointInTimeReader(
        raw_dir=tmp_path / "raw",
        metadata_db_path=tmp_path / "missing.sqlite",
        cache_dir=tmp_path / "cache",
        registry=None,
        freeze_ts_ns=t0,
    )
    with pytest.raises(HoldoutAccessError):
        pit_no_reg.load_metadata(end_ts_ns=t0 + 1, caller="bypass_attempt", holdout_unlock=True)

    # 3. Market resolving AFTER freeze_ts_ns must have outcome stripped by load_metadata
    db = MetadataDB(tmp_path / "meta.sqlite")
    await db.connect()
    await db.upsert_market(
        {
            "condition_id": "0xboundary",
            "market_id": "1",
            "slug": "btc-updown-15m-boundary",
            "asset": "btc",
            "timeframe": "15m",
            "question": "BTC?",
            "description": "d",
            "resolution_source": "cl",
            "price_to_beat": 90000.0,
            "final_price": 90100.0,
            "event_start_time": "2026-12-16T20:45:00Z",
            "end_date": "2026-12-16T21:00:00Z",
            "outcomes": ["Up", "Down"],
            "clob_token_ids": ["a", "b"],
            "tick_size": 0.01,
            "min_order_size": 5.0,
            "fees_enabled": True,
            "fee_type": "crypto",
            "closed": True,
            "resolution_status": "resolved",
            "winning_outcome": "Up",
            "discovered_ts_ns": t0 - 900_000_000_000,
            "resolved_ts_ns": t0 + 45_000_000_000,
            "updated_ts_ns": t0 + 45_000_000_000,
            "raw_json": '{"winning":"Up"}',
        }
    )
    await db.close()

    pit = PointInTimeReader(
        raw_dir=tmp_path / "raw",
        metadata_db_path=tmp_path / "meta.sqlite",
        cache_dir=tmp_path / "cache",
        freeze_ts_ns=t0,
    )
    meta = pit.load_metadata(end_ts_ns=t0, caller="test")
    assert len(meta["markets"]) == 1
    assert meta["markets"][0]["winning_outcome"] is None
    assert meta["markets"][0]["resolved_ts_ns"] is None
    assert meta["markets"][0]["resolution_status"] == "active"

    # 4. Silent heartbeat_timeout (gap_duration_ms=None) + quick ws_reconnected (<5s) must STILL be excluded
    mkts = [
        {"slug": "m-hb", "start_ts_ns": 100_000_000_000, "end_ts_ns": 1_000_000_000_000, "winning_outcome": "Up", "price_to_beat": 90000.0},
        {"slug": "m-unrec", "start_ts_ns": 2_000_000_000_000, "end_ts_ns": 2_900_000_000_000, "winning_outcome": "Up", "price_to_beat": 90000.0},
        {"slug": "m-down-missing", "start_ts_ns": 4_000_000_000_000, "end_ts_ns": 4_900_000_000_000, "winning_outcome": "Down", "price_to_beat": 90000.0},
    ]
    gaps = [
        {"recv_ts_ns": 500_000_000_000, "feed": "polymarket_clob", "reason": "heartbeat_timeout", "gap_duration_ms": None, "details": "no frames for 25.0s"},
        {"recv_ts_ns": 501_000_000_000, "feed": "polymarket_clob", "reason": "ws_reconnected", "gap_duration_ms": 940.5, "details": ""},
        {"recv_ts_ns": 2_500_000_000_000, "feed": "binance_spot", "reason": "ws_closed", "gap_duration_ms": None, "details": ""},
    ]
    up_books = {
        "m-hb": [{"recv_ts_ns": 650_000_000_000, "best_bid": 0.49, "best_ask": 0.51}],
        "m-unrec": [{"recv_ts_ns": 2_550_000_000_000, "best_bid": 0.49, "best_ask": 0.51}],
        "m-down-missing": [{"recv_ts_ns": 4_550_000_000_000, "best_bid": 0.49, "best_ask": 0.51}],
    }
    dn_books = {
        "m-hb": [{"recv_ts_ns": 650_000_000_000, "best_bid": 0.49, "best_ask": 0.51}],
        "m-unrec": [{"recv_ts_ns": 2_550_000_000_000, "best_bid": 0.49, "best_ask": 0.51}],
        "m-down-missing": [],
    }
    excl = PointInTimeReader.evaluate_exclusions(
        markets=mkts,
        gaps=gaps,
        clock_drifts=[],
        books_by_slug=up_books,
        down_books_by_slug=dn_books,
        decision_offset_from_end_s=300.0,
    )
    assert len(excl.included_markets) == 0
    assert excl.counts_by_reason["feed_gap_gt_5s"] == 2
    assert excl.counts_by_reason["unsynced_or_missing_book"] == 1


def test_c2_replay_adapter_deltas_maker_budget_cap_and_fees_disabled():
    """Verify walk_book_taker budget cap/tick snap, delta reconstruction across latency, MAKER fills, and fees_enabled=False."""
    from plopp.research.simulator import ReplayAdapter

    sched = FeeSchedule(0, "t", 0.05, 1.0, True, 0.2, fees_enabled=True)
    sched_disabled = FeeSchedule(0, "free", 0.05, 1.0, True, 0.2, fees_enabled=False)
    assert TimeVersionedFeeEngine.compute_fee_usd(shares=100.0, price=0.50, is_maker=False, schedule=sched_disabled) == 0.0

    # 1. walk_book_taker with slippage_multiplier=1.5 must stay <= size_usd and round up against BUY on tick grid
    book = OrderBookView(bids=((0.49, 100.0),), asks=((0.50, 50.0), (0.55, 200.0)), recv_ts_ns=100, synced=True)
    fill = walk_book_taker(
        book=book,
        side="BUY",
        size_usd=50.0,
        tick_size=0.01,
        min_order_size=5.0,
        fee_schedule=sched,
        slippage_multiplier=1.5,
    )
    assert fill.filled is True
    assert fill.filled_usd <= 50.0 + 1e-9

    # 2. ReplayAdapter reflects book delta arriving at dec_ts + 50ms when latency_ns=80ms vs 20ms
    dec_ts = 1_000_000_000
    snaps = [
        {
            "recv_ts_ns": dec_ts - 100_000_000,
            "exchange_ts_ms": 900,
            "bids": [{"price": 0.48, "size": 50.0}],
            "asks": [{"price": 0.50, "size": 100.0}, {"price": 0.54, "size": 100.0}],
        }
    ]
    deltas = [
        {"recv_ts_ns": dec_ts + 50_000_000, "exchange_ts_ms": 1050, "side": "SELL", "price": 0.50, "size": 0.0}
    ]
    trades = [
        {"recv_ts_ns": dec_ts + 100_000_000, "price": 0.48, "size": 70.0},
    ]
    ctx = DecisionContext(
        decision_ts_ns=dec_ts,
        market_slug="btc-15m",
        condition_id="0x1",
        asset="btc",
        strike_price=90000.0,
        window_start_ts_ns=0,
        window_end_ts_ns=dec_ts + 300_000_000_000,
        seconds_to_expiry=300.0,
        tick_size=0.01,
        min_order_size=5.0,
        fee_schedule=sched,
        spot_price=90000.0,
        spot_recv_ts_ns=dec_ts - 1_000_000,
        realized_vol_per_sqrt_s=0.0002,
        up_book=book,
        down_book=book,
    )
    taker_intent = OrderIntent("Up", "BUY", "TAKER", 0.50, 20.0, 0.60, 0.49, 0.11)

    fast_res = ReplayAdapter(
        books_by_outcome={"Up": (snaps, [dec_ts - 100_000_000])},
        deltas_by_outcome={"Up": (deltas, [dec_ts + 50_000_000])},
        latency_ns=20_000_000,
    ).execute(taker_intent, 20.0, ctx)
    slow_res = ReplayAdapter(
        books_by_outcome={"Up": (snaps, [dec_ts - 100_000_000])},
        deltas_by_outcome={"Up": (deltas, [dec_ts + 50_000_000])},
        latency_ns=80_000_000,
    ).execute(taker_intent, 20.0, ctx)
    assert fast_res["fill"].avg_fill_price == pytest.approx(0.50, abs=1e-6)
    assert slow_res["fill"].avg_fill_price == pytest.approx(0.54, abs=1e-6)

    # 3. MAKER intent fills passively at limit price with 0 taker fee after depth ahead (50) is cleared
    maker_intent = OrderIntent("Up", "BUY", "MAKER", 0.48, 24.0, 0.55, 0.49, 0.06)
    m_res = ReplayAdapter(
        books_by_outcome={"Up": (snaps, [dec_ts - 100_000_000])},
        deltas_by_outcome={"Up": (deltas, [dec_ts + 50_000_000])},
        trades_by_outcome={"Up": trades},
        latency_ns=20_000_000,
    ).execute(maker_intent, 24.0, ctx)
    assert m_res["fill"].filled is True
    assert m_res["fill"].fee_usd == 0.0
    assert m_res["fill"].avg_fill_price == 0.48
    assert m_res["fill"].filled_shares == pytest.approx(20.0, abs=1e-6)  # 70 traded - 50 ahead = 20 filled

    # 4. Crossing MAKER quote rejected post-only
    cross_maker = OrderIntent("Up", "BUY", "MAKER", 0.52, 24.0, 0.60, 0.49, 0.08)
    m_cross = ReplayAdapter(
        books_by_outcome={"Up": (snaps, [dec_ts - 100_000_000])},
        latency_ns=20_000_000,
    ).execute(cross_maker, 24.0, ctx)
    assert m_cross["fill"].filled is False
    assert m_cross["fill"].reason == "maker_would_cross_spread"


def test_h6_risk_manager_sell_edge_kelly_hard_cap_and_binding_max_bet():
    """Verify SELL edge/Kelly approval, binding max_bet_usd clamp, and hard 0.25 Kelly enforcement."""
    # Direct validator call check (would catch mutation M6 removing _cap_kelly)
    with pytest.raises(ValueError):
        RiskConfig._cap_kelly(0.30)

    cfg = RiskConfig(
        max_bet_usd=50.0,
        max_window_usd=500.0,
        max_asset_usd=500.0,
        max_total_exposure_usd=1000.0,
        btc_eth_corr_cap_usd=1000.0,
    )
    mgr = RiskManager(cfg)
    sched = FeeSchedule(0, "t", 0.05, 1.0, True, 0.2)
    book = OrderBookView(bids=((0.49, 500.0),), asks=((0.51, 500.0),), recv_ts_ns=1_000_000_000, synced=True)
    ctx = DecisionContext(
        decision_ts_ns=7_000_000_000,  # 6s age matches 5s snapshot interval cleanly under 12s limit
        market_slug="btc-15m-sell",
        condition_id="0x1",
        asset="btc",
        strike_price=90000.0,
        window_start_ts_ns=0,
        window_end_ts_ns=900_000_000_000,
        seconds_to_expiry=300.0,
        tick_size=0.01,
        min_order_size=5.0,
        fee_schedule=sched,
        spot_price=89500.0,
        spot_recv_ts_ns=1_000_000_000,
        realized_vol_per_sqrt_s=0.0002,
        up_book=book,
        down_book=book,
    )

    # 1. Binding max_bet_usd test (kelly_usd ~ $400 > max_bet_usd $50 -> MUST clamp to exact 50.0)
    big_port = PortfolioState(equity_usd=10_000.0, peak_equity_usd=10_000.0)
    big_buy = OrderIntent("Up", "BUY", "TAKER", 0.51, 9999.0, 0.75, 0.50, 0.24)
    dec_big = mgr.evaluate_and_size(big_buy, ctx, big_port)
    assert dec_big.approved is True
    assert dec_big.sized_usd == 50.0  # Would fail M5 mutant!

    # 2. Profitable SELL when model_prob=0.20 < bid=0.49 (edge ~ +28c) MUST be approved
    sell_intent = OrderIntent("Up", "SELL", "TAKER", 0.49, 25.0, 0.20, 0.495, 0.29)
    dec_sell = mgr.evaluate_and_size(sell_intent, ctx, PortfolioState(1000.0, 1000.0))
    assert dec_sell.approved is True
    assert dec_sell.sized_usd > 0.0
    assert dec_sell.kelly_fraction_used <= 0.25

    # 3. Unprofitable SELL when model_prob=0.80 > bid=0.49 MUST be rejected
    bad_sell = OrderIntent("Up", "SELL", "TAKER", 0.49, 25.0, 0.80, 0.495, -0.30)
    assert mgr.evaluate_and_size(bad_sell, ctx, PortfolioState(1000.0, 1000.0)).reason == "min_net_edge_not_met"


def test_o1_vectorized_slicer_ewma_glm_parity_and_amendment1_slices(tmp_path):
    """Verify NumPy window slicer, EWMA vol recency weighting, GLMFairValueStrategy cfg_hash & parity, and Amendment 1 slices."""
    import polars as pl

    from plopp.research.pit_reader import slice_trades_for_windows
    from plopp.research.runner import GLMFairValueStrategy
    from plopp.research.stats import stratify_amendment1_regimes

    # 1. slice_trades_for_windows selects only overlapping window rows accurately
    df_bt = pl.DataFrame(
        {
            "recv_ts_ns": [100, 200, 300, 400, 500, 600],
            "quantity": [1.0, 2.0, 3.0, 4.0, 5.0, 6.0],
            "is_buyer_maker": [False, True, False, True, False, True],
        }
    )
    sliced = slice_trades_for_windows(df_bt, [(180, 310), (250, 350), (590, 610)])
    assert [r["recv_ts_ns"] for r in sliced] == [200, 300, 600]

    # 2. EWMA vol gives greater weight to recent shock than equal-weight historical calm
    t_dec = 1_000_000_000_000
    spots_calm = [
        {"recv_ts_ns": t_dec - (40 - i) * 5_000_000_000, "mid_price": 90000.0 + (i % 2) * 1.0}
        for i in range(30)
    ]
    # Sudden jump right before decision time
    spots_shock = spots_calm + [
        {"recv_ts_ns": t_dec - 5_000_000_000, "mid_price": 90000.0},
        {"recv_ts_ns": t_dec - 1_000_000_000, "mid_price": 90900.0},
    ]
    f_calm = extract_pit_features_asof(
        decision_ts_ns=t_dec, spot_rows=spots_calm, poly_up_books=[], poly_trades=[], binance_trades=[]
    )
    f_shock = extract_pit_features_asof(
        decision_ts_ns=t_dec, spot_rows=spots_shock, poly_up_books=[], poly_trades=[], binance_trades=[]
    )
    assert f_shock["vol_per_sqrt_s"] > f_calm["vol_per_sqrt_s"] * 2.0

    # 3. GLMFairValueStrategy executes purely from ctx and produces distinct cfg_hash on weight changes
    s1 = GLMFairValueStrategy(name="R1-2_glm", feature_cols=["logit_mkt", "ob_imbalance"], mu=[0.0, 0.0], sd=[1.0, 1.0], weights=[0.1, 1.0, 0.5])
    s2 = GLMFairValueStrategy(name="R1-2_glm", feature_cols=["logit_mkt", "ob_imbalance"], mu=[0.0, 0.0], sd=[1.0, 1.0], weights=[0.1, 1.0, 1.2])
    assert s1.params_dict() != s2.params_dict()

    reg = ExperimentRegistry(tmp_path / "reg.sqlite")
    reg.register_hypothesis(hypothesis_id="H-GLM", title="GLM", module="R1", description="glm")
    runner = ExperimentRunner(registry=reg, max_trials_per_run=5)
    o1 = runner.run_experiment(
        hypothesis_id="H-GLM",
        strategy=s1,
        markets=[],
        n_markets_total=0,
        n_markets_excluded=0,
        spot_rows=[],
        poly_snaps_by_slug={},
        poly_trades_by_slug={},
        binance_trades=[],
        fee_engine=TimeVersionedFeeEngine([]),
        risk_config=RiskConfig(),
        sim_config=SimulationConfig(),
        forecast_probs_by_slug={},
        market_probs_by_slug={},
        data_window_hash="x",
    )
    o2 = runner.run_experiment(
        hypothesis_id="H-GLM",
        strategy=s2,
        markets=[],
        n_markets_total=0,
        n_markets_excluded=0,
        spot_rows=[],
        poly_snaps_by_slug={},
        poly_trades_by_slug={},
        binance_trades=[],
        fee_engine=TimeVersionedFeeEngine([]),
        risk_config=RiskConfig(),
        sim_config=SimulationConfig(),
        forecast_probs_by_slug={},
        market_probs_by_slug={},
        data_window_hash="x",
    )
    assert o1["experiment_id"].split("-")[-1] != o2["experiment_id"].split("-")[-1]
    reg.close()

    # 4. Amendment 1 holiday + vol terciles stratification
    import datetime as dt

    def _ns(y, m, d):
        return int(dt.datetime(y, m, d, 12, 0, tzinfo=dt.UTC).timestamp()) * 1_000_000_000

    decs = [
        {"decision": "TRADE", "filled_usd": 10.0, "pnl_usd": 5.0, "decision_ts_ns": _ns(2026, 12, 20), "realized_vol": 0.0001},
        {"decision": "TRADE", "filled_usd": 10.0, "pnl_usd": -10.0, "decision_ts_ns": _ns(2026, 12, 25), "realized_vol": 0.0002},
        {"decision": "TRADE", "filled_usd": 10.0, "pnl_usd": 5.0, "decision_ts_ns": _ns(2026, 12, 29), "realized_vol": 0.0005},
    ]
    slices = stratify_amendment1_regimes(decs)
    assert slices["overall"]["n_trades"] == 3
    assert slices["overall"]["net_roi"] == pytest.approx(0.0, abs=1e-6)
    assert slices["non_holiday"]["n_trades"] == 2
    assert slices["non_holiday"]["net_roi"] == pytest.approx(0.5, abs=1e-6)
    assert slices["vol_terciles"]["low_vol"]["n_trades"] == 1
    assert slices["vol_terciles"]["high_vol"]["n_trades"] == 1


def test_property_fees_kelly_and_book_walk_invariants() -> None:
    """Property sweep: fee bounds, Kelly monotonicity/caps, and walk_book_taker budget invariants."""
    import random

    from plopp.research.fees import FeeSchedule, TimeVersionedFeeEngine
    from plopp.research.risk import binary_kelly_fraction
    from plopp.research.simulator import walk_book_taker
    from plopp.research.strategy import OrderBookView

    rng = random.Random(20261217)
    sched_disabled = FeeSchedule(
        captured_ts_ns=0,
        fee_type="free",
        rate=0.25,
        exponent=1.0,
        taker_only=True,
        rebate_rate=0.2,
        fees_enabled=False,
    )

    for _ in range(150):
        price = round(rng.uniform(0.02, 0.98), 4)
        shares = rng.uniform(1.0, 200.0)
        rate = rng.uniform(0.01, 0.25)
        exp = rng.choice([1.0, 2.0])
        sched = FeeSchedule(
            captured_ts_ns=0,
            fee_type="prop",
            rate=rate,
            exponent=exp,
            taker_only=rng.choice([True, False]),
            rebate_rate=0.2,
            fees_enabled=True,
        )
        taker_fee = TimeVersionedFeeEngine.compute_fee_usd(
            shares=shares, price=price, is_maker=False, schedule=sched
        )
        maker_fee = TimeVersionedFeeEngine.compute_fee_usd(
            shares=shares, price=price, is_maker=True, schedule=sched, include_rebate=False
        )
        double_taker = TimeVersionedFeeEngine.compute_fee_usd(
            shares=2.0 * shares, price=price, is_maker=False, schedule=sched
        )
        assert taker_fee >= 0.0
        assert 0.0 <= maker_fee <= taker_fee + 1e-12
        assert double_taker == pytest.approx(2.0 * taker_fee, rel=1e-9, abs=1e-12)
        assert (
            TimeVersionedFeeEngine.compute_fee_usd(
                shares=shares, price=price, is_maker=False, schedule=sched_disabled
            )
            == 0.0
        )

        # Kelly bounds & monotonicity in prob_win
        p1 = rng.uniform(0.01, 0.97)
        p2 = rng.uniform(p1, 0.99)
        c = rng.uniform(0.02, 0.96)
        k1 = binary_kelly_fraction(p1, c)
        k2 = binary_kelly_fraction(p2, c)
        assert 0.0 <= k1 <= k2 <= 1.0
        if p1 <= c:
            assert k1 == 0.0

        # Taker book-walk never spends more than budget and stays within valid ask bounds
        p_best = round(rng.uniform(0.15, 0.80), 2)
        asks = tuple((round(min(0.99, p_best + 0.01 * i), 2), rng.uniform(5.0, 40.0)) for i in range(4))
        bids = tuple((round(max(0.01, p_best - 0.02 - 0.01 * i), 2), rng.uniform(5.0, 40.0)) for i in range(4))
        book = OrderBookView(bids=bids, asks=asks, recv_ts_ns=1_000_000_000, synced=True)
        budget = rng.uniform(2.0, 50.0)
        fill = walk_book_taker(
            book=book,
            side="BUY",
            size_usd=budget,
            tick_size=0.01,
            min_order_size=1.0,
            fee_schedule=sched,
            slippage_multiplier=rng.choice([1.0, 1.5]),
        )
        assert fill.filled_usd <= budget + 1e-5
        if fill.filled:
            assert fill.filled_shares >= 1.0
            assert asks[0][0] - 1e-6 <= fill.avg_fill_price <= 0.999
            assert fill.fee_usd >= 0.0






