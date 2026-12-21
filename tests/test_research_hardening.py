"""Hardening, adversarial, statistical, and performance tests for Phase 2 research core."""

from __future__ import annotations

import datetime as dt
import math
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pydantic import ValidationError

from plopp.research.fees import FeeSchedule, TimeVersionedFeeEngine
from plopp.research.pit_reader import (
    ColumnarDeltaList,
    PointInTimeReader,
    load_study_bundle,
    slice_trades_for_windows,
)
from plopp.research.registry import ExperimentRegistry, UnregisteredHypothesisError
from plopp.research.risk import (
    PortfolioState,
    RiskConfig,
    RiskManager,
)
from plopp.research.runner import (
    Always50Strategy,
    BuyFavoriteStrategy,
    FairValueTakerStrategy,
    GLMFairValueStrategy,
    RandomBaselineStrategy,
    naive_phi_prob,
    purged_kfold_splits,
    walk_forward_splits,
)
from plopp.research.simulator import (
    SimulationConfig,
    _snap_price_to_tick,
    reconstruct_book_asof,
    run_replay_simulation,
    settle_binary_position,
    simulate_maker_fill,
    walk_book_taker,
)
from plopp.research.stats import (
    compute_pbo_cscv,
    deflated_sharpe_ratio,
    norm_cdf,
    norm_ppf,
    required_sample_size_binary,
    required_sample_size_roi,
    student_t_two_sided_p,
    summarize_simulation,
    weighted_block_bootstrap_roi_ci,
    wilson_ci,
)
from plopp.research.strategy import DecisionContext, OrderBookView, OrderIntent
from plopp.storage.metadata_db import MetadataDB
from plopp.storage.schemas import SCHEMAS


def _ns_to_iso(ts_ns: int) -> str:
    sec, rem = divmod(ts_ns, 1_000_000_000)
    base = dt.datetime.fromtimestamp(sec, tz=dt.UTC) + dt.timedelta(microseconds=rem // 1000)
    return base.strftime("%Y-%m-%dT%H:%M:%SZ")


def _write_pq(raw_dir: Path, source: str, table: str, filename: str, rows: list[dict[str, Any]]) -> None:
    part_dir = raw_dir / f"source={source}" / f"table={table}" / "date=2026-12-16"
    part_dir.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows, schema=SCHEMAS[table]), part_dir / filename)


@pytest.mark.asyncio
async def test_pit_late_flush_compacted_names_local_seq_ties_and_bundle_invariance(tmp_path: Path) -> None:
    """Verify late-flushed part files, compacted names, tie ordering, and lookahead invariance in load_study_bundle."""
    raw_dir = tmp_path / "raw"
    cache_dir = tmp_path / "cache"
    meta_db = tmp_path / "meta.sqlite"
    freeze_ts = int(dt.datetime(2026, 12, 16, 21, 0, 0, tzinfo=dt.UTC).timestamp()) * 1_000_000_000
    w_end = freeze_ts - 60_000_000_000
    w_start = w_end - 900_000_000_000
    dec_ts = w_end - 300_000_000_000
    slug = "btc-updown-15m-lateflush"

    db = MetadataDB(meta_db)
    await db.connect()
    await db.upsert_market(
        {
            "condition_id": "0x1",
            "market_id": "1",
            "slug": slug,
            "asset": "btc",
            "timeframe": "15m",
            "question": "Q",
            "description": "D",
            "resolution_source": "cl",
            "price_to_beat": 90000.0,
            "final_price": 90100.0,
            "event_start_time": _ns_to_iso(w_start),
            "end_date": _ns_to_iso(w_end),
            "outcomes": ["Up", "Down"],
            "clob_token_ids": ["t1", "t2"],
            "tick_size": 0.01,
            "min_order_size": 5.0,
            "fees_enabled": True,
            "fee_type": "crypto",
            "closed": True,
            "resolution_status": "resolved",
            "winning_outcome": "Up",
            "discovered_ts_ns": w_start,
            "resolved_ts_ns": w_end + 10_000_000_000,
            "updated_ts_ns": w_end + 10_000_000_000,
            "raw_json": "{}",
        }
    )
    await db.close()

    # Spot file flushed 3 hours AFTER freeze_ts (part-20261217T000000Z) containing pre-freeze + post-freeze rows
    spot_rows = [
        {
            "recv_ts_ns": dec_ts - 5_000_000_000,
            "monotonic_ns": 1,
            "exchange_ts_ms": 1,
            "local_seq": 1,
            "symbol": "BTCUSDT",
            "last_update_id": 1,
            "source_kind": "ws",
            "bids": [{"price": 90049.0, "size": 2.0}],
            "asks": [{"price": 90051.0, "size": 2.0}],
            "best_bid": 90049.0,
            "best_ask": 90051.0,
            "mid_price": 90050.0,
            "spread": 2.0,
        },
        {
            "recv_ts_ns": freeze_ts + 10_000_000_000,
            "monotonic_ns": 2,
            "exchange_ts_ms": 2,
            "local_seq": 2,
            "symbol": "BTCUSDT",
            "last_update_id": 2,
            "source_kind": "ws",
            "bids": [{"price": 99999.0, "size": 2.0}],
            "asks": [{"price": 100001.0, "size": 2.0}],
            "best_bid": 99999.0,
            "best_ask": 100001.0,
            "mid_price": 100000.0,
            "spread": 2.0,
        },
    ]
    _write_pq(raw_dir, "binance", "binance_book_snapshots", "part-20261217T000000Z-run1-000001.parquet", spot_rows)

    # Compacted hour file for poly snapshots
    snap_rows = [
        {
            "recv_ts_ns": dec_ts - 10_000_000_000,
            "monotonic_ns": 1,
            "exchange_ts_ms": 100,
            "local_seq": 1,
            "market_slug": slug,
            "condition_id": "0x1",
            "asset_id": "t1",
            "outcome": "Up",
            "source_kind": "ws_book",
            "book_hash": "h",
            "bids": [{"price": 0.48, "size": 100.0}],
            "asks": [{"price": 0.52, "size": 100.0}],
            "best_bid": 0.48,
            "best_ask": 0.52,
            "mid_price": 0.50,
            "spread": 0.04,
            "tick_size": 0.01,
        }
    ]
    _write_pq(raw_dir, "polymarket", "polymarket_book_snapshots", "hour-2026-12-16T20-0000.parquet", snap_rows)

    # Multi-item price_change deltas sharing IDENTICAL recv_ts_ns (local_seq 1 adds 0.49@50, local_seq 2 deletes 0.49@0)
    delta_ts = dec_ts - 1_000_000_000
    delta_rows = [
        {
            "recv_ts_ns": delta_ts,
            "monotonic_ns": 10,
            "exchange_ts_ms": 200,
            "local_seq": 1,
            "market_slug": slug,
            "condition_id": "0x1",
            "asset_id": "t1",
            "outcome": "Up",
            "side": "BUY",
            "price": 0.49,
            "size": 50.0,
            "best_bid": 0.49,
            "best_ask": 0.52,
            "book_hash": "h1",
            "epoch": "0",
        },
        {
            "recv_ts_ns": delta_ts,
            "monotonic_ns": 10,
            "exchange_ts_ms": 200,
            "local_seq": 2,
            "market_slug": slug,
            "condition_id": "0x1",
            "asset_id": "t1",
            "outcome": "Up",
            "side": "BUY",
            "price": 0.49,
            "size": 0.0,
            "best_bid": 0.48,
            "best_ask": 0.52,
            "book_hash": "h2",
            "epoch": "0",
        },
        {
            "recv_ts_ns": freeze_ts + 5_000_000_000,
            "monotonic_ns": 20,
            "exchange_ts_ms": 300,
            "local_seq": 3,
            "market_slug": slug,
            "condition_id": "0x1",
            "asset_id": "t1",
            "outcome": "Up",
            "side": "BUY",
            "price": 0.51,
            "size": 999.0,
            "best_bid": 0.51,
            "best_ask": 0.52,
            "book_hash": "h3",
            "epoch": "0",
        },
    ]
    _write_pq(raw_dir, "polymarket", "polymarket_book_deltas", "compact-2026-12-16-0000.parquet", delta_rows)

    reg = ExperimentRegistry(tmp_path / "exp.sqlite")
    reader = PointInTimeReader(
        raw_dir=raw_dir,
        metadata_db_path=meta_db,
        cache_dir=cache_dir,
        registry=reg,
        freeze_ts_ns=freeze_ts,
    )
    bundle = load_study_bundle(reader, end_ts_ns=freeze_ts, caller="hardening")
    assert len(bundle["spot_rows"]) == 1
    assert bundle["spot_rows"][0]["mid_price"] == 90050.0

    up_deltas = bundle["poly_deltas_by_slug"][slug]["Up"]
    assert isinstance(up_deltas, ColumnarDeltaList)
    assert isinstance(up_deltas, Sequence)
    assert len(up_deltas) == 2
    assert up_deltas[0]["size"] == 50.0
    assert up_deltas[1]["size"] == 0.0
    assert len(up_deltas[0:2]) == 2
    assert up_deltas == [
        {
            "recv_ts_ns": delta_ts,
            "exchange_ts_ms": 200,
            "market_slug": slug,
            "outcome": "Up",
            "side": "BUY",
            "price": 0.49,
            "size": 50.0,
        },
        {
            "recv_ts_ns": delta_ts,
            "exchange_ts_ms": 200,
            "market_slug": slug,
            "outcome": "Up",
            "side": "BUY",
            "price": 0.49,
            "size": 0.0,
        },
    ]

    # Reconstruct as-of dec_ts must reflect local_seq=2 deletion (best_bid back to 0.48, not 0.49 or 0.51!)
    up_snaps = bundle["poly_snaps_by_slug"][slug]["Up"]
    book_view = reconstruct_book_asof(
        snaps=up_snaps,
        snap_ts=[int(r["recv_ts_ns"]) for r in up_snaps],
        deltas=up_deltas,
        target_ts_ns=dec_ts,
    )
    assert book_view.synced is True
    assert book_view.best_bid == 0.48
    assert book_view.best_ask == 0.52

    # Unsorted slice_trades_for_windows must sort and return identical result
    import polars as pl

    df_unsorted = pl.DataFrame(
        {
            "recv_ts_ns": [500, 100, 300, 200],
            "quantity": [5.0, 1.0, 3.0, 2.0],
            "is_buyer_maker": [True, False, False, True],
        }
    )
    sliced = slice_trades_for_windows(df_unsorted, [(150, 350)])
    assert [r["recv_ts_ns"] for r in sliced] == [200, 300]
    reg.close()


def test_exclusions_interval_overlap_silent_gaps_and_untradable_vs_data_invalid() -> None:
    """Verify gap interval overlap, silent outages, and Amendment 3 untradable vs data_invalid split."""
    w0 = 1_000_000_000_000
    mkts = [
        {"slug": "m-overlap", "start_ts_ns": w0, "end_ts_ns": w0 + 900_000_000_000, "winning_outcome": "Up", "price_to_beat": 90000.0},
        {"slug": "m-stall", "start_ts_ns": w0 + 2_000_000_000_000, "end_ts_ns": w0 + 2_900_000_000_000, "winning_outcome": "Up", "price_to_beat": 90000.0},
        {"slug": "m-onesided", "start_ts_ns": w0 + 4_000_000_000_000, "end_ts_ns": w0 + 4_900_000_000_000, "winning_outcome": "Up", "price_to_beat": 90000.0},
        {"slug": "m-crossed", "start_ts_ns": w0 + 6_000_000_000_000, "end_ts_ns": w0 + 6_900_000_000_000, "winning_outcome": "Down", "price_to_beat": 90000.0},
        {"slug": "m-ok", "start_ts_ns": w0 + 8_000_000_000_000, "end_ts_ns": w0 + 8_900_000_000_000, "winning_outcome": "Up", "price_to_beat": 90000.0},
    ]
    # Reconnect logged 10s AFTER m-overlap ended, with 30s duration -> overlaps [w_start, w_end] by 20s!
    gaps = [
        {"recv_ts_ns": w0 + 910_000_000_000, "feed": "binance_spot", "reason": "ws_reconnected", "gap_duration_ms": 30_000.0, "details": ""},
        {"recv_ts_ns": w0 + 2_500_000_000_000, "feed": "polymarket_clob", "reason": "data_stall_timeout", "gap_duration_ms": None, "details": "keepalives_only_for_60.2s"},
    ]
    # Unsorted book snapshots + one-sided vs crossed books
    books = {
        "m-overlap": [{"recv_ts_ns": w0 + 500_000_000_000, "best_bid": 0.49, "best_ask": 0.51}],
        "m-stall": [{"recv_ts_ns": w0 + 2_500_000_000_000, "best_bid": 0.49, "best_ask": 0.51}],
        "m-onesided": [{"recv_ts_ns": w0 + 4_500_000_000_000, "best_bid": 0.98, "best_ask": None}],
        "m-crossed": [{"recv_ts_ns": w0 + 6_500_000_000_000, "best_bid": 0.55, "best_ask": 0.50}],
        "m-ok": [
            {"recv_ts_ns": w0 + 8_550_000_000_000, "best_bid": 0.49, "best_ask": 0.51},
            {"recv_ts_ns": w0 + 8_400_000_000_000, "best_bid": 0.60, "best_ask": 0.40},  # older crossed row!
        ],
    }
    report = PointInTimeReader.evaluate_exclusions(
        markets=mkts,
        gaps=gaps,
        clock_drifts=[{"ts_ns": w0 + 8_200_000_000_000, "offset_ms": float("nan")}],
        books_by_slug=books,
        decision_offset_from_end_s=300.0,
    )
    assert [m["slug"] for m in report.included_markets] == ["m-ok"]
    assert report.counts_by_reason["feed_gap_gt_5s"] == 2
    assert report.counts_by_reason["unsynced_or_crossed_book"] == 2
    assert report.counts_by_category == {"data_invalid": 3, "untradable": 1}
    assert report.book_subreasons == {"one_sided_book": 1, "crossed_book": 1}
    by_slug = {m["slug"]: m for m in report.excluded_markets}
    assert by_slug["m-onesided"]["exclusion_category"] == "untradable"
    assert by_slug["m-crossed"]["exclusion_category"] == "data_invalid"


def test_simulator_tick_snap_sell_taker_consecutive_maker_and_settlement() -> None:
    """Test tick snapping, SELL taker walk budget cap, consecutive maker queue state, cancel_ts=0, and settlement."""
    assert _snap_price_to_tick(0.501, 0.01, "BUY") == 0.51
    assert _snap_price_to_tick(0.509, 0.01, "SELL") == 0.50
    assert _snap_price_to_tick(0.995, 0.01, "BUY") == 0.99
    assert _snap_price_to_tick(0.005, 0.01, "SELL") == 0.01

    sched = FeeSchedule(0, "crypto", rate=0.05, exponent=1.0, taker_only=True, rebate_rate=0.2)
    # SELL walk_book_taker across multiple bid levels + slippage_multiplier > 1 & < 1 never exceeds size_usd
    book = OrderBookView(
        bids=((0.48, 40.0), (0.50, 40.0), (0.45, 200.0)),  # intentionally unsorted bids!
        asks=((0.52, 100.0),),
        recv_ts_ns=100,
        synced=True,
    )
    for slip_m in (0.5, 1.0, 2.0):
        sell_fill = walk_book_taker(
            book=book,
            side="SELL",
            size_usd=47.0,
            tick_size=0.01,
            min_order_size=5.0,
            fee_schedule=sched,
            slippage_multiplier=slip_m,
        )
        assert sell_fill.filled is True
        assert sell_fill.filled_usd <= 47.0 + 1e-9
        assert sell_fill.avg_fill_price <= 0.50 + 1e-9

    # Consecutive maker queue tracking across two time slices
    q_state: dict[str, float] = {}
    f1 = simulate_maker_fill(
        side="BUY",
        limit_price=0.50,
        size_shares=20.0,
        resting_depth_ahead=100.0,
        future_trades=[{"recv_ts_ns": 100, "price": 0.50, "size": 70.0}],
        entry_ts_ns=50,
        expiry_ts_ns=1000,
        fee_schedule=sched,
        queue_mode="base",
        queue_state=q_state,
    )
    assert f1.filled is False
    assert q_state["remaining_ahead"] == pytest.approx(30.0)

    f2 = simulate_maker_fill(
        side="BUY",
        limit_price=0.50,
        size_shares=20.0,
        resting_depth_ahead=100.0,
        future_trades=[
            {"recv_ts_ns": 100, "price": 0.50, "size": 70.0},  # already processed!
            {"recv_ts_ns": 200, "price": 0.50, "size": 45.0},
        ],
        entry_ts_ns=50,
        expiry_ts_ns=1000,
        fee_schedule=sched,
        queue_mode="base",
        queue_state=q_state,
    )
    assert f2.filled is True
    assert f2.partial is True
    assert f2.filled_shares == pytest.approx(15.0)

    # cancel_ts_ns == 0 must NOT be treated as None!
    f_cancel0 = simulate_maker_fill(
        side="BUY",
        limit_price=0.50,
        size_shares=10.0,
        resting_depth_ahead=0.0,
        future_trades=[{"recv_ts_ns": 500, "price": 0.45, "size": 100.0}],
        entry_ts_ns=0,
        expiry_ts_ns=1000,
        fee_schedule=sched,
        cancel_ts_ns=0,
        cancel_latency_ns=100,
    )
    assert f_cancel0.filled is False

    # Trade-through on SELL side (tp > limit_price)
    f_sell_tt = simulate_maker_fill(
        side="SELL",
        limit_price=0.50,
        size_shares=12.0,
        resting_depth_ahead=500.0,
        future_trades=[{"recv_ts_ns": 100, "price": 0.51, "size": 1.0}],
        entry_ts_ns=50,
        expiry_ts_ns=1000,
        fee_schedule=sched,
        include_rebate=True,
    )
    assert f_sell_tt.filled is True
    assert f_sell_tt.filled_shares == 12.0
    assert f_sell_tt.fee_usd < 0.0

    # Binary settlement parity: BUY Up at p == SELL Down at (1 - p) (for same shares & fee=0)
    assert settle_binary_position(
        outcome_bought="Up", side="BUY", filled_shares=10.0, filled_usd=4.0, fee_usd=0.0, winning_outcome="Up"
    ) == pytest.approx(
        settle_binary_position(
            outcome_bought="Down", side="SELL", filled_shares=10.0, filled_usd=6.0, fee_usd=0.0, winning_outcome="Up"
        )
    )
    assert settle_binary_position(
        outcome_bought="Up", side="SELL", filled_shares=10.0, filled_usd=4.0, fee_usd=0.1, winning_outcome="Down"
    ) == pytest.approx(3.9)
    with pytest.raises(ValueError):
        settle_binary_position(
            outcome_bought="Up", side="BUY", filled_shares=10.0, filled_usd=4.0, fee_usd=0.0, winning_outcome=""
        )


def test_fees_from_sqlite_disabled_and_pit_cutoff(tmp_path: Path) -> None:
    """Verify TimeVersionedFeeEngine.from_sqlite respects feesEnabled=false, taker_base_fee=0, and end_ts_ns."""
    import json
    import sqlite3

    db_path = tmp_path / "fees.sqlite"
    conn = sqlite3.connect(str(db_path))
    conn.execute(
        """
        CREATE TABLE fee_snapshots (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            captured_ts_ns INTEGER NOT NULL,
            market_slug TEXT NOT NULL,
            condition_id TEXT NOT NULL,
            token_id TEXT NOT NULL,
            fee_type TEXT,
            taker_base_fee REAL,
            maker_base_fee REAL,
            rebates_share_bps REAL,
            clob_base_fee REAL,
            fee_schedule_json TEXT
        )
        """
    )
    conn.execute(
        "INSERT INTO fee_snapshots VALUES (NULL, 100, 'm1', 'c1', 't1', 'free', 0.0, 0.0, 0.0, 0.0, ?)",
        (json.dumps({"feesEnabled": False, "rate": 0.05, "exponent": 1, "takerOnly": True, "rebateRate": 0.2}),),
    )
    conn.execute(
        "INSERT INTO fee_snapshots VALUES (NULL, 500, 'm2', 'c2', 't2', 'paid', 1000.0, 0.0, 2000.0, 1000.0, ?)",
        (json.dumps({"rate": 0.10, "exponent": 1, "takerOnly": True, "rebateRate": 0.2}),),
    )
    conn.commit()
    conn.close()

    eng_pit = TimeVersionedFeeEngine.from_sqlite(db_path, end_ts_ns=200)
    sched_150 = eng_pit.get_schedule_asof(150)
    assert sched_150.fees_enabled is False
    assert eng_pit.compute_fee_usd(shares=100.0, price=0.5, is_maker=False, schedule=sched_150) == 0.0
    # Cutoff excluded ts=500 snapshot
    assert eng_pit.get_schedule_asof(999).fees_enabled is False

    eng_full = TimeVersionedFeeEngine.from_sqlite(db_path)
    assert eng_full.get_schedule_asof(600).rate == pytest.approx(0.10)


def test_adversarial_risk_manager_bypass_and_portfolio_state() -> None:
    """Adversarial strategies must never bypass min_edge, max_bet, Kelly<=0.25, spread, stale, corr cap, or NaN."""
    cfg = RiskConfig(
        bankroll_usd=1000.0,
        max_bet_usd=50.0,
        max_asset_usd=200.0,
        max_window_usd=100.0,
        max_total_exposure_usd=400.0,
        btc_eth_corr_cap_usd=250.0,
        max_spread=0.05,
        daily_loss_limit_usd=100.0,
        max_drawdown_pct=0.15,
        losing_streak_limit=2,
        cooldown_windows=2,
        max_data_age_s=10.0,
    )
    with pytest.raises(ValidationError):
        cfg.max_kelly_fraction = 0.50  # type: ignore[misc]
    with pytest.raises(ValidationError):
        RiskConfig(min_price=0.80, max_price=0.20)

    mgr = RiskManager(cfg)
    sched = FeeSchedule(0, "t", 0.05, 1.0, True, 0.2)
    t_now = 20_000_000_000
    good_book = OrderBookView(bids=((0.49, 500.0),), asks=((0.51, 500.0),), recv_ts_ns=t_now - 1_000_000_000, synced=True)
    ctx = DecisionContext(
        decision_ts_ns=t_now,
        market_slug="btc-15m-adv",
        condition_id="0x1",
        asset="eth",
        strike_price=3000.0,
        window_start_ts_ns=0,
        window_end_ts_ns=t_now + 300_000_000_000,
        seconds_to_expiry=300.0,
        tick_size=0.01,
        min_order_size=5.0,
        fee_schedule=sched,
        spot_price=3010.0,
        spot_recv_ts_ns=t_now - 1_000_000_000,
        realized_vol_per_sqrt_s=0.0002,
        up_book=good_book,
        down_book=good_book,
    )
    port = PortfolioState(equity_usd=1000.0, peak_equity_usd=1000.0)

    # 1. NaN / Inf / out-of-range prob / invalid outcome
    for bad_intent in (
        OrderIntent("Up", "BUY", "TAKER", 0.51, float("nan"), 0.80, 0.50, 0.29),
        OrderIntent("Up", "BUY", "TAKER", float("nan"), 20.0, 0.80, 0.50, 0.29),
        OrderIntent("Up", "BUY", "TAKER", 0.51, 20.0, 1.50, 0.50, 0.99),
        OrderIntent("Sideways", "BUY", "TAKER", 0.51, 20.0, 0.80, 0.50, 0.29),
    ):
        dec = mgr.evaluate_and_size(bad_intent, ctx, port)
        assert dec.approved is False

    # 2. Future timestamp leak (negative data age) must be locked out!
    future_ctx = DecisionContext(
        **{
            **{f: getattr(ctx, f) for f in DecisionContext.__dataclass_fields__},
            "spot_recv_ts_ns": t_now + 1_000_000_000,
        }
    )
    good_intent = OrderIntent("Up", "BUY", "TAKER", 0.51, 30.0, 0.80, 0.50, 0.29)
    assert mgr.evaluate_and_size(good_intent, future_ctx, port).reason == "stale_data_lockout"

    # 3. Stale book rejected
    stale_book = OrderBookView(bids=((0.49, 500.0),), asks=((0.51, 500.0),), recv_ts_ns=t_now - 15_000_000_000, synced=True)
    stale_ctx = DecisionContext(**{**{f: getattr(ctx, f) for f in DecisionContext.__dataclass_fields__}, "up_book": stale_book})
    assert mgr.evaluate_and_size(good_intent, stale_ctx, port).reason == "stale_data_lockout"

    # 4. Wide spread rejected
    wide_book = OrderBookView(bids=((0.40, 500.0),), asks=((0.55, 500.0),), recv_ts_ns=t_now - 1_000_000_000, synced=True)
    wide_ctx = DecisionContext(**{**{f: getattr(ctx, f) for f in DecisionContext.__dataclass_fields__}, "up_book": wide_book})
    assert mgr.evaluate_and_size(good_intent, wide_ctx, port).reason == "max_spread_exceeded"

    # 5. BTC (uppercase!) + ETH correlated exposure cap enforced case-insensitively
    port.exposure_by_asset["BTC"] = 220.0
    port.open_exposure_usd = 220.0
    dec_corr = mgr.evaluate_and_size(good_intent, ctx, port)
    assert dec_corr.approved is True
    assert dec_corr.sized_usd <= 30.0 + 1e-9  # 250 - 220 = 30 max!

    # 6. Short (SELL) low-priced binary Kelly caps collateral risk <= 0.25*equity and <= max_bet_usd
    low_book = OrderBookView(bids=((0.10, 5000.0),), asks=((0.12, 5000.0),), recv_ts_ns=t_now - 1_000_000_000, synced=True)
    low_ctx = DecisionContext(**{**{f: getattr(ctx, f) for f in DecisionContext.__dataclass_fields__}, "up_book": low_book})
    port_clean = PortfolioState(equity_usd=1000.0, peak_equity_usd=1000.0)
    short_low = OrderIntent("Up", "SELL", "TAKER", 0.10, 500.0, 0.01, 0.11, 0.09)
    dec_short = mgr.evaluate_and_size(short_low, low_ctx, port_clean)
    assert dec_short.approved is True
    # Collateral loss if Up wins: (sized / 0.10) * 0.90 <= max_bet_usd ($50) -> sized <= 5.56
    assert (dec_short.sized_usd / 0.10) * 0.90 <= cfg.max_bet_usd + 0.10

    # 7. Streak cooldown & UTC day rollover & drawdown peak tracking
    port_cd = PortfolioState(equity_usd=1000.0, peak_equity_usd=1000.0)
    port_cd.reset_day_if_needed("2026-12-15")
    port_cd.record_settlement(-10.0, "btc", "s1", 10.0, streak_limit=2, cooldown_w=2)
    port_cd.record_settlement(-10.0, "btc", "s2", 10.0, streak_limit=2, cooldown_w=2)
    assert port_cd.cooldown_remaining == 2
    assert mgr.evaluate_and_size(good_intent, ctx, port_cd).reason == "losing_streak_cooldown"
    assert mgr.evaluate_and_size(good_intent, ctx, port_cd).reason == "losing_streak_cooldown"
    assert port_cd.cooldown_remaining == 0
    # After 2 cooldown windows, trading resumes; daily rollover resets daily_pnl_usd
    port_cd.daily_pnl_usd = -150.0
    assert mgr.evaluate_and_size(good_intent, ctx, port_cd).reason == "daily_loss_limit"
    port_cd.reset_day_if_needed("2026-12-16")
    assert port_cd.daily_pnl_usd == 0.0
    assert mgr.evaluate_and_size(good_intent, ctx, port_cd).approved is True
    # High-water mark updates & drawdown breaker fires
    port_cd.record_settlement(200.0, "btc", "s3", 0.0, streak_limit=2, cooldown_w=2)
    assert port_cd.peak_equity_usd == 1180.0
    port_cd.equity_usd = 980.0  # (1180 - 980)/1180 = 16.9% >= 15%
    assert mgr.evaluate_and_size(good_intent, ctx, port_cd).reason == "max_drawdown_breaker"


def test_stats_edge_cases_registry_atomicity_and_runner_cv(tmp_path: Path) -> None:
    """Verify stats boundaries, PBO ties, registry atomicity, and purged/walk-forward CV zero leakage."""
    # 1. norm_cdf / norm_ppf precision round-trip across extreme tails
    for p in (1e-12, 1e-6, 0.0025, 0.5, 0.975, 1.0 - 1e-12):
        z = norm_ppf(p)
        assert norm_cdf(z) == pytest.approx(p, rel=1e-10, abs=1e-12)
    assert math.isnan(norm_cdf(float("nan")))
    assert student_t_two_sided_p(float("nan"), 10) == 1.0

    # 2. Wilson CI boundaries
    assert wilson_ci(0, 0) == (0.0, 1.0)
    assert wilson_ci(0, 50)[0] == 0.0
    assert wilson_ci(50, 50)[1] == 1.0

    # 3. Weighted bootstrap & DSR & PBO ties
    assert weighted_block_bootstrap_roi_ci(np.array([10.0]), np.array([100.0])) == pytest.approx((0.1, 0.1))
    with pytest.raises(ValueError):
        weighted_block_bootstrap_roi_ci(np.array([1.0, 2.0]), np.array([1.0]))
    dsr_1 = deflated_sharpe_ratio(np.array([0.05, 0.04, 0.06, 0.03, 0.05, float("nan")]), n_trials=1)
    dsr_50 = deflated_sharpe_ratio(np.array([0.05, 0.04, 0.06, 0.03, 0.05]), n_trials=50)
    assert 0.0 <= dsr_50 <= dsr_1 <= 1.0

    # PBO with 4 identical all-zero strategies yields median_logit=0.0 (not spurious -1.38)
    tied = np.zeros((16, 4), dtype=float)
    pbo_tied = compute_pbo_cscv(tied, n_splits=8)
    assert pbo_tied["median_logit"] == 0.0

    # PBO with dominant positive strategy has PBO < 0.2
    rng = np.random.default_rng(123)
    mat = rng.normal(0.0, 1.0, size=(80, 5))
    mat[:, 0] += 1.5
    assert (compute_pbo_cscv(mat, n_splits=8)["pbo"] or 0.0) < 0.2

    assert required_sample_size_binary(0.02) == 4900
    assert required_sample_size_roi(0.02, 1.0) == 19623

    # 4. summarize_simulation deduplicates n_eff by market_slug when present
    decs = [
        {"market_slug": "m1", "decision": "TRADE", "filled_usd": 10.0, "pnl_usd": 1.0, "fee_usd": 0.0, "slippage_pp": 0.0, "avg_fill_price": 0.5},
        {"market_slug": "m1", "decision": "TRADE", "filled_usd": 10.0, "pnl_usd": 1.0, "fee_usd": 0.0, "slippage_pp": 0.0, "avg_fill_price": 0.5},
    ]
    sm = summarize_simulation(
        decisions=decs,
        forecast_probs=[0.6],
        market_probs=[0.5],
        outcomes_y=[1],
        n_markets_total=1,
        n_markets_excluded=0,
        global_trials=1,
    )
    assert sm["n_trades"] == 2
    assert sm["n_eff"] == 1
    assert sm["is_underpowered"] is True

    # 5. Registry atomicity across two separate connections + foreign key + holdout immutability
    db_file = tmp_path / "conc.sqlite"
    r1 = ExperimentRegistry(db_file)
    r2 = ExperimentRegistry(db_file)
    t_nums = [r1.increment_trial_counter(), r2.increment_trial_counter(), r1.increment_trial_counter()]
    assert t_nums == [1, 2, 3]
    with pytest.raises(UnregisteredHypothesisError):
        r1.record_experiment(
            experiment_id="e1",
            hypothesis_id="NOPE",
            trial_number=1,
            git_commit="g",
            config_hash="c",
            data_window_hash="d",
            status="completed",
            metrics={},
        )
    r1.mark_holdout_consumed("k1", 1000, "once")
    with pytest.raises(PermissionError):
        r2.mark_holdout_consumed("k1", 1000, "overwrite_attempt")
    r1.close()
    r2.close()

    # 6. Purged k-fold and Walk-forward zero-leakage invariants
    pk_splits = purged_kfold_splits(30, k=5, embargo=2)
    for tr, te in pk_splits:
        assert set(tr.tolist()).isdisjoint(set(te.tolist()))
        for ti in te:
            assert np.all(np.abs(tr - ti) > 2)

    wf_splits = walk_forward_splits(30, min_train=10, test_size=4, embargo=2, expanding=True)
    seen_test: list[int] = []
    for tr, te in wf_splits:
        assert int(np.max(tr)) + 2 < int(np.min(te))
        seen_test.extend(te.tolist())
    assert seen_test == list(range(12, 30))

    # 7. Strategy edge cases & GLM validation
    with pytest.raises(ValueError):
        GLMFairValueStrategy(name="bad", feature_cols=["a", "b"], mu=[0.0], sd=[1.0, 1.0], weights=[0.0, 1.0, 1.0])
    glm_a = GLMFairValueStrategy(name="g", feature_cols=["logit_mkt"], mu=[0.0], sd=[1.0], weights=[0.0, 1.0])
    glm_b = GLMFairValueStrategy(name="g", feature_cols=["logit_mkt"], mu=[0.5], sd=[1.0], weights=[0.0, 1.0])
    assert glm_a.params_dict() != glm_b.params_dict()

    unsynced = OrderBookView(bids=(), asks=(), recv_ts_ns=100, synced=False)
    sched = FeeSchedule(0, "t", 0.05, 1.0, True, 0.2)
    ctx_unsynced = DecisionContext(
        decision_ts_ns=200,
        market_slug="m",
        condition_id="c",
        asset="btc",
        strike_price=90000.0,
        window_start_ts_ns=0,
        window_end_ts_ns=900,
        seconds_to_expiry=300.0,
        tick_size=0.01,
        min_order_size=5.0,
        fee_schedule=sched,
        spot_price=float("nan"),
        spot_recv_ts_ns=150,
        realized_vol_per_sqrt_s=0.0002,
        up_book=unsynced,
        down_book=unsynced,
    )
    assert naive_phi_prob(ctx_unsynced) == 0.5
    assert Always50Strategy().on_decision(ctx_unsynced) is None
    assert RandomBaselineStrategy(seed=1).on_decision(ctx_unsynced) is None
    assert BuyFavoriteStrategy().on_decision(ctx_unsynced) is None
    assert FairValueTakerStrategy(name="fv").on_decision(ctx_unsynced) is None

    # 8. ReplayAdapter track_queue_state & MAKER latency_cost_usd == 0.0 in run_replay_simulation
    class _OneMaker(Always50Strategy):
        name = "one_maker"
        def on_decision(self, ctx: DecisionContext) -> OrderIntent | None:
            return OrderIntent("Up", "BUY", "MAKER", 0.48, 24.0, 0.70, 0.50, 0.20)

    w0 = 1_000_000_000_000
    we = w0 + 900_000_000_000
    dec_t = we - 300_000_000_000
    sim_out = run_replay_simulation(
        strategy=_OneMaker(),
        markets=[{"slug": "mk1", "condition_id": "c1", "start_ts_ns": w0, "end_ts_ns": we, "price_to_beat": 90000.0, "winning_outcome": "Up", "tick_size": 0.01, "min_order_size": 5.0}],
        spot_rows=[{"recv_ts_ns": dec_t - 1_000_000_000, "mid_price": 90100.0}],
        poly_snaps_by_slug={"mk1": {"Up": [{"recv_ts_ns": dec_t - 1_000_000_000, "bids": [{"price": 0.48, "size": 10.0}], "asks": [{"price": 0.52, "size": 50.0}]}], "Down": [{"recv_ts_ns": dec_t - 1_000_000_000, "bids": [{"price": 0.48, "size": 50.0}], "asks": [{"price": 0.52, "size": 50.0}]}]}},
        poly_trades_by_slug={"mk1": [{"recv_ts_ns": dec_t + 5_000_000_000, "outcome": "Up", "price": 0.48, "size": 100.0}]},
        binance_trades=[],
        fee_engine=TimeVersionedFeeEngine([]),
        risk_config=RiskConfig(),
        sim_config=SimulationConfig(latency_ms=50.0),
        git_commit="g",
        config_hash="h",
    )
    assert sim_out["decisions"][0]["decision"] == "TRADE"
    assert sim_out["decisions"][0]["latency_cost_usd"] == 0.0
