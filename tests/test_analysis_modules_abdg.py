"""Unit and integration tests for Research Modules A, B, D, and G/R8."""

from __future__ import annotations

import datetime as dt
import json
import math
import random
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from plopp.research.fees import FeeSchedule, TimeVersionedFeeEngine
from plopp.research.pit_reader import DEFAULT_FREEZE_TS_NS, HoldoutAccessError
from plopp.research.registry import ExperimentRegistry, UnregisteredHypothesisError
from plopp.research.run_mod_a import (
    LEAD_LAG_MS,
    compute_lead_lag_ccf,
    run_mod_a_study,
)
from plopp.research.run_mod_a import main as mod_a_main
from plopp.research.run_mod_b import (
    analyze_oracle_basis,
    compute_time_weighted_average,
    run_mod_b_study,
)
from plopp.research.run_mod_b import main as mod_b_main
from plopp.research.run_mod_d import (
    MOD_D_HORIZONS_S,
    compute_depth_within_cents,
    compute_max_capacity_lt_slippage_usd,
    run_mod_d_study,
    survey_liquidity_and_capacity,
)
from plopp.research.run_mod_d import main as mod_d_main
from plopp.research.run_mod_g import (
    PRE_REGISTERED_HYPOTHESES,
    benjamini_hochberg_fdr,
    bonferroni_adjust,
    chi2_sf,
    compute_volatility_and_hypothesis_registry,
    f_sf,
    kruskal_wallis_test,
    levene_test,
    mann_whitney_u_test,
    run_mod_g_study,
    run_registered_calendar_test,
)
from plopp.research.run_mod_g import main as mod_g_main
from plopp.research.simulator import walk_book_taker
from plopp.research.strategy import OrderBookView
from plopp.storage.metadata_db import MetadataDB
from plopp.storage.schemas import SCHEMAS


def _ns_to_iso(ts_ns: int) -> str:
    sec, rem_ns = divmod(ts_ns, 1_000_000_000)
    base = dt.datetime.fromtimestamp(sec, tz=dt.UTC)
    if rem_ns:
        base = base + dt.timedelta(microseconds=rem_ns // 1_000)
    return base.strftime("%Y-%m-%dT%H:%M:%SZ")


def _write_parquet(raw_dir: Path, source: str, table: str, rows: list[dict[str, Any]]) -> None:
    part_dir = raw_dir / f"source={source}" / f"table={table}" / "date=2026-12-16"
    part_dir.mkdir(parents=True, exist_ok=True)
    tbl = pa.Table.from_pylist(rows, schema=SCHEMAS[table])
    pq.write_table(tbl, part_dir / "data.parquet")


def _make_spot_row(ts_ns: int, px: float, seq: int) -> dict[str, Any]:
    return {
        "recv_ts_ns": ts_ns,
        "monotonic_ns": ts_ns,
        "exchange_ts_ms": ts_ns // 1_000_000,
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


def _make_poly_snap(
    *,
    ts_ns: int,
    slug: str,
    cid: str,
    idx: int,
    outcome: str,
    bids: list[dict[str, float]],
    asks: list[dict[str, float]],
    seq: int,
) -> dict[str, Any]:
    bb = max((b["price"] for b in bids if b["size"] > 0), default=None)
    ba = min((a["price"] for a in asks if a["size"] > 0), default=None)
    mid = round(0.5 * (bb + ba), 5) if (bb is not None and ba is not None) else None
    spr = round(ba - bb, 5) if (bb is not None and ba is not None) else None
    return {
        "recv_ts_ns": ts_ns,
        "monotonic_ns": ts_ns,
        "exchange_ts_ms": ts_ns // 1_000_000,
        "local_seq": seq,
        "market_slug": slug,
        "condition_id": cid,
        "asset_id": f"tok_{outcome}_{idx}",
        "outcome": outcome,
        "source_kind": "ws",
        "book_hash": "h",
        "bids": bids,
        "asks": asks,
        "best_bid": bb,
        "best_ask": ba,
        "mid_price": mid,
        "spread": spr,
        "tick_size": 0.01,
    }


# ---------------------------------------------------------------------------
# Module A: Latency & Lead-Lag
# ---------------------------------------------------------------------------


def test_mod_a_zero_lookahead_ccf_and_lag_recovery() -> None:
    """Verify exact lag detection, zero-lookahead invariance, and non-colocated gate."""
    t0 = 1_700_000_000_000_000_000
    w_start = t0
    w_end = t0 + 120 * 1_000_000_000
    cutoff = w_end

    # Spot jumps at t0 + 20s, 50s, 80s; Polymarket Up mid follows +500ms later by +0.10/-0.10
    step_ns = 25_000_000
    grid_t = np.arange(w_start, w_end + 1, step_ns, dtype=np.int64)
    spot_px = np.full(len(grid_t), 90_000.0, dtype=np.float64)
    jump_times = [
        (w_start + 20_000_000_000, +450.0),  # +50 bps
        (w_start + 50_000_000_000, -450.0),  # -50 bps
        (w_start + 80_000_000_000, +450.0),  # +50 bps
    ]
    for jt, delta in jump_times:
        spot_px[grid_t >= jt] += delta

    up_snaps: list[dict[str, Any]] = []
    p_cur = 0.50
    up_snaps.append(
        {
            "recv_ts_ns": w_start,
            "best_bid": p_cur - 0.01,
            "best_ask": p_cur + 0.01,
            "mid_price": p_cur,
        }
    )
    lag_ns = 500_000_000  # +500ms lag
    for jt, delta in jump_times:
        dp = 0.12 if delta > 0 else -0.12
        p_cur = round(p_cur + dp, 4)
        up_snaps.append(
            {
                "recv_ts_ns": jt + lag_ns,
                "best_bid": p_cur - 0.01,
                "best_ask": p_cur + 0.01,
                "mid_price": p_cur,
            }
        )

    markets = [{"slug": "m-lag-500", "start_ts_ns": w_start, "end_ts_ns": w_end}]
    snaps_by_slug = {"m-lag-500": {"Up": up_snaps}}

    fe = TimeVersionedFeeEngine(
        [FeeSchedule(0, "crypto", rate=0.05, exponent=1.0, taker_only=True, rebate_rate=0.2)]
    )

    # Case 1: Slow CLOB RTT (p50=650ms, p95=900ms) -> NOT exploitable
    res_slow = compute_lead_lag_ccf(
        markets=markets,
        spot_ts_ns=grid_t,
        spot_prices=spot_px,
        poly_snaps_by_slug=snaps_by_slug,
        lags_ms=LEAD_LAG_MS,
        rtt_p50_ms=650.0,
        rtt_p95_ms=900.0,
        fee_engine=fe,
        end_ts_ns=cutoff,
    )
    assert res_slow["repricing_lag_ms"] == 500
    assert res_slow["peak_corr"] > 0.90
    assert res_slow["is_exploitable_non_colocated"] is False
    assert res_slow["is_underpowered"] is True
    assert "UNDERPOWERED" in res_slow["power_label"]
    assert res_slow["impulse_response"]["n_impulses"] == 3
    assert res_slow["impulse_response"]["impulse_halflife_ms"] == 500
    for bench_key in ("retail_vps_10ms", "retail_vps_25ms", "retail_vps_50ms"):
        assert bench_key in res_slow["rtt_comparison"]

    # Case 2: Fast RTT (p50=40ms, p95=60ms) + large 12pp move -> structurally exploitable in pilot
    res_fast = compute_lead_lag_ccf(
        markets=markets,
        spot_ts_ns=grid_t,
        spot_prices=spot_px,
        poly_snaps_by_slug=snaps_by_slug,
        lags_ms=LEAD_LAG_MS,
        rtt_p50_ms=40.0,
        rtt_p95_ms=60.0,
        fee_engine=fe,
        end_ts_ns=cutoff,
    )
    assert res_fast["repricing_lag_ms"] == 500
    assert res_fast["is_exploitable_non_colocated"] is True
    assert res_fast["promotion_eligible"] is False

    # Case 3: Zero-lookahead invariance when future data > cutoff is mutated/shuffled
    future_t = np.arange(cutoff + step_ns, cutoff + 5_000_000_000, step_ns, dtype=np.int64)
    future_px = np.linspace(120_000.0, 50_000.0, len(future_t))
    future_snaps = [
        {
            "recv_ts_ns": cutoff + 200_000_000,
            "best_bid": 0.91,
            "best_ask": 0.95,
            "mid_price": 0.93,
        },
        {
            "recv_ts_ns": cutoff + 900_000_000,
            "best_bid": 0.05,
            "best_ask": 0.09,
            "mid_price": 0.07,
        },
    ]
    random.Random(123).shuffle(future_snaps)
    res_with_future = compute_lead_lag_ccf(
        markets=markets + [{"slug": "m-future", "start_ts_ns": cutoff + 1, "end_ts_ns": cutoff + 900_000_000_000}],
        spot_ts_ns=np.concatenate([grid_t, future_t]),
        spot_prices=np.concatenate([spot_px, future_px]),
        poly_snaps_by_slug={
            "m-lag-500": {"Up": up_snaps + future_snaps},
            "m-future": {"Up": future_snaps},
        },
        lags_ms=LEAD_LAG_MS,
        rtt_p50_ms=650.0,
        rtt_p95_ms=900.0,
        fee_engine=fe,
        end_ts_ns=cutoff,
    )
    assert res_slow == res_with_future


# ---------------------------------------------------------------------------
# Module B: Oracle Basis
# ---------------------------------------------------------------------------


def test_mod_b_twap_basis_and_near_strike_flips() -> None:
    """Verify exact 60s TWAP, basis dispersion, flip rates by strike proximity, and proxy flags."""
    t_base = 1_700_000_000_000_000_000
    w_end_1 = t_base + 900_000_000_000

    # TWAP check: 45s at 90000, 15s at 90200 -> 90050.0; post-expiry tick must be ignored
    twap = compute_time_weighted_average(
        ts_ns=[
            w_end_1 - 70_000_000_000,
            w_end_1 - 15_000_000_000,
            w_end_1 + 5_000_000_000,
        ],
        prices=[90_000.0, 90_200.0, 120_000.0],
        window_start_ns=w_end_1 - 60_000_000_000,
        window_end_ns=w_end_1,
    )
    assert twap == pytest.approx(90_050.0, abs=1e-6)

    # 3 markets:
    # m0: <=10 bps near strike (90005 vs 90000 = +0.56 bps), spot=Up, twap=Down, oracle=Down -> FLIP!
    # m1: <=25 bps near strike (90150 vs 90000 = +16.67 bps), spot=Up, oracle=Up -> NO flip
    # m2: far from strike (+100 bps: 90900 vs 90000), spot=Up, oracle=Up -> NO flip
    markets = [
        {
            "slug": "b-0",
            "start_ts_ns": w_end_1 - 900_000_000_000,
            "end_ts_ns": w_end_1,
            "price_to_beat": 90_000.0,
            "winning_outcome": "Down",
        },
        {
            "slug": "b-1",
            "start_ts_ns": w_end_1,
            "end_ts_ns": w_end_1 + 900_000_000_000,
            "price_to_beat": 90_000.0,
            "winning_outcome": "Up",
        },
        {
            "slug": "b-2",
            "start_ts_ns": w_end_1 + 900_000_000_000,
            "end_ts_ns": w_end_1 + 1_800_000_000_000,
            "price_to_beat": 90_000.0,
            "winning_outcome": "Up",
        },
    ]
    w_end_2 = int(markets[1]["end_ts_ns"])
    w_end_3 = int(markets[2]["end_ts_ns"])

    spot_rows = [
        # m0: TWAP over [-60s, 0] is mostly 89980 then jumps to 90005 at -2s -> spot_close=90005 (Up), TWAP<90000 (Down)
        {"recv_ts_ns": w_end_1 - 65_000_000_000, "mid_price": 89_980.0},
        {"recv_ts_ns": w_end_1 - 2_000_000_000, "mid_price": 90_005.0},
        {"recv_ts_ns": w_end_1 - 1_000_000_000, "mid_price": 90_005.0},
        # m1
        {"recv_ts_ns": w_end_2 - 65_000_000_000, "mid_price": 90_140.0},
        {"recv_ts_ns": w_end_2 - 1_000_000_000, "mid_price": 90_150.0},
        # m2
        {"recv_ts_ns": w_end_3 - 65_000_000_000, "mid_price": 90_900.0},
        {"recv_ts_ns": w_end_3 - 1_000_000_000, "mid_price": 90_900.0},
    ]
    poly_snaps = {
        "b-0": {
            "Up": [
                {"recv_ts_ns": w_end_1 - 10_000_000_000, "best_bid": 0.49, "best_ask": 0.51, "mid_price": 0.50},
                {"recv_ts_ns": w_end_1 - 5_000_000_000, "best_bid": 0.47, "best_ask": 0.49, "mid_price": 0.48},
            ]
        }
    }

    res = analyze_oracle_basis(
        markets=markets,
        spot_rows=spot_rows,
        poly_snaps_by_slug=poly_snaps,
        direct_chainlink_rtds_available=False,
    )
    assert res["oracle_data_mode"] == "proxy"
    assert res["direct_chainlink_rtds_available"] is False
    assert res["binance_twap_60s_is_proxy"] is True
    assert res["n_valid_markets"] == 3
    assert res["flip_rate_overall"]["n_flips_spot_vs_oracle"] == 1
    assert res["flip_rate_overall"]["flip_rate_spot_vs_oracle"] == pytest.approx(1.0 / 3.0, abs=1e-4)
    assert res["flip_rate_overall"]["n_flips_twap_vs_oracle"] == 0
    assert res["flip_rate_near_strike"]["le_10bps"]["n"] == 1
    assert res["flip_rate_near_strike"]["le_10bps"]["flip_rate_spot_vs_oracle"] == 1.0
    assert res["flip_rate_near_strike"]["le_25bps"]["n"] == 2
    assert res["flip_rate_near_strike"]["le_25bps"]["flip_rate_spot_vs_oracle"] == 0.5
    assert res["flip_rate_near_strike"]["le_50bps"]["n"] == 2
    assert res["update_cadence_near_expiry"]["binance_spot_mid"]["p50_ms"] is not None
    assert res["update_cadence_near_expiry"]["polymarket_up_snapshot"]["p50_ms"] == pytest.approx(5000.0, abs=1.0)


# ---------------------------------------------------------------------------
# Module D: Liquidity Survey & Market Capacity
# ---------------------------------------------------------------------------


def test_mod_d_depth_capacity_parity_and_one_sided_vs_invalid() -> None:
    """Verify depth bands, <1.0pp capacity parity with walk_book_taker, and invalid vs one-sided split."""
    book = OrderBookView(
        bids=((0.49, 100.0), (0.48, 100.0), (0.45, 200.0)),
        asks=((0.51, 40.0), (0.53, 100.0), (0.56, 200.0)),  # mid = 0.50
        recv_ts_ns=1_000,
        synced=True,
    )
    d1 = compute_depth_within_cents(book, 1)  # 0.49 bid ($49) + 0.51 ask ($20.4) = $69.4
    d2 = compute_depth_within_cents(book, 2)  # + 0.48 bid ($48) = $117.4
    d5 = compute_depth_within_cents(book, 5)  # + 0.45 bid ($90) + 0.53 ask ($53) = $260.4
    assert d1["total_usd"] == pytest.approx(69.4, abs=1e-4)
    assert d2["total_usd"] == pytest.approx(117.4, abs=1e-4)
    assert d5["total_usd"] == pytest.approx(260.4, abs=1e-4)

    cap_buy = compute_max_capacity_lt_slippage_usd(book, side="BUY", max_slippage_pp=0.01, tick_size=0.01)
    # Level 0: 40 sh @ 0.51 ($20.40). Level 1: 0.53 > 0.52 cap -> dq = (0.52*40 - 20.40)/0.01 = 40 sh ($21.20) -> ~$41.60
    assert cap_buy == pytest.approx(41.60, abs=0.01)
    fe = TimeVersionedFeeEngine([])
    sched = fe.get_schedule_asof(0)
    fill_ok = walk_book_taker(book=book, side="BUY", size_usd=cap_buy, tick_size=0.01, min_order_size=5.0, fee_schedule=sched)
    assert fill_ok.filled is True
    assert fill_ok.slippage_pp < 0.01
    fill_over = walk_book_taker(book=book, side="BUY", size_usd=cap_buy + 0.50, tick_size=0.01, min_order_size=5.0, fee_schedule=sched)
    assert fill_over.slippage_pp > 0.01

    # Survey distinguishing data_invalid (drift) vs untradable_one_sided (no ask at T=60s/30s)
    base_day = int(dt.datetime(2026, 12, 16, 14, 0, 0, tzinfo=dt.UTC).timestamp()) * 1_000_000_000
    markets = [
        {
            "slug": "d-ok",
            "condition_id": "c1",
            "start_ts_ns": base_day,
            "end_ts_ns": base_day + 900_000_000_000,
            "price_to_beat": 90_000.0,
            "winning_outcome": "Up",
            "tick_size": 0.01,
            "min_order_size": 5.0,
        },
        {
            "slug": "d-drift",
            "condition_id": "c2",
            "start_ts_ns": base_day + 900_000_000_000,
            "end_ts_ns": base_day + 1_800_000_000_000,
            "price_to_beat": 90_000.0,
            "winning_outcome": "Down",
            "tick_size": 0.01,
            "min_order_size": 5.0,
        },
    ]
    w_end_1 = int(markets[0]["end_ts_ns"])
    w_end_2 = int(markets[1]["end_ts_ns"])

    up_snaps_1 = []
    dn_snaps_1 = []
    for h_s in MOD_D_HORIZONS_S:
        ts = w_end_1 - int(h_s * 1_000_000_000) - 1_000_000_000
        if h_s <= 60.0:
            # Market locks in -> Up becomes bid-only (one-sided untradable!)
            up_snaps_1.append(
                _make_poly_snap(
                    ts_ns=ts, slug="d-ok", cid="c1", idx=0, outcome="Up",
                    bids=[{"price": 0.99, "size": 100.0}], asks=[], seq=1
                )
            )
            dn_snaps_1.append(
                _make_poly_snap(
                    ts_ns=ts, slug="d-ok", cid="c1", idx=0, outcome="Down",
                    bids=[], asks=[{"price": 0.01, "size": 100.0}], seq=2
                )
            )
        else:
            up_snaps_1.append(
                _make_poly_snap(
                    ts_ns=ts, slug="d-ok", cid="c1", idx=0, outcome="Up",
                    bids=[{"price": 0.54, "size": 100.0}], asks=[{"price": 0.56, "size": 100.0}], seq=1
                )
            )
            dn_snaps_1.append(
                _make_poly_snap(
                    ts_ns=ts, slug="d-ok", cid="c1", idx=0, outcome="Down",
                    bids=[{"price": 0.44, "size": 100.0}], asks=[{"price": 0.46, "size": 100.0}], seq=2
                )
            )

    up_snaps_2 = [
        _make_poly_snap(
            ts_ns=w_end_2 - 800_000_000_000, slug="d-drift", cid="c2", idx=1, outcome="Up",
            bids=[{"price": 0.49, "size": 50.0}], asks=[{"price": 0.51, "size": 50.0}], seq=3
        )
    ]
    dn_snaps_2 = [
        _make_poly_snap(
            ts_ns=w_end_2 - 800_000_000_000, slug="d-drift", cid="c2", idx=1, outcome="Down",
            bids=[{"price": 0.49, "size": 50.0}], asks=[{"price": 0.51, "size": 50.0}], seq=4
        )
    ]

    survey = survey_liquidity_and_capacity(
        markets=markets,
        gaps=[],
        clock_drifts=[{"ts_ns": w_end_2 - 400_000_000_000, "offset_ms": 200.0}],
        poly_snaps_by_slug={
            "d-ok": {"Up": up_snaps_1, "Down": dn_snaps_1},
            "d-drift": {"Up": up_snaps_2, "Down": dn_snaps_2},
        },
        poly_trades_by_slug={
            "d-ok": [
                {"recv_ts_ns": w_end_1 - 300_000_000_000, "price": 0.56, "size": 25.0},
                {"recv_ts_ns": w_end_1 - 280_000_000_000, "price": 0.55, "size": 50.0},
            ]
        },
        up_books_by_slug={"d-ok": up_snaps_1, "d-drift": up_snaps_2},
        down_books_by_slug={"d-ok": dn_snaps_1, "d-drift": dn_snaps_2},
    )

    h300 = survey["by_horizon"]["300s"]
    assert h300["n_valid"] == 1
    assert h300["n_data_invalid"] == 1
    assert h300["n_untradable_one_sided"] == 0
    assert h300["spread_up_pp"]["p50"] == pytest.approx(0.02, abs=1e-4)
    assert h300["trade_stats"]["trade_count"] == 2

    h60 = survey["by_horizon"]["60s"]
    assert h60["n_valid"] == 0
    assert h60["n_data_invalid"] == 1
    assert h60["n_untradable_one_sided"] == 1
    assert "14" in survey["by_utc_hour"]
    assert survey["by_utc_hour"]["14"]["n_unique_markets"] == 1


# ---------------------------------------------------------------------------
# Module G / R8: Statistical Tests, BH-FDR, Bonferroni & Suppression Rules
# ---------------------------------------------------------------------------


def test_mod_g_statistical_primitives_and_fdr() -> None:
    """Verify exact chi2/F survival functions, KW/Levene/MWU tests, and Bonferroni/BH-FDR."""
    assert chi2_sf(3.8414588, 1) == pytest.approx(0.05, abs=1e-4)
    assert f_sf(4.9646, 1, 10) == pytest.approx(0.05, abs=1e-4)

    assert bonferroni_adjust([0.001, 0.03, 0.04, 0.5]) == [0.004, 0.12, 0.16, 1.0]
    assert benjamini_hochberg_fdr([0.001, 0.04, 0.03, 0.50]) == [0.004, 0.053333, 0.053333, 0.5]
    # Uncorrected p=0.02 across M=7 must fail both Bonferroni and BH-FDR at 0.05
    p_family = [0.02, 0.40, 0.50, 0.60, 0.70, 0.80, 0.90]
    assert bonferroni_adjust(p_family)[0] == pytest.approx(0.14, abs=1e-6)
    assert benjamini_hochberg_fdr(p_family)[0] == pytest.approx(0.14, abs=1e-6)

    kw = kruskal_wallis_test([[1.0, 2.0, 3.0], [10.0, 11.0, 12.0], [20.0, 21.0, 22.0]])
    assert kw["p_value"] < 0.05
    lev = levene_test([[10.0, 10.1, 9.9, 10.05], [1.0, 25.0, 2.0, 22.0]])
    assert lev["p_value"] < 0.05
    mwu = mann_whitney_u_test([1.0, 2.0, 3.0, 4.0, 5.0, 6.0], [10.0, 11.0, 12.0, 13.0, 14.0, 15.0])
    assert mwu["p_value"] < 0.01


def test_mod_g_unregistered_refusal_and_fdr_suppression(tmp_path: Path) -> None:
    """Verify unregistered test refusal and strict suppression of uncorrected raw-p patterns."""
    reg = ExperimentRegistry(tmp_path / "reg.sqlite")
    with pytest.raises(UnregisteredHypothesisError):
        run_registered_calendar_test(
            registry=reg,
            hypothesis_id="G-UNREGISTERED",
            title="Unregistered",
            test_method="mann_whitney_u",
            group_a=[1.0, 2.0, 3.0],
            group_b=[4.0, 5.0, 6.0],
        )

    # Register all G-01..G-07 BEFORE testing
    for hid, title, desc in PRE_REGISTERED_HYPOTHESES:
        reg.register_hypothesis(hypothesis_id=hid, title=title, module="G", description=desc)

    # Construct spot data spanning 00:00..23:59 UTC with stationary Gaussian returns
    # so any raw p < 0.05 noise fluctuation is suppressed by Bonferroni & BH-FDR across M=7.
    t_day = int(dt.datetime(2026, 12, 16, 0, 0, 0, tzinfo=dt.UTC).timestamp()) * 1_000_000_000
    spot_rows: list[dict[str, Any]] = []
    rng = random.Random(42)
    px = 90_000.0
    for minute in range(24 * 60):
        ts = t_day + minute * 60_000_000_000
        px += rng.gauss(0.0, 15.0)
        spot_rows.append({"recv_ts_ns": ts, "mid_price": px})

    out = compute_volatility_and_hypothesis_registry(
        registry=reg,
        markets=[],
        spot_rows=spot_rows,
        poly_snaps_by_slug={},
        end_ts_ns=t_day + 24 * 3600 * 1_000_000_000,
    )
    reg.close()

    assert out["uncorrected_patterns_suppressed"] is True
    assert out["n_tests_total"] == len(PRE_REGISTERED_HYPOTHESES)
    assert out["n_fdr_significant"] == 0
    assert out["n_bonferroni_significant"] == 0
    assert out["significant_findings"] == []
    assert "NO calendar or volatility pattern survives" in out["verdict"]
    assert len(out["utc_hour_profile"]) == 24
    assert len(out["day_of_week_profile"]) == 7
    assert "funding_00_utc" in out["event_windows"]
    assert "cme_us_equity_open_1430_utc" in out["event_windows"]


def test_mod_g_detects_genuine_fdr_significant_signal(tmp_path: Path) -> None:
    """Verify strong structural volatility difference survives BH-FDR and Bonferroni cleanly."""
    reg = ExperimentRegistry(tmp_path / "reg2.sqlite")
    for hid, title, desc in PRE_REGISTERED_HYPOTHESES:
        reg.register_hypothesis(hypothesis_id=hid, title=title, module="G", description=desc)

    t_day = int(dt.datetime(2026, 12, 16, 0, 0, 0, tzinfo=dt.UTC).timestamp()) * 1_000_000_000
    spot_rows: list[dict[str, Any]] = []
    px = 90_000.0
    for minute in range(24 * 60):
        ts = t_day + minute * 60_000_000_000
        hr = minute // 60
        step = 180.0 if 13 <= hr <= 20 else 5.0
        px += step if (minute % 2 == 0) else -step
        spot_rows.append({"recv_ts_ns": ts, "mid_price": px})

    out = compute_volatility_and_hypothesis_registry(
        registry=reg,
        markets=[],
        spot_rows=spot_rows,
        poly_snaps_by_slug={},
        end_ts_ns=t_day + 24 * 3600 * 1_000_000_000,
    )
    reg.close()

    assert out["n_fdr_significant"] >= 1
    assert any(t["hypothesis_id"] == "G-06" for t in out["significant_findings"])
    for t in out["hypothesis_tests"]:
        assert t["bonferroni_p_value"] >= t["raw_p_value"] - 1e-6
        assert t["bh_fdr_q_value"] >= t["raw_p_value"] - 1e-6


# ---------------------------------------------------------------------------
# End-to-End CLI + Holdout Guard + ExperimentRegistry Integration
# ---------------------------------------------------------------------------


async def _build_full_synthetic_dataset(base_dir: Path) -> tuple[Path, Path, Path, Path, int]:
    raw_dir = base_dir / "raw"
    cache_dir = base_dir / "cache"
    out_dir = base_dir / "out"
    meta_db = base_dir / "metadata.sqlite"

    freeze_ts = DEFAULT_FREEZE_TS_NS - 1_800_000_000_000
    t_base = freeze_ts - 4 * 3600 * 1_000_000_000

    db = MetadataDB(meta_db)
    await db.connect()

    spot_rows: list[dict[str, Any]] = []
    binance_trades: list[dict[str, Any]] = []
    poly_snaps: list[dict[str, Any]] = []
    poly_trades: list[dict[str, Any]] = []

    seq = 1
    # 4 valid discovery markets across 4h + 1 post-freeze holdout market
    specs = [
        (0, -14400, -14390, "Up", 90_300.0, 0.72, 0.74, 0.26, 0.28),
        (1, -10800, -10790, "Down", 89_700.0, 0.26, 0.28, 0.72, 0.74),
        (2, -7200, -7190, "Down", 90_005.0, 0.49, 0.51, 0.49, 0.51),  # near-strike flip
        (3, -3600, -3590, "Up", 90_250.0, 0.65, 0.67, 0.33, 0.35),
        (4, +900, +910, "Up", 90_500.0, 0.80, 0.82, 0.18, 0.20),  # post-freeze holdout
    ]

    for idx, end_off_s, res_off_s, win, px_close, up_bb, up_ba, dn_bb, dn_ba in specs:
        w_end = freeze_ts + end_off_s * 1_000_000_000
        w_start = w_end - 900_000_000_000
        res_ts = freeze_ts + res_off_s * 1_000_000_000
        slug = f"btc-updown-15m-{idx}"
        cid = f"0xcid{idx}"

        await db.upsert_market(
            {
                "condition_id": cid,
                "market_id": f"m{idx}",
                "slug": slug,
                "asset": "btc",
                "timeframe": "15m",
                "question": f"BTC 15m #{idx}",
                "description": "test",
                "resolution_source": "chainlink",
                "price_to_beat": 90_000.0,
                "final_price": px_close,
                "event_start_time": _ns_to_iso(w_start),
                "end_date": _ns_to_iso(w_end),
                "outcomes": ["Up", "Down"],
                "clob_token_ids": [f"tok_up_{idx}", f"tok_dn_{idx}"],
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

        # Populate spot & poly snapshots every 60s across window + dense tail
        for off_s in range(840, 0, -60):
            ts = w_end - off_s * 1_000_000_000
            px_val = 90_000.0 + (px_close - 90_000.0) * ((900 - off_s) / 900.0)
            spot_rows.append(_make_spot_row(ts, px_val, seq))
            binance_trades.append(
                {
                    "recv_ts_ns": ts,
                    "monotonic_ns": ts,
                    "exchange_ts_ms": ts // 1_000_000,
                    "trade_ts_ms": ts // 1_000_000,
                    "local_seq": seq,
                    "symbol": "BTCUSDT",
                    "agg_trade_id": seq,
                    "first_trade_id": seq,
                    "last_trade_id": seq,
                    "price": px_val,
                    "quantity": 0.25,
                    "is_buyer_maker": False,
                }
            )
            seq += 1

            snap_ts = ts - 500_000_000
            poly_snaps.append(
                _make_poly_snap(
                    ts_ns=snap_ts,
                    slug=slug,
                    cid=cid,
                    idx=idx,
                    outcome="Up",
                    bids=[{"price": up_bb, "size": 100.0}, {"price": round(up_bb - 0.01, 2), "size": 100.0}],
                    asks=[{"price": up_ba, "size": 100.0}, {"price": round(up_ba + 0.01, 2), "size": 100.0}],
                    seq=seq,
                )
            )
            seq += 1
            poly_snaps.append(
                _make_poly_snap(
                    ts_ns=snap_ts,
                    slug=slug,
                    cid=cid,
                    idx=idx,
                    outcome="Down",
                    bids=[{"price": dn_bb, "size": 100.0}, {"price": round(dn_bb - 0.01, 2), "size": 100.0}],
                    asks=[{"price": dn_ba, "size": 100.0}, {"price": round(dn_ba + 0.01, 2), "size": 100.0}],
                    seq=seq,
                )
            )
            seq += 1

        spot_rows.append(_make_spot_row(w_end - 1_000_000_000, px_close, seq))
        seq += 1
        poly_trades.append(
            {
                "recv_ts_ns": w_end - 290 * 1_000_000_000,
                "monotonic_ns": w_end - 290 * 1_000_000_000,
                "exchange_ts_ms": (w_end - 290 * 1_000_000_000) // 1_000_000,
                "local_seq": seq,
                "market_slug": slug,
                "condition_id": cid,
                "asset_id": f"tok_Up_{idx}",
                "outcome": "Up",
                "side": "BUY",
                "price": up_ba,
                "size": 25.0,
                "fee_rate_bps": 0.0,
            }
        )
        seq += 1

    await db.insert_fee_snapshot(
        {
            "captured_ts_ns": t_base,
            "market_slug": "btc-updown-15m-0",
            "condition_id": "0xcid0",
            "token_id": "tok_up_0",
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
            "rtt_ms": 62.0,
            "status_code": 200,
        }
    )
    await db.close()

    _write_parquet(raw_dir, "binance", "binance_book_snapshots", spot_rows)
    _write_parquet(raw_dir, "binance", "binance_trades", binance_trades)
    _write_parquet(raw_dir, "polymarket", "polymarket_book_snapshots", poly_snaps)
    _write_parquet(raw_dir, "polymarket", "polymarket_trades", poly_trades)
    return meta_db, raw_dir, cache_dir, out_dir, freeze_ts


@pytest.mark.asyncio
async def test_all_four_modules_end_to_end_and_holdout_guard(tmp_path: Path) -> None:
    """Verify CLI execution, holdout guards, registry registration, and JSON artifacts for A, B, D, G."""
    meta_db, raw_dir, cache_dir, out_dir, freeze_ts = await _build_full_synthetic_dataset(tmp_path)

    for runner_fn in (run_mod_a_study, run_mod_b_study, run_mod_d_study, run_mod_g_study):
        with pytest.raises(HoldoutAccessError):
            runner_fn(
                metadata_db=meta_db,
                raw_dir=raw_dir,
                cache_dir=cache_dir,
                out_dir=out_dir,
                freeze_ts_ns=DEFAULT_FREEZE_TS_NS + 1,
            )
        with pytest.raises(HoldoutAccessError):
            runner_fn(
                metadata_db=meta_db,
                raw_dir=raw_dir,
                cache_dir=cache_dir,
                out_dir=out_dir,
                freeze_ts_ns=freeze_ts,
                end_ts_ns=freeze_ts + 1,
            )

    common_args = [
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

    assert mod_a_main(common_args) == 0
    assert mod_b_main(common_args) == 0
    assert mod_d_main(common_args) == 0
    assert mod_g_main(common_args) == 0

    mod_a = json.loads((out_dir / "mod_a_summary.json").read_text(encoding="utf-8"))
    mod_b = json.loads((out_dir / "mod_b_summary.json").read_text(encoding="utf-8"))
    mod_d = json.loads((out_dir / "mod_d_summary.json").read_text(encoding="utf-8"))
    mod_g = json.loads((out_dir / "mod_g_summary.json").read_text(encoding="utf-8"))

    assert mod_a["hypothesis_id"] == "MOD-A-LEADLAG"
    assert mod_a["holdout_unlock"] is False
    assert mod_a["n_markets_total"] == 4  # 5th holdout market excluded
    assert mod_a["trade_ccf_available"] is True
    assert mod_a["is_underpowered"] is True
    assert isinstance(mod_a["is_exploitable_non_colocated"], bool)

    assert mod_b["hypothesis_id"] == "MOD-B-BASIS"
    assert mod_b["oracle_data_mode"] == "proxy"
    assert mod_b["binance_twap_60s_is_proxy"] is True
    assert mod_b["flip_rate_near_strike"]["le_10bps"]["n_flips_spot_vs_oracle"] == 1

    assert mod_d["hypothesis_id"] == "MOD-D-LIQ"
    assert set(mod_d["by_horizon"].keys()) == {f"{int(h)}s" for h in MOD_D_HORIZONS_S}
    assert len(mod_d["by_utc_hour"]) == 24

    assert mod_g["hypothesis_id"] == "MOD-G-REG"
    assert mod_g["uncorrected_patterns_suppressed"] is True
    assert len(mod_g["hypothesis_tests"]) == len(PRE_REGISTERED_HYPOTHESES)
    assert math.isfinite(float(mod_g["n_eff"]))

    # Verify all hypotheses are registered and logged in experiments.sqlite
    reg = ExperimentRegistry(out_dir / "experiments.sqlite")
    try:
        for hid in ("MOD-A-LEADLAG", "MOD-B-BASIS", "MOD-D-LIQ", "MOD-G-REG"):
            assert reg.is_registered(hid)
        for hid, _t, _d in PRE_REGISTERED_HYPOTHESES:
            assert reg.is_registered(hid)
        assert reg.get_trial_count() >= 11  # 1(A) + 1(B) + 1(D) + 7(G tests) + 1(G summary)
    finally:
        reg.close()
