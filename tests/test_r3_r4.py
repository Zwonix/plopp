"""Unit and integration tests for Phase 2 R3 (Calibration & FLB) and R4 (Maker Feasibility)."""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from plopp.research.fees import FeeSchedule, TimeVersionedFeeEngine
from plopp.research.pit_reader import DEFAULT_FREEZE_TS_NS, HoldoutAccessError
from plopp.research.registry import ExperimentRegistry, UnregisteredHypothesisError
from plopp.research.risk import RiskConfig
from plopp.research.run_r3 import (
    CALIBRATION_BUCKET_EDGES,
    FavoriteLongshotTakerStrategy,
    compute_calibration_buckets,
    evaluate_calibration_and_flb_at_horizon,
    run_r3_study,
    wilson_ci,
)
from plopp.research.run_r3 import main as r3_main
from plopp.research.run_r4 import (
    PassiveMakerStrategy,
    run_maker_replay,
    run_r4_study,
    run_registered_maker_trial,
)
from plopp.research.run_r4 import main as r4_main
from plopp.research.runner import ExperimentRunner
from plopp.research.simulator import SimulationConfig
from plopp.research.strategy import DecisionContext, OrderBookView
from plopp.storage.metadata_db import MetadataDB
from plopp.storage.schemas import SCHEMAS


def _ns_to_iso(ts_ns: int) -> str:
    sec, rem_ns = divmod(ts_ns, 1_000_000_000)
    base = dt.datetime.fromtimestamp(sec, tz=dt.UTC)
    if rem_ns:
        base = base + dt.timedelta(microseconds=rem_ns // 1_000)
    return base.strftime("%Y-%m-%dT%H:%M:%SZ")


def _write_parquet_table(raw_dir: Path, source: str, table: str, rows: list[dict[str, Any]]) -> None:
    part_dir = raw_dir / f"source={source}" / f"table={table}" / "date=2026-12-16"
    part_dir.mkdir(parents=True, exist_ok=True)
    tbl = pa.Table.from_pylist(rows, schema=SCHEMAS[table])
    pq.write_table(tbl, part_dir / "data.parquet")


async def _build_synthetic_dataset(
    base_dir: Path,
    *,
    include_deltas: bool = False,
) -> tuple[Path, Path, Path, Path, int]:
    """Create a small self-contained discovery + holdout dataset under tmp_path."""
    raw_dir = base_dir / "raw"
    cache_dir = base_dir / "cache"
    out_dir = base_dir / "out"
    meta_db = base_dir / "metadata.sqlite"

    # Base timestamp well before DEFAULT_FREEZE_TS_NS (2026-12-16T18:00:00Z .. 21:00:00Z)
    t_base = DEFAULT_FREEZE_TS_NS - 7_200_000_000_000  # 2h before freeze
    freeze_ts = DEFAULT_FREEZE_TS_NS - 1_800_000_000_000  # synthetic freeze 30m before DEFAULT_FREEZE_TS_NS

    db = MetadataDB(meta_db)
    await db.connect()

    poly_snap_rows: list[dict[str, Any]] = []
    poly_trade_rows: list[dict[str, Any]] = []
    spot_rows: list[dict[str, Any]] = []

    specs = [
        # (idx, end_offset_from_freeze_s, resolved_offset_s, win, spot_dec, up_bid, up_ask, dn_bid, dn_ask)
        (0, -3600, -3590, "Up", 90400.0, 0.78, 0.80, 0.20, 0.22),
        (1, -2700, -2690, "Down", 89600.0, 0.20, 0.22, 0.78, 0.80),
        (2, -1800, -1790, "Up", 90120.0, 0.56, 0.58, 0.42, 0.44),
        (3, -900, -890, "Down", 89900.0, 0.44, 0.46, 0.54, 0.56),
        # Boundary market: ends <= freeze_ts, but resolves AFTER freeze_ts -> outcome must be stripped
        (4, -100, +30, "Up", 90300.0, 0.65, 0.67, 0.33, 0.35),
        # Post-freeze holdout market: ends AFTER freeze_ts -> must be excluded entirely
        (5, +900, +910, "Up", 90500.0, 0.70, 0.72, 0.28, 0.30),
    ]

    seq = 1
    for idx, end_off_s, res_off_s, win, spot_dec, up_bb, up_ba, dn_bb, dn_ba in specs:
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
                "price_to_beat": 90000.0,
                "final_price": spot_dec,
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

        # Spot + book snapshots covering all R3 horizons (750s, 300s, 180s, 60s) and post-fill markout
        for h_s in (760, 750, 310, 300, 295, 270, 180, 60):
            ts = w_end - h_s * 1_000_000_000
            for dt_s in (-10, -2, 0):
                st = ts + dt_s * 1_000_000_000
                px = 90000.0 if dt_s == -10 else spot_dec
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

            snap_ts = ts - 1_000_000_000
            for outc, bb, ba in (("Up", up_bb, up_ba), ("Down", dn_bb, dn_ba)):
                poly_snap_rows.append(
                    {
                        "recv_ts_ns": snap_ts,
                        "monotonic_ns": snap_ts,
                        "exchange_ts_ms": snap_ts // 1_000_000,
                        "local_seq": seq,
                        "market_slug": slug,
                        "condition_id": cid,
                        "asset_id": f"tok_{outc}_{idx}",
                        "outcome": outc,
                        "source_kind": "ws",
                        "book_hash": "h",
                        "bids": [{"price": bb, "size": 100.0}, {"price": round(bb - 0.01, 2), "size": 100.0}],
                        "asks": [{"price": ba, "size": 100.0}, {"price": round(ba + 0.01, 2), "size": 100.0}],
                        "best_bid": bb,
                        "best_ask": ba,
                        "mid_price": round((bb + ba) / 2.0, 4),
                        "spread": round(ba - bb, 4),
                        "tick_size": 0.01,
                    }
                )
                seq += 1

        # Trades at T=290s capable of filling passive maker quotes on Up/Down
        t_tr = w_end - 290 * 1_000_000_000
        for outc, tr_px in (("Up", up_bb), ("Down", dn_bb)):
            poly_trade_rows.append(
                {
                    "recv_ts_ns": t_tr,
                    "monotonic_ns": t_tr,
                    "exchange_ts_ms": t_tr // 1_000_000,
                    "local_seq": seq,
                    "market_slug": slug,
                    "condition_id": cid,
                    "asset_id": f"tok_{outc}_{idx}",
                    "outcome": outc,
                    "side": "SELL",
                    "price": tr_px,
                    "size": 115.0,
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
            "fee_schedule_json": json.dumps(
                {"rate": 0.05, "exponent": 1.0, "takerOnly": True, "rebateRate": 0.2}
            ),
        }
    )
    await db.insert_latency_probe(
        {
            "ts_ns": t_base + 1_000_000_000,
            "region": "eu-north-se-local",
            "target": "polymarket_clob",
            "rtt_ms": 50.0,
            "status_code": 200,
        }
    )
    await db.close()

    _write_parquet_table(raw_dir, "polymarket", "polymarket_book_snapshots", poly_snap_rows)
    _write_parquet_table(raw_dir, "polymarket", "polymarket_trades", poly_trade_rows)
    _write_parquet_table(raw_dir, "binance", "binance_book_snapshots", spot_rows)
    if include_deltas:
        _write_parquet_table(
            raw_dir,
            "polymarket",
            "polymarket_book_deltas",
            [
                {
                    "recv_ts_ns": t_base,
                    "monotonic_ns": t_base,
                    "exchange_ts_ms": t_base // 1_000_000,
                    "local_seq": 1,
                    "market_slug": "btc-updown-15m-0",
                    "condition_id": "0xcid0",
                    "asset_id": "tok_Up_0",
                    "outcome": "Up",
                    "side": "BUY",
                    "price": 0.78,
                    "size": 100.0,
                    "best_bid": 0.78,
                    "best_ask": 0.80,
                    "book_hash": "h",
                    "epoch": "0",
                }
            ],
        )

    return meta_db, raw_dir, cache_dir, out_dir, freeze_ts


def test_r3_calibration_buckets_wilson_ci_ece_slope_and_underpowered() -> None:
    """Verify Wilson 95% CIs, ECE, slope/intercept, clustered invariants, and UNDERPOWERED gate."""
    lo_0, hi_0 = wilson_ci(0, 20)
    assert lo_0 == 0.0
    assert 0.10 < hi_0 < 0.25

    lo_mid, hi_mid = wilson_ci(15, 20)
    assert lo_mid < 0.75 < hi_mid

    # Multi-bucket dataset exhibiting favorite-longshot bias (longshots win less, favorites win more)
    probs = [0.08] * 10 + [0.25] * 10 + [0.55] * 10 + [0.85] * 10 + [0.95] * 10
    outcomes = (
        [0] * 10
        + [1, 0, 0, 0, 0, 0, 0, 0, 0, 0]
        + [1] * 6
        + [0] * 4
        + [1] * 9
        + [0]
        + [1] * 10
    )
    cids = [f"mkt-{i}" for i in range(len(probs))]

    cal = compute_calibration_buckets(probs, outcomes, bucket_edges=CALIBRATION_BUCKET_EDGES, cluster_ids=cids)
    assert len(cal["buckets"]) == len(CALIBRATION_BUCKET_EDGES) - 1
    assert cal["n_obs"] == 50
    assert cal["n_eff"] == 50
    assert cal["n_req_2pp"] == 4900
    assert cal["is_underpowered"] is True
    assert "PILOT - insufficient sample" in cal["power_label"]
    assert cal["ece"] > 0.0
    assert cal["cal_slope"] > 1.0  # steeper than 1 when favorites outperform & longshots underperform
    assert cal["cal_logit_slope"] is not None

    for b in cal["buckets"]:
        if b["n"] > 0:
            assert b["wilson_ci_low"] <= b["realized_rate"] <= b["wilson_ci_high"]

    # Duplicating every observation inside the same cluster_id must preserve n_eff=50 and clustered SE
    cal_rep = compute_calibration_buckets(
        probs * 3,
        outcomes * 3,
        bucket_edges=CALIBRATION_BUCKET_EDGES,
        cluster_ids=cids * 3,
    )
    assert cal_rep["n_obs"] == 150
    assert cal_rep["n_eff"] == 50
    assert cal_rep["clustered_bias_ci"]["se"] == pytest.approx(
        cal["clustered_bias_ci"]["se"], abs=1e-5
    )


def test_r3_evaluate_horizon_flb_walk_book_taker() -> None:
    """Verify R3 horizon evaluation runs walk_book_taker on favorite vs longshot with fees & slippage."""
    fe = TimeVersionedFeeEngine([])
    w_start = 1_700_000_000_000_000_000
    w_end = w_start + 900 * 1_000_000_000
    dec_ts = w_end - 300 * 1_000_000_000

    markets = [
        {
            "slug": "flb-1",
            "condition_id": "c1",
            "start_ts_ns": w_start,
            "end_ts_ns": w_end,
            "price_to_beat": 90000.0,
            "winning_outcome": "Up",
            "tick_size": 0.01,
            "min_order_size": 5.0,
        },
        {
            "slug": "flb-2",
            "condition_id": "c2",
            "start_ts_ns": w_start,
            "end_ts_ns": w_end,
            "price_to_beat": 90000.0,
            "winning_outcome": "Down",
            "tick_size": 0.01,
            "min_order_size": 5.0,
        },
    ]
    snaps = {
        "flb-1": {
            "Up": [
                {
                    "recv_ts_ns": dec_ts - 1_000_000_000,
                    "bids": [{"price": 0.79, "size": 100.0}],
                    "asks": [{"price": 0.80, "size": 25.0}, {"price": 0.82, "size": 200.0}],
                }
            ],
            "Down": [
                {
                    "recv_ts_ns": dec_ts - 1_000_000_000,
                    "bids": [{"price": 0.19, "size": 100.0}],
                    "asks": [{"price": 0.21, "size": 300.0}],
                }
            ],
        },
        "flb-2": {
            "Up": [
                {
                    "recv_ts_ns": dec_ts - 1_000_000_000,
                    "bids": [{"price": 0.24, "size": 100.0}],
                    "asks": [{"price": 0.26, "size": 300.0}],
                }
            ],
            "Down": [
                {
                    "recv_ts_ns": dec_ts - 1_000_000_000,
                    "bids": [{"price": 0.74, "size": 100.0}],
                    "asks": [{"price": 0.76, "size": 200.0}],
                }
            ],
        },
    }

    res = evaluate_calibration_and_flb_at_horizon(
        markets=markets,
        poly_snaps_by_slug=snaps,
        fee_engine=fe,
        horizon_s=300.0,
        probe_size_usd=50.0,
    )
    assert res["n_valid"] == 2
    assert res["favorite_executable"]["n_filled"] == 2
    assert res["longshot_executable"]["n_filled"] == 2
    assert res["favorite_executable"]["realized_win_rate"] == 1.0
    assert res["longshot_executable"]["realized_win_rate"] == 0.0
    assert res["favorite_executable"]["net_roi"] > 0.0
    assert res["longshot_executable"]["net_roi"] < -1.0  # -100% principal loss plus taker fees
    assert res["longshot_executable"]["fees_usd"] > 0.0
    assert res["favorite_executable"]["fees_usd"] > 0.0
    assert res["favorite_executable"]["avg_slippage_pp"] > 0.0
    assert res["calibration"]["is_underpowered"] is True
    assert "PILOT - insufficient sample" in res["calibration"]["power_label"]


@pytest.mark.asyncio
async def test_r3_unregistered_enforcement_holdout_and_end_to_end(tmp_path: Path) -> None:
    """Verify R3 enforces hypothesis pre-registration, holdout_unlock=False, and end-to-end CLI."""
    # 1. Unregistered hypothesis refused
    reg = ExperimentRegistry(tmp_path / "unreg.sqlite")
    runner = ExperimentRunner(registry=reg, max_trials_per_run=5)
    with pytest.raises(UnregisteredHypothesisError):
        runner.run_experiment(
            hypothesis_id="R3-UNREGISTERED",
            strategy=FavoriteLongshotTakerStrategy(name="x", mode="favorite", prob_threshold=0.55),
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
    reg.close()

    # 2. Full dataset with pre-freeze, boundary (unresolved-at-freeze), and post-freeze markets
    meta_db, raw_dir, cache_dir, out_dir, freeze_ts = await _build_synthetic_dataset(tmp_path)

    with pytest.raises(HoldoutAccessError):
        run_r3_study(
            metadata_db=meta_db,
            raw_dir=raw_dir,
            cache_dir=cache_dir,
            out_dir=out_dir,
            freeze_ts_ns=DEFAULT_FREEZE_TS_NS + 1,
        )

    with pytest.raises(HoldoutAccessError):
        run_r3_study(
            metadata_db=meta_db,
            raw_dir=raw_dir,
            cache_dir=cache_dir,
            out_dir=out_dir,
            freeze_ts_ns=freeze_ts,
            end_ts_ns=freeze_ts + 1,
        )

    rc = r3_main(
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
    summary_path = out_dir / "r3_summary.json"
    assert summary_path.is_file()
    summary = json.loads(summary_path.read_text(encoding="utf-8"))

    assert summary["holdout_unlock"] is False
    # 5 markets have end_date <= freeze_ts (idx 5 post-freeze is excluded by load_metadata; idx 4 outcome stripped -> 4 valid)
    assert summary["n_markets_total"] == 5
    assert summary["calibration_by_horizon"]["300s"]["n_valid"] == 4
    assert summary["is_underpowered"] is True
    assert "PILOT - insufficient sample" in summary["power_label"]
    assert summary["promotion_eligible"] is False
    assert summary["global_trials"] == 7
    assert "R3-FAV-T300" in summary["strategy_results"]
    assert "R3-LONG-T300" in summary["strategy_results"]


def test_r4_queue_modes_optimistic_base_pessimistic_and_offsets() -> None:
    """Verify R4 maker fill rate & partial fills diverge monotonically across queue modes."""
    fe = TimeVersionedFeeEngine([])
    w_start = 1_700_000_000_000_000_000
    w_end = w_start + 900 * 1_000_000_000
    dec_ts = w_end - 300 * 1_000_000_000

    markets = [
        {
            "slug": "qm-1",
            "condition_id": "c1",
            "start_ts_ns": w_start,
            "end_ts_ns": w_end,
            "price_to_beat": 90000.0,
            "winning_outcome": "Up",
            "tick_size": 0.01,
            "min_order_size": 5.0,
        }
    ]
    spot_rows = [
        {"recv_ts_ns": dec_ts - 10_000_000_000, "mid_price": 90000.0},
        {"recv_ts_ns": dec_ts - 1_000_000_000, "mid_price": 90100.0},
    ]
    poly_snaps = {
        "qm-1": {
            "Up": [
                {
                    "recv_ts_ns": dec_ts - 1_000_000_000,
                    "bids": [{"price": 0.48, "size": 100.0}, {"price": 0.47, "size": 100.0}],
                    "asks": [{"price": 0.52, "size": 100.0}],
                },
                {
                    "recv_ts_ns": dec_ts + 5_000_000_000,
                    "bids": [{"price": 0.50, "size": 100.0}],
                    "asks": [{"price": 0.54, "size": 100.0}],
                },
            ],
            "Down": [
                {
                    "recv_ts_ns": dec_ts - 1_000_000_000,
                    "bids": [{"price": 0.48, "size": 100.0}],
                    "asks": [{"price": 0.52, "size": 100.0}],
                }
            ],
        }
    }
    # Volume at 0.48 is 110.0:
    # - optimistic (50 ahead): 110 - 50 = 60 shares filled
    # - base (100 ahead): 110 - 100 = 10 shares filled (partial!)
    # - pessimistic (125 ahead): 110 <= 125 -> unfilled!
    poly_trades = {
        "qm-1": [
            {"recv_ts_ns": dec_ts + 1_000_000_000, "outcome": "Up", "price": 0.48, "size": 110.0}
        ]
    }

    strat_tob = PassiveMakerStrategy(name="R4-TOB", quote_offset_ticks=0, requested_usd=50.0)
    res_by_mode = {}
    for qm in ("optimistic", "base", "pessimistic"):
        res_by_mode[qm] = run_maker_replay(
            strategy=strat_tob,
            markets=markets,
            spot_rows=spot_rows,
            poly_snaps_by_slug=poly_snaps,
            poly_trades_by_slug=poly_trades,
            binance_trades=[],
            fee_engine=fe,
            risk_config=RiskConfig(),
            queue_mode=qm,
            include_rebate=False,
            decision_offset_from_end_s=300.0,
            latency_ms=50.0,
        )

    opt_m = res_by_mode["optimistic"]["maker_metrics"]
    base_m = res_by_mode["base"]["maker_metrics"]
    pess_m = res_by_mode["pessimistic"]["maker_metrics"]

    assert opt_m["decision_relevant"] is False
    assert base_m["decision_relevant"] is True
    assert pess_m["decision_relevant"] is True

    assert opt_m["n_filled"] == 1
    assert base_m["n_filled"] == 1
    assert base_m["n_partial_fills"] == 1
    assert pess_m["n_filled"] == 0
    assert res_by_mode["optimistic"]["decisions"][0]["filled_usd"] > res_by_mode["base"]["decisions"][0]["filled_usd"]
    assert opt_m["mean_markout_5s_pp"] == pytest.approx(0.52 - 0.48, abs=1e-5)

    # Inside +1 tick strategy quotes 0.49 on 0.48/0.52 book (0 depth ahead -> fills even in pessimistic if trade <= 0.49)
    strat_inside = PassiveMakerStrategy(name="R4-INSIDE", quote_offset_ticks=1, requested_usd=50.0)
    book_wide = OrderBookView(bids=((0.48, 100.0),), asks=((0.52, 100.0),), recv_ts_ns=dec_ts, synced=True)
    ctx_wide = DecisionContext(
        decision_ts_ns=dec_ts,
        market_slug="qm-1",
        condition_id="c1",
        asset="btc",
        strike_price=90000.0,
        window_start_ts_ns=w_start,
        window_end_ts_ns=w_end,
        seconds_to_expiry=300.0,
        tick_size=0.01,
        min_order_size=5.0,
        fee_schedule=fe.get_schedule_asof(dec_ts),
        spot_price=90100.0,
        spot_recv_ts_ns=dec_ts - 1_000_000_000,
        realized_vol_per_sqrt_s=0.0002,
        up_book=book_wide,
        down_book=book_wide,
    )
    intent_inside = strat_inside.on_decision(ctx_wide)
    assert intent_inside is not None
    assert intent_inside.limit_price == pytest.approx(0.49, abs=1e-6)

    # 1-tick spread fallback on +1 inside and -1 tick passive behind TOB
    book_tight = OrderBookView(bids=((0.49, 100.0),), asks=((0.50, 100.0),), recv_ts_ns=dec_ts, synced=True)
    ctx_tight = DecisionContext(
        decision_ts_ns=dec_ts,
        market_slug="qm-tight",
        condition_id="c1",
        asset="btc",
        strike_price=90000.0,
        window_start_ts_ns=w_start,
        window_end_ts_ns=w_end,
        seconds_to_expiry=300.0,
        tick_size=0.01,
        min_order_size=5.0,
        fee_schedule=fe.get_schedule_asof(dec_ts),
        spot_price=90100.0,
        spot_recv_ts_ns=dec_ts - 1_000_000_000,
        realized_vol_per_sqrt_s=0.0002,
        up_book=book_tight,
        down_book=book_tight,
    )
    intent_tight_fallback = strat_inside.on_decision(ctx_tight)
    assert intent_tight_fallback is not None
    assert intent_tight_fallback.limit_price == pytest.approx(0.49, abs=1e-6)

    strat_passive = PassiveMakerStrategy(name="R4-PASSIVE-1T", quote_offset_ticks=-1, requested_usd=50.0)
    intent_passive = strat_passive.on_decision(ctx_wide)
    assert intent_passive is not None
    assert intent_passive.limit_price == pytest.approx(0.47, abs=1e-6)


def test_r4_adverse_selection_spot_cancel_filter_and_latency_race() -> None:
    """Verify spot-jump cancel filter prevents toxic fills after cancel latency but gets sniped inside latency."""
    fe = TimeVersionedFeeEngine([])
    w_start = 1_700_000_000_000_000_000
    w_end = w_start + 900 * 1_000_000_000
    dec_ts = w_end - 300 * 1_000_000_000

    markets = [
        {
            "slug": "as-1",
            "condition_id": "c1",
            "start_ts_ns": w_start,
            "end_ts_ns": w_end,
            "price_to_beat": 90000.0,
            "winning_outcome": "Down",  # Long Up quote loses at resolution!
            "tick_size": 0.01,
            "min_order_size": 5.0,
        }
    ]
    # Spot at dec_ts is 90200, then crashes -55 bps at dec_ts + 10s
    t_jump = dec_ts + 10_000_000_000
    spot_rows = [
        {"recv_ts_ns": dec_ts - 10_000_000_000, "mid_price": 90000.0},
        {"recv_ts_ns": dec_ts - 1_000_000_000, "mid_price": 90200.0},
        {"recv_ts_ns": t_jump, "mid_price": 89700.0},
    ]
    poly_snaps = {
        "as-1": {
            "Up": [
                {
                    "recv_ts_ns": dec_ts - 1_000_000_000,
                    "bids": [{"price": 0.52, "size": 50.0}],
                    "asks": [{"price": 0.54, "size": 50.0}],
                }
            ],
            "Down": [
                {
                    "recv_ts_ns": dec_ts - 1_000_000_000,
                    "bids": [{"price": 0.46, "size": 50.0}],
                    "asks": [{"price": 0.48, "size": 50.0}],
                }
            ],
        }
    }
    # Toxic sweep at t_jump + 2s (well after 100ms cancel latency)
    trades_late = {
        "as-1": [
            {"recv_ts_ns": t_jump + 2_000_000_000, "outcome": "Up", "price": 0.48, "size": 200.0}
        ]
    }
    # Sniped sweep at t_jump + 30ms (inside 100ms cancel latency)
    trades_race = {
        "as-1": [
            {"recv_ts_ns": t_jump + 30_000_000, "outcome": "Up", "price": 0.48, "size": 200.0}
        ]
    }

    strat_nocancel = PassiveMakerStrategy(name="R4-TOB", quote_offset_ticks=0, spot_jump_cancel_bps=None)
    strat_cancel = PassiveMakerStrategy(name="R4-SPOT-CANCEL", quote_offset_ticks=0, spot_jump_cancel_bps=10.0)

    out_nocancel = run_maker_replay(
        strategy=strat_nocancel,
        markets=markets,
        spot_rows=spot_rows,
        poly_snaps_by_slug=poly_snaps,
        poly_trades_by_slug=trades_late,
        binance_trades=[],
        fee_engine=fe,
        risk_config=RiskConfig(),
        queue_mode="base",
        latency_ms=50.0,
        cancel_latency_ns=100_000_000,
    )
    out_cancel_saved = run_maker_replay(
        strategy=strat_cancel,
        markets=markets,
        spot_rows=spot_rows,
        poly_snaps_by_slug=poly_snaps,
        poly_trades_by_slug=trades_late,
        binance_trades=[],
        fee_engine=fe,
        risk_config=RiskConfig(),
        queue_mode="base",
        latency_ms=50.0,
        cancel_latency_ns=100_000_000,
    )
    out_cancel_sniped = run_maker_replay(
        strategy=strat_cancel,
        markets=markets,
        spot_rows=spot_rows,
        poly_snaps_by_slug=poly_snaps,
        poly_trades_by_slug=trades_race,
        binance_trades=[],
        fee_engine=fe,
        risk_config=RiskConfig(),
        queue_mode="base",
        latency_ms=50.0,
        cancel_latency_ns=100_000_000,
    )

    assert out_nocancel["maker_metrics"]["n_filled"] == 1
    assert out_nocancel["maker_metrics"]["filled_resolution_markout_pp"] < 0.0
    assert out_nocancel["decisions"][0]["pnl_usd"] < 0.0

    assert out_cancel_saved["maker_metrics"]["n_cancelled_by_filter"] == 1
    assert out_cancel_saved["maker_metrics"]["n_filled"] == 0
    assert out_cancel_saved["maker_metrics"]["unfilled_resolution_markout_pp"] < 0.0
    assert out_cancel_saved["decisions"][0]["pnl_usd"] == 0.0

    assert out_cancel_sniped["maker_metrics"]["n_cancelled_by_filter"] == 1
    assert out_cancel_sniped["maker_metrics"]["n_filled"] == 1


def test_r4_rebate_false_vs_true_sensitivity() -> None:
    """Verify rebate_rate > 0 increases maker net ROI & PnL when include_rebate=True."""
    sched = FeeSchedule(0, "crypto", rate=0.05, exponent=1.0, taker_only=True, rebate_rate=0.2)
    fe = TimeVersionedFeeEngine([sched])
    w_start = 1_700_000_000_000_000_000
    w_end = w_start + 900 * 1_000_000_000
    dec_ts = w_end - 300 * 1_000_000_000

    markets = [
        {
            "slug": "reb-1",
            "condition_id": "c1",
            "start_ts_ns": w_start,
            "end_ts_ns": w_end,
            "price_to_beat": 90000.0,
            "winning_outcome": "Up",
            "tick_size": 0.01,
            "min_order_size": 5.0,
        }
    ]
    spot_rows = [
        {"recv_ts_ns": dec_ts - 10_000_000_000, "mid_price": 90000.0},
        {"recv_ts_ns": dec_ts - 1_000_000_000, "mid_price": 90100.0},
    ]
    poly_snaps = {
        "reb-1": {
            "Up": [
                {
                    "recv_ts_ns": dec_ts - 1_000_000_000,
                    "bids": [{"price": 0.48, "size": 50.0}],
                    "asks": [{"price": 0.52, "size": 50.0}],
                }
            ],
            "Down": [
                {
                    "recv_ts_ns": dec_ts - 1_000_000_000,
                    "bids": [{"price": 0.48, "size": 50.0}],
                    "asks": [{"price": 0.52, "size": 50.0}],
                }
            ],
        }
    }
    poly_trades = {
        "reb-1": [
            {"recv_ts_ns": dec_ts + 5_000_000_000, "outcome": "Up", "price": 0.47, "size": 200.0}
        ]
    }
    strat = PassiveMakerStrategy(name="R4-TOB", quote_offset_ticks=0)

    no_reb = run_maker_replay(
        strategy=strat,
        markets=markets,
        spot_rows=spot_rows,
        poly_snaps_by_slug=poly_snaps,
        poly_trades_by_slug=poly_trades,
        binance_trades=[],
        fee_engine=fe,
        risk_config=RiskConfig(),
        queue_mode="base",
        include_rebate=False,
    )
    with_reb = run_maker_replay(
        strategy=strat,
        markets=markets,
        spot_rows=spot_rows,
        poly_snaps_by_slug=poly_snaps,
        poly_trades_by_slug=poly_trades,
        binance_trades=[],
        fee_engine=fe,
        risk_config=RiskConfig(),
        queue_mode="base",
        include_rebate=True,
    )

    assert no_reb["maker_metrics"]["rebate_usd"] == 0.0
    assert with_reb["maker_metrics"]["rebate_usd"] > 0.0
    pnl_diff = with_reb["decisions"][0]["pnl_usd"] - no_reb["decisions"][0]["pnl_usd"]
    assert pnl_diff == pytest.approx(with_reb["maker_metrics"]["rebate_usd"], abs=1e-4)


@pytest.mark.asyncio
async def test_r4_missing_deltas_fallback_prereg_and_holdout(tmp_path: Path) -> None:
    """Verify missing book_deltas graceful fallback, unregistered-hypothesis refusal, holdout, and CLI."""
    # 1. Unregistered hypothesis refused
    reg = ExperimentRegistry(tmp_path / "r4_unreg.sqlite")
    with pytest.raises(UnregisteredHypothesisError):
        run_registered_maker_trial(
            registry=reg,
            hypothesis_id="R4-UNREGISTERED",
            strategy=PassiveMakerStrategy(name="R4-TOB"),
            markets=[],
            n_markets_total=0,
            n_markets_excluded=0,
            spot_rows=[],
            poly_snaps_by_slug={},
            poly_trades_by_slug={},
            binance_trades=[],
            fee_engine=TimeVersionedFeeEngine([]),
            risk_config=RiskConfig(),
            queue_mode="base",
        )
    reg.close()

    # 2. Synthetic dataset WITHOUT polymarket_book_deltas (matching local cache limitation)
    meta_db, raw_dir, cache_dir, out_dir, freeze_ts = await _build_synthetic_dataset(
        tmp_path, include_deltas=False
    )

    with pytest.raises(HoldoutAccessError):
        run_r4_study(
            metadata_db=meta_db,
            raw_dir=raw_dir,
            cache_dir=cache_dir,
            out_dir=out_dir,
            freeze_ts_ns=DEFAULT_FREEZE_TS_NS + 1,
        )

    with pytest.raises(HoldoutAccessError):
        run_r4_study(
            metadata_db=meta_db,
            raw_dir=raw_dir,
            cache_dir=cache_dir,
            out_dir=out_dir,
            freeze_ts_ns=freeze_ts,
            end_ts_ns=freeze_ts + 1,
        )

    rc = r4_main(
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
    summary_path = out_dir / "r4_summary.json"
    assert summary_path.is_file()
    summary = json.loads(summary_path.read_text(encoding="utf-8"))

    assert summary["holdout_unlock"] is False
    assert summary["deltas_available"] is False
    assert summary["n_delta_rows"] == 0
    assert "polymarket_book_deltas" in summary["limitation_note"]
    assert summary["decision_relevant_queue_modes"] == ["base", "pessimistic"]
    assert summary["non_decision_relevant_queue_modes"] == ["optimistic"]
    assert summary["is_underpowered"] is True
    assert "PILOT - insufficient sample" in summary["power_label"]
    assert summary["promotion_eligible"] is False
    assert summary["n_markets_total"] == 5
    assert summary["n_markets_included"] == 4

    for hid in ("R4-TOB", "R4-INSIDE", "R4-PASSIVE-1T", "R4-SPOT-CANCEL"):
        assert hid in summary["results"]
        for qm in ("optimistic", "base", "pessimistic"):
            m = summary["results"][hid][qm]
            assert m["decision_relevant"] is (qm in ("base", "pessimistic"))
            assert m["is_underpowered"] is True
            assert "PILOT - insufficient sample" in m["power_label"]
        assert summary["results"][hid]["optimistic"]["promotion_eligible"] is False
        assert "rebate_delta_roi" in summary["rebate_sensitivity"][hid]["base"]
        assert (
            summary["rebate_sensitivity"][hid]["base"]["with_rebate"]["rebate_usd"]
            >= summary["rebate_sensitivity"][hid]["base"]["no_rebate"]["rebate_usd"]
        )
    assert summary["results"]["R4-TOB"]["optimistic"]["n_filled"] >= 1
    assert summary["results"]["R4-TOB"]["base"]["n_filled"] >= 1
    assert summary["results"]["R4-TOB"]["pessimistic"]["n_filled"] == 0


@pytest.mark.asyncio
async def test_r1_empty_unsorted_no_leakage_and_study_e2e(tmp_path: Path) -> None:
    """Verify R1 handles empty markets/trades, sorts chronologically before CV, and runs e2e."""
    from plopp.research.run_r1 import (
        _build_feature_table,
        run_purged_glm_oos,
        run_r1_study,
    )

    fe = TimeVersionedFeeEngine([])
    assert (
        _build_feature_table(
            markets=[],
            spot_rows=[],
            poly_snaps_by_slug={},
            poly_trades_by_slug={},
            binance_trades=[],
            fee_engine=fe,
        )
        == []
    )

    reg = ExperimentRegistry(tmp_path / "r1_empty.sqlite")
    reg.register_hypothesis(hypothesis_id="R1-1", title="T", module="R1", description="d", is_primary=True)
    out_empty = run_purged_glm_oos(
        hypothesis_id="R1-1",
        feature_cols=["logit_mkt", "logit_phi_twap"],
        feat_rows=[],
        markets_by_slug={},
        registry=reg,
        spot_rows=[],
        poly_snaps_by_slug={},
        poly_deltas_by_slug={},
        poly_trades_by_slug={},
        binance_trades=[],
        fee_engine=fe,
        risk_config=RiskConfig(),
        sim_config=SimulationConfig(),
        n_markets_total=0,
        n_markets_excluded=0,
        data_window_hash="empty",
    )
    assert out_empty["metrics"]["n_trades"] == 0
    reg.close()

    # Unsorted markets -> chronological ordering avoids CV future-in-train interleaving
    meta_db, raw_dir, cache_dir, out_dir, freeze_ts = await _build_synthetic_dataset(tmp_path / "ds")
    with pytest.raises(HoldoutAccessError):
        run_r1_study(
            metadata_db=meta_db,
            raw_dir=raw_dir,
            cache_dir=cache_dir,
            out_dir=out_dir,
            freeze_ts_ns=DEFAULT_FREEZE_TS_NS + 1,
        )

    r1_summary = run_r1_study(
        metadata_db=meta_db,
        raw_dir=raw_dir,
        cache_dir=cache_dir,
        out_dir=out_dir,
        freeze_ts_ns=freeze_ts,
    )
    assert (out_dir / "r1_summary.json").is_file()
    assert r1_summary["n_markets_total"] == 5
    assert r1_summary["n_markets_included"] == 4
    assert "R1-0" in r1_summary["results"]


def test_r2_r3_only_up_quotes_one_sided_deltas_and_exclusion_breakdown() -> None:
    """Verify R2/R3 handle Up-only quotes, one-sided books, deltas, and data_invalid vs untradable counts."""
    from plopp.research.pit_reader import PointInTimeReader
    from plopp.research.run_r2 import (
        _classify_exclusion_report,
        evaluate_hazard_and_cost_at_horizon,
        run_signal_triggered_replay,
    )
    from plopp.research.run_r3 import _extract_market_probs

    fe = TimeVersionedFeeEngine([])
    w_start = 1_700_000_000_000_000_000
    w_end = w_start + 900 * 1_000_000_000
    dec_ts = w_end - 300 * 1_000_000_000

    markets = [
        {
            "slug": "valid-two-sided",
            "condition_id": "c1",
            "start_ts_ns": w_start,
            "end_ts_ns": w_end,
            "price_to_beat": 90000.0,
            "winning_outcome": "Up",
            "tick_size": 0.01,
            "min_order_size": 5.0,
        },
        {
            "slug": "only-up-quotes",
            "condition_id": "c2",
            "start_ts_ns": w_start,
            "end_ts_ns": w_end,
            "price_to_beat": 90000.0,
            "winning_outcome": "Down",
            "tick_size": 0.01,
            "min_order_size": 5.0,
        },
        {
            "slug": "delta-one-sided",
            "condition_id": "c3",
            "start_ts_ns": w_start,
            "end_ts_ns": w_end,
            "price_to_beat": 90000.0,
            "winning_outcome": "Up",
            "tick_size": 0.01,
            "min_order_size": 5.0,
        },
        {
            "slug": "bad-gap-invalid",
            "condition_id": "c4",
            "start_ts_ns": w_start + 2_000_000_000_000,
            "end_ts_ns": w_end + 2_000_000_000_000,
            "price_to_beat": 90000.0,
            "winning_outcome": "Up",
            "tick_size": 0.01,
            "min_order_size": 5.0,
        },
    ]
    spot_rows = [
        {"recv_ts_ns": dec_ts - 10_000_000_000, "mid_price": 90000.0},
        {"recv_ts_ns": dec_ts - 1_000_000_000, "mid_price": 90200.0},
        {"recv_ts_ns": dec_ts + 2_000_000_000_000 - 1_000_000_000, "mid_price": 90200.0},
    ]
    snaps = {
        "valid-two-sided": {
            "Up": [{"recv_ts_ns": dec_ts - 1_000_000_000, "best_bid": 0.60, "best_ask": 0.62, "bids": [{"price": 0.60, "size": 200.0}], "asks": [{"price": 0.62, "size": 200.0}]}],
            "Down": [{"recv_ts_ns": dec_ts - 1_000_000_000, "best_bid": 0.38, "best_ask": 0.40, "bids": [{"price": 0.38, "size": 200.0}], "asks": [{"price": 0.40, "size": 200.0}]}],
        },
        "only-up-quotes": {
            "Up": [{"recv_ts_ns": dec_ts - 1_000_000_000, "best_bid": 0.48, "best_ask": 0.50, "bids": [{"price": 0.48, "size": 200.0}], "asks": [{"price": 0.50, "size": 200.0}]}],
            "Down": [],
        },
        "delta-one-sided": {
            "Up": [{"recv_ts_ns": dec_ts - 2_000_000_000, "best_bid": 0.52, "best_ask": 0.54, "bids": [{"price": 0.52, "size": 100.0}], "asks": [{"price": 0.54, "size": 100.0}]}],
            "Down": [{"recv_ts_ns": dec_ts - 2_000_000_000, "best_bid": 0.46, "best_ask": 0.48, "bids": [{"price": 0.46, "size": 100.0}], "asks": [{"price": 0.48, "size": 100.0}]}],
        },
        "bad-gap-invalid": {
            "Up": [{"recv_ts_ns": dec_ts + 2_000_000_000_000 - 1_000_000_000, "best_bid": 0.55, "best_ask": 0.57, "bids": [{"price": 0.55, "size": 100.0}], "asks": [{"price": 0.57, "size": 100.0}]}],
            "Down": [{"recv_ts_ns": dec_ts + 2_000_000_000_000 - 1_000_000_000, "best_bid": 0.43, "best_ask": 0.45, "bids": [{"price": 0.43, "size": 100.0}], "asks": [{"price": 0.45, "size": 100.0}]}],
        },
    }
    # Delta clears ask side on delta-one-sided Down book before dec_ts
    deltas = {
        "delta-one-sided": {
            "Down": [
                {
                    "recv_ts_ns": dec_ts - 500_000_000,
                    "exchange_ts_ms": None,
                    "side": "SELL",
                    "price": 0.48,
                    "size": 0.0,
                }
            ]
        }
    }

    excl = PointInTimeReader.evaluate_exclusions(
        markets=markets,
        gaps=[{"recv_ts_ns": w_start + 2_000_000_000_000 + 10_000_000_000, "gap_duration_ms": 7000.0}],
        clock_drifts=[],
        books_by_slug={k: v["Up"] for k, v in snaps.items()},
        down_books_by_slug={k: v["Down"] for k, v in snaps.items()},
        decision_offset_from_end_s=300.0,
    )
    n_data_invalid, n_untradable_excl = _classify_exclusion_report(excl)
    assert n_data_invalid == 1  # bad-gap-invalid
    assert n_untradable_excl == 1  # only-up-quotes

    r2_h = evaluate_hazard_and_cost_at_horizon(
        markets=excl.included_markets,
        spot_rows=spot_rows,
        poly_snaps_by_slug=snaps,
        fee_engine=fe,
        horizon_s=300.0,
        poly_deltas_by_slug=deltas,
    )
    assert r2_h["n_valid"] == 1
    assert r2_h["n_untradable_one_sided"] == 1
    assert r2_h["untradable_breakdown"]["one_sided_or_crossed"] == 1

    r3_h = evaluate_calibration_and_flb_at_horizon(
        markets=markets[:3],
        poly_snaps_by_slug=snaps,
        fee_engine=fe,
        horizon_s=300.0,
        poly_deltas_by_slug=deltas,
    )
    assert r3_h["n_valid"] == 1
    assert r3_h["n_untradable_one_sided"] == 2
    assert r3_h["untradable_breakdown"]["only_up_quotes"] == 1
    assert r3_h["untradable_breakdown"]["one_sided_or_crossed"] == 1

    m_probs = _extract_market_probs(
        markets=markets[:3],
        spot_rows=spot_rows,
        poly_snaps_by_slug=snaps,
        poly_deltas_by_slug=deltas,
        horizon_s=300.0,
    )
    assert list(m_probs.keys()) == ["valid-two-sided"]

    # Incremental delta reconstructor inside run_signal_triggered_replay must match delta book state
    trig = run_signal_triggered_replay(
        markets=[markets[2]],
        spot_rows=spot_rows,
        poly_snaps_by_slug=snaps,
        poly_deltas_by_slug=deltas,
        poly_trades_by_slug={},
        binance_trades=[],
        fee_engine=fe,
        risk_config=RiskConfig(),
        latency_ms=50.0,
        scan_step_s=15.0,
        start_horizon_s=315.0,
        stop_horizon_s=300.0,
    )
    assert trig["decisions"][0]["decision"] == "SKIP"


def test_r4_markout_stops_before_expiry_stale_spot_gap_and_midwindow_bid_change() -> None:
    """Verify R4 markouts never leak stale pre-fill mid, stale spot gaps cancel, and duplicate slugs are ignored."""
    from plopp.research.run_r4 import _mark_price_asof, find_adverse_spot_cancel_ts_ns

    fe = TimeVersionedFeeEngine([])
    w_start = 1_700_000_000_000_000_000
    w_end = w_start + 900 * 1_000_000_000
    dec_ts = w_end - 300 * 1_000_000_000
    fill_ts = dec_ts + 2_000_000_000

    # 1. Pre-fill book mid is 0.55, fill-time trade dumps at 0.45, then ALL trades & snapshots stop before expiry
    snaps = [
        {
            "recv_ts_ns": dec_ts - 1_000_000_000,
            "bids": [{"price": 0.50, "size": 50.0}],
            "asks": [{"price": 0.60, "size": 50.0}],
        }
    ]
    trades = [{"recv_ts_ns": fill_ts, "outcome": "Up", "price": 0.45, "size": 200.0}]
    mark_30s = _mark_price_asof(
        snaps=snaps,
        snap_ts=[int(s["recv_ts_ns"]) for s in snaps],
        deltas=[],
        delta_ts=[],
        trades=trades,
        trade_ts=[int(t["recv_ts_ns"]) for t in trades],
        fill_ts_ns=fill_ts,
        target_ts_ns=min(w_end, fill_ts + 30_000_000_000),
        fallback_price=0.50,
    )
    # Must NOT return stale pre-fill mid 0.55; returns fill-time print 0.45 -> negative markout -0.05!
    assert mark_30s == pytest.approx(0.45, abs=1e-9)

    # 2. Stale timestamp gap in spot_rows cancels deterministically when max_spot_gap_s is enforced
    spot_rows = [
        {"recv_ts_ns": dec_ts - 1_000_000_000, "mid_price": 90000.0},
        {"recv_ts_ns": dec_ts + 5_000_000_000, "mid_price": None},
        {"recv_ts_ns": dec_ts + 25_000_000_000, "mid_price": 90005.0},
    ]
    cancel_ts = find_adverse_spot_cancel_ts_ns(
        spot_rows=spot_rows,
        spot_ts=[int(r["recv_ts_ns"]) for r in spot_rows],
        outcome="Up",
        side="BUY",
        spot_entry_price=90000.0,
        decision_ts_ns=dec_ts,
        exec_ts_ns=dec_ts + 50_000_000,
        expiry_ts_ns=w_end,
        jump_bps=10.0,
        spot_entry_ts_ns=dec_ts - 1_000_000_000,
        max_spot_gap_s=10.0,
    )
    assert cancel_ts == (dec_ts - 1_000_000_000) + 10_000_000_000

    # 3. Duplicate market_slug entries must not submit duplicate maker quotes; mid-window best_bid drop gives 0 depth ahead
    markets_dup = [
        {
            "slug": "dup-mkt",
            "condition_id": "c1",
            "start_ts_ns": w_start,
            "end_ts_ns": w_end,
            "price_to_beat": 90000.0,
            "winning_outcome": "Up",
            "tick_size": 0.01,
            "min_order_size": 5.0,
        },
        {
            "slug": "dup-mkt",
            "condition_id": "c1",
            "start_ts_ns": w_start,
            "end_ts_ns": w_end,
            "price_to_beat": 90000.0,
            "winning_outcome": "Up",
            "tick_size": 0.01,
            "min_order_size": 5.0,
        },
    ]
    poly_snaps = {
        "dup-mkt": {
            "Up": [
                {
                    "recv_ts_ns": dec_ts - 500_000_000,
                    "bids": [{"price": 0.48, "size": 100.0}],
                    "asks": [{"price": 0.52, "size": 100.0}],
                },
                {
                    "recv_ts_ns": dec_ts + 20_000_000,
                    "bids": [{"price": 0.46, "size": 100.0}],
                    "asks": [{"price": 0.50, "size": 100.0}],
                },
            ],
            "Down": [
                {
                    "recv_ts_ns": dec_ts - 500_000_000,
                    "bids": [{"price": 0.48, "size": 100.0}],
                    "asks": [{"price": 0.52, "size": 100.0}],
                }
            ],
        }
    }
    poly_trades = {
        "dup-mkt": [
            {"recv_ts_ns": dec_ts + 1_000_000_000, "outcome": "Up", "price": 0.48, "size": 30.0}
        ]
    }
    rep = run_maker_replay(
        strategy=PassiveMakerStrategy(name="R4-TOB", quote_offset_ticks=0, requested_usd=24.0),
        markets=markets_dup,
        spot_rows=[
            {"recv_ts_ns": dec_ts - 10_000_000_000, "mid_price": 90000.0},
            {"recv_ts_ns": dec_ts - 1_000_000_000, "mid_price": 90200.0},
        ],
        poly_snaps_by_slug=poly_snaps,
        poly_trades_by_slug=poly_trades,
        binance_trades=[],
        fee_engine=fe,
        risk_config=RiskConfig(),
        queue_mode="base",
        latency_ms=50.0,
    )
    assert rep["maker_metrics"]["n_quotes_submitted"] == 1
    assert rep["maker_metrics"]["n_filled"] == 1
    assert rep["decisions"][0]["resolution_markout_pp"] == pytest.approx(1.0 - 0.48, abs=1e-5)

