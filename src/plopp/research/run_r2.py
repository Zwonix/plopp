"""Phase 2 R2 Study: Time-to-expiry, cost vs. informativeness curve, hazard of decided outcome, and fixed vs. signal-triggered entry."""

from __future__ import annotations

import argparse
import bisect
import datetime as dt
import json
import math
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import numpy as np

from plopp.orderbook import L2OrderBook
from plopp.research.fees import TimeVersionedFeeEngine
from plopp.research.pit_reader import (
    DEFAULT_FREEZE_TS_NS,
    ExclusionReport,
    HoldoutAccessError,
    PointInTimeReader,
    book_row_to_view,
    extract_pit_features_asof,
    find_asof_row,
    load_study_bundle,
)
from plopp.research.registry import ExperimentRegistry, get_git_commit, stable_hash
from plopp.research.risk import PortfolioState, RiskConfig, RiskManager
from plopp.research.runner import (
    ExperimentRunner,
    FairValueTakerStrategy,
    naive_phi_prob,
)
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

_DATA_INVALID_REASONS: frozenset[str] = frozenset(
    {"unverified_resolution_or_strike", "feed_gap_gt_5s", "clock_drift_gt_100ms"}
)
_BOOK_EXCLUSION_REASONS: frozenset[str] = frozenset(
    {"unsynced_or_missing_book", "unsynced_or_crossed_book"}
)


def _build_slug_book_index(
    poly_snaps_by_slug: dict[str, dict[str, list[dict[str, Any]]]],
    poly_deltas_by_slug: dict[str, dict[str, list[dict[str, Any]]]] | None,
) -> dict[str, dict[str, tuple[list[dict[str, Any]], list[int], list[dict[str, Any]], list[int]]]]:
    """Precompute snapshot and delta timestamp lists once per (slug, outcome)."""
    index: dict[str, dict[str, tuple[list[dict[str, Any]], list[int], list[dict[str, Any]], list[int]]]] = {}
    all_slugs = set(poly_snaps_by_slug.keys()) | set((poly_deltas_by_slug or {}).keys())
    for slug in all_slugs:
        s_snaps = poly_snaps_by_slug.get(slug, {})
        s_deltas = (poly_deltas_by_slug or {}).get(slug, {})
        out_map: dict[str, tuple[list[dict[str, Any]], list[int], list[dict[str, Any]], list[int]]] = {}
        for outc in ("Up", "Down"):
            snaps = s_snaps.get(outc, [])
            deltas = s_deltas.get(outc, [])
            out_map[outc] = (
                snaps,
                [int(r["recv_ts_ns"]) for r in snaps],
                deltas,
                [int(r["recv_ts_ns"]) for r in deltas],
            )
        index[slug] = out_map
    return index


def _classify_exclusion_report(excl: ExclusionReport) -> tuple[int, int]:
    """Split excluded markets disjointly into (data_invalid, untradable_one_sided)."""
    n_data_invalid = 0
    n_untradable = 0
    for m in excl.excluded_markets:
        reasons = set(m.get("exclusion_reasons") or ())
        if reasons & _DATA_INVALID_REASONS:
            n_data_invalid += 1
        elif reasons & _BOOK_EXCLUSION_REASONS:
            n_untradable += 1
        else:
            n_data_invalid += 1
    return n_data_invalid, n_untradable


def _classify_book_pair_issue(
    up_view: Any,
    dn_view: Any,
    has_up_snap: bool,
    has_dn_snap: bool,
) -> str:
    if up_view.synced and not has_dn_snap:
        return "only_up_quotes"
    if dn_view.synced and not has_up_snap:
        return "only_down_quotes"
    if not has_up_snap and not has_dn_snap:
        return "both_missing"
    return "one_sided_or_crossed"


class _IncrementalBookTracker:
    """Bit-for-bit equivalent incremental wrapper around snapshot+delta book reconstruction."""

    def __init__(
        self,
        snaps: list[dict[str, Any]],
        snap_ts: list[int],
        deltas: list[dict[str, Any]],
        delta_ts: list[int],
    ) -> None:
        self._snaps = snaps
        self._snap_ts = snap_ts
        self._deltas = deltas
        self._delta_ts = delta_ts
        self._last_snap_idx = -2
        self._last_delta_idx = -1
        self._l2: L2OrderBook | None = None
        self._snap_ex_ms: int | None = None
        self._latest_ts = 0
        self._cached_view: Any = None

    def asof(self, target_ts_ns: int) -> Any:
        snap_idx = bisect.bisect_right(self._snap_ts, target_ts_ns) - 1
        if snap_idx < 0:
            return book_row_to_view(None)

        end_idx = bisect.bisect_right(self._delta_ts, target_ts_ns)
        if snap_idx == self._last_snap_idx and end_idx == self._last_delta_idx and self._cached_view is not None:
            return self._cached_view

        snap = self._snaps[snap_idx]
        snap_recv_ns = int(snap["recv_ts_ns"])
        snap_ex_ms = snap.get("exchange_ts_ms")
        if not self._deltas or not self._delta_ts:
            view = book_row_to_view(snap)
            self._last_snap_idx = snap_idx
            self._last_delta_idx = end_idx
            self._l2 = None
            self._cached_view = view
            return view

        start_idx = bisect.bisect_right(self._delta_ts, snap_recv_ns)
        if end_idx <= start_idx:
            view = book_row_to_view(snap)
            self._last_snap_idx = snap_idx
            self._last_delta_idx = end_idx
            self._l2 = None
            self._cached_view = view
            return view

        if snap_idx == self._last_snap_idx and self._l2 is not None and end_idx >= self._last_delta_idx:
            delta_slice = self._deltas[self._last_delta_idx : end_idx]
        else:
            l2 = L2OrderBook()
            init_bids = ((float(x["price"]), float(x["size"])) for x in (snap.get("bids") or []))
            init_asks = ((float(x["price"]), float(x["size"])) for x in (snap.get("asks") or []))
            l2.apply_snapshot(init_bids, init_asks)
            self._l2 = l2
            self._snap_ex_ms = int(snap_ex_ms) if snap_ex_ms is not None else None
            self._latest_ts = snap_recv_ns
            delta_slice = self._deltas[start_idx:end_idx]

        l2 = self._l2
        for d in delta_slice:
            d_ex_ms = d.get("exchange_ts_ms")
            if self._snap_ex_ms is not None and d_ex_ms is not None and int(d_ex_ms) < self._snap_ex_ms:
                continue
            l2.apply_level(str(d.get("side", "")), float(d["price"]), float(d["size"]))
            self._latest_ts = max(self._latest_ts, int(d["recv_ts_ns"]))

        bids_top, asks_top = l2.top_n(None)
        bids_t = tuple((float(x["price"]), float(x["size"])) for x in bids_top)
        asks_t = tuple((float(x["price"]), float(x["size"])) for x in asks_top)
        synced = bool(bids_t and asks_t and bids_t[0][0] < asks_t[0][0])

        from plopp.research.strategy import OrderBookView

        view = OrderBookView(bids=bids_t, asks=asks_t, recv_ts_ns=self._latest_ts, synced=synced)
        self._last_snap_idx = snap_idx
        self._last_delta_idx = end_idx
        self._cached_view = view
        return view


def _evaluate_horizon_core(
    *,
    markets: list[dict[str, Any]],
    spot_rows: list[dict[str, Any]],
    poly_snaps_by_slug: dict[str, dict[str, list[dict[str, Any]]]],
    fee_engine: TimeVersionedFeeEngine,
    horizon_s: float,
    probe_size_usd: float = 50.0,
    poly_deltas_by_slug: dict[str, dict[str, list[dict[str, Any]]]] | None = None,
    spot_ts: list[int] | None = None,
    book_index: dict[str, dict[str, tuple[list[dict[str, Any]], list[int], list[dict[str, Any]], list[int]]]] | None = None,
    twap_for_maps: bool = True,
) -> tuple[dict[str, Any], dict[str, float], dict[str, float]]:
    """Single-pass horizon evaluation returning (metrics_dict, forecast_map, market_prob_map)."""
    s_ts = spot_ts if spot_ts is not None else [int(r["recv_ts_ns"]) for r in spot_rows]
    b_idx = book_index if book_index is not None else _build_slug_book_index(poly_snaps_by_slug, poly_deltas_by_slug)

    p_mkt_list: list[float] = []
    p_phi_list: list[float] = []
    p_twap_list: list[float] = []
    y_list: list[int] = []
    spreads: list[float] = []
    fee_pps: list[float] = []
    slip_pps: list[float] = []
    f_map: dict[str, float] = {}
    m_map: dict[str, float] = {}
    decided_90 = 0
    decided_95 = 0
    n_untradable_one_sided = 0
    n_missing_spot = 0
    n_data_invalid_inline = 0
    untradable_breakdown: dict[str, int] = {
        "only_up_quotes": 0,
        "only_down_quotes": 0,
        "both_missing": 0,
        "one_sided_or_crossed": 0,
    }

    for m in markets:
        win_out = m.get("winning_outcome")
        strike = m.get("price_to_beat")
        if win_out not in ("Up", "Down") or strike is None or float(strike) <= 0.0:
            n_data_invalid_inline += 1
            continue
        slug = m["slug"]
        w_start = int(m["start_ts_ns"])
        w_end = int(m["end_ts_ns"])
        dec_ts = w_end - int(horizon_s * 1_000_000_000)

        s_end = bisect.bisect_right(s_ts, dec_ts)
        if s_end == 0:
            n_missing_spot += 1
            continue
        pit_spots = spot_rows[max(0, s_end - 120) : s_end]

        slug_idx = b_idx.get(slug)
        if slug_idx is None:
            n_untradable_one_sided += 1
            untradable_breakdown["both_missing"] += 1
            continue
        up_rows, up_ts, up_d, up_d_ts = slug_idx["Up"]
        dn_rows, dn_ts, dn_d, dn_d_ts = slug_idx["Down"]

        up_row = find_asof_row(up_rows, up_ts, dec_ts)
        dn_row = find_asof_row(dn_rows, dn_ts, dec_ts)
        up_view = reconstruct_book_asof(
            snaps=up_rows, snap_ts=up_ts, deltas=up_d, delta_ts=up_d_ts, target_ts_ns=dec_ts
        )
        dn_view = reconstruct_book_asof(
            snaps=dn_rows, snap_ts=dn_ts, deltas=dn_d, delta_ts=dn_d_ts, target_ts_ns=dec_ts
        )
        if (
            not up_view.synced
            or not dn_view.synced
            or up_view.mid_price is None
            or up_view.best_ask is None
            or dn_view.mid_price is None
            or dn_view.best_ask is None
        ):
            n_untradable_one_sided += 1
            issue = _classify_book_pair_issue(up_view, dn_view, up_row is not None, dn_row is not None)
            untradable_breakdown[issue] += 1
            continue

        feats = extract_pit_features_asof(
            decision_ts_ns=dec_ts,
            spot_rows=pit_spots,
            poly_up_books=[up_row] if up_row else [],
            poly_trades=[],
            binance_trades=[],
        )
        if feats["spot_price"] is None or not math.isfinite(float(feats["spot_price"])):
            n_missing_spot += 1
            continue

        sched = fee_engine.get_schedule_asof(dec_ts)
        ctx = DecisionContext(
            decision_ts_ns=dec_ts,
            market_slug=slug,
            condition_id=str(m["condition_id"]),
            asset=str(m.get("asset", "btc")),
            strike_price=float(strike),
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
        y = 1 if win_out == "Up" else 0

        f_map[slug] = p_twap if twap_for_maps else p_phi
        m_map[slug] = pm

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
        return (
            {
                "horizon_s": horizon_s,
                "n_valid": 0,
                "n_untradable_one_sided": n_untradable_one_sided,
                "n_missing_spot": n_missing_spot,
                "n_data_invalid_inline": n_data_invalid_inline,
                "untradable_breakdown": untradable_breakdown,
            },
            f_map,
            m_map,
        )

    pm_arr = np.array(p_mkt_list, dtype=float)
    phi_arr = np.array(p_phi_list, dtype=float)
    tw_arr = np.array(p_twap_list, dtype=float)
    y_arr = np.array(y_list, dtype=float)

    dm_phi = diebold_mariano_clustered((phi_arr - y_arr) ** 2, (pm_arr - y_arr) ** 2)
    dm_tw = diebold_mariano_clustered((tw_arr - y_arr) ** 2, (pm_arr - y_arr) ** 2)

    med_spread = float(np.median(spreads)) if spreads else 0.0
    med_fee = float(np.median(fee_pps)) if fee_pps else 0.0
    med_slip = float(np.median(slip_pps)) if slip_pps else 0.0

    summary = {
        "horizon_s": horizon_s,
        "n_valid": n,
        "n_untradable_one_sided": n_untradable_one_sided,
        "n_missing_spot": n_missing_spot,
        "n_data_invalid_inline": n_data_invalid_inline,
        "untradable_breakdown": untradable_breakdown,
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
    return summary, f_map, m_map


def evaluate_hazard_and_cost_at_horizon(
    *,
    markets: list[dict[str, Any]],
    spot_rows: list[dict[str, Any]],
    poly_snaps_by_slug: dict[str, dict[str, list[dict[str, Any]]]],
    fee_engine: TimeVersionedFeeEngine,
    horizon_s: float,
    probe_size_usd: float = 50.0,
    poly_deltas_by_slug: dict[str, dict[str, list[dict[str, Any]]]] | None = None,
) -> dict[str, Any]:
    """Measure informativeness, decided-outcome hazard, and executable cost at `horizon_s` before expiry."""
    summary, _f_map, _m_map = _evaluate_horizon_core(
        markets=markets,
        spot_rows=spot_rows,
        poly_snaps_by_slug=poly_snaps_by_slug,
        fee_engine=fee_engine,
        horizon_s=horizon_s,
        probe_size_usd=probe_size_usd,
        poly_deltas_by_slug=poly_deltas_by_slug,
    )
    return summary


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
    book_index = _build_slug_book_index(poly_snaps_by_slug, poly_deltas_by_slug)

    decisions: list[dict[str, Any]] = []
    f_probs: list[float] = []
    m_probs: list[float] = []
    y_list: list[int] = []
    entry_horizons: list[float] = []

    for m in markets:
        win_out = m.get("winning_outcome")
        strike = m.get("price_to_beat")
        if win_out not in ("Up", "Down") or strike is None or float(strike) <= 0.0:
            continue
        slug = m["slug"]
        w_start = int(m["start_ts_ns"])
        w_end = int(m["end_ts_ns"])
        slug_idx = book_index.get(slug, {})
        up_rows, up_ts, up_deltas, up_d_ts = slug_idx.get("Up", ([], [], [], []))
        dn_rows, dn_ts, dn_deltas, dn_d_ts = slug_idx.get("Down", ([], [], [], []))
        up_tracker = _IncrementalBookTracker(up_rows, up_ts, up_deltas, up_d_ts)
        dn_tracker = _IncrementalBookTracker(dn_rows, dn_ts, dn_deltas, dn_d_ts)

        raw_trades = poly_trades_by_slug.get(slug, [])
        slug_trades = sorted(raw_trades, key=lambda r: int(r["recv_ts_ns"])) if raw_trades else []
        slug_trade_ts = [int(tr["recv_ts_ns"]) for tr in slug_trades]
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
            cur_h = h
            dec_ts = w_end - int(cur_h * 1_000_000_000)
            h -= scan_step_s
            dec_sec = dec_ts // 1_000_000_000
            dec_dt = dt.datetime.fromtimestamp(dec_sec, tz=dt.UTC)
            day_utc = dec_dt.strftime("%Y-%m-%d")
            portfolio.reset_day_if_needed(day_utc)

            s_end = bisect.bisect_right(spot_ts, dec_ts)
            if s_end == 0:
                continue
            pit_spots = spot_rows[max(0, s_end - 120) : s_end]
            up_row = find_asof_row(up_rows, up_ts, dec_ts)
            up_view = up_tracker.asof(dec_ts)
            dn_view = dn_tracker.asof(dec_ts)
            if not up_view.synced or not dn_view.synced or up_view.mid_price is None:
                continue

            # Hazard-of-decided-outcome filter: skip once outcome is effectively locked in
            if max(up_view.mid_price, 1.0 - up_view.mid_price) >= hazard_cap_prob:
                last_reason = "hazard_decided_outcome_filter"
                continue

            bt_end = bisect.bisect_right(bt_ts, dec_ts)
            bt_start = bisect.bisect_left(bt_ts, dec_ts - 35_000_000_000, 0, bt_end)
            pt_end = bisect.bisect_right(slug_trade_ts, dec_ts)
            pit_pt = slug_trades[:pt_end]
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
                asset=str(m.get("asset", "btc")),
                strike_price=float(strike),
                window_start_ts_ns=w_start,
                window_end_ts_ns=w_end,
                seconds_to_expiry=cur_h,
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
            portfolio.exposure_by_asset[ctx.asset] += fill.filled_usd
            portfolio.exposure_by_window[slug] += fill.filled_usd
            pnl_usd = settle_binary_position(
                outcome_bought=intent.outcome,
                side="BUY",
                filled_shares=fill.filled_shares,
                filled_usd=fill.filled_usd,
                fee_usd=fill.fee_usd,
                winning_outcome=win_out,
            )
            portfolio.record_settlement(
                pnl_usd, ctx.asset, slug, fill.filled_usd, risk_config.losing_streak_limit, risk_config.cooldown_windows
            )
            arrival_ba = exec_res.get("arrival_best_ask")
            lat_cost = max(0.0, (float(arrival_ba) - intent.limit_price) * fill.filled_shares) if arrival_ba is not None else 0.0
            utc_hour = dec_dt.hour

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
                    "realized_outcome": win_out,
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
            y_list.append(1 if win_out == "Up" else 0)
            entry_horizons.append(ctx.seconds_to_expiry)
            entered = True
            break

        if not entered:
            decisions.append(
                {
                    "market_slug": slug,
                    "decision_ts_ns": w_end - int(stop_horizon_s * 1_000_000_000),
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
                    "realized_outcome": win_out,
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
                y_list.append(1 if win_out == "Up" else 0)

    return {
        "decisions": decisions,
        "f_probs": f_probs,
        "m_probs": m_probs,
        "y_list": y_list,
        "entry_horizons_s": entry_horizons,
        "risk_triggers": dict(risk_mgr.trigger_counts),
        "final_equity_usd": round(portfolio.equity_usd, 2),
    }


def _slice_bt_for_horizon(
    markets: list[dict[str, Any]],
    binance_trades: list[dict[str, Any]],
    bt_ts: list[int],
    horizon_s: float,
) -> list[dict[str, Any]]:
    if not markets or not binance_trades:
        return []
    off_ns = int(horizon_s * 1_000_000_000)
    intervals = sorted((int(m["end_ts_ns"]) - off_ns - 35_000_000_000, int(m["end_ts_ns"]) - off_ns) for m in markets)
    merged: list[tuple[int, int]] = []
    for lo, hi in intervals:
        if not merged or lo > merged[-1][1]:
            merged.append((lo, hi))
        else:
            merged[-1] = (merged[-1][0], max(merged[-1][1], hi))
    sliced: list[dict[str, Any]] = []
    for lo, hi in merged:
        i0 = bisect.bisect_left(bt_ts, lo)
        i1 = bisect.bisect_right(bt_ts, hi)
        if i1 > i0:
            sliced.extend(binance_trades[i0:i1])
    return sliced


def run_r2_study(
    metadata_db: Path = Path("data/metadata.sqlite"),
    raw_dir: Path = Path("data/raw"),
    cache_dir: Path = Path("research_out/cache"),
    out_dir: Path = Path("research_out"),
    freeze_ts_ns: int = DEFAULT_FREEZE_TS_NS,
    end_ts_ns: int | None = None,
) -> dict[str, Any]:
    """Run Phase 2 R2 time-to-expiry, hazard, and signal-triggered entry study."""
    metadata_db = Path(metadata_db)
    raw_dir = Path(raw_dir)
    cache_dir = Path(cache_dir)
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    effective_end = freeze_ts_ns if end_ts_ns is None else int(end_ts_ns)
    if freeze_ts_ns > DEFAULT_FREEZE_TS_NS or effective_end > freeze_ts_ns:
        raise HoldoutAccessError(
            f"Refused end_ts_ns={effective_end} > freeze_ts_ns={freeze_ts_ns} (DEFAULT_FREEZE_TS_NS={DEFAULT_FREEZE_TS_NS}); "
            "R2 enforces holdout_unlock=False on discovery data."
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

        bundle = load_study_bundle(
            reader,
            end_ts_ns=effective_end,
            caller="run_r2",
            trade_intervals_offsets_s=((785.0, 30.0),),
        )
        meta = bundle["meta"]
        spot_rows = bundle["spot_rows"]
        bt_rows = bundle["bt_rows"]
        poly_snaps_by_slug = bundle["poly_snaps_by_slug"]
        poly_deltas_by_slug = bundle["poly_deltas_by_slug"]
        books_flat_by_slug = bundle["up_books_by_slug"]
        down_books_by_slug = bundle["down_books_by_slug"]
        poly_trades_by_slug = bundle["poly_trades_by_slug"]

        spot_ts = [int(r["recv_ts_ns"]) for r in spot_rows]
        bt_ts = [int(r["recv_ts_ns"]) for r in bt_rows]
        book_index = _build_slug_book_index(poly_snaps_by_slug, poly_deltas_by_slug)

        clob_rtts = sorted(
            float(p["rtt_ms"])
            for p in meta["latency_probes"]
            if p["target"] == "polymarket_clob" and p.get("rtt_ms") is not None
        )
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
            n_data_invalid, n_untradable_excl = _classify_exclusion_report(excl)
            curve_pt, f_map, m_map = _evaluate_horizon_core(
                markets=inc,
                spot_rows=spot_rows,
                poly_snaps_by_slug=poly_snaps_by_slug,
                fee_engine=fee_engine,
                horizon_s=h,
                poly_deltas_by_slug=poly_deltas_by_slug,
                spot_ts=spot_ts,
                book_index=book_index,
                twap_for_maps=True,
            )
            curve_pt["n_excluded"] = len(excl.excluded_markets)
            curve_pt["n_data_invalid"] = n_data_invalid + int(curve_pt.get("n_data_invalid_inline", 0))
            curve_pt["n_untradable_one_sided"] = n_untradable_excl + int(curve_pt.get("n_untradable_one_sided", 0))
            curve_pt["exclusion_counts"] = excl.counts_by_reason
            horizon_curve.append(curve_pt)

            bt_h = _slice_bt_for_horizon(inc, bt_rows, bt_ts, h)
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
                binance_trades=bt_h,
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
            "generated_utc": dt.datetime.now(dt.UTC).isoformat(),
            "git_commit": git_commit,
            "freeze_ts_ns": freeze_ts_ns,
            "effective_end_ts_ns": effective_end,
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
        (out_dir / "r2_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
        return summary
    finally:
        registry.close()


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for Phase 2 R2 time-to-expiry & hazard study."""
    parser = argparse.ArgumentParser(description="Run Phase 2 R2 Hazard & Time-to-Expiry study.")
    parser.add_argument("--metadata-db", type=Path, default=Path("data/metadata.sqlite"))
    parser.add_argument("--raw-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--cache-dir", type=Path, default=Path("research_out/cache"))
    parser.add_argument("--out-dir", type=Path, default=Path("research_out"))
    parser.add_argument("--freeze-ts-ns", type=int, default=DEFAULT_FREEZE_TS_NS)
    parser.add_argument("--end-ts-ns", type=int, default=None)
    args = parser.parse_args(list(argv) if argv is not None else None)

    summary = run_r2_study(
        metadata_db=args.metadata_db,
        raw_dir=args.raw_dir,
        cache_dir=args.cache_dir,
        out_dir=args.out_dir,
        freeze_ts_ns=args.freeze_ts_ns,
        end_ts_ns=args.end_ts_ns,
    )
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
