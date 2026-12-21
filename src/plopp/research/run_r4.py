"""Phase 2 R4 Study: Passive Maker Feasibility, Queue Priority, Adverse Selection & Rebate Sensitivity."""

from __future__ import annotations

import argparse
import bisect
import datetime as dt
import json
import math
import random
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import numpy as np

from plopp.research.fees import TimeVersionedFeeEngine
from plopp.research.pit_reader import (
    DEFAULT_FREEZE_TS_NS,
    HoldoutAccessError,
    PointInTimeReader,
    extract_pit_features_asof,
    find_asof_row,
    load_study_bundle,
)
from plopp.research.registry import (
    ComputeBudgetExceededError,
    ExperimentRegistry,
    get_git_commit,
    stable_hash,
)
from plopp.research.risk import PortfolioState, RiskConfig, RiskManager
from plopp.research.runner import naive_phi_prob
from plopp.research.simulator import (
    FillResult,
    reconstruct_book_asof,
    settle_binary_position,
    simulate_maker_fill,
)
from plopp.research.stats import (
    required_sample_size_binary,
    stratify_amendment1_regimes,
    summarize_simulation,
)
from plopp.research.strategy import DecisionContext, OrderIntent, Strategy

QUEUE_MODES: tuple[str, ...] = ("optimistic", "base", "pessimistic")
DECISION_RELEVANT_QUEUE_MODES: frozenset[str] = frozenset({"base", "pessimistic"})
POWER_LABEL_UNDERPOWERED = "UNDERPOWERED (PILOT - insufficient sample)"
POWER_LABEL_POWERED = "POWERED"


def _mean_or_none(values: Sequence[float], digits: int = 5) -> float | None:
    if not values:
        return None
    val = float(sum(values) / len(values))
    return round(val, digits) if math.isfinite(val) else None


class PassiveMakerStrategy(Strategy):
    """Post-only maker strategy quoting passive TOB, inside-spread, or behind-TOB levels."""

    version = "1.0"

    def __init__(
        self,
        *,
        name: str,
        quote_offset_ticks: int = 0,
        spot_jump_cancel_bps: float | None = None,
        min_edge: float = 0.006,
        requested_usd: float = 50.0,
    ) -> None:
        self.name = name
        self.quote_offset_ticks = int(quote_offset_ticks)
        self.spot_jump_cancel_bps = (
            float(spot_jump_cancel_bps) if spot_jump_cancel_bps is not None else None
        )
        self._min_edge = float(min_edge)
        self._requested_usd = float(requested_usd)

    def params_dict(self) -> dict[str, Any]:
        return {
            "quote_offset_ticks": self.quote_offset_ticks,
            "spot_jump_cancel_bps": self.spot_jump_cancel_bps,
            "min_edge": self._min_edge,
            "requested_usd": self._requested_usd,
        }

    def on_decision(self, ctx: DecisionContext) -> OrderIntent | None:
        p_fv_up = naive_phi_prob(ctx, twap_correction=True)
        candidates: list[tuple[float, OrderIntent]] = []
        tick = max(1e-4, float(ctx.tick_size or 0.01))

        for outcome, book, p_fv in (
            ("Up", ctx.up_book, p_fv_up),
            ("Down", ctx.down_book, 1.0 - p_fv_up),
        ):
            if not book.synced or book.best_bid is None or book.best_ask is None or book.mid_price is None:
                continue
            bb = float(book.best_bid)
            ba = float(book.best_ask)
            if self.quote_offset_ticks > 0:
                improved = round(bb + self.quote_offset_ticks * tick, 6)
                limit_px = improved if improved < ba - 1e-9 else bb
            elif self.quote_offset_ticks < 0:
                limit_px = round(max(tick, bb + self.quote_offset_ticks * tick), 6)
            else:
                limit_px = bb

            if limit_px >= ba - 1e-9 or limit_px <= 0.0:
                continue
            edge = p_fv - limit_px
            if edge < self._min_edge:
                continue
            model_p = min(0.98, max(0.02, p_fv))
            intent = OrderIntent(
                outcome=outcome,
                side="BUY",
                order_type="MAKER",
                limit_price=limit_px,
                requested_usd=self._requested_usd,
                model_prob=min(0.98, model_p),
                market_price=float(book.mid_price),
                raw_edge=edge,
                reason=f"{self.name}:offset_{self.quote_offset_ticks}",
                features=dict(ctx.features),
            )
            candidates.append((edge, intent))

        if not candidates:
            return None
        candidates.sort(key=lambda item: item[0], reverse=True)
        return candidates[0][1]


def find_adverse_spot_cancel_ts_ns(
    *,
    spot_rows: list[dict[str, Any]],
    spot_ts: list[int],
    outcome: str,
    side: str,
    spot_entry_price: float,
    decision_ts_ns: int,
    exec_ts_ns: int,
    expiry_ts_ns: int,
    jump_bps: float,
    spot_entry_ts_ns: int | None = None,
    max_spot_gap_s: float | None = None,
) -> int | None:
    """Return first timestamp where Binance spot moves adversely by >= jump_bps (or goes stale) against the quote."""
    if spot_entry_price <= 0.0 or not math.isfinite(spot_entry_price) or jump_bps <= 0.0:
        return None
    n_rows = min(len(spot_rows), len(spot_ts))
    start_idx = bisect.bisect_right(spot_ts, decision_ts_ns, 0, n_rows)
    end_idx = bisect.bisect_right(spot_ts, expiry_ts_ns, 0, n_rows)
    is_long_up = (outcome == "Up" and side.upper() == "BUY") or (
        outcome == "Down" and side.upper() == "SELL"
    )
    max_gap_ns = int(max_spot_gap_s * 1_000_000_000) if (max_spot_gap_s is not None and max_spot_gap_s > 0.0) else None
    prev_ts_ns = (
        int(spot_entry_ts_ns)
        if spot_entry_ts_ns is not None
        else (int(spot_ts[start_idx - 1]) if start_idx > 0 else decision_ts_ns)
    )

    for row in spot_rows[start_idx:end_idx]:
        t_ns = int(row["recv_ts_ns"])
        if max_gap_ns is not None and (t_ns - prev_ts_ns) > max_gap_ns:
            return max(exec_ts_ns, prev_ts_ns + max_gap_ns)
        px = row.get("mid_price")
        if px is None:
            continue
        px_f = float(px)
        if not math.isfinite(px_f) or px_f <= 0.0:
            continue
        prev_ts_ns = t_ns
        ret_bps = ((px_f - spot_entry_price) / spot_entry_price) * 10_000.0
        adverse = (ret_bps <= -jump_bps) if is_long_up else (ret_bps >= jump_bps)
        if adverse:
            return max(exec_ts_ns, t_ns)

    if max_gap_ns is not None and (expiry_ts_ns - prev_ts_ns) > max_gap_ns:
        return max(exec_ts_ns, prev_ts_ns + max_gap_ns)
    return None


def _find_maker_fill_ts_ns(
    *,
    side: str,
    limit_price: float,
    size_shares: float,
    resting_depth_ahead: float,
    future_trades: list[dict[str, Any]],
    entry_ts_ns: int,
    expiry_ts_ns: int,
    queue_mode: str,
    cancel_latency_ns: int,
    cancel_ts_ns: int | None,
) -> int | None:
    """Locate the trade timestamp where simulate_maker_fill fills (or begins filling)."""
    if queue_mode == "optimistic":
        queue_ahead = resting_depth_ahead * 0.5
    elif queue_mode == "pessimistic":
        queue_ahead = resting_depth_ahead * 1.25
    else:
        queue_ahead = resting_depth_ahead

    active_until_ns = min(
        expiry_ts_ns,
        (cancel_ts_ns + cancel_latency_ns) if cancel_ts_ns is not None else expiry_ts_ns,
    )
    cum_vol = 0.0
    first_fill_ts: int | None = None
    for tr in future_trades:
        t_ns = int(tr["recv_ts_ns"])
        if t_ns < entry_ts_ns:
            continue
        if t_ns > active_until_ns:
            break
        tp = float(tr["price"])
        ts = float(tr["size"])
        if side.upper() == "BUY":
            if tp < limit_price - 1e-9:
                return first_fill_ts if first_fill_ts is not None else t_ns
            if abs(tp - limit_price) <= 1e-9:
                cum_vol += ts
                if cum_vol > queue_ahead:
                    if first_fill_ts is None:
                        first_fill_ts = t_ns
                    if cum_vol - queue_ahead >= size_shares - 1e-9:
                        return first_fill_ts
        else:
            if tp > limit_price + 1e-9:
                return first_fill_ts if first_fill_ts is not None else t_ns
            if abs(tp - limit_price) <= 1e-9:
                cum_vol += ts
                if cum_vol > queue_ahead:
                    if first_fill_ts is None:
                        first_fill_ts = t_ns
                    if cum_vol - queue_ahead >= size_shares - 1e-9:
                        return first_fill_ts
    return first_fill_ts


def _mark_price_asof(
    *,
    snaps: list[dict[str, Any]],
    snap_ts: list[int],
    deltas: list[dict[str, Any]],
    delta_ts: list[int],
    trades: list[dict[str, Any]],
    trade_ts: list[int],
    fill_ts_ns: int,
    target_ts_ns: int,
    fallback_price: float,
) -> float:
    """Best available post-fill mark price at target_ts_ns (never leaks stale pre-fill quotes)."""
    book = reconstruct_book_asof(
        snaps=snaps,
        snap_ts=snap_ts,
        deltas=deltas,
        delta_ts=delta_ts,
        target_ts_ns=target_ts_ns,
    )
    book_mid = float(book.mid_price) if (book.synced and book.mid_price is not None) else None
    book_ts = int(book.recv_ts_ns) if book_mid is not None else -1

    t_idx = bisect.bisect_right(trade_ts, target_ts_ns) - 1
    tr_px: float | None = None
    tr_ts = -1
    if t_idx >= 0 and int(trades[t_idx]["recv_ts_ns"]) >= fill_ts_ns:
        tr_px = float(trades[t_idx]["price"])
        tr_ts = int(trades[t_idx]["recv_ts_ns"])

    if tr_px is not None and tr_ts > book_ts and tr_ts > fill_ts_ns:
        return tr_px
    if book_mid is not None and book_ts >= fill_ts_ns:
        return book_mid
    if tr_px is not None:
        return tr_px
    return fallback_price


def _prepare_r4_replay_cache(
    *,
    markets: list[dict[str, Any]],
    spot_rows: list[dict[str, Any]],
    poly_snaps_by_slug: dict[str, dict[str, list[dict[str, Any]]]],
    poly_trades_by_slug: dict[str, list[dict[str, Any]]],
    binance_trades: list[dict[str, Any]],
    fee_engine: TimeVersionedFeeEngine,
    decision_offset_from_end_s: float,
    poly_deltas_by_slug: dict[str, dict[str, list[dict[str, Any]]]] | None,
) -> dict[str, Any]:
    """Precompute timestamp vectors, trade splits, and decision-time contexts once across R4 trials."""
    spot_ts = [int(r["recv_ts_ns"]) for r in spot_rows]
    bt_ts = [int(r["recv_ts_ns"]) for r in binance_trades]

    market_entries: list[dict[str, Any]] = []
    seen_slugs: set[str] = set()
    offset_ns = int(decision_offset_from_end_s * 1_000_000_000)

    for m in markets:
        win_out = m.get("winning_outcome")
        strike = m.get("price_to_beat")
        if win_out not in ("Up", "Down") or strike is None or float(strike) <= 0.0:
            continue
        slug = m["slug"]
        if slug in seen_slugs:
            continue
        seen_slugs.add(slug)

        w_start = int(m["start_ts_ns"])
        w_end = int(m["end_ts_ns"])
        dec_ts = w_end - offset_ns
        dec_dt = dt.datetime.fromtimestamp(dec_ts // 1_000_000_000, tz=dt.UTC)
        day_utc = dec_dt.strftime("%Y-%m-%d")
        utc_hour = dec_dt.hour

        s_end = bisect.bisect_right(spot_ts, dec_ts)
        if s_end == 0:
            continue
        pit_spots = spot_rows[max(0, s_end - 120) : s_end]
        bt_end = bisect.bisect_right(bt_ts, dec_ts)
        bt_start = bisect.bisect_left(bt_ts, dec_ts - 35_000_000_000, 0, bt_end)
        pit_bt = binance_trades[bt_start:bt_end]

        s_snaps = poly_snaps_by_slug.get(slug, {})
        up_rows = s_snaps.get("Up", [])
        dn_rows = s_snaps.get("Down", [])
        up_ts = [int(r["recv_ts_ns"]) for r in up_rows]
        dn_ts = [int(r["recv_ts_ns"]) for r in dn_rows]
        s_deltas = (poly_deltas_by_slug or {}).get(slug, {})
        up_deltas = s_deltas.get("Up", [])
        dn_deltas = s_deltas.get("Down", [])
        up_d_ts = [int(r["recv_ts_ns"]) for r in up_deltas]
        dn_d_ts = [int(r["recv_ts_ns"]) for r in dn_deltas]

        up_row = find_asof_row(up_rows, up_ts, dec_ts)
        up_view = reconstruct_book_asof(
            snaps=up_rows, snap_ts=up_ts, deltas=up_deltas, delta_ts=up_d_ts, target_ts_ns=dec_ts
        )
        dn_view = reconstruct_book_asof(
            snaps=dn_rows, snap_ts=dn_ts, deltas=dn_deltas, delta_ts=dn_d_ts, target_ts_ns=dec_ts
        )

        raw_trades = poly_trades_by_slug.get(slug, [])
        slug_trades = sorted(raw_trades, key=lambda r: int(r["recv_ts_ns"])) if raw_trades else []
        slug_trade_ts = [int(r["recv_ts_ns"]) for r in slug_trades]
        pt_end = bisect.bisect_right(slug_trade_ts, dec_ts)
        pit_pt = slug_trades[:pt_end]

        feats = extract_pit_features_asof(
            decision_ts_ns=dec_ts,
            spot_rows=pit_spots,
            poly_up_books=[up_row] if up_row else [],
            poly_trades=pit_pt,
            binance_trades=pit_bt,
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
            seconds_to_expiry=decision_offset_from_end_s,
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
        p_phi_up = naive_phi_prob(ctx, twap_correction=True)

        trades_by_outcome: dict[str, tuple[list[dict[str, Any]], list[int]]] = {}
        for outc in ("Up", "Down"):
            ot = [tr for tr in slug_trades if tr.get("outcome") in (outc, None)]
            trades_by_outcome[outc] = (ot, [int(tr["recv_ts_ns"]) for tr in ot])

        market_entries.append(
            {
                "slug": slug,
                "winning_outcome": win_out,
                "w_end": w_end,
                "dec_ts": dec_ts,
                "day_utc": day_utc,
                "utc_hour": utc_hour,
                "up_rows": up_rows,
                "up_ts": up_ts,
                "up_deltas": up_deltas,
                "up_d_ts": up_d_ts,
                "dn_rows": dn_rows,
                "dn_ts": dn_ts,
                "dn_deltas": dn_deltas,
                "dn_d_ts": dn_d_ts,
                "up_view": up_view,
                "dn_view": dn_view,
                "feats": feats,
                "sched": sched,
                "ctx": ctx,
                "p_phi_up": p_phi_up,
                "trades_by_outcome": trades_by_outcome,
            }
        )

    return {"spot_ts": spot_ts, "market_entries": market_entries}


def run_maker_replay(
    *,
    strategy: PassiveMakerStrategy,
    markets: list[dict[str, Any]],
    spot_rows: list[dict[str, Any]],
    poly_snaps_by_slug: dict[str, dict[str, list[dict[str, Any]]]],
    poly_trades_by_slug: dict[str, list[dict[str, Any]]],
    binance_trades: list[dict[str, Any]],
    fee_engine: TimeVersionedFeeEngine,
    risk_config: RiskConfig,
    queue_mode: str = "base",
    include_rebate: bool = False,
    decision_offset_from_end_s: float = 300.0,
    latency_ms: float = 65.0,
    cancel_latency_ns: int | None = None,
    seed: int = 42,
    git_commit: str = "unknown",
    config_hash: str = "r4",
    poly_deltas_by_slug: dict[str, dict[str, list[dict[str, Any]]]] | None = None,
    _prepared_cache: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Replay passive maker quoting across markets under queue_mode and rebate settings."""
    if queue_mode not in QUEUE_MODES:
        raise ValueError(f"Unsupported queue_mode '{queue_mode}'; expected one of {QUEUE_MODES}")

    rng = random.Random(seed)
    risk_mgr = RiskManager(risk_config)
    portfolio = PortfolioState(
        equity_usd=risk_config.bankroll_usd,
        peak_equity_usd=risk_config.bankroll_usd,
    )
    effective_cancel_lat_ns = (
        int(cancel_latency_ns)
        if cancel_latency_ns is not None
        else int(max(1.0, latency_ms) * 1_000_000)
    )

    cache = _prepared_cache or _prepare_r4_replay_cache(
        markets=markets,
        spot_rows=spot_rows,
        poly_snaps_by_slug=poly_snaps_by_slug,
        poly_trades_by_slug=poly_trades_by_slug,
        binance_trades=binance_trades,
        fee_engine=fee_engine,
        decision_offset_from_end_s=decision_offset_from_end_s,
        poly_deltas_by_slug=poly_deltas_by_slug,
    )
    spot_ts: list[int] = cache["spot_ts"]
    market_entries: list[dict[str, Any]] = cache["market_entries"]

    decisions: list[dict[str, Any]] = []
    f_probs: list[float] = []
    m_probs: list[float] = []
    y_list: list[int] = []

    n_quotes_submitted = 0
    n_filled = 0
    n_partial_fills = 0
    n_unfilled = 0
    n_cancelled_by_filter = 0
    markout_1s: list[float] = []
    markout_5s: list[float] = []
    markout_30s: list[float] = []
    filled_res_markout: list[float] = []
    unfilled_res_markout: list[float] = []
    filled_wins: list[int] = []
    unfilled_wins: list[int] = []
    adverse_fills = 0
    rebate_usd = 0.0

    for entry in market_entries:
        slug = entry["slug"]
        win_out = entry["winning_outcome"]
        w_end = entry["w_end"]
        dec_ts = entry["dec_ts"]
        utc_hour = entry["utc_hour"]
        portfolio.reset_day_if_needed(entry["day_utc"])

        up_view = entry["up_view"]
        feats = entry["feats"]
        sched = entry["sched"]
        ctx: DecisionContext = entry["ctx"]
        p_phi_up = entry["p_phi_up"]

        if up_view.synced and up_view.mid_price is not None:
            f_probs.append(p_phi_up)
            m_probs.append(float(up_view.mid_price))
            y_list.append(1 if win_out == "Up" else 0)

        intent = strategy.on_decision(ctx)
        if intent is None:
            decisions.append(
                {
                    "market_slug": slug,
                    "decision_ts_ns": dec_ts,
                    "model_prob": None,
                    "market_price": up_view.mid_price,
                    "edge": None,
                    "decision": "SKIP",
                    "skip_reason": "strategy_no_signal",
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
                    "model_version": f"{strategy.name}:{strategy.version}",
                    "features": feats,
                    "utc_hour": utc_hour,
                    "realized_vol": feats["vol_per_sqrt_s"],
                }
            )
            continue

        risk_dec = risk_mgr.evaluate_and_size(intent, ctx, portfolio)
        if not risk_dec.approved:
            decisions.append(
                {
                    "market_slug": slug,
                    "decision_ts_ns": dec_ts,
                    "model_prob": intent.model_prob,
                    "market_price": intent.market_price,
                    "edge": intent.raw_edge,
                    "decision": "SKIP",
                    "skip_reason": f"risk:{risk_dec.reason}",
                    "side": intent.side,
                    "outcome": intent.outcome,
                    "filled_usd": 0.0,
                    "avg_fill_price": None,
                    "fee_usd": 0.0,
                    "slippage_pp": 0.0,
                    "realized_outcome": win_out,
                    "pnl_usd": 0.0,
                    "latency_cost_usd": 0.0,
                    "git_commit": git_commit,
                    "config_hash": config_hash,
                    "model_version": f"{strategy.name}:{strategy.version}",
                    "features": intent.features,
                    "utc_hour": utc_hour,
                    "realized_vol": feats["vol_per_sqrt_s"],
                }
            )
            continue

        lat_ms = max(1.0, latency_ms * rng.uniform(0.85, 1.15))
        exec_ts_ns = dec_ts + int(lat_ms * 1_000_000)

        is_up = intent.outcome == "Up"
        out_snaps = entry["up_rows"] if is_up else entry["dn_rows"]
        out_snap_ts = entry["up_ts"] if is_up else entry["dn_ts"]
        out_deltas = entry["up_deltas"] if is_up else entry["dn_deltas"]
        out_delta_ts = entry["up_d_ts"] if is_up else entry["dn_d_ts"]

        exec_book = reconstruct_book_asof(
            snaps=out_snaps,
            snap_ts=out_snap_ts,
            deltas=out_deltas,
            delta_ts=out_delta_ts,
            target_ts_ns=exec_ts_ns,
        )
        crosses_spread = (
            not exec_book.synced
            or (
                intent.side.upper() == "BUY"
                and exec_book.best_ask is not None
                and intent.limit_price >= exec_book.best_ask - 1e-12
            )
            or (
                intent.side.upper() == "SELL"
                and exec_book.best_bid is not None
                and intent.limit_price <= exec_book.best_bid + 1e-12
            )
        )
        if crosses_spread:
            skip_r = "fill:unsynced_at_arrival" if not exec_book.synced else "fill:maker_would_cross_spread"
            decisions.append(
                {
                    "market_slug": slug,
                    "decision_ts_ns": dec_ts,
                    "model_prob": intent.model_prob,
                    "market_price": intent.market_price,
                    "edge": intent.raw_edge,
                    "decision": "SKIP",
                    "skip_reason": skip_r,
                    "side": intent.side,
                    "outcome": intent.outcome,
                    "filled_usd": 0.0,
                    "avg_fill_price": None,
                    "fee_usd": 0.0,
                    "slippage_pp": 0.0,
                    "realized_outcome": win_out,
                    "pnl_usd": 0.0,
                    "latency_cost_usd": 0.0,
                    "git_commit": git_commit,
                    "config_hash": config_hash,
                    "model_version": f"{strategy.name}:{strategy.version}",
                    "features": intent.features,
                    "utc_hour": utc_hour,
                    "realized_vol": feats["vol_per_sqrt_s"],
                }
            )
            continue

        n_quotes_submitted += 1
        same_side = exec_book.bids if intent.side.upper() == "BUY" else exec_book.asks
        depth_ahead = sum(sz for px, sz in same_side if abs(px - intent.limit_price) <= 1e-9)
        size_shares = risk_dec.sized_usd / max(0.001, intent.limit_price)
        outcome_trades, outcome_trade_ts = entry["trades_by_outcome"][intent.outcome]

        cancel_ts_ns: int | None = None
        if strategy.spot_jump_cancel_bps is not None and strategy.spot_jump_cancel_bps > 0.0:
            cancel_ts_ns = find_adverse_spot_cancel_ts_ns(
                spot_rows=spot_rows,
                spot_ts=spot_ts,
                outcome=intent.outcome,
                side=intent.side,
                spot_entry_price=ctx.spot_price,
                decision_ts_ns=dec_ts,
                exec_ts_ns=exec_ts_ns,
                expiry_ts_ns=w_end,
                jump_bps=strategy.spot_jump_cancel_bps,
                spot_entry_ts_ns=ctx.spot_recv_ts_ns,
            )
            if cancel_ts_ns is not None:
                n_cancelled_by_filter += 1

        active_until_ns = min(
            w_end,
            (cancel_ts_ns + effective_cancel_lat_ns) if cancel_ts_ns is not None else w_end,
        )
        tr_start = bisect.bisect_left(outcome_trade_ts, exec_ts_ns)
        tr_end = bisect.bisect_right(outcome_trade_ts, active_until_ns)
        future_window_trades = outcome_trades[tr_start:tr_end]

        fill: FillResult = simulate_maker_fill(
            side=intent.side,
            limit_price=intent.limit_price,
            size_shares=size_shares,
            resting_depth_ahead=depth_ahead,
            future_trades=future_window_trades,
            entry_ts_ns=exec_ts_ns,
            expiry_ts_ns=w_end,
            fee_schedule=sched,
            queue_mode=queue_mode,
            cancel_latency_ns=effective_cancel_lat_ns,
            cancel_ts_ns=cancel_ts_ns,
            include_rebate=include_rebate,
        )

        y_out = 1 if win_out == intent.outcome else 0
        sign = 1.0 if intent.side.upper() == "BUY" else -1.0

        if not fill.filled:
            res_markout = sign * (float(y_out) - intent.limit_price)
            n_unfilled += 1
            unfilled_res_markout.append(res_markout)
            unfilled_wins.append(y_out)
            decisions.append(
                {
                    "market_slug": slug,
                    "decision_ts_ns": dec_ts,
                    "model_prob": intent.model_prob,
                    "market_price": intent.market_price,
                    "edge": intent.raw_edge,
                    "decision": "SKIP",
                    "skip_reason": "fill:cancelled_by_spot_filter"
                    if cancel_ts_ns is not None
                    else "fill:maker_unfilled",
                    "side": intent.side,
                    "outcome": intent.outcome,
                    "filled_usd": 0.0,
                    "avg_fill_price": None,
                    "fee_usd": 0.0,
                    "slippage_pp": 0.0,
                    "realized_outcome": win_out,
                    "pnl_usd": 0.0,
                    "latency_cost_usd": 0.0,
                    "git_commit": git_commit,
                    "config_hash": config_hash,
                    "model_version": f"{strategy.name}:{strategy.version}",
                    "features": intent.features,
                    "utc_hour": utc_hour,
                    "realized_vol": feats["vol_per_sqrt_s"],
                }
            )
            continue

        res_markout = sign * (float(y_out) - fill.avg_fill_price)
        n_filled += 1
        if fill.partial:
            n_partial_fills += 1
        if fill.fee_usd < 0.0:
            rebate_usd += -float(fill.fee_usd)

        fill_ts_ns = (
            _find_maker_fill_ts_ns(
                side=intent.side,
                limit_price=intent.limit_price,
                size_shares=size_shares,
                resting_depth_ahead=depth_ahead,
                future_trades=future_window_trades,
                entry_ts_ns=exec_ts_ns,
                expiry_ts_ns=w_end,
                queue_mode=queue_mode,
                cancel_latency_ns=effective_cancel_lat_ns,
                cancel_ts_ns=cancel_ts_ns,
            )
            or exec_ts_ns
        )

        m_1s = (
            _mark_price_asof(
                snaps=out_snaps,
                snap_ts=out_snap_ts,
                deltas=out_deltas,
                delta_ts=out_delta_ts,
                trades=outcome_trades,
                trade_ts=outcome_trade_ts,
                fill_ts_ns=fill_ts_ns,
                target_ts_ns=min(w_end, fill_ts_ns + 1_000_000_000),
                fallback_price=fill.avg_fill_price,
            )
            - fill.avg_fill_price
        ) * sign
        m_5s = (
            _mark_price_asof(
                snaps=out_snaps,
                snap_ts=out_snap_ts,
                deltas=out_deltas,
                delta_ts=out_delta_ts,
                trades=outcome_trades,
                trade_ts=outcome_trade_ts,
                fill_ts_ns=fill_ts_ns,
                target_ts_ns=min(w_end, fill_ts_ns + 5_000_000_000),
                fallback_price=fill.avg_fill_price,
            )
            - fill.avg_fill_price
        ) * sign
        m_30s = (
            _mark_price_asof(
                snaps=out_snaps,
                snap_ts=out_snap_ts,
                deltas=out_deltas,
                delta_ts=out_delta_ts,
                trades=outcome_trades,
                trade_ts=outcome_trade_ts,
                fill_ts_ns=fill_ts_ns,
                target_ts_ns=min(w_end, fill_ts_ns + 30_000_000_000),
                fallback_price=fill.avg_fill_price,
            )
            - fill.avg_fill_price
        ) * sign

        markout_1s.append(m_1s)
        markout_5s.append(m_5s)
        markout_30s.append(m_30s)
        filled_res_markout.append(res_markout)
        filled_wins.append(y_out)
        if m_30s < -1e-9 or (abs(m_30s) <= 1e-9 and res_markout < 0.0):
            adverse_fills += 1

        portfolio.open_exposure_usd += fill.filled_usd
        portfolio.exposure_by_asset[ctx.asset] += fill.filled_usd
        portfolio.exposure_by_window[slug] += fill.filled_usd
        pnl_usd = settle_binary_position(
            outcome_bought=intent.outcome,
            side=intent.side,
            filled_shares=fill.filled_shares,
            filled_usd=fill.filled_usd,
            fee_usd=fill.fee_usd,
            winning_outcome=win_out,
        )
        portfolio.record_settlement(
            pnl_usd,
            ctx.asset,
            slug,
            fill.filled_usd,
            risk_config.losing_streak_limit,
            risk_config.cooldown_windows,
        )

        decisions.append(
            {
                "market_slug": slug,
                "decision_ts_ns": dec_ts,
                "model_prob": intent.model_prob,
                "market_price": intent.market_price,
                "edge": intent.raw_edge,
                "decision": "TRADE",
                "skip_reason": None,
                "side": intent.side,
                "outcome": intent.outcome,
                "filled_usd": fill.filled_usd,
                "avg_fill_price": fill.avg_fill_price,
                "fee_usd": fill.fee_usd,
                "slippage_pp": 0.0,
                "realized_outcome": win_out,
                "pnl_usd": pnl_usd,
                "latency_cost_usd": 0.0,
                "git_commit": git_commit,
                "config_hash": config_hash,
                "model_version": f"{strategy.name}:{strategy.version}",
                "features": intent.features,
                "utc_hour": utc_hour,
                "realized_vol": feats["vol_per_sqrt_s"],
                "partial_fill": fill.partial,
                "markout_1s_pp": round(m_1s, 5),
                "markout_5s_pp": round(m_5s, 5),
                "markout_30s_pp": round(m_30s, 5),
                "resolution_markout_pp": round(res_markout, 5),
            }
        )

    fill_rate = (n_filled / n_quotes_submitted) * 100.0 if n_quotes_submitted > 0 else 0.0
    partial_rate = (n_partial_fills / n_quotes_submitted) * 100.0 if n_quotes_submitted > 0 else 0.0
    partial_share_fills = (n_partial_fills / n_filled) * 100.0 if n_filled > 0 else 0.0
    filled_res_mean = _mean_or_none(filled_res_markout)
    unfilled_res_mean = _mean_or_none(unfilled_res_markout)
    adv_gap = (
        round(filled_res_mean - unfilled_res_mean, 5)
        if (filled_res_mean is not None and unfilled_res_mean is not None)
        else None
    )

    return {
        "decisions": decisions,
        "f_probs": f_probs,
        "m_probs": m_probs,
        "y_list": y_list,
        "risk_triggers": dict(risk_mgr.trigger_counts),
        "final_equity_usd": round(portfolio.equity_usd, 2),
        "maker_metrics": {
            "queue_mode": queue_mode,
            "include_rebate": include_rebate,
            "decision_relevant": queue_mode in DECISION_RELEVANT_QUEUE_MODES,
            "n_quotes_submitted": n_quotes_submitted,
            "n_filled": n_filled,
            "n_partial_fills": n_partial_fills,
            "n_unfilled": n_unfilled,
            "n_cancelled_by_filter": n_cancelled_by_filter,
            "fill_rate_pct": round(fill_rate, 2),
            "partial_fill_rate_pct": round(partial_rate, 2),
            "partial_share_of_fills_pct": round(partial_share_fills, 2),
            "mean_markout_1s_pp": _mean_or_none(markout_1s),
            "mean_markout_5s_pp": _mean_or_none(markout_5s),
            "mean_markout_30s_pp": _mean_or_none(markout_30s),
            "filled_resolution_markout_pp": filled_res_mean,
            "unfilled_resolution_markout_pp": unfilled_res_mean,
            "adverse_selection_gap_pp": adv_gap,
            "filled_win_rate_pct": round((sum(filled_wins) / n_filled) * 100.0, 2)
            if n_filled > 0
            else None,
            "unfilled_win_rate_pct": round((sum(unfilled_wins) / n_unfilled) * 100.0, 2)
            if n_unfilled > 0
            else None,
            "adverse_fill_share_pct": round((adverse_fills / n_filled) * 100.0, 2)
            if n_filled > 0
            else None,
            "rebate_usd": round(rebate_usd, 4),
        },
    }


def run_registered_maker_trial(
    *,
    registry: ExperimentRegistry,
    hypothesis_id: str,
    strategy: PassiveMakerStrategy,
    markets: list[dict[str, Any]],
    n_markets_total: int,
    n_markets_excluded: int,
    spot_rows: list[dict[str, Any]],
    poly_snaps_by_slug: dict[str, dict[str, list[dict[str, Any]]]],
    poly_trades_by_slug: dict[str, list[dict[str, Any]]],
    binance_trades: list[dict[str, Any]],
    fee_engine: TimeVersionedFeeEngine,
    risk_config: RiskConfig,
    queue_mode: str = "base",
    include_rebate: bool = False,
    decision_offset_from_end_s: float = 300.0,
    latency_ms: float = 65.0,
    cancel_latency_ns: int | None = None,
    poly_deltas_by_slug: dict[str, dict[str, list[dict[str, Any]]]] | None = None,
    max_trials_budget: int | None = None,
    trials_used: int = 0,
    _prepared_cache: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Run one registered R4 maker experiment, enforcing pre-registration and UNDERPOWERED gate."""
    registry.require_registered(hypothesis_id)
    if max_trials_budget is not None and trials_used >= max_trials_budget:
        raise ComputeBudgetExceededError(
            f"Compute budget cap ({max_trials_budget} trials/run) exceeded."
        )

    trial_num = registry.increment_trial_counter()
    git_commit = get_git_commit()
    cfg_hash = stable_hash(
        {
            "strategy": strategy.name,
            "version": strategy.version,
            "params": strategy.params_dict(),
            "queue_mode": queue_mode,
            "include_rebate": include_rebate,
            "offset_s": decision_offset_from_end_s,
            "latency_ms": latency_ms,
            "risk": risk_config.model_dump(),
        }
    )
    reb_tag = "reb" if include_rebate else "base"
    exp_id = f"{hypothesis_id}-{queue_mode}-{reb_tag}-t{trial_num:04d}"

    rep = run_maker_replay(
        strategy=strategy,
        markets=markets,
        spot_rows=spot_rows,
        poly_snaps_by_slug=poly_snaps_by_slug,
        poly_trades_by_slug=poly_trades_by_slug,
        binance_trades=binance_trades,
        fee_engine=fee_engine,
        risk_config=risk_config,
        queue_mode=queue_mode,
        include_rebate=include_rebate,
        decision_offset_from_end_s=decision_offset_from_end_s,
        latency_ms=latency_ms,
        cancel_latency_ns=cancel_latency_ns,
        git_commit=git_commit,
        config_hash=cfg_hash,
        poly_deltas_by_slug=poly_deltas_by_slug,
        _prepared_cache=_prepared_cache,
    )

    metrics = summarize_simulation(
        decisions=rep["decisions"],
        forecast_probs=rep["f_probs"],
        market_probs=rep["m_probs"],
        outcomes_y=rep["y_list"],
        n_markets_total=n_markets_total,
        n_markets_excluded=n_markets_excluded,
        global_trials=trial_num,
        bankroll_usd=risk_config.bankroll_usd,
    )
    metrics.update(rep["maker_metrics"])
    metrics["risk_triggers"] = rep["risk_triggers"]
    metrics["final_equity_usd"] = rep["final_equity_usd"]
    metrics["regime_slices"] = stratify_amendment1_regimes(rep["decisions"])
    metrics["exploratory_only"] = True
    # Optimistic queue assumptions are strictly non-decision-relevant and never promotion-eligible
    if queue_mode not in DECISION_RELEVANT_QUEUE_MODES:
        metrics["promotion_eligible"] = False

    registry.record_experiment(
        experiment_id=exp_id,
        hypothesis_id=hypothesis_id,
        trial_number=trial_num,
        git_commit=git_commit,
        config_hash=cfg_hash,
        data_window_hash=stable_hash([m["slug"] for m in markets]),
        status="completed",
        metrics=metrics,
    )
    registry.record_decisions(exp_id, rep["decisions"])
    return {
        "experiment_id": exp_id,
        "trial_number": trial_num,
        "metrics": metrics,
        "decisions": rep["decisions"],
    }


def run_r4_study(
    metadata_db: Path = Path("data/metadata.sqlite"),
    raw_dir: Path = Path("data/raw"),
    cache_dir: Path = Path("research_out/cache"),
    out_dir: Path = Path("research_out"),
    freeze_ts_ns: int = DEFAULT_FREEZE_TS_NS,
    decision_offset_from_end_s: float = 300.0,
    probe_size_usd: float = 50.0,
    spot_jump_cancel_bps: float = 10.0,
    end_ts_ns: int | None = None,
) -> dict[str, Any]:
    """Run Phase 2 R4 passive maker feasibility study with holdout_unlock=False."""
    metadata_db = Path(metadata_db)
    raw_dir = Path(raw_dir)
    cache_dir = Path(cache_dir)
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    effective_end = freeze_ts_ns if end_ts_ns is None else int(end_ts_ns)
    if freeze_ts_ns > DEFAULT_FREEZE_TS_NS or effective_end > freeze_ts_ns:
        raise HoldoutAccessError(
            f"Refused end_ts_ns={effective_end} > freeze_ts_ns={freeze_ts_ns} (DEFAULT_FREEZE_TS_NS={DEFAULT_FREEZE_TS_NS}); "
            "R4 enforces holdout_unlock=False on discovery data."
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
        # Strictly enforce holdout_unlock=False; slice Binance trades only around decision lookback
        bt_lo_off = decision_offset_from_end_s + 35.0
        bt_hi_off = max(0.0, decision_offset_from_end_s - 5.0)
        bundle = load_study_bundle(
            reader,
            end_ts_ns=effective_end,
            caller="run_r4",
            trade_intervals_offsets_s=((bt_lo_off, bt_hi_off),),
        )
        meta = bundle["meta"]
        spot_rows = bundle["spot_rows"]
        bt_rows = bundle["bt_rows"]
        poly_snaps_by_slug = bundle["poly_snaps_by_slug"]
        poly_deltas_by_slug = bundle["poly_deltas_by_slug"]
        poly_trades_by_slug = bundle["poly_trades_by_slug"]

        n_delta_rows = sum(
            len(rows) for slug_map in poly_deltas_by_slug.values() for rows in slug_map.values()
        )
        deltas_available = n_delta_rows > 0
        limitation_note = (
            "polymarket_book_deltas available; arrival L2 book reconstructed from snapshots + deltas "
            "with polymarket_trades trade-through and queue depletion."
            if deltas_available
            else "polymarket_book_deltas unavailable (absent in cache/raw); maker queue simulation "
            "falls back gracefully to periodic polymarket_book_snapshots resting depth plus "
            "polymarket_trades trade-through/queue depletion and cannot observe intra-snapshot "
            "order cancellations or depth additions."
        )

        excl = reader.evaluate_exclusions(
            markets=meta["markets"],
            gaps=meta["gaps"],
            clock_drifts=meta["clock_drift"],
            books_by_slug=bundle["up_books_by_slug"],
            down_books_by_slug=bundle["down_books_by_slug"],
            decision_offset_from_end_s=decision_offset_from_end_s,
        )
        included = excl.included_markets
        n_total = len(meta["markets"])
        n_excluded = len(excl.excluded_markets)

        clob_rtts = sorted(
            float(p["rtt_ms"]) for p in meta["latency_probes"] if p["target"] == "polymarket_clob"
        )
        rtt_p50 = float(np.percentile(clob_rtts, 50)) if clob_rtts else 65.0
        rtt_p95 = float(np.percentile(clob_rtts, 95)) if clob_rtts else 115.0

        strategies: list[tuple[str, str, str, PassiveMakerStrategy]] = [
            (
                "R4-TOB",
                "R4 Passive Top-of-Book Fair-Value Maker",
                "Post-only BUY maker at best_bid when TWAP-Phi fair value exceeds best_bid",
                PassiveMakerStrategy(
                    name="R4-TOB",
                    quote_offset_ticks=0,
                    spot_jump_cancel_bps=None,
                    requested_usd=probe_size_usd,
                ),
            ),
            (
                "R4-INSIDE",
                "R4 Inside-Spread (+1 Tick) Maker",
                "Post-only BUY maker 1 tick inside spread when spread >= 2 ticks (fallback best_bid)",
                PassiveMakerStrategy(
                    name="R4-INSIDE",
                    quote_offset_ticks=1,
                    spot_jump_cancel_bps=None,
                    requested_usd=probe_size_usd,
                ),
            ),
            (
                "R4-PASSIVE-1T",
                "R4 Passive Behind-TOB (-1 Tick) Maker",
                "Post-only BUY maker 1 tick below best_bid for lower adverse selection",
                PassiveMakerStrategy(
                    name="R4-PASSIVE-1T",
                    quote_offset_ticks=-1,
                    spot_jump_cancel_bps=None,
                    requested_usd=probe_size_usd,
                ),
            ),
            (
                "R4-SPOT-CANCEL",
                "R4 Top-of-Book Maker + Spot-Jump Cancel Filter",
                "Post-only BUY maker at best_bid cancelled with latency if Binance spot jumps adversely",
                PassiveMakerStrategy(
                    name="R4-SPOT-CANCEL",
                    quote_offset_ticks=0,
                    spot_jump_cancel_bps=spot_jump_cancel_bps,
                    requested_usd=probe_size_usd,
                ),
            ),
        ]

        # Pre-register ALL R4 hypotheses BEFORE running any trial
        for hid, title, desc, _strat in strategies:
            registry.register_hypothesis(
                hypothesis_id=hid,
                title=title,
                module="R4",
                description=desc,
                is_primary=False,
            )

        risk_cfg = RiskConfig()
        prepared_cache = _prepare_r4_replay_cache(
            markets=included,
            spot_rows=spot_rows,
            poly_snaps_by_slug=poly_snaps_by_slug,
            poly_trades_by_slug=poly_trades_by_slug,
            binance_trades=bt_rows,
            fee_engine=fee_engine,
            decision_offset_from_end_s=decision_offset_from_end_s,
            poly_deltas_by_slug=poly_deltas_by_slug,
        )
        results: dict[str, dict[str, Any]] = {}
        rebate_sensitivity: dict[str, dict[str, Any]] = {}
        max_n_eff = 0
        trials_used = 0
        max_trials = 30

        for hid, _title, _desc, strat in strategies:
            results[hid] = {}
            rebate_sensitivity[hid] = {}
            for q_mode in QUEUE_MODES:
                base_out = run_registered_maker_trial(
                    registry=registry,
                    hypothesis_id=hid,
                    strategy=strat,
                    markets=included,
                    n_markets_total=n_total,
                    n_markets_excluded=n_excluded,
                    spot_rows=spot_rows,
                    poly_snaps_by_slug=poly_snaps_by_slug,
                    poly_trades_by_slug=poly_trades_by_slug,
                    binance_trades=bt_rows,
                    fee_engine=fee_engine,
                    risk_config=risk_cfg,
                    queue_mode=q_mode,
                    include_rebate=False,
                    decision_offset_from_end_s=decision_offset_from_end_s,
                    latency_ms=rtt_p50,
                    poly_deltas_by_slug=poly_deltas_by_slug,
                    max_trials_budget=max_trials,
                    trials_used=trials_used,
                    _prepared_cache=prepared_cache,
                )
                trials_used += 1
                base_m = base_out["metrics"]
                base_m["experiment_id"] = base_out["experiment_id"]
                results[hid][q_mode] = base_m
                max_n_eff = max(max_n_eff, int(base_m.get("n_eff", 0)))

                reb_out = run_registered_maker_trial(
                    registry=registry,
                    hypothesis_id=hid,
                    strategy=strat,
                    markets=included,
                    n_markets_total=n_total,
                    n_markets_excluded=n_excluded,
                    spot_rows=spot_rows,
                    poly_snaps_by_slug=poly_snaps_by_slug,
                    poly_trades_by_slug=poly_trades_by_slug,
                    binance_trades=bt_rows,
                    fee_engine=fee_engine,
                    risk_config=risk_cfg,
                    queue_mode=q_mode,
                    include_rebate=True,
                    decision_offset_from_end_s=decision_offset_from_end_s,
                    latency_ms=rtt_p50,
                    poly_deltas_by_slug=poly_deltas_by_slug,
                    max_trials_budget=max_trials,
                    trials_used=trials_used,
                    _prepared_cache=prepared_cache,
                )
                trials_used += 1
                reb_m = reb_out["metrics"]
                rebate_sensitivity[hid][q_mode] = {
                    "decision_relevant": q_mode in DECISION_RELEVANT_QUEUE_MODES,
                    "no_rebate": {
                        "n_filled": base_m["n_filled"],
                        "net_roi": base_m["net_roi"],
                        "ci_low": base_m["ci_low"],
                        "ci_high": base_m["ci_high"],
                        "total_pnl_usd": base_m["total_pnl_usd"],
                        "rebate_usd": base_m["rebate_usd"],
                    },
                    "with_rebate": {
                        "n_filled": reb_m["n_filled"],
                        "net_roi": reb_m["net_roi"],
                        "ci_low": reb_m["ci_low"],
                        "ci_high": reb_m["ci_high"],
                        "total_pnl_usd": reb_m["total_pnl_usd"],
                        "rebate_usd": reb_m["rebate_usd"],
                    },
                    "rebate_delta_roi": round(float(reb_m["net_roi"]) - float(base_m["net_roi"]), 5),
                    "rebate_delta_pnl_usd": round(
                        float(reb_m["total_pnl_usd"]) - float(base_m["total_pnl_usd"]), 2
                    ),
                }

        n_req_2pp = required_sample_size_binary(0.02)
        is_underpowered = max_n_eff < n_req_2pp
        power_label = POWER_LABEL_UNDERPOWERED if is_underpowered else POWER_LABEL_POWERED

        summary = {
            "generated_utc": dt.datetime.now(dt.UTC).isoformat(),
            "git_commit": get_git_commit(),
            "freeze_ts_ns": freeze_ts_ns,
            "effective_end_ts_ns": effective_end,
            "holdout_unlock": False,
            "decision_offset_from_end_s": decision_offset_from_end_s,
            "deltas_available": deltas_available,
            "n_delta_rows": n_delta_rows,
            "limitation_note": limitation_note,
            "n_markets_total": n_total,
            "n_markets_included": len(included),
            "n_markets_excluded": n_excluded,
            "exclusion_counts": excl.counts_by_reason,
            "rtt_p50_ms": round(rtt_p50, 2),
            "rtt_p95_ms": round(rtt_p95, 2),
            "global_trials": registry.get_trial_count(),
            "decision_relevant_queue_modes": ["base", "pessimistic"],
            "non_decision_relevant_queue_modes": ["optimistic"],
            "n_eff_max": max_n_eff,
            "n_req_2pp": n_req_2pp,
            "n_more_needed": max(0, n_req_2pp - max_n_eff),
            "is_underpowered": is_underpowered,
            "power_label": power_label,
            "promotion_eligible": False,
            "results": results,
            "rebate_sensitivity": rebate_sensitivity,
        }
        (out_dir / "r4_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
        return summary
    finally:
        registry.close()


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for Phase 2 R4 maker feasibility study."""
    parser = argparse.ArgumentParser(description="Run Phase 2 R4 Maker Feasibility study.")
    parser.add_argument("--metadata-db", type=Path, default=Path("data/metadata.sqlite"))
    parser.add_argument("--raw-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--cache-dir", type=Path, default=Path("research_out/cache"))
    parser.add_argument("--out-dir", type=Path, default=Path("research_out"))
    parser.add_argument("--freeze-ts-ns", type=int, default=DEFAULT_FREEZE_TS_NS)
    parser.add_argument("--end-ts-ns", type=int, default=None)
    parser.add_argument("--decision-offset-s", type=float, default=300.0)
    parser.add_argument("--probe-size-usd", type=float, default=50.0)
    parser.add_argument("--spot-jump-bps", type=float, default=10.0)
    args = parser.parse_args(list(argv) if argv is not None else None)

    summary = run_r4_study(
        metadata_db=args.metadata_db,
        raw_dir=args.raw_dir,
        cache_dir=args.cache_dir,
        out_dir=args.out_dir,
        freeze_ts_ns=args.freeze_ts_ns,
        decision_offset_from_end_s=args.decision_offset_s,
        probe_size_usd=args.probe_size_usd,
        spot_jump_cancel_bps=args.spot_jump_bps,
        end_ts_ns=args.end_ts_ns,
    )
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
