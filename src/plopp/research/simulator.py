"""Event-driven replay simulator with conservative taker/maker fill & resolution engines."""

from __future__ import annotations

import datetime as dt
import math
import random
from dataclasses import dataclass
from typing import Any

from plopp.research.fees import FeeSchedule, TimeVersionedFeeEngine
from plopp.research.pit_reader import book_row_to_view, extract_pit_features_asof, find_asof_row
from plopp.research.risk import PortfolioState, RiskConfig, RiskManager
from plopp.research.strategy import DecisionContext, EnvironmentAdapter, OrderBookView, OrderIntent, Strategy


@dataclass(frozen=True, slots=True)
class FillResult:
    filled: bool
    partial: bool
    filled_shares: float
    filled_usd: float
    avg_fill_price: float
    fee_usd: float
    slippage_pp: float
    reason: str = "filled"


def walk_book_taker(
    *,
    book: OrderBookView,
    side: str,
    size_usd: float,
    tick_size: float,
    min_order_size: float,
    fee_schedule: FeeSchedule,
    fee_multiplier: float = 1.0,
    slippage_multiplier: float = 1.0,
) -> FillResult:
    """Walk recorded L2 book levels conservatively for a taker order."""
    levels = book.asks if side.upper() == "BUY" else book.bids
    if not levels or size_usd <= 0.0:
        return FillResult(False, False, 0.0, 0.0, 0.0, 0.0, 0.0, "empty_book")

    top_price = levels[0][0]
    remaining_usd = size_usd
    total_shares = 0.0
    total_cost = 0.0

    for price, avail_shares in levels:
        if avail_shares <= 0.0 or price <= 0.0:
            continue
        # Enforce tick alignment conservatively (round against taker)
        eff_price = min(0.999, price) if side.upper() == "BUY" else max(0.001, price)
        max_level_usd = avail_shares * eff_price
        take_usd = min(remaining_usd, max_level_usd)
        take_shares = take_usd / eff_price
        total_shares += take_shares
        total_cost += take_usd
        remaining_usd -= take_usd
        if remaining_usd <= 1e-6:
            break

    if total_shares < min_order_size:
        return FillResult(False, False, 0.0, 0.0, 0.0, 0.0, 0.0, "below_min_order_size")

    avg_price = total_cost / total_shares
    raw_slippage = abs(avg_price - top_price)
    adj_slippage = raw_slippage * slippage_multiplier
    if side.upper() == "BUY":
        adj_price = min(0.999, top_price + adj_slippage)
    else:
        adj_price = max(0.001, top_price - adj_slippage)

    adj_cost = total_shares * adj_price
    fee_usd = TimeVersionedFeeEngine.compute_fee_usd(
        shares=total_shares,
        price=adj_price,
        is_maker=False,
        schedule=fee_schedule,
        fee_multiplier=fee_multiplier,
    )
    partial = remaining_usd > 1e-3
    return FillResult(
        filled=True,
        partial=partial,
        filled_shares=total_shares,
        filled_usd=adj_cost,
        avg_fill_price=adj_price,
        fee_usd=fee_usd,
        slippage_pp=adj_slippage,
        reason="partial_fill" if partial else "filled",
    )


def simulate_maker_fill(
    *,
    side: str,
    limit_price: float,
    size_shares: float,
    resting_depth_ahead: float,
    future_trades: list[dict[str, Any]],
    entry_ts_ns: int,
    expiry_ts_ns: int,
    fee_schedule: FeeSchedule,
    queue_mode: str = "base",
    cancel_latency_ns: int = 100_000_000,
    cancel_ts_ns: int | None = None,
    include_rebate: bool = False,
) -> FillResult:
    """Conservative maker fill simulator assuming last-in-queue (base/pessimistic) or 50% (optimistic)."""
    if queue_mode == "optimistic":
        queue_ahead = resting_depth_ahead * 0.5
    elif queue_mode == "pessimistic":
        queue_ahead = resting_depth_ahead * 1.25
    else:
        queue_ahead = resting_depth_ahead

    active_until_ns = min(expiry_ts_ns, (cancel_ts_ns + cancel_latency_ns) if cancel_ts_ns else expiry_ts_ns)
    cum_vol_at_level = 0.0
    filled_shares = 0.0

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
                # Price traded strictly through our limit -> full remaining fill
                filled_shares = size_shares
                break
            if abs(tp - limit_price) <= 1e-9:
                cum_vol_at_level += ts
                if cum_vol_at_level > queue_ahead:
                    filled_shares = min(size_shares, cum_vol_at_level - queue_ahead)
                    if filled_shares >= size_shares - 1e-9:
                        break
        else:
            if tp > limit_price + 1e-9:
                filled_shares = size_shares
                break
            if abs(tp - limit_price) <= 1e-9:
                cum_vol_at_level += ts
                if cum_vol_at_level > queue_ahead:
                    filled_shares = min(size_shares, cum_vol_at_level - queue_ahead)
                    if filled_shares >= size_shares - 1e-9:
                        break

    if filled_shares <= 0.0:
        return FillResult(False, False, 0.0, 0.0, 0.0, 0.0, 0.0, "maker_unfilled")

    filled_usd = filled_shares * limit_price
    fee_usd = TimeVersionedFeeEngine.compute_fee_usd(
        shares=filled_shares,
        price=limit_price,
        is_maker=True,
        schedule=fee_schedule,
        include_rebate=include_rebate,
    )
    return FillResult(
        filled=True,
        partial=filled_shares < size_shares - 1e-6,
        filled_shares=filled_shares,
        filled_usd=filled_usd,
        avg_fill_price=limit_price,
        fee_usd=fee_usd,
        slippage_pp=0.0,
        reason="maker_filled",
    )


def settle_binary_position(
    *,
    outcome_bought: str,
    side: str,
    filled_shares: float,
    filled_usd: float,
    fee_usd: float,
    winning_outcome: str,
) -> float:
    """Compute realized net PnL in USD at contract resolution."""
    won = outcome_bought == winning_outcome
    if side.upper() == "BUY":
        payout = filled_shares * (1.0 if won else 0.0)
        return payout - filled_usd - fee_usd
    # Selling binary share at filled_usd receives cash upfront and owes $1 if outcome wins
    liability = filled_shares * (1.0 if won else 0.0)
    return filled_usd - liability - fee_usd


class ReplayAdapter(EnvironmentAdapter):
    """Offline replay adapter using conservative book-walking and latency injection."""

    mode = "replay"

    def __init__(
        self,
        *,
        books_by_outcome: dict[str, tuple[list[dict[str, Any]], list[int]]],
        latency_ns: int,
        fee_multiplier: float = 1.0,
        slippage_multiplier: float = 1.0,
    ) -> None:
        self._books = books_by_outcome
        self._latency_ns = latency_ns
        self._fee_mult = fee_multiplier
        self._slip_mult = slippage_multiplier

    def execute(self, intent: OrderIntent, sized_usd: float, ctx: DecisionContext) -> dict[str, Any]:
        exec_ts_ns = ctx.decision_ts_ns + self._latency_ns
        rows, ts_list = self._books.get(intent.outcome, ([], []))
        # Strictly as-of exec_ts_ns (never uses depth appearing AFTER latency arrival)
        exec_row = find_asof_row(rows, ts_list, exec_ts_ns)
        exec_book = book_row_to_view(exec_row)
        if not exec_book.synced:
            return {"fill": FillResult(False, False, 0.0, 0.0, 0.0, 0.0, 0.0, "unsynced_at_arrival"), "exec_ts_ns": exec_ts_ns}

        fill = walk_book_taker(
            book=exec_book,
            side=intent.side,
            size_usd=sized_usd,
            tick_size=ctx.tick_size,
            min_order_size=ctx.min_order_size,
            fee_schedule=ctx.fee_schedule,
            fee_multiplier=self._fee_mult,
            slippage_multiplier=self._slip_mult,
        )
        return {"fill": fill, "exec_ts_ns": exec_ts_ns, "arrival_best_ask": exec_book.best_ask}


@dataclass(slots=True)
class SimulationConfig:
    decision_offset_from_end_s: float = 300.0
    latency_ms: float = 70.0
    fee_multiplier: float = 1.0
    slippage_multiplier: float = 1.0
    seed: int = 42


def run_replay_simulation(
    *,
    strategy: Strategy,
    markets: list[dict[str, Any]],
    spot_rows: list[dict[str, Any]],
    poly_snaps_by_slug: dict[str, dict[str, list[dict[str, Any]]]],
    poly_trades_by_slug: dict[str, list[dict[str, Any]]],
    binance_trades: list[dict[str, Any]],
    fee_engine: TimeVersionedFeeEngine,
    risk_config: RiskConfig,
    sim_config: SimulationConfig,
    git_commit: str,
    config_hash: str,
) -> dict[str, Any]:
    """Run an event-driven simulation across markets using the unified Strategy interface."""
    rng = random.Random(sim_config.seed)
    risk_mgr = RiskManager(risk_config)
    portfolio = PortfolioState(
        equity_usd=risk_config.bankroll_usd,
        peak_equity_usd=risk_config.bankroll_usd,
    )

    spot_ts = [int(r["recv_ts_ns"]) for r in spot_rows]
    bt_ts = [int(r["recv_ts_ns"]) for r in binance_trades]

    decision_logs: list[dict[str, Any]] = []
    oracle_disagreements = 0

    for m in markets:
        slug = m["slug"]
        w_start = int(m["start_ts_ns"])
        w_end = int(m["end_ts_ns"])
        dec_ts = w_end - int(sim_config.decision_offset_from_end_s * 1e9)
        day_utc = dt.datetime.fromtimestamp(dec_ts / 1e9, tz=dt.timezone.utc).strftime("%Y-%m-%d")
        portfolio.reset_day_if_needed(day_utc)

        # Slice point-in-time spot/trades up to dec_ts
        s_hi = find_asof_row(spot_rows, spot_ts, dec_ts)
        if s_hi is None:
            continue
        import bisect
        s_end_idx = bisect.bisect_right(spot_ts, dec_ts)
        s_start_idx = max(0, s_end_idx - 120)
        pit_spots = spot_rows[s_start_idx:s_end_idx]

        bt_end_idx = bisect.bisect_right(bt_ts, dec_ts)
        bt_start_idx = bisect.bisect_left(bt_ts, dec_ts - 35_000_000_000, 0, bt_end_idx)
        pit_bt = binance_trades[bt_start_idx:bt_end_idx]

        slug_books = poly_snaps_by_slug.get(slug, {})
        up_rows = slug_books.get("Up", [])
        dn_rows = slug_books.get("Down", [])
        up_ts = [int(r["recv_ts_ns"]) for r in up_rows]
        dn_ts = [int(r["recv_ts_ns"]) for r in dn_rows]

        up_row = find_asof_row(up_rows, up_ts, dec_ts)
        dn_row = find_asof_row(dn_rows, dn_ts, dec_ts)
        up_view = book_row_to_view(up_row)
        dn_view = book_row_to_view(dn_row)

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

        # Add time-of-day UTC sinusoidal features
        utc_hour = dt.datetime.fromtimestamp(dec_ts / 1e9, tz=dt.timezone.utc).hour
        feats["utc_hour"] = float(utc_hour)
        feats["hour_sin"] = math.sin(2.0 * math.pi * utc_hour / 24.0)
        feats["hour_cos"] = math.cos(2.0 * math.pi * utc_hour / 24.0)

        fee_sched = fee_engine.get_schedule_asof(dec_ts)
        ctx = DecisionContext(
            decision_ts_ns=dec_ts,
            market_slug=slug,
            condition_id=str(m["condition_id"]),
            asset=str(m.get("asset", "btc")),
            strike_price=float(m["price_to_beat"]),
            window_start_ts_ns=w_start,
            window_end_ts_ns=w_end,
            seconds_to_expiry=float(sim_config.decision_offset_from_end_s),
            tick_size=float(m.get("tick_size") or 0.01),
            min_order_size=float(m.get("min_order_size") or 5.0),
            fee_schedule=fee_sched,
            spot_price=float(feats["spot_price"]),
            spot_recv_ts_ns=int(feats["spot_recv_ts_ns"]),
            realized_vol_per_sqrt_s=float(feats["vol_per_sqrt_s"]),
            up_book=up_view,
            down_book=dn_view,
            features=feats,
        )

        # Check oracle vs Binance spot close agreement at w_end (post-hoc diagnostic only)
        close_spot = find_asof_row(spot_rows, spot_ts, w_end)
        if close_spot and close_spot.get("mid_price") is not None:
            bin_outcome = "Up" if float(close_spot["mid_price"]) >= float(m["price_to_beat"]) else "Down"
            if bin_outcome != m["winning_outcome"]:
                oracle_disagreements += 1

        intent = strategy.on_decision(ctx)
        if intent is None:
            decision_logs.append(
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
                    "realized_outcome": m["winning_outcome"],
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

        risk_dec = risk_mgr.evaluate_and_size(
            intent, ctx, portfolio, fee_multiplier=sim_config.fee_multiplier
        )
        if not risk_dec.approved:
            decision_logs.append(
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
                    "realized_outcome": m["winning_outcome"],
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

        # Inject jittered latency around sim_config.latency_ms
        lat_ms = max(1.0, sim_config.latency_ms * rng.uniform(0.85, 1.15))
        adapter = ReplayAdapter(
            books_by_outcome={"Up": (up_rows, up_ts), "Down": (dn_rows, dn_ts)},
            latency_ns=int(lat_ms * 1_000_000),
            fee_multiplier=sim_config.fee_multiplier,
            slippage_multiplier=sim_config.slippage_multiplier,
        )
        exec_res = adapter.execute(intent, risk_dec.sized_usd, ctx)
        fill: FillResult = exec_res["fill"]
        if not fill.filled:
            decision_logs.append(
                {
                    "market_slug": slug,
                    "decision_ts_ns": dec_ts,
                    "model_prob": intent.model_prob,
                    "market_price": intent.market_price,
                    "edge": intent.raw_edge,
                    "decision": "SKIP",
                    "skip_reason": f"fill:{fill.reason}",
                    "side": intent.side,
                    "outcome": intent.outcome,
                    "filled_usd": 0.0,
                    "avg_fill_price": None,
                    "fee_usd": 0.0,
                    "slippage_pp": 0.0,
                    "realized_outcome": m["winning_outcome"],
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

        # Track open exposure then settle at window end
        portfolio.open_exposure_usd += fill.filled_usd
        portfolio.exposure_by_asset[ctx.asset] += fill.filled_usd
        portfolio.exposure_by_window[slug] += fill.filled_usd

        pnl_usd = settle_binary_position(
            outcome_bought=intent.outcome,
            side=intent.side,
            filled_shares=fill.filled_shares,
            filled_usd=fill.filled_usd,
            fee_usd=fill.fee_usd,
            winning_outcome=m["winning_outcome"],
        )
        portfolio.record_settlement(
            pnl_usd,
            ctx.asset,
            slug,
            fill.filled_usd,
            risk_config.losing_streak_limit,
            risk_config.cooldown_windows,
        )

        # Latency cost = difference between arrival top-of-book and decision-time limit price
        arrival_ba = exec_res.get("arrival_best_ask")
        lat_cost_usd = (
            max(0.0, (float(arrival_ba) - intent.limit_price) * fill.filled_shares)
            if arrival_ba is not None
            else 0.0
        )

        decision_logs.append(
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
                "slippage_pp": fill.slippage_pp,
                "realized_outcome": m["winning_outcome"],
                "pnl_usd": pnl_usd,
                "latency_cost_usd": lat_cost_usd,
                "git_commit": git_commit,
                "config_hash": config_hash,
                "model_version": f"{strategy.name}:{strategy.version}",
                "features": intent.features,
                "utc_hour": utc_hour,
                "realized_vol": feats["vol_per_sqrt_s"],
            }
        )

    return {
        "decisions": decision_logs,
        "risk_triggers": dict(risk_mgr.trigger_counts),
        "final_equity_usd": round(portfolio.equity_usd, 2),
        "oracle_disagreements": oracle_disagreements,
    }
