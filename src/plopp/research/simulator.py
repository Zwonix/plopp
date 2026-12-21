"""Event-driven replay simulator with conservative taker/maker fill & resolution engines."""

from __future__ import annotations

import bisect
import datetime as dt
import math
import random
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

import numpy as np

from plopp.orderbook import L2OrderBook
from plopp.research.fees import FeeSchedule, TimeVersionedFeeEngine
from plopp.research.pit_reader import (
    ColumnarDeltaList,
    book_row_to_view,
    extract_pit_features_asof,
    find_asof_row,
)
from plopp.research.risk import PortfolioState, RiskConfig, RiskManager
from plopp.research.strategy import (
    DecisionContext,
    EnvironmentAdapter,
    OrderBookView,
    OrderIntent,
    Strategy,
)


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


def _snap_price_to_tick(price: float, tick_size: float, side: str) -> float:
    """Round price conservatively against taker onto valid Polymarket tick grid."""
    if not math.isfinite(price):
        raise ValueError(f"Invalid non-finite price: {price}")
    if tick_size <= 0.0:
        return min(0.999, max(0.001, price))
    steps = price / tick_size
    snapped = (
        math.ceil(steps - 1e-12) * tick_size
        if side.upper() == "BUY"
        else math.floor(steps + 1e-12) * tick_size
    )
    lo = max(0.001, tick_size)
    hi = min(0.999, 1.0 - tick_size)
    if lo > hi:
        lo, hi = 0.001, 0.999
    return round(min(hi, max(lo, snapped)), 6)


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
    """Walk recorded L2 book levels conservatively for a taker order within size_usd budget."""
    side_u = side.upper()
    if side_u not in ("BUY", "SELL"):
        raise ValueError(f"Unsupported side '{side}'; expected 'BUY' or 'SELL'")
    raw_levels = book.asks if side_u == "BUY" else book.bids
    if not raw_levels or not math.isfinite(size_usd) or size_usd <= 0.0:
        return FillResult(False, False, 0.0, 0.0, 0.0, 0.0, 0.0, "empty_book")

    levels = (
        sorted(raw_levels, key=lambda kv: kv[0])
        if side_u == "BUY"
        else sorted(raw_levels, key=lambda kv: kv[0], reverse=True)
    )

    top_price: float | None = None
    remaining_usd = size_usd
    total_shares = 0.0
    total_cost = 0.0

    for price, avail_shares in levels:
        if (
            not math.isfinite(price)
            or not math.isfinite(avail_shares)
            or avail_shares <= 0.0
            or price <= 0.0
        ):
            continue
        eff_price = _snap_price_to_tick(price, tick_size, side_u)
        if top_price is None:
            top_price = eff_price
        max_level_usd = avail_shares * eff_price
        take_usd = min(remaining_usd, max_level_usd)
        take_shares = take_usd / eff_price
        total_shares += take_shares
        total_cost += take_usd
        remaining_usd -= take_usd
        if remaining_usd <= 1e-6:
            break

    if top_price is None or total_shares <= 0.0:
        return FillResult(False, False, 0.0, 0.0, 0.0, 0.0, 0.0, "empty_book")
    if total_shares < min_order_size:
        return FillResult(False, False, 0.0, 0.0, 0.0, 0.0, 0.0, "below_min_order_size")

    avg_price = total_cost / total_shares
    raw_slippage = abs(avg_price - top_price)
    adj_slippage = raw_slippage * max(0.0, slippage_multiplier)
    if side_u == "BUY":
        adj_price = min(0.999, top_price + adj_slippage)
    else:
        adj_price = max(0.001, top_price - adj_slippage)

    # Ensure slippage sensitivity scaling never exceeds requested size_usd budget
    adj_cost = total_shares * adj_price
    if adj_cost > size_usd and adj_price > 0.0:
        total_shares = size_usd / adj_price
        adj_cost = size_usd
        if total_shares < min_order_size:
            return FillResult(False, False, 0.0, 0.0, 0.0, 0.0, 0.0, "below_min_order_size")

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
    queue_state: dict[str, float] | None = None,
) -> FillResult:
    """Conservative maker fill simulator assuming last-in-queue (base/pessimistic) or 50% (optimistic)."""
    side_u = side.upper()
    if side_u not in ("BUY", "SELL"):
        raise ValueError(f"Unsupported side '{side}'; expected 'BUY' or 'SELL'")
    if queue_mode not in ("optimistic", "base", "pessimistic"):
        raise ValueError(f"Unsupported queue_mode '{queue_mode}'")
    if (
        not math.isfinite(limit_price)
        or not math.isfinite(size_shares)
        or not math.isfinite(resting_depth_ahead)
        or limit_price <= 0.0
        or limit_price >= 1.0
        or size_shares <= 0.0
    ):
        return FillResult(False, False, 0.0, 0.0, 0.0, 0.0, 0.0, "maker_unfilled")

    base_ahead = max(0.0, resting_depth_ahead)
    if queue_state is not None and "remaining_ahead" in queue_state:
        queue_ahead = max(0.0, float(queue_state["remaining_ahead"]))
    elif queue_mode == "optimistic":
        queue_ahead = base_ahead * 0.5
    elif queue_mode == "pessimistic":
        queue_ahead = base_ahead * 1.25
    else:
        queue_ahead = base_ahead

    active_until_ns = min(
        expiry_ts_ns,
        (cancel_ts_ns + cancel_latency_ns) if cancel_ts_ns is not None else expiry_ts_ns,
    )
    if active_until_ns < entry_ts_ns:
        return FillResult(False, False, 0.0, 0.0, 0.0, 0.0, 0.0, "maker_unfilled")

    ordered_trades = future_trades
    if len(ordered_trades) > 1:
        for i in range(len(ordered_trades) - 1):
            if int(ordered_trades[i]["recv_ts_ns"]) > int(ordered_trades[i + 1]["recv_ts_ns"]):
                ordered_trades = sorted(ordered_trades, key=lambda r: int(r["recv_ts_ns"]))
                break

    cum_vol_at_level = 0.0
    filled_shares = 0.0
    last_processed_ns = float(queue_state["last_ts_ns"]) if queue_state and "last_ts_ns" in queue_state else -1.0

    for tr in ordered_trades:
        t_ns = int(tr["recv_ts_ns"])
        if t_ns < entry_ts_ns or (queue_state is not None and t_ns <= last_processed_ns):
            continue
        if t_ns > active_until_ns:
            break
        tp = float(tr["price"])
        ts = float(tr["size"])
        if not math.isfinite(tp) or not math.isfinite(ts) or ts <= 0.0:
            continue

        last_processed_ns = float(t_ns)
        if side_u == "BUY":
            if tp < limit_price - 1e-9:
                # Price traded strictly through our limit -> full remaining fill
                filled_shares = size_shares
                queue_ahead = 0.0
                break
            if abs(tp - limit_price) <= 1e-9:
                cum_vol_at_level += ts
                if cum_vol_at_level > queue_ahead:
                    filled_shares = min(size_shares, cum_vol_at_level - queue_ahead)
                    if filled_shares >= size_shares - 1e-9:
                        queue_ahead = 0.0
                        break
        else:
            if tp > limit_price + 1e-9:
                filled_shares = size_shares
                queue_ahead = 0.0
                break
            if abs(tp - limit_price) <= 1e-9:
                cum_vol_at_level += ts
                if cum_vol_at_level > queue_ahead:
                    filled_shares = min(size_shares, cum_vol_at_level - queue_ahead)
                    if filled_shares >= size_shares - 1e-9:
                        queue_ahead = 0.0
                        break

    if queue_state is not None:
        if filled_shares > 0.0:
            queue_state["remaining_ahead"] = 0.0
        else:
            queue_state["remaining_ahead"] = max(0.0, queue_ahead - cum_vol_at_level)
        if last_processed_ns >= 0.0:
            queue_state["last_ts_ns"] = last_processed_ns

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
    if not outcome_bought or not winning_outcome:
        raise ValueError("Cannot settle binary position without outcome_bought and winning_outcome")
    side_u = side.upper()
    if side_u not in ("BUY", "SELL"):
        raise ValueError(f"Unsupported side '{side}'; expected 'BUY' or 'SELL'")
    won = outcome_bought == winning_outcome
    if side_u == "BUY":
        payout = filled_shares * (1.0 if won else 0.0)
        return payout - filled_usd - fee_usd
    # Selling binary share at filled_usd receives cash upfront and owes $1 if outcome wins
    liability = filled_shares * (1.0 if won else 0.0)
    return filled_usd - liability - fee_usd


def reconstruct_book_asof(
    *,
    snaps: Sequence[dict[str, Any]],
    snap_ts: Sequence[int],
    deltas: Sequence[dict[str, Any]] | None = None,
    delta_ts: Sequence[int] | np.ndarray | None = None,
    target_ts_ns: int,
) -> OrderBookView:
    """Reconstruct L2 book strictly as-of target_ts_ns from snapshots + subsequent deltas."""
    snap = find_asof_row(snaps, snap_ts, target_ts_ns)
    if snap is None:
        return OrderBookView(bids=(), asks=(), recv_ts_ns=0, synced=False)

    snap_recv_ns = int(snap["recv_ts_ns"])
    snap_ex_ms = snap.get("exchange_ts_ms")
    if not deltas:
        return book_row_to_view(snap)

    if isinstance(deltas, ColumnarDeltaList):
        ts_arr = deltas.recv_ts_array()
        start_idx = int(np.searchsorted(ts_arr, snap_recv_ns, side="right"))
        end_idx = int(np.searchsorted(ts_arr, target_ts_ns, side="right"))
    elif delta_ts is not None and len(delta_ts) > 0:
        if isinstance(delta_ts, np.ndarray):
            start_idx = int(np.searchsorted(delta_ts, snap_recv_ns, side="right"))
            end_idx = int(np.searchsorted(delta_ts, target_ts_ns, side="right"))
        else:
            start_idx = bisect.bisect_right(delta_ts, snap_recv_ns)
            end_idx = bisect.bisect_right(delta_ts, target_ts_ns)
    else:
        return book_row_to_view(snap)

    if end_idx <= start_idx:
        return book_row_to_view(snap)

    l2 = L2OrderBook()
    init_bids = ((float(x["price"]), float(x["size"])) for x in (snap.get("bids") or []))
    init_asks = ((float(x["price"]), float(x["size"])) for x in (snap.get("asks") or []))
    l2.apply_snapshot(init_bids, init_asks)

    latest_ts = snap_recv_ns
    snap_ex_int = int(snap_ex_ms) if snap_ex_ms is not None else None
    if isinstance(deltas, ColumnarDeltaList):
        ts_slice = deltas._ts_ns[start_idx:end_idx].tolist()
        px_slice = deltas._price[start_idx:end_idx].tolist()
        sz_slice = deltas._size[start_idx:end_idx].tolist()
        ex_slice = deltas._ex_ms[start_idx:end_idx].tolist() if deltas._ex_ms is not None else None
        ex_val_slice = (
            deltas._ex_valid[start_idx:end_idx].tolist() if deltas._ex_valid is not None else None
        )
        sc_slice = (
            deltas._side_codes[start_idx:end_idx].tolist() if deltas._side_codes is not None else None
        )
        se_slice = (
            deltas._side_extra[start_idx:end_idx] if deltas._side_extra is not None else None
        )
        for i in range(len(ts_slice)):
            if (
                snap_ex_int is not None
                and ex_slice is not None
                and (ex_val_slice is None or ex_val_slice[i])
                and ex_slice[i] < snap_ex_int
            ):
                continue
            if sc_slice is not None:
                side_str = "SELL" if sc_slice[i] == 1 else "BUY"
            elif se_slice is not None:
                side_str = se_slice[i]
            else:
                continue
            if side_str.upper() not in ("BUY", "BID", "BIDS", "SELL", "ASK", "ASKS"):
                continue
            l2.apply_level(side_str, px_slice[i], sz_slice[i])
            latest_ts = max(latest_ts, ts_slice[i])
    else:
        for d in deltas[start_idx:end_idx]:
            d_ex_ms = d.get("exchange_ts_ms")
            if snap_ex_int is not None and d_ex_ms is not None and int(d_ex_ms) < snap_ex_int:
                continue
            side_str = str(d.get("side", ""))
            if side_str.upper() not in ("BUY", "BID", "BIDS", "SELL", "ASK", "ASKS"):
                continue
            l2.apply_level(side_str, float(d["price"]), float(d["size"]))
            d_ts_val = int(d["recv_ts_ns"])
            latest_ts = max(latest_ts, d_ts_val)

    bids_t = tuple(sorted(((p, s) for p, s in l2.bids.items() if s > 0.0), key=lambda kv: kv[0], reverse=True))
    asks_t = tuple(sorted(((p, s) for p, s in l2.asks.items() if s > 0.0), key=lambda kv: kv[0]))
    synced = bool(bids_t and asks_t and bids_t[0][0] < asks_t[0][0])
    return OrderBookView(bids=bids_t, asks=asks_t, recv_ts_ns=latest_ts, synced=synced)


class ReplayAdapter(EnvironmentAdapter):
    """Offline replay adapter supporting snapshot+delta L2 books, taker walk, and maker queue fills."""

    mode = "replay"

    def __init__(
        self,
        *,
        books_by_outcome: Mapping[str, tuple[Sequence[dict[str, Any]], Sequence[int]]],
        deltas_by_outcome: Mapping[str, tuple[Sequence[dict[str, Any]], Sequence[int] | np.ndarray]] | None = None,
        trades_by_outcome: Mapping[str, list[dict[str, Any]]] | None = None,
        latency_ns: int,
        fee_multiplier: float = 1.0,
        slippage_multiplier: float = 1.0,
        queue_mode: str = "base",
        include_rebate: bool = False,
        track_queue_state: bool = False,
    ) -> None:
        self._books = books_by_outcome
        self._deltas = deltas_by_outcome or {}
        self._trades = trades_by_outcome or {}
        self._latency_ns = latency_ns
        self._fee_mult = fee_multiplier
        self._slip_mult = slippage_multiplier
        self._queue_mode = queue_mode
        self._include_rebate = include_rebate
        self._track_queue_state = track_queue_state
        self._maker_queue_states: dict[tuple[str, str, float], dict[str, float]] = {}

    def execute(self, intent: OrderIntent, sized_usd: float, ctx: DecisionContext) -> dict[str, Any]:
        exec_ts_ns = ctx.decision_ts_ns + self._latency_ns
        rows, ts_list = self._books.get(intent.outcome, ([], []))
        d_rows, d_ts = self._deltas.get(intent.outcome, ([], []))
        exec_book = reconstruct_book_asof(
            snaps=rows,
            snap_ts=ts_list,
            deltas=d_rows,
            delta_ts=d_ts,
            target_ts_ns=exec_ts_ns,
        )
        if not exec_book.synced:
            return {
                "fill": FillResult(False, False, 0.0, 0.0, 0.0, 0.0, 0.0, "unsynced_at_arrival"),
                "exec_ts_ns": exec_ts_ns,
            }

        if intent.order_type.upper() == "MAKER":
            # Reject post-only quote if price already crosses opposing top-of-book at arrival
            if intent.side.upper() == "BUY" and exec_book.best_ask is not None and intent.limit_price >= exec_book.best_ask - 1e-12:
                return {
                    "fill": FillResult(False, False, 0.0, 0.0, 0.0, 0.0, 0.0, "maker_would_cross_spread"),
                    "exec_ts_ns": exec_ts_ns,
                    "arrival_best_bid": exec_book.best_bid,
                    "arrival_best_ask": exec_book.best_ask,
                }
            if intent.side.upper() == "SELL" and exec_book.best_bid is not None and intent.limit_price <= exec_book.best_bid + 1e-12:
                return {
                    "fill": FillResult(False, False, 0.0, 0.0, 0.0, 0.0, 0.0, "maker_would_cross_spread"),
                    "exec_ts_ns": exec_ts_ns,
                    "arrival_best_bid": exec_book.best_bid,
                    "arrival_best_ask": exec_book.best_ask,
                }

            same_side = exec_book.bids if intent.side.upper() == "BUY" else exec_book.asks
            depth_ahead = sum(sz for px, sz in same_side if abs(px - intent.limit_price) <= 1e-9)
            size_shares = sized_usd / max(0.001, intent.limit_price)
            future_trades = self._trades.get(intent.outcome, [])
            q_state = (
                self._maker_queue_states.setdefault(
                    (intent.outcome, intent.side.upper(), round(intent.limit_price, 6)), {}
                )
                if self._track_queue_state
                else None
            )
            fill = simulate_maker_fill(
                side=intent.side,
                limit_price=intent.limit_price,
                size_shares=size_shares,
                resting_depth_ahead=depth_ahead,
                future_trades=future_trades,
                entry_ts_ns=exec_ts_ns,
                expiry_ts_ns=ctx.window_end_ts_ns,
                fee_schedule=ctx.fee_schedule,
                queue_mode=self._queue_mode,
                include_rebate=self._include_rebate,
                queue_state=q_state,
            )
            return {
                "fill": fill,
                "exec_ts_ns": exec_ts_ns,
                "arrival_best_bid": exec_book.best_bid,
                "arrival_best_ask": exec_book.best_ask,
            }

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
        return {
            "fill": fill,
            "exec_ts_ns": exec_ts_ns,
            "arrival_best_bid": exec_book.best_bid,
            "arrival_best_ask": exec_book.best_ask,
        }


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
    poly_deltas_by_slug: Mapping[str, Mapping[str, Sequence[dict[str, Any]]]] | None = None,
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
        if not m.get("winning_outcome") or m.get("price_to_beat") is None:
            continue
        slug = m["slug"]
        w_start = int(m["start_ts_ns"])
        w_end = int(m["end_ts_ns"])
        dec_ts = w_end - int(sim_config.decision_offset_from_end_s * 1_000_000_000)
        dec_sec = dec_ts // 1_000_000_000
        dec_dt = dt.datetime.fromtimestamp(dec_sec, tz=dt.UTC)
        day_utc = dec_dt.strftime("%Y-%m-%d")
        portfolio.reset_day_if_needed(day_utc)

        # Slice point-in-time spot/trades up to dec_ts
        s_hi = find_asof_row(spot_rows, spot_ts, dec_ts)
        if s_hi is None:
            continue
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

        slug_deltas = (poly_deltas_by_slug or {}).get(slug, {})
        up_deltas: Sequence[dict[str, Any]] = slug_deltas.get("Up", ())
        dn_deltas: Sequence[dict[str, Any]] = slug_deltas.get("Down", ())
        up_d_ts: Sequence[int] | np.ndarray = (
            up_deltas.recv_ts_array()
            if isinstance(up_deltas, ColumnarDeltaList)
            else [int(r["recv_ts_ns"]) for r in up_deltas]
        )
        dn_d_ts: Sequence[int] | np.ndarray = (
            dn_deltas.recv_ts_array()
            if isinstance(dn_deltas, ColumnarDeltaList)
            else [int(r["recv_ts_ns"]) for r in dn_deltas]
        )

        up_row = find_asof_row(up_rows, up_ts, dec_ts)
        up_view = reconstruct_book_asof(
            snaps=up_rows, snap_ts=up_ts, deltas=up_deltas, delta_ts=up_d_ts, target_ts_ns=dec_ts
        )
        dn_view = reconstruct_book_asof(
            snaps=dn_rows, snap_ts=dn_ts, deltas=dn_deltas, delta_ts=dn_d_ts, target_ts_ns=dec_ts
        )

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
        utc_hour = dec_dt.hour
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
        slug_trades = poly_trades_by_slug.get(slug, [])
        trades_by_out = {
            outc: [tr for tr in slug_trades if tr.get("outcome") in (outc, None)]
            for outc in ("Up", "Down")
        }
        adapter = ReplayAdapter(
            books_by_outcome={"Up": (up_rows, up_ts), "Down": (dn_rows, dn_ts)},
            deltas_by_outcome={"Up": (up_deltas, up_d_ts), "Down": (dn_deltas, dn_d_ts)},
            trades_by_outcome=trades_by_out,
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

        # Latency cost = adverse move between decision-time limit price and arrival top-of-book (TAKER only)
        if intent.order_type.upper() == "MAKER":
            lat_cost_usd = 0.0
        elif intent.side.upper() == "BUY":
            arrival_ba = exec_res.get("arrival_best_ask")
            lat_cost_usd = (
                max(0.0, (float(arrival_ba) - intent.limit_price) * fill.filled_shares)
                if arrival_ba is not None
                else 0.0
            )
        else:
            arrival_bb = exec_res.get("arrival_best_bid")
            lat_cost_usd = (
                max(0.0, (intent.limit_price - float(arrival_bb)) * fill.filled_shares)
                if arrival_bb is not None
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
