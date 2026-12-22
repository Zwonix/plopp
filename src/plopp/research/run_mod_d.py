"""Research Module D: Polymarket Liquidity Survey & Market Capacity."""

from __future__ import annotations

import argparse
import datetime as dt
import json
import math
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import numpy as np

from plopp.research.pit_reader import (
    DEFAULT_FREEZE_TS_NS,
    ExclusionReport,
    HoldoutAccessError,
    PointInTimeReader,
    find_asof_row,
    load_study_bundle,
)
from plopp.research.registry import ExperimentRegistry, get_git_commit, stable_hash
from plopp.research.simulator import reconstruct_book_asof
from plopp.research.stats import required_sample_size_binary
from plopp.research.strategy import OrderBookView

HYPOTHESIS_ID = "MOD-D-LIQ"
MOD_D_HORIZONS_S: tuple[float, ...] = (750.0, 600.0, 450.0, 300.0, 180.0, 120.0, 60.0, 30.0)
DEPTH_BANDS_CENTS: tuple[int, ...] = (1, 2, 5)
MAX_SLIPPAGE_PP = 0.01
POWER_LABEL_UNDERPOWERED = "UNDERPOWERED (PILOT - insufficient sample)"
POWER_LABEL_POWERED = "POWERED"

_DATA_INVALID_REASONS: frozenset[str] = frozenset(
    {"unverified_resolution_or_strike", "feed_gap_gt_5s", "clock_drift_gt_100ms"}
)
_BOOK_EXCLUSION_REASONS: frozenset[str] = frozenset(
    {"unsynced_or_missing_book", "unsynced_or_crossed_book"}
)


def _compute_effective_sample_size(markets: Sequence[dict[str, Any]]) -> int:
    intervals: list[tuple[int, int]] = []
    for m in markets:
        s, e = m.get("start_ts_ns"), m.get("end_ts_ns")
        if s is None or e is None:
            continue
        s_i, e_i = int(s), int(e)
        if e_i <= s_i:
            e_i = s_i + 1
        intervals.append((s_i, e_i))
    if not intervals:
        return 0
    intervals.sort()
    clusters = 0
    cur_end = -1
    for lo, hi in intervals:
        if clusters == 0 or lo >= cur_end:
            clusters += 1
            cur_end = hi
        else:
            cur_end = max(cur_end, hi)
    return clusters


def _snap_price_to_tick(price: float, tick_size: float, side: str) -> float:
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


def compute_depth_within_cents(book: OrderBookView, cents: int) -> dict[str, float]:
    """Compute bid, ask, and total USD depth within `cents` cents of mid-price."""
    mid = book.mid_price
    if not book.synced or mid is None or not math.isfinite(mid):
        return {"bid_usd": 0.0, "ask_usd": 0.0, "total_usd": 0.0}
    delta = float(cents) / 100.0
    lo_px = mid - delta - 1e-9
    hi_px = mid + delta + 1e-9
    bid_usd = sum(
        px * sz
        for px, sz in book.bids
        if math.isfinite(px) and math.isfinite(sz) and px > 0.0 and sz > 0.0 and px >= lo_px
    )
    ask_usd = sum(
        px * sz
        for px, sz in book.asks
        if math.isfinite(px) and math.isfinite(sz) and px > 0.0 and sz > 0.0 and px <= hi_px
    )
    return {
        "bid_usd": round(bid_usd, 4),
        "ask_usd": round(ask_usd, 4),
        "total_usd": round(bid_usd + ask_usd, 4),
    }


def compute_max_capacity_lt_slippage_usd(
    book: OrderBookView,
    *,
    side: str = "BUY",
    max_slippage_pp: float = MAX_SLIPPAGE_PP,
    tick_size: float = 0.01,
    min_order_size: float = 5.0,
) -> float:
    """Analytical maximum USD order size achieving strictly < max_slippage_pp book-walk slippage."""
    if not book.synced or max_slippage_pp <= 0.0 or not math.isfinite(max_slippage_pp):
        return 0.0
    side_u = side.upper()
    if side_u not in ("BUY", "SELL"):
        raise ValueError(f"Unsupported side '{side}'; expected 'BUY' or 'SELL'")

    raw_levels = book.asks if side_u == "BUY" else book.bids
    if not raw_levels:
        return 0.0

    ordered = (
        sorted(raw_levels, key=lambda kv: kv[0])
        if side_u == "BUY"
        else sorted(raw_levels, key=lambda kv: kv[0], reverse=True)
    )
    snapped_levels: list[tuple[float, float]] = []
    for px, sz in ordered:
        if not math.isfinite(px) or not math.isfinite(sz) or px <= 0.0 or sz <= 0.0:
            continue
        snapped_levels.append((_snap_price_to_tick(float(px), tick_size, side_u), float(sz)))

    if not snapped_levels:
        return 0.0

    top_price = snapped_levels[0][0]
    p_cap = top_price + max_slippage_pp if side_u == "BUY" else top_price - max_slippage_pp
    cum_shares = 0.0
    cum_cost = 0.0
    truncated = False

    for eff_px, avail_sz in snapped_levels:
        if side_u == "BUY":
            if eff_px <= p_cap + 1e-12:
                cum_cost += avail_sz * eff_px
                cum_shares += avail_sz
            else:
                num = p_cap * cum_shares - cum_cost
                denom = eff_px - p_cap
                if denom <= 1e-12 or num <= 0.0:
                    break
                dq_max = max(0.0, (num / denom) - (1e-4 / eff_px))
                take_sz = min(avail_sz, dq_max)
                cum_cost += take_sz * eff_px
                cum_shares += take_sz
                truncated = take_sz < avail_sz
                break
        else:
            if eff_px >= p_cap - 1e-12:
                cum_cost += avail_sz * eff_px
                cum_shares += avail_sz
            else:
                num = cum_cost - p_cap * cum_shares
                denom = p_cap - eff_px
                if denom <= 1e-12 or num <= 0.0:
                    break
                dq_max = max(0.0, (num / denom) - (1e-4 / eff_px))
                take_sz = min(avail_sz, dq_max)
                cum_cost += take_sz * eff_px
                cum_shares += take_sz
                truncated = take_sz < avail_sz
                break

    if cum_shares < min_order_size or cum_cost <= 0.0:
        return 0.0
    if truncated:
        return math.floor(cum_cost * 10_000.0) / 10_000.0
    return round(cum_cost, 4)


def _percentiles_block(values: Sequence[float], digits: int = 4) -> dict[str, Any]:
    arr = np.asarray([float(v) for v in values if math.isfinite(float(v))], dtype=float)
    n = len(arr)
    if n == 0:
        return {
            "n": 0,
            "mean": None,
            "p25": None,
            "p50": None,
            "p75": None,
            "p90": None,
            "p95": None,
        }
    p25, p50, p75, p90, p95 = (float(x) for x in np.percentile(arr, [25, 50, 75, 90, 95]))
    return {
        "n": n,
        "mean": round(float(np.mean(arr)), digits),
        "p25": round(p25, digits),
        "p50": round(p50, digits),
        "p75": round(p75, digits),
        "p90": round(p90, digits),
        "p95": round(p95, digits),
    }


def _trade_stats_block(trades: Sequence[dict[str, Any]], total_minutes: float) -> dict[str, Any]:
    n_tr = len(trades)
    if n_tr == 0:
        return {
            "trade_count": 0,
            "observed_minutes": round(total_minutes, 2),
            "trades_per_min": 0.0 if total_minutes > 0.0 else None,
            "volume_shares": 0.0,
            "volume_usd": 0.0,
            "size_shares_p50": None,
            "size_shares_p95": None,
            "size_usd_p50": None,
            "size_usd_p95": None,
        }
    shares = np.asarray([float(tr["size"]) for tr in trades], dtype=float)
    usds = np.asarray([float(tr["size"]) * float(tr["price"]) for tr in trades], dtype=float)
    sh_p50, sh_p95 = (float(x) for x in np.percentile(shares, [50, 95]))
    usd_p50, usd_p95 = (float(x) for x in np.percentile(usds, [50, 95]))
    return {
        "trade_count": n_tr,
        "observed_minutes": round(total_minutes, 2),
        "trades_per_min": round(n_tr / total_minutes, 3) if total_minutes > 0.0 else None,
        "volume_shares": round(float(np.sum(shares)), 2),
        "volume_usd": round(float(np.sum(usds)), 2),
        "size_shares_p50": round(sh_p50, 2),
        "size_shares_p95": round(sh_p95, 2),
        "size_usd_p50": round(usd_p50, 2),
        "size_usd_p95": round(usd_p95, 2),
    }


def _build_slug_book_index(
    poly_snaps_by_slug: dict[str, dict[str, list[dict[str, Any]]]],
    poly_deltas_by_slug: dict[str, dict[str, Sequence[dict[str, Any]]]] | None,
) -> dict[str, dict[str, tuple[list[dict[str, Any]], list[int], Sequence[dict[str, Any]], list[int] | np.ndarray]]]:
    index: dict[str, dict[str, tuple[list[dict[str, Any]], list[int], Sequence[dict[str, Any]], list[int] | np.ndarray]]] = {}
    all_slugs = set(poly_snaps_by_slug.keys()) | set((poly_deltas_by_slug or {}).keys())
    for slug in all_slugs:
        s_snaps = poly_snaps_by_slug.get(slug, {})
        s_deltas = (poly_deltas_by_slug or {}).get(slug, {})
        out_map: dict[str, tuple[list[dict[str, Any]], list[int], Sequence[dict[str, Any]], list[int] | np.ndarray]] = {}
        for outc in ("Up", "Down"):
            snaps = s_snaps.get(outc, [])
            deltas = s_deltas.get(outc, ())
            d_ts: list[int] | np.ndarray = (
                deltas.recv_ts_array()
                if hasattr(deltas, "recv_ts_array")
                else [int(r["recv_ts_ns"]) for r in deltas]
            )
            out_map[outc] = (snaps, [int(r["recv_ts_ns"]) for r in snaps], deltas, d_ts)
        index[slug] = out_map
    return index


def _classify_exclusion_report(excl: ExclusionReport) -> tuple[int, int, dict[str, int], dict[str, int]]:
    """Split excluded markets disjointly into data_invalid vs untradable_one_sided with breakdowns."""
    n_data_invalid = 0
    n_untradable = 0
    invalid_bd: dict[str, int] = {}
    untradable_bd: dict[str, int] = {}
    for m in excl.excluded_markets:
        reasons = set(m.get("exclusion_reasons") or ())
        cat = str(m.get("exclusion_category") or "")
        b_state = str(m.get("book_state") or "unknown")
        if cat == "untradable" or (not (reasons & _DATA_INVALID_REASONS) and (reasons & _BOOK_EXCLUSION_REASONS) and b_state in ("one_sided_book", "empty_book")):
            n_untradable += 1
            untradable_bd[b_state] = untradable_bd.get(b_state, 0) + 1
        else:
            n_data_invalid += 1
            for r in reasons:
                invalid_bd[r] = invalid_bd.get(r, 0) + 1
            if not reasons:
                invalid_bd["other_invalid"] = invalid_bd.get("other_invalid", 0) + 1
    return n_data_invalid, n_untradable, invalid_bd, untradable_bd


def _classify_inline_book_failure(
    up_view: OrderBookView,
    dn_view: OrderBookView,
    has_up_snap: bool,
    has_dn_snap: bool,
) -> tuple[bool, str]:
    """Return (is_data_invalid, subreason) for post-delta book reconstruction failures."""
    if not has_up_snap and not has_dn_snap:
        return True, "missing_book"
    for v in (up_view, dn_view):
        bb, ba = v.best_bid, v.best_ask
        if bb is not None and ba is not None and bb >= ba:
            return True, "crossed_book"
    if up_view.synced and not has_dn_snap:
        return False, "only_up_quotes"
    if dn_view.synced and not has_up_snap:
        return False, "only_down_quotes"
    if not up_view.bids and not up_view.asks and not dn_view.bids and not dn_view.asks:
        return False, "empty_book"
    return False, "one_sided_book"


def _horizon_band_bounds(horizons_s: Sequence[float]) -> dict[float, tuple[float, float]]:
    """Disjoint time-to-expiry bands [lo, hi) partitioning [0, 900] around target horizons."""
    desc = sorted((float(h) for h in horizons_s), reverse=True)
    if not desc:
        return {}
    bounds: dict[float, tuple[float, float]] = {}
    for i, h in enumerate(desc):
        hi = 900.0 if i == 0 else 0.5 * (desc[i - 1] + h)
        lo = 0.0 if i == len(desc) - 1 else 0.5 * (h + desc[i + 1])
        bounds[h] = (lo, hi)
    return bounds


def survey_liquidity_and_capacity(
    *,
    markets: Sequence[dict[str, Any]],
    gaps: Sequence[dict[str, Any]],
    clock_drifts: Sequence[dict[str, Any]],
    poly_snaps_by_slug: dict[str, dict[str, list[dict[str, Any]]]],
    poly_trades_by_slug: dict[str, list[dict[str, Any]]],
    up_books_by_slug: dict[str, list[dict[str, Any]]],
    down_books_by_slug: dict[str, list[dict[str, Any]]],
    poly_deltas_by_slug: dict[str, dict[str, Sequence[dict[str, Any]]]] | None = None,
    horizons_s: Sequence[float] = MOD_D_HORIZONS_S,
    max_slippage_pp: float = MAX_SLIPPAGE_PP,
    end_ts_ns: int | None = None,
) -> dict[str, Any]:
    """Survey spreads, 1c/2c/5c USD depth, trade activity, and <1pp capacity across horizons & UTC hours."""
    cutoff_ns = int(end_ts_ns) if end_ts_ns is not None else None
    filt_markets = [
        m
        for m in markets
        if m.get("end_ts_ns") is not None
        and (cutoff_ns is None or int(m["end_ts_ns"]) <= cutoff_ns)
    ]
    n_total = len(filt_markets)
    b_idx = _build_slug_book_index(poly_snaps_by_slug, poly_deltas_by_slug)
    band_bounds = _horizon_band_bounds(horizons_s)

    by_horizon: dict[str, Any] = {}
    hour_obs: dict[int, dict[str, Any]] = {
        h: {
            "slugs": set(),
            "n_obs": 0,
            "spreads": [],
            "d1_tot": [],
            "d1_bid": [],
            "d1_ask": [],
            "d2_tot": [],
            "d2_bid": [],
            "d2_ask": [],
            "d5_tot": [],
            "d5_bid": [],
            "d5_ask": [],
            "cap_up": [],
            "cap_dn": [],
            "trades": [],
        }
        for h in range(24)
    }

    all_valid_markets_map: dict[str, dict[str, Any]] = {}
    all_non_invalid_slugs: set[str] = set()

    for h_raw in horizons_s:
        h_s = float(h_raw)
        h_key = f"{int(h_s)}s"
        excl = PointInTimeReader.evaluate_exclusions(
            markets=list(filt_markets),
            gaps=list(gaps),
            clock_drifts=list(clock_drifts),
            books_by_slug=up_books_by_slug,
            down_books_by_slug=down_books_by_slug,
            decision_offset_from_end_s=h_s,
        )
        n_data_invalid, n_untradable, invalid_bd, untradable_bd = _classify_exclusion_report(excl)
        for m in excl.included_markets:
            all_non_invalid_slugs.add(str(m["slug"]))
        for m in excl.excluded_markets:
            if m.get("exclusion_category") == "untradable":
                all_non_invalid_slugs.add(str(m["slug"]))

        spreads_up: list[float] = []
        spreads_dn: list[float] = []
        d1_tot: list[float] = []
        d1_bid: list[float] = []
        d1_ask: list[float] = []
        d2_tot: list[float] = []
        d2_bid: list[float] = []
        d2_ask: list[float] = []
        d5_tot: list[float] = []
        d5_bid: list[float] = []
        d5_ask: list[float] = []
        cap_up_buy: list[float] = []
        cap_dn_buy: list[float] = []
        cap_up_sell: list[float] = []
        valid_markets_h: list[dict[str, Any]] = []

        band_lo_s, band_hi_s = band_bounds.get(h_s, (max(0.0, h_s - 30.0), h_s + 30.0))
        band_trades: list[dict[str, Any]] = []
        band_minutes = 0.0

        for m in excl.included_markets:
            slug = str(m["slug"])
            w_end = int(m["end_ts_ns"])
            dec_ts = w_end - int(h_s * 1_000_000_000)
            tick_size = float(m.get("tick_size") or 0.01)
            min_ord = float(m.get("min_order_size") or 5.0)

            slug_idx = b_idx.get(slug)
            if slug_idx is None:
                n_data_invalid += 1
                invalid_bd["missing_book"] = invalid_bd.get("missing_book", 0) + 1
                continue

            up_rows, up_ts, up_d, up_d_ts = slug_idx["Up"]
            dn_rows, dn_ts, dn_d, dn_d_ts = slug_idx["Down"]
            up_v = reconstruct_book_asof(
                snaps=up_rows, snap_ts=up_ts, deltas=up_d, delta_ts=up_d_ts, target_ts_ns=dec_ts
            )
            dn_v = reconstruct_book_asof(
                snaps=dn_rows, snap_ts=dn_ts, deltas=dn_d, delta_ts=dn_d_ts, target_ts_ns=dec_ts
            )

            if not up_v.synced or not dn_v.synced or up_v.mid_price is None or dn_v.mid_price is None:
                has_up = find_asof_row(up_rows, up_ts, dec_ts) is not None
                has_dn = find_asof_row(dn_rows, dn_ts, dec_ts) is not None
                is_inv, subr = _classify_inline_book_failure(up_v, dn_v, has_up, has_dn)
                if is_inv:
                    n_data_invalid += 1
                    invalid_bd[subr] = invalid_bd.get(subr, 0) + 1
                else:
                    n_untradable += 1
                    untradable_bd[subr] = untradable_bd.get(subr, 0) + 1
                continue

            valid_markets_h.append(m)
            all_valid_markets_map[slug] = m

            sp_u = float(up_v.spread or 0.0)
            sp_d = float(dn_v.spread or 0.0)
            spreads_up.append(sp_u)
            spreads_dn.append(sp_d)

            dep1 = compute_depth_within_cents(up_v, 1)
            dep2 = compute_depth_within_cents(up_v, 2)
            dep5 = compute_depth_within_cents(up_v, 5)
            d1_tot.append(dep1["total_usd"])
            d1_bid.append(dep1["bid_usd"])
            d1_ask.append(dep1["ask_usd"])
            d2_tot.append(dep2["total_usd"])
            d2_bid.append(dep2["bid_usd"])
            d2_ask.append(dep2["ask_usd"])
            d5_tot.append(dep5["total_usd"])
            d5_bid.append(dep5["bid_usd"])
            d5_ask.append(dep5["ask_usd"])

            cu_b = compute_max_capacity_lt_slippage_usd(
                up_v, side="BUY", max_slippage_pp=max_slippage_pp, tick_size=tick_size, min_order_size=min_ord
            )
            cd_b = compute_max_capacity_lt_slippage_usd(
                dn_v, side="BUY", max_slippage_pp=max_slippage_pp, tick_size=tick_size, min_order_size=min_ord
            )
            cu_s = compute_max_capacity_lt_slippage_usd(
                up_v, side="SELL", max_slippage_pp=max_slippage_pp, tick_size=tick_size, min_order_size=min_ord
            )
            cap_up_buy.append(cu_b)
            cap_dn_buy.append(cd_b)
            cap_up_sell.append(cu_s)

            utc_h = dt.datetime.fromtimestamp(dec_ts // 1_000_000_000, tz=dt.UTC).hour
            hb = hour_obs[utc_h]
            hb["slugs"].add(slug)
            hb["n_obs"] += 1
            hb["spreads"].append(sp_u)
            hb["d1_tot"].append(dep1["total_usd"])
            hb["d1_bid"].append(dep1["bid_usd"])
            hb["d1_ask"].append(dep1["ask_usd"])
            hb["d2_tot"].append(dep2["total_usd"])
            hb["d2_bid"].append(dep2["bid_usd"])
            hb["d2_ask"].append(dep2["ask_usd"])
            hb["d5_tot"].append(dep5["total_usd"])
            hb["d5_bid"].append(dep5["bid_usd"])
            hb["d5_ask"].append(dep5["ask_usd"])
            hb["cap_up"].append(cu_b)
            hb["cap_dn"].append(cd_b)

            band_minutes += max(0.0, band_hi_s - band_lo_s) / 60.0
            for tr in poly_trades_by_slug.get(slug, []):
                t_ns = int(tr["recv_ts_ns"])
                if cutoff_ns is not None and t_ns > cutoff_ns:
                    continue
                tte_s = (w_end - t_ns) / 1e9
                if band_lo_s <= tte_s < band_hi_s or (band_lo_s == 0.0 and tte_s == 0.0):
                    band_trades.append(tr)

        n_valid = len(valid_markets_h)
        cap_stats = _percentiles_block(cap_up_buy, digits=2)
        cap_ge_100 = (
            round(sum(1 for c in cap_up_buy if c >= 100.0) / n_valid, 4) if n_valid > 0 else None
        )

        by_horizon[h_key] = {
            "horizon_s": h_s,
            "n_markets_total": n_total,
            "n_valid": n_valid,
            "n_data_invalid": n_data_invalid,
            "n_untradable_one_sided": n_untradable,
            "valid_pct": round((n_valid / n_total) * 100.0, 2) if n_total > 0 else 0.0,
            "data_invalid_breakdown": invalid_bd,
            "untradable_breakdown": untradable_bd,
            "spread_up_pp": _percentiles_block(spreads_up, digits=4),
            "spread_down_pp": _percentiles_block(spreads_dn, digits=4),
            "depth_within_1c_usd": {
                **_percentiles_block(d1_tot, digits=2),
                "bid_p50": _percentiles_block(d1_bid, digits=2)["p50"],
                "ask_p50": _percentiles_block(d1_ask, digits=2)["p50"],
            },
            "depth_within_2c_usd": {
                **_percentiles_block(d2_tot, digits=2),
                "bid_p50": _percentiles_block(d2_bid, digits=2)["p50"],
                "ask_p50": _percentiles_block(d2_ask, digits=2)["p50"],
            },
            "depth_within_5c_usd": {
                **_percentiles_block(d5_tot, digits=2),
                "bid_p50": _percentiles_block(d5_bid, digits=2)["p50"],
                "ask_p50": _percentiles_block(d5_ask, digits=2)["p50"],
            },
            "max_capacity_lt_1pp_usd": {
                **cap_stats,
                "pct_ge_100_usd": cap_ge_100,
                "down_buy_p50": _percentiles_block(cap_dn_buy, digits=2)["p50"],
                "up_sell_p50": _percentiles_block(cap_up_sell, digits=2)["p50"],
            },
            "trade_stats": _trade_stats_block(band_trades, band_minutes),
        }

    # Attribute trades from non-invalid markets to UTC hours
    hour_minutes: dict[int, float] = {h: 0.0 for h in range(24)}
    for m in filt_markets:
        slug = str(m["slug"])
        if slug not in all_non_invalid_slugs:
            continue
        w_start = int(m["start_ts_ns"])
        w_end = int(m["end_ts_ns"])
        mid_ts = (w_start + w_end) // 2
        m_hour = dt.datetime.fromtimestamp(mid_ts // 1_000_000_000, tz=dt.UTC).hour
        hour_minutes[m_hour] += max(0.0, (w_end - w_start) / 60e9)
        for tr in poly_trades_by_slug.get(slug, []):
            t_ns = int(tr["recv_ts_ns"])
            if w_start <= t_ns <= w_end and (cutoff_ns is None or t_ns <= cutoff_ns):
                tr_h = dt.datetime.fromtimestamp(t_ns // 1_000_000_000, tz=dt.UTC).hour
                hour_obs[tr_h]["trades"].append(tr)

    by_utc_hour: dict[str, Any] = {}
    for h in range(24):
        hb = hour_obs[h]
        h_key = f"{h:02d}"
        by_utc_hour[h_key] = {
            "utc_hour": h,
            "n_unique_markets": len(hb["slugs"]),
            "n_horizon_obs": hb["n_obs"],
            "spread_up_pp": _percentiles_block(hb["spreads"], digits=4),
            "depth_within_1c_usd": {
                **_percentiles_block(hb["d1_tot"], digits=2),
                "bid_p50": _percentiles_block(hb["d1_bid"], digits=2)["p50"],
                "ask_p50": _percentiles_block(hb["d1_ask"], digits=2)["p50"],
            },
            "depth_within_2c_usd": {
                **_percentiles_block(hb["d2_tot"], digits=2),
                "bid_p50": _percentiles_block(hb["d2_bid"], digits=2)["p50"],
                "ask_p50": _percentiles_block(hb["d2_ask"], digits=2)["p50"],
            },
            "depth_within_5c_usd": {
                **_percentiles_block(hb["d5_tot"], digits=2),
                "bid_p50": _percentiles_block(hb["d5_bid"], digits=2)["p50"],
                "ask_p50": _percentiles_block(hb["d5_ask"], digits=2)["p50"],
            },
            "max_capacity_lt_1pp_usd": {
                **_percentiles_block(hb["cap_up"], digits=2),
                "down_buy_p50": _percentiles_block(hb["cap_dn"], digits=2)["p50"],
            },
            "trade_stats": _trade_stats_block(hb["trades"], hour_minutes[h]),
        }

    all_valid_markets = list(all_valid_markets_map.values())
    n_eff = _compute_effective_sample_size(all_valid_markets)
    n_req_2pp = required_sample_size_binary(0.02)
    is_underpowered = n_eff < n_req_2pp
    power_label = POWER_LABEL_UNDERPOWERED if is_underpowered else POWER_LABEL_POWERED

    t300 = by_horizon.get("300s", {})
    t300_cap = t300.get("max_capacity_lt_1pp_usd", {}).get("p50")
    t60 = by_horizon.get("60s", {})
    verdict = (
        f"Liquidity survey across {len(horizons_s)} horizons (N_total={n_total}, N_eff={n_eff}): "
        f"at T=300s valid={t300.get('n_valid', 0)}/{n_total} "
        f"(data_invalid={t300.get('n_data_invalid', 0)}, untradable_one_sided={t300.get('n_untradable_one_sided', 0)}), "
        f"median spread={t300.get('spread_up_pp', {}).get('p50')} pp, "
        f"median <1pp capacity=${t300_cap}; "
        f"at T=60s valid={t60.get('n_valid', 0)}/{n_total} "
        f"(untradable_one_sided={t60.get('n_untradable_one_sided', 0)}). "
        f"Status: {power_label}."
    )

    return {
        "horizons_s": [float(h) for h in horizons_s],
        "max_slippage_pp": max_slippage_pp,
        "n_markets_total": n_total,
        "n_eff": n_eff,
        "n_req_2pp": n_req_2pp,
        "n_more_needed": max(0, n_req_2pp - n_eff),
        "is_underpowered": is_underpowered,
        "power_label": power_label,
        "promotion_eligible": False,
        "exploratory_only": True,
        "by_horizon": by_horizon,
        "by_utc_hour": by_utc_hour,
        "verdict": verdict,
    }


def run_mod_d_study(
    metadata_db: Path = Path("data/metadata.sqlite"),
    raw_dir: Path = Path("data/raw"),
    cache_dir: Path = Path("research_out/cache"),
    out_dir: Path = Path("research_out"),
    freeze_ts_ns: int = DEFAULT_FREEZE_TS_NS,
    end_ts_ns: int | None = None,
    horizons_s: Sequence[float] = MOD_D_HORIZONS_S,
) -> dict[str, Any]:
    """Run Research Module D (Liquidity Survey & Market Capacity) with holdout_unlock=False."""
    metadata_db = Path(metadata_db)
    raw_dir = Path(raw_dir)
    cache_dir = Path(cache_dir)
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    effective_end = freeze_ts_ns if end_ts_ns is None else int(end_ts_ns)
    if freeze_ts_ns > DEFAULT_FREEZE_TS_NS or effective_end > freeze_ts_ns:
        raise HoldoutAccessError(
            f"Refused end_ts_ns={effective_end} > freeze_ts_ns={freeze_ts_ns} (DEFAULT_FREEZE_TS_NS={DEFAULT_FREEZE_TS_NS}); "
            "Module D enforces holdout_unlock=False on discovery data."
        )

    registry = ExperimentRegistry(out_dir / "experiments.sqlite")
    try:
        # Register MOD-D-LIQ BEFORE running
        registry.register_hypothesis(
            hypothesis_id=HYPOTHESIS_ID,
            title="Module D: Liquidity Survey & Market Capacity",
            module="D",
            description=(
                "Survey spreads, 1c/2c/5c USD depth, trade frequency/size, <1pp book-walk capacity, "
                "and data_invalid vs untradable_one_sided breakdown across horizons & UTC hours."
            ),
            is_primary=False,
        )
        registry.require_registered(HYPOTHESIS_ID)

        reader = PointInTimeReader(
            raw_dir=raw_dir,
            metadata_db_path=metadata_db,
            cache_dir=cache_dir,
            registry=registry,
            freeze_ts_ns=freeze_ts_ns,
        )
        bundle = load_study_bundle(
            reader,
            end_ts_ns=effective_end,
            caller="run_mod_d",
            trade_intervals_offsets_s=((900.0, 0.0),),
        )
        meta = bundle["meta"]

        survey = survey_liquidity_and_capacity(
            markets=meta["markets"],
            gaps=meta["gaps"],
            clock_drifts=meta["clock_drift"],
            poly_snaps_by_slug=bundle["poly_snaps_by_slug"],
            poly_trades_by_slug=bundle["poly_trades_by_slug"],
            up_books_by_slug=bundle["up_books_by_slug"],
            down_books_by_slug=bundle["down_books_by_slug"],
            poly_deltas_by_slug=bundle["poly_deltas_by_slug"],
            horizons_s=horizons_s,
            end_ts_ns=effective_end,
        )

        trial_num = registry.increment_trial_counter()
        git_commit = get_git_commit()
        cfg_hash = stable_hash({"module": "D", "horizons_s": [float(h) for h in horizons_s]})
        data_hash = stable_hash([m["slug"] for m in meta["markets"]])
        exp_id = f"{HYPOTHESIS_ID}-t{trial_num:04d}-{cfg_hash[:6]}"

        t300 = survey["by_horizon"].get("300s", {})
        exp_metrics = {
            "n_markets_total": survey["n_markets_total"],
            "n_markets_excluded": int(t300.get("n_data_invalid", 0)) + int(t300.get("n_untradable_one_sided", 0)),
            "n_trades": 0,
            "n_eff": survey["n_eff"],
            "is_underpowered": survey["is_underpowered"],
            "power_label": survey["power_label"],
            "t300_summary": t300,
            "verdict": survey["verdict"],
        }
        registry.record_experiment(
            experiment_id=exp_id,
            hypothesis_id=HYPOTHESIS_ID,
            trial_number=trial_num,
            git_commit=git_commit,
            config_hash=cfg_hash,
            data_window_hash=data_hash,
            status="completed",
            metrics=exp_metrics,
        )

        summary = {
            "generated_utc": dt.datetime.now(dt.UTC).isoformat(),
            "git_commit": git_commit,
            "hypothesis_id": HYPOTHESIS_ID,
            "experiment_id": exp_id,
            "trial_number": trial_num,
            "global_trials": registry.get_trial_count(),
            "freeze_ts_ns": freeze_ts_ns,
            "effective_end_ts_ns": effective_end,
            "holdout_unlock": False,
            **survey,
        }
        (out_dir / "mod_d_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
        return summary
    finally:
        registry.close()


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for Research Module D (Liquidity Survey & Market Capacity)."""
    parser = argparse.ArgumentParser(description="Run Research Module D: Liquidity & Capacity Survey.")
    parser.add_argument("--metadata-db", type=Path, default=Path("data/metadata.sqlite"))
    parser.add_argument("--raw-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--cache-dir", type=Path, default=Path("research_out/cache"))
    parser.add_argument("--out-dir", type=Path, default=Path("research_out"))
    parser.add_argument("--freeze-ts-ns", type=int, default=DEFAULT_FREEZE_TS_NS)
    parser.add_argument("--end-ts-ns", type=int, default=None)
    args = parser.parse_args(list(argv) if argv is not None else None)

    summary = run_mod_d_study(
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
