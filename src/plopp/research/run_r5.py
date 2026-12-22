"""Track B / Module I (R5): Digital Option Surface vs Longer-Horizon Polymarket Markets."""

from __future__ import annotations

import argparse
import bisect
import datetime as dt
import json
import math
import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

import numpy as np
import polars as pl

from plopp.research.fees import TimeVersionedFeeEngine
from plopp.research.pit_reader import (
    DEFAULT_FREEZE_TS_NS,
    HoldoutAccessError,
    PointInTimeReader,
    find_asof_row,
)
from plopp.research.registry import ExperimentRegistry, get_git_commit, stable_hash
from plopp.research.simulator import (
    reconstruct_book_asof,
    settle_binary_position,
    walk_book_taker,
)
from plopp.research.stats import (
    brier_score,
    diebold_mariano_clustered,
    log_loss,
    norm_cdf,
    required_sample_size_binary,
    stratify_amendment1_regimes,
    summarize_simulation,
)
from plopp.research.strategy import OrderBookView

SECONDS_PER_YEAR: float = 365.0 * 86_400.0
POWER_LABEL_UNDERPOWERED = "UNDERPOWERED (PILOT - insufficient sample)"
POWER_LABEL_POWERED = "POWERED"

LONGER_HORIZON_TIMEFRAMES: frozenset[str] = frozenset(
    {"1h", "2h", "4h", "6h", "12h", "1d", "1w", "1mo", "daily", "weekly", "monthly", "range"}
)

_RANGE_RE = re.compile(
    r"(?:between|from)\s*\$?\s*([0-9][0-9,]*(?:\.[0-9]+)?)\s*(?:and|to|-)\s*\$?\s*([0-9][0-9,]*(?:\.[0-9]+)?)",
    re.IGNORECASE,
)
_DASH_RANGE_RE = re.compile(
    r"\$\s*([0-9][0-9,]*(?:\.[0-9]+)?)\s*[-–]\s*\$?\s*([0-9][0-9,]*(?:\.[0-9]+)?)"
)
_ABOVE_RE = re.compile(
    r"(?:above|over|exceed|at least|>=?)\s*\$?\s*([0-9][0-9,]*(?:\.[0-9]+)?)",
    re.IGNORECASE,
)
_BELOW_RE = re.compile(
    r"(?:below|under|less than|<=?)\s*\$?\s*([0-9][0-9,]*(?:\.[0-9]+)?)",
    re.IGNORECASE,
)
_SLUG_STRIKE_RE = re.compile(r"-(above|below)-([0-9]+(?:\.[0-9]+)?)", re.IGNORECASE)
_SLUG_RANGE_RE = re.compile(r"-range-([0-9]+(?:\.[0-9]+)?)-([0-9]+(?:\.[0-9]+)?)", re.IGNORECASE)
_INV_SQRT_2PI = 1.0 / math.sqrt(2.0 * math.pi)


def _validate_positive_inputs(spot: float, strike: float, iv: float, T_years: float, r: float) -> None:
    for name, val in (
        ("spot", spot),
        ("strike", strike),
        ("iv", iv),
        ("T_years", T_years),
        ("r", r),
    ):
        if not math.isfinite(val):
            raise ValueError(f"Non-finite {name}: {val!r}")
    if spot <= 0.0:
        raise ValueError(f"spot must be > 0, got {spot!r}")
    if strike <= 0.0:
        raise ValueError(f"strike must be > 0, got {strike!r}")


def bs_call_price(spot: float, strike: float, iv: float, T_years: float, r: float = 0.0) -> float:
    """Exact European Black-Scholes call option price."""
    _validate_positive_inputs(spot, strike, iv, T_years, r)
    if T_years <= 0.0 or iv <= 0.0:
        disc = math.exp(-r * max(0.0, T_years))
        return max(0.0, spot - strike * disc)
    vol_sqrt_t = iv * math.sqrt(T_years)
    d1 = (math.log(spot / strike) + (r + 0.5 * iv * iv) * T_years) / vol_sqrt_t
    d2 = d1 - vol_sqrt_t
    return spot * norm_cdf(d1) - strike * math.exp(-r * T_years) * norm_cdf(d2)


def bs_put_price(spot: float, strike: float, iv: float, T_years: float, r: float = 0.0) -> float:
    """Exact European Black-Scholes put option price."""
    _validate_positive_inputs(spot, strike, iv, T_years, r)
    if T_years <= 0.0 or iv <= 0.0:
        disc = math.exp(-r * max(0.0, T_years))
        return max(0.0, strike * disc - spot)
    vol_sqrt_t = iv * math.sqrt(T_years)
    d1 = (math.log(spot / strike) + (r + 0.5 * iv * iv) * T_years) / vol_sqrt_t
    d2 = d1 - vol_sqrt_t
    return strike * math.exp(-r * T_years) * norm_cdf(-d2) - spot * norm_cdf(-d1)


def digital_prob_bs(
    spot: float,
    strike: float,
    iv: float,
    T_years: float,
    r: float = 0.0,
    *,
    option_type: Literal["call", "put", "C", "P"] = "call",
) -> float:
    """Exact Black-Scholes digital call/put price (e^{-rT} * N(d2) for call, N(-d2) for put)."""
    _validate_positive_inputs(spot, strike, iv, T_years, r)
    opt_u = option_type.strip().upper()
    if opt_u not in ("CALL", "C", "PUT", "P"):
        raise ValueError(f"Unsupported option_type: {option_type!r}")
    is_call = opt_u in ("CALL", "C")
    disc = math.exp(-r * max(0.0, T_years))

    if T_years <= 0.0 or iv <= 0.0:
        if spot == strike:
            return 0.5 * disc
        call_val = disc if spot > strike else 0.0
        return call_val if is_call else (disc - call_val)

    vol_sqrt_t = iv * math.sqrt(T_years)
    d2 = (math.log(spot / strike) + (r - 0.5 * iv * iv) * T_years) / vol_sqrt_t
    prob = disc * (norm_cdf(d2) if is_call else norm_cdf(-d2))
    return max(0.0, min(1.0, prob))


@dataclass(frozen=True, slots=True)
class IvSmileSlice:
    """Interpolated implied-volatility smile sigma(K) for a single expiry."""

    expiry_ts_ms: int
    strikes: tuple[float, ...]
    ivs: tuple[float, ...]

    @classmethod
    def from_option_rows(
        cls,
        rows: Sequence[dict[str, Any]],
        *,
        expiry_ts_ms: int,
        iv_in_percent: bool = True,
    ) -> IvSmileSlice | None:
        by_strike: dict[float, list[float]] = {}
        scale = 0.01 if iv_in_percent else 1.0
        for row in rows:
            if int(row.get("expiry_ts_ms") or 0) != expiry_ts_ms:
                continue
            k_raw = row.get("strike")
            iv_raw = row.get("mark_iv")
            if k_raw is None or iv_raw is None:
                continue
            k = float(k_raw)
            iv = float(iv_raw) * scale
            if math.isfinite(k) and math.isfinite(iv) and k > 0.0 and iv > 0.0:
                by_strike.setdefault(k, []).append(iv)
        if not by_strike:
            return None
        ordered = sorted(by_strike.items(), key=lambda kv: kv[0])
        strikes = tuple(k for k, _ in ordered)
        ivs = tuple(sum(vals) / len(vals) for _, vals in ordered)
        return cls(expiry_ts_ms=expiry_ts_ms, strikes=strikes, ivs=ivs)

    def iv_at(self, strike: float) -> float:
        """Evaluate sigma(K) by linear interpolation in log-strike with flat wing clamping."""
        if not math.isfinite(strike) or strike <= 0.0:
            raise ValueError(f"Invalid strike: {strike!r}")
        if len(self.strikes) == 1 or strike <= self.strikes[0]:
            return self.ivs[0]
        if strike >= self.strikes[-1]:
            return self.ivs[-1]
        idx = bisect.bisect_right(self.strikes, strike) - 1
        k0, k1 = self.strikes[idx], self.strikes[idx + 1]
        v0, v1 = self.ivs[idx], self.ivs[idx + 1]
        if k1 <= k0:
            return v0
        w = (math.log(strike) - math.log(k0)) / (math.log(k1) - math.log(k0))
        return v0 + w * (v1 - v0)


@dataclass(frozen=True, slots=True)
class DeribitVolSurface:
    """Term-structure + strike IV surface built from a Deribit options chain snapshot."""

    currency: str
    asof_ts_ns: int
    spot_price: float
    slices: tuple[IvSmileSlice, ...]

    @classmethod
    def from_chain_rows(
        cls,
        rows: Sequence[dict[str, Any]],
        *,
        currency: str,
        asof_ts_ns: int,
        fallback_spot: float | None = None,
        iv_in_percent: bool = True,
    ) -> DeribitVolSurface | None:
        asof_ms = asof_ts_ns // 1_000_000
        # Keep the latest snapshot strictly <= asof_ts_ns per instrument_name
        latest_by_inst: dict[str, dict[str, Any]] = {}
        for row in rows:
            if str(row.get("currency") or "").upper() != currency.upper():
                continue
            r_ts = int(row["recv_ts_ns"])
            if r_ts > asof_ts_ns:
                continue
            if int(row.get("expiry_ts_ms") or 0) <= asof_ms:
                continue
            inst = str(row.get("instrument_name") or "")
            if not inst:
                continue
            prev = latest_by_inst.get(inst)
            if prev is None or r_ts >= int(prev["recv_ts_ns"]):
                latest_by_inst[inst] = row

        active_rows = list(latest_by_inst.values())
        if not active_rows:
            return None

        spots = [
            float(r["underlying_price"])
            for r in active_rows
            if r.get("underlying_price") is not None
            and math.isfinite(float(r["underlying_price"]))
            and float(r["underlying_price"]) > 0.0
        ]
        spot = float(np.median(spots)) if spots else (float(fallback_spot) if fallback_spot else 0.0)
        if not math.isfinite(spot) or spot <= 0.0:
            return None

        expiries = sorted({int(r["expiry_ts_ms"]) for r in active_rows})
        slices: list[IvSmileSlice] = []
        for exp_ms in expiries:
            sl = IvSmileSlice.from_option_rows(
                active_rows, expiry_ts_ms=exp_ms, iv_in_percent=iv_in_percent
            )
            if sl is not None:
                slices.append(sl)
        if not slices:
            return None
        return cls(currency=currency.upper(), asof_ts_ns=asof_ts_ns, spot_price=spot, slices=tuple(slices))

    def iv_at(self, strike: float, target_expiry_ts_ms: int) -> float:
        """Evaluate sigma(K, T) via total-variance linear interpolation between bracketing expiries."""
        if len(self.slices) == 1 or target_expiry_ts_ms <= self.slices[0].expiry_ts_ms:
            return self.slices[0].iv_at(strike)
        if target_expiry_ts_ms >= self.slices[-1].expiry_ts_ms:
            return self.slices[-1].iv_at(strike)

        exp_list = [s.expiry_ts_ms for s in self.slices]
        idx = bisect.bisect_right(exp_list, target_expiry_ts_ms) - 1
        s0, s1 = self.slices[idx], self.slices[idx + 1]
        if s0.expiry_ts_ms == target_expiry_ts_ms:
            return s0.iv_at(strike)
        if s1.expiry_ts_ms == target_expiry_ts_ms:
            return s1.iv_at(strike)

        asof_ms = self.asof_ts_ns // 1_000_000
        t0 = max(1e-8, (s0.expiry_ts_ms - asof_ms) / (SECONDS_PER_YEAR * 1000.0))
        t1 = max(t0 + 1e-8, (s1.expiry_ts_ms - asof_ms) / (SECONDS_PER_YEAR * 1000.0))
        tt = max(t0, min(t1, (target_expiry_ts_ms - asof_ms) / (SECONDS_PER_YEAR * 1000.0)))

        iv0 = s0.iv_at(strike)
        iv1 = s1.iv_at(strike)
        alpha = (tt - t0) / (t1 - t0)
        tot_var = (1.0 - alpha) * (iv0 * iv0 * t0) + alpha * (iv1 * iv1 * t1)
        return math.sqrt(max(1e-10, tot_var / tt))

    def iv_func(self, target_expiry_ts_ms: int) -> Callable[[float], float]:
        def _fn(strike: float) -> float:
            return self.iv_at(strike, target_expiry_ts_ms)

        return _fn


def digital_prob_skew(
    spot: float,
    strike: float,
    iv_fn: Callable[[float], float],
    T_years: float,
    r: float = 0.0,
    *,
    option_type: Literal["call", "put", "C", "P"] = "call",
    dk_frac: float = 0.001,
) -> float:
    """Skew-adjusted digital probability via tight call-spread Breeden-Litzenberger finite difference.

    Computes D_call(K) ~= (C(K - dK, sigma(K - dK)) - C(K + dK, sigma(K + dK))) / (2 * dK).
    """
    if not math.isfinite(spot) or spot <= 0.0:
        raise ValueError(f"spot must be finite and > 0, got {spot!r}")
    if not math.isfinite(strike) or strike <= 0.0:
        raise ValueError(f"strike must be finite and > 0, got {strike!r}")
    if not math.isfinite(T_years) or not math.isfinite(r):
        raise ValueError("T_years and r must be finite")

    opt_u = option_type.strip().upper()
    if opt_u not in ("CALL", "C", "PUT", "P"):
        raise ValueError(f"Unsupported option_type: {option_type!r}")
    is_call = opt_u in ("CALL", "C")
    disc = math.exp(-r * max(0.0, T_years))

    if T_years <= 0.0:
        return digital_prob_bs(spot, strike, float(iv_fn(strike)), T_years, r, option_type=option_type)

    dk = max(1e-6 * strike, min(0.05 * strike, abs(dk_frac) * strike))
    k_lo = max(1e-9, strike - dk)
    k_hi = strike + dk
    iv_lo = float(iv_fn(k_lo))
    iv_hi = float(iv_fn(k_hi))
    if not math.isfinite(iv_lo) or not math.isfinite(iv_hi) or iv_lo <= 0.0 or iv_hi <= 0.0:
        iv_mid = float(iv_fn(strike))
        return digital_prob_bs(spot, strike, iv_mid, T_years, r, option_type=option_type)

    c_lo = bs_call_price(spot, k_lo, iv_lo, T_years, r)
    c_hi = bs_call_price(spot, k_hi, iv_hi, T_years, r)
    call_digital = (c_lo - c_hi) / (k_hi - k_lo)
    call_digital = max(0.0, min(disc, call_digital))
    val = call_digital if is_call else max(0.0, min(disc, disc - call_digital))
    return max(0.0, min(1.0, val))


def _snap_tick_local(price: float, tick_size: float, side: str) -> float:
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


def compute_slippage_capacity_usd(
    *,
    book: OrderBookView,
    side: str,
    tick_size: float,
    max_slippage_pp: float = 0.01,
    relative: bool = False,
) -> float:
    """Compute max executable USD depth while keeping VWAP slippage <= max_slippage_pp (1% = 0.01)."""
    if not book.synced:
        return 0.0
    side_u = side.upper()
    if side_u not in ("BUY", "SELL"):
        raise ValueError(f"Unsupported side '{side}'; expected 'BUY' or 'SELL'")
    raw_levels = book.asks if side_u == "BUY" else book.bids
    if not raw_levels:
        return 0.0

    levels = (
        sorted(raw_levels, key=lambda kv: kv[0])
        if side_u == "BUY"
        else sorted(raw_levels, key=lambda kv: kv[0], reverse=True)
    )
    cleaned: list[tuple[float, float]] = []
    for px, sz in levels:
        if math.isfinite(px) and math.isfinite(sz) and px > 0.0 and sz > 0.0:
            cleaned.append((_snap_tick_local(px, tick_size, side_u), float(sz)))
    if not cleaned:
        return 0.0

    top_price = cleaned[0][0]
    tol = (max_slippage_pp * top_price) if relative else max_slippage_pp
    limit_px = (top_price + tol) if side_u == "BUY" else max(0.001, top_price - tol)

    cum_shares = 0.0
    cum_usd = 0.0
    for px, avail_shares in cleaned:
        if side_u == "BUY":
            if px <= limit_px + 1e-12:
                cum_shares += avail_shares
                cum_usd += avail_shares * px
            else:
                denom = px - limit_px
                if denom <= 1e-12:
                    break
                x_max = max(0.0, (cum_shares * limit_px - cum_usd) / denom)
                take = min(avail_shares, x_max)
                cum_usd += take * px
                break
        else:
            if px >= limit_px - 1e-12:
                cum_shares += avail_shares
                cum_usd += avail_shares * px
            else:
                denom = limit_px - px
                if denom <= 1e-12:
                    break
                x_max = max(0.0, (cum_usd - cum_shares * limit_px) / denom)
                take = min(avail_shares, x_max)
                cum_usd += take * px
                break
    return round(max(0.0, cum_usd), 4)


def _parse_num(raw: str) -> float:
    return float(raw.replace(",", "").strip())


def _infer_asset_from_market(market: dict[str, Any]) -> str:
    raw_asset = str(market.get("asset") or "").strip().upper()
    if raw_asset in ("BTC", "ETH"):
        return raw_asset
    text = f"{market.get('slug', '')} {market.get('question', '')}".upper()
    if "ETH" in text or "ETHEREUM" in text:
        return "ETH"
    if "BTC" in text or "BITCOIN" in text:
        return "BTC"
    return raw_asset or "BTC"


def parse_range_or_strike_market(
    market: dict[str, Any],
    *,
    min_horizon_seconds: float = 3600.0,
) -> dict[str, Any] | None:
    """Classify longer-horizon Polymarket digital/range markets and extract strike spec."""
    w_start = int(market["start_ts_ns"])
    w_end = int(market["end_ts_ns"])
    duration_s = max(0.0, (w_end - w_start) / 1e9)
    tf = str(market.get("timeframe") or "").strip().lower()
    if tf not in LONGER_HORIZON_TIMEFRAMES and duration_s < min_horizon_seconds:
        return None

    try:
        outcomes_raw = json.loads(market.get("outcomes_json") or "[]")
    except (json.JSONDecodeError, TypeError):
        outcomes_raw = []
    outcomes = [str(o) for o in outcomes_raw] if isinstance(outcomes_raw, list) else []
    if len(outcomes) < 2:
        outcomes = ["Yes", "No"]
    pos_out = "Yes" if "Yes" in outcomes else ("Up" if "Up" in outcomes else outcomes[0])
    neg_out = "No" if "No" in outcomes else ("Down" if "Down" in outcomes else outcomes[1])

    raw_meta: dict[str, Any] = {}
    if market.get("raw_json"):
        try:
            parsed = json.loads(str(market["raw_json"]))
            if isinstance(parsed, dict):
                raw_meta = parsed
        except (json.JSONDecodeError, TypeError):
            raw_meta = {}

    kind: str | None = None
    k_lo: float | None = None
    k_hi: float | None = None

    if raw_meta.get("lower_strike") is not None and raw_meta.get("upper_strike") is not None:
        k_lo = float(raw_meta["lower_strike"])
        k_hi = float(raw_meta["upper_strike"])
        kind = "range"
    elif raw_meta.get("strike_price") is not None:
        k_lo = float(raw_meta["strike_price"])
        kind = str(raw_meta.get("direction") or "above").lower()

    question = str(market.get("question") or "")
    slug = str(market.get("slug") or "")

    if kind is None:
        m_range = _RANGE_RE.search(question) or _DASH_RANGE_RE.search(question) or _SLUG_RANGE_RE.search(slug)
        if m_range:
            a, b = _parse_num(m_range.group(1)), _parse_num(m_range.group(2))
            k_lo, k_hi = min(a, b), max(a, b)
            kind = "range"

    if kind is None:
        m_slug_k = _SLUG_STRIKE_RE.search(slug)
        if m_slug_k:
            kind = m_slug_k.group(1).lower()
            k_lo = _parse_num(m_slug_k.group(2))
        else:
            m_abv = _ABOVE_RE.search(question)
            m_bel = _BELOW_RE.search(question)
            if m_abv:
                kind = "above"
                k_lo = _parse_num(m_abv.group(1))
            elif m_bel:
                kind = "below"
                k_lo = _parse_num(m_bel.group(1))

    if kind is None and market.get("price_to_beat") is not None:
        p2b = float(market["price_to_beat"])
        if math.isfinite(p2b) and p2b > 0.0:
            kind = "below" if "below" in f"{question} {slug}".lower() else "above"
            k_lo = p2b

    if kind is None or k_lo is None or not math.isfinite(k_lo) or k_lo <= 0.0:
        return None
    if kind == "range" and (k_hi is None or not math.isfinite(k_hi) or k_hi <= k_lo):
        return None

    return {
        "asset": _infer_asset_from_market(market),
        "kind": kind,
        "strike_low": k_lo,
        "strike_high": k_hi,
        "positive_outcome": pos_out,
        "negative_outcome": neg_out,
        "duration_s": duration_s,
        "timeframe": tf,
    }


def _evaluate_market_spec_probs(
    *,
    surface: DeribitVolSurface,
    spec: dict[str, Any],
    expiry_ts_ms: int,
    T_years: float,
    r: float,
) -> tuple[float, float, float]:
    """Return (p_bs_flat, p_skew, iv_atm_or_strike) for above/below/range contract."""
    spot = surface.spot_price
    iv_fn = surface.iv_func(expiry_ts_ms)
    kind = spec["kind"]
    k_lo = float(spec["strike_low"])

    if kind == "range":
        k_hi = float(spec["strike_high"])
        iv_lo = iv_fn(k_lo)
        iv_hi = iv_fn(k_hi)
        p_bs = max(
            0.0,
            min(
                1.0,
                digital_prob_bs(spot, k_lo, iv_lo, T_years, r, option_type="call")
                - digital_prob_bs(spot, k_hi, iv_hi, T_years, r, option_type="call"),
            ),
        )
        p_skew = max(
            0.0,
            min(
                1.0,
                digital_prob_skew(spot, k_lo, iv_fn, T_years, r, option_type="call")
                - digital_prob_skew(spot, k_hi, iv_fn, T_years, r, option_type="call"),
            ),
        )
        return p_bs, p_skew, 0.5 * (iv_lo + iv_hi)

    opt_type: Literal["call", "put"] = "put" if kind == "below" else "call"
    iv_k = iv_fn(k_lo)
    p_bs = digital_prob_bs(spot, k_lo, iv_k, T_years, r, option_type=opt_type)
    p_skew = digital_prob_skew(spot, k_lo, iv_fn, T_years, r, option_type=opt_type)
    return p_bs, p_skew, iv_k


def _has_gap_overlap(gap_intervals: list[tuple[int, int]], w_start: int, w_end: int) -> bool:
    if not gap_intervals:
        return False
    starts = [lo for lo, _ in gap_intervals]
    idx = bisect.bisect_right(starts, w_end) - 1
    return idx >= 0 and gap_intervals[idx][1] >= w_start


def _has_bad_drift(bad_drifts: list[int], w_start: int, w_end: int) -> bool:
    if not bad_drifts:
        return False
    idx = bisect.bisect_left(bad_drifts, w_start)
    return idx < len(bad_drifts) and bad_drifts[idx] <= w_end


def _mean_or_none(vals: Sequence[float], digits: int = 5) -> float | None:
    finite = [float(v) for v in vals if math.isfinite(float(v))]
    if not finite:
        return None
    return round(sum(finite) / len(finite), digits)


def run_r5_study(
    metadata_db: Path = Path("data/metadata.sqlite"),
    raw_dir: Path = Path("data/raw"),
    cache_dir: Path = Path("research_out/cache"),
    out_dir: Path = Path("research_out"),
    freeze_ts_ns: int = DEFAULT_FREEZE_TS_NS,
    end_ts_ns: int | None = None,
    decision_offset_from_end_s: float = 3600.0,
    min_horizon_seconds: float = 3600.0,
    probe_size_usd: float = 50.0,
    min_net_edge: float = 0.015,
    risk_free_rate: float = 0.0,
) -> dict[str, Any]:
    """Run Track B / Module I (R5): Deribit Digital Option Surface vs Longer-Horizon Polymarket."""
    metadata_db = Path(metadata_db)
    raw_dir = Path(raw_dir)
    cache_dir = Path(cache_dir)
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    effective_end = freeze_ts_ns if end_ts_ns is None else int(end_ts_ns)
    if freeze_ts_ns > DEFAULT_FREEZE_TS_NS or effective_end > freeze_ts_ns:
        raise HoldoutAccessError(
            f"Refused end_ts_ns={effective_end} > freeze_ts_ns={freeze_ts_ns} "
            f"(DEFAULT_FREEZE_TS_NS={DEFAULT_FREEZE_TS_NS}); R5 enforces holdout_unlock=False."
        )

    registry = ExperimentRegistry(out_dir / "experiments.sqlite")
    try:
        hyp_specs = (
            (
                "R5-DIGITAL-BS",
                "R5 Flat Black-Scholes Digital Surface vs Longer-Horizon Polymarket",
                "R5",
                "Compare exact BS digital call/put/range implied prob vs Polymarket executable prices",
                False,
            ),
            (
                "R5-DIGITAL-SKEW",
                "R5 Skew-Adjusted Deribit Smile Digital Surface vs Longer-Horizon Polymarket",
                "R5",
                "Compare interpolated Deribit IV smile + tight call-spread digital prob vs Polymarket",
                False,
            ),
            (
                "R5-DIGITAL-TAKER",
                "R5 Deribit Skew-Adjusted Digital Edge Taker Replay",
                "R5",
                "Execute taker trades when net-of-fee/slippage Deribit skew digital edge >= threshold",
                False,
            ),
        )
        for hid, title, mod, desc, is_p in hyp_specs:
            registry.register_hypothesis(
                hypothesis_id=hid,
                title=title,
                module=mod,
                description=desc,
                is_primary=is_p,
            )

        reader = PointInTimeReader(
            raw_dir=raw_dir,
            metadata_db_path=metadata_db,
            cache_dir=cache_dir,
            registry=registry,
            freeze_ts_ns=freeze_ts_ns,
        )
        df_chain = reader.load_table(
            source="deribit",
            table="deribit_options_chain",
            end_ts_ns=effective_end,
            caller="run_r5",
            holdout_unlock=False,
        )
        df_perp = reader.load_table(
            source="deribit",
            table="deribit_perp_context",
            end_ts_ns=effective_end,
            caller="run_r5",
            holdout_unlock=False,
        )
        meta = reader.load_metadata(
            end_ts_ns=effective_end,
            caller="run_r5",
            holdout_unlock=False,
        )

        candidate_markets: list[tuple[dict[str, Any], dict[str, Any]]] = []
        for m in meta["markets"]:
            spec = parse_range_or_strike_market(m, min_horizon_seconds=min_horizon_seconds)
            if spec is not None:
                candidate_markets.append((m, spec))

        n_req_2pp = required_sample_size_binary(0.02)
        git_commit = get_git_commit()

        if df_chain.height == 0 or not candidate_markets:
            missing_parts: list[str] = []
            if df_chain.height == 0:
                missing_parts.append("deribit_options_chain")
            if not candidate_markets:
                missing_parts.append("longer_horizon_or_range_markets")
            summary: dict[str, Any] = {
                "status": "no_deribit_or_range_markets",
                "reason": "missing:" + ",".join(missing_parts),
                "generated_utc": dt.datetime.now(dt.UTC).isoformat(),
                "git_commit": git_commit,
                "freeze_ts_ns": freeze_ts_ns,
                "effective_end_ts_ns": effective_end,
                "holdout_unlock": False,
                "n_deribit_chain_rows": int(df_chain.height),
                "n_deribit_perp_rows": int(df_perp.height),
                "n_range_markets": len(candidate_markets),
                "n_evaluated": 0,
                "n_eff": 0,
                "n_req_2pp": n_req_2pp,
                "n_more_needed": n_req_2pp,
                "is_underpowered": True,
                "power_label": POWER_LABEL_UNDERPOWERED,
                "promotion_eligible": False,
                "global_trials": registry.get_trial_count(),
                "comparisons": [],
            }
            (out_dir / "r5_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
            return summary

        chain_rows_by_curr: dict[str, list[dict[str, Any]]] = {}
        for row in df_chain.to_dicts():
            c = str(row.get("currency") or "").upper()
            if c:
                chain_rows_by_curr.setdefault(c, []).append(row)

        perp_by_curr: dict[str, tuple[list[dict[str, Any]], list[int]]] = {}
        if df_perp.height > 0:
            for row in df_perp.to_dicts():
                c = str(row.get("currency") or "").upper()
                if c:
                    perp_by_curr.setdefault(c, ([], []))[0].append(row)
            for c, (rows, _) in perp_by_curr.items():
                rows.sort(key=lambda r: int(r["recv_ts_ns"]))
                perp_by_curr[c] = (rows, [int(r["recv_ts_ns"]) for r in rows])

        known_slugs = sorted({str(m["slug"]) for m, _ in candidate_markets})
        slug_filter = pl.col("market_slug").is_in(known_slugs)
        df_poly_snaps = reader.load_table(
            source="polymarket",
            table="polymarket_book_snapshots",
            end_ts_ns=effective_end,
            caller="run_r5",
            holdout_unlock=False,
            filter_expr=slug_filter,
        )
        df_poly_deltas = reader.load_table(
            source="polymarket",
            table="polymarket_book_deltas",
            end_ts_ns=effective_end,
            caller="run_r5",
            holdout_unlock=False,
            filter_expr=slug_filter,
        )

        snaps_by_slug: dict[str, dict[str, list[dict[str, Any]]]] = {}
        if df_poly_snaps.height > 0:
            for key, sub in df_poly_snaps.partition_by(
                ["market_slug", "outcome"], as_dict=True, maintain_order=True
            ).items():
                snaps_by_slug.setdefault(str(key[0]), {})[str(key[1])] = sub.to_dicts()

        deltas_by_slug: dict[str, dict[str, list[dict[str, Any]]]] = {}
        if df_poly_deltas.height > 0:
            for key, sub in df_poly_deltas.partition_by(
                ["market_slug", "outcome"], as_dict=True, maintain_order=True
            ).items():
                deltas_by_slug.setdefault(str(key[0]), {})[str(key[1])] = sub.to_dicts()

        fee_engine = TimeVersionedFeeEngine.from_sqlite(metadata_db, end_ts_ns=effective_end)
        gap_intervals = PointInTimeReader._extract_severe_gap_intervals(meta["gaps"])
        bad_drifts = sorted(
            int(d["ts_ns"])
            for d in meta["clock_drift"]
            if d.get("ts_ns") is not None
            and d.get("offset_ms") is not None
            and math.isfinite(float(d["offset_ms"]))
            and abs(float(d["offset_ms"])) > 100.0
        )

        comparisons: list[dict[str, Any]] = []
        excluded_markets: list[dict[str, Any]] = []
        exclusion_counts: dict[str, int] = {}

        bs_probs_resolved: list[float] = []
        skew_probs_resolved: list[float] = []
        mkt_probs_resolved: list[float] = []
        outcomes_resolved: list[int] = []
        clusters_resolved: list[str] = []
        decisions: list[dict[str, Any]] = []
        eval_slugs: list[str] = []
        eval_clusters: set[str] = set()

        cfg_hash = stable_hash(
            {
                "decision_offset_from_end_s": decision_offset_from_end_s,
                "min_horizon_seconds": min_horizon_seconds,
                "probe_size_usd": probe_size_usd,
                "min_net_edge": min_net_edge,
                "risk_free_rate": risk_free_rate,
            }
        )

        for m, spec in candidate_markets:
            slug = str(m["slug"])
            w_start = int(m["start_ts_ns"])
            w_end = int(m["end_ts_ns"])
            off_ns = int(decision_offset_from_end_s * 1_000_000_000)
            dec_ts = (w_end - off_ns) if (w_end - off_ns) > w_start else (w_start + (w_end - w_start) // 2)
            dec_ts = min(dec_ts, effective_end)
            dec_dt = dt.datetime.fromtimestamp(dec_ts // 1_000_000_000, tz=dt.UTC)

            excl_reasons: list[str] = []
            if _has_gap_overlap(gap_intervals, w_start, w_end):
                excl_reasons.append("feed_gap_gt_5s")
            if _has_bad_drift(bad_drifts, w_start, w_end):
                excl_reasons.append("clock_drift_gt_100ms")

            pos_out = spec["positive_outcome"]
            neg_out = spec["negative_outcome"]
            s_snaps = snaps_by_slug.get(slug, {})
            s_deltas = deltas_by_slug.get(slug, {})
            pos_snaps = s_snaps.get(pos_out, [])
            pos_deltas = s_deltas.get(pos_out, [])
            pos_book = reconstruct_book_asof(
                snaps=pos_snaps,
                snap_ts=[int(r["recv_ts_ns"]) for r in pos_snaps],
                deltas=pos_deltas,
                delta_ts=[int(r["recv_ts_ns"]) for r in pos_deltas],
                target_ts_ns=dec_ts,
            )
            if not pos_book.synced or pos_book.best_bid is None or pos_book.best_ask is None:
                excl_reasons.append("unsynced_or_missing_book")

            asset = spec["asset"]
            perp_rows, perp_ts = perp_by_curr.get(asset, ([], []))
            perp_row = find_asof_row(perp_rows, perp_ts, dec_ts) if perp_rows else None
            fallback_spot = (
                float(perp_row["index_price"])
                if perp_row and perp_row.get("index_price") is not None
                else (
                    float(perp_row["mark_price"])
                    if perp_row and perp_row.get("mark_price") is not None
                    else None
                )
            )
            surface = DeribitVolSurface.from_chain_rows(
                chain_rows_by_curr.get(asset, []),
                currency=asset,
                asof_ts_ns=dec_ts,
                fallback_spot=fallback_spot,
                iv_in_percent=True,
            )
            if surface is None:
                excl_reasons.append("no_deribit_surface_asof")

            if excl_reasons:
                for rsn in excl_reasons:
                    exclusion_counts[rsn] = exclusion_counts.get(rsn, 0) + 1
                excluded_markets.append({"slug": slug, "reasons": excl_reasons})
                continue

            assert surface is not None
            t_years = max(0.0, (w_end - dec_ts) / (SECONDS_PER_YEAR * 1e9))
            w_end_ms = w_end // 1_000_000
            p_bs, p_skew, iv_used = _evaluate_market_spec_probs(
                surface=surface,
                spec=spec,
                expiry_ts_ms=w_end_ms,
                T_years=t_years,
                r=risk_free_rate,
            )

            sched = fee_engine.get_schedule_asof(dec_ts)
            tick_size = float(m.get("tick_size") or 0.01)
            min_order_size = float(m.get("min_order_size") or 5.0)
            mid_yes = float(pos_book.mid_price or 0.5)
            best_bid = float(pos_book.best_bid or mid_yes)
            best_ask = float(pos_book.best_ask or mid_yes)

            fill_buy = walk_book_taker(
                book=pos_book,
                side="BUY",
                size_usd=probe_size_usd,
                tick_size=tick_size,
                min_order_size=min_order_size,
                fee_schedule=sched,
            )
            fill_sell = walk_book_taker(
                book=pos_book,
                side="SELL",
                size_usd=probe_size_usd,
                tick_size=tick_size,
                min_order_size=min_order_size,
                fee_schedule=sched,
            )

            exec_ask = fill_buy.avg_fill_price if fill_buy.filled else best_ask
            exec_bid = fill_sell.avg_fill_price if fill_sell.filled else best_bid
            fee_buy_pp = (
                (fill_buy.fee_usd / fill_buy.filled_shares)
                if (fill_buy.filled and fill_buy.filled_shares > 0.0)
                else TimeVersionedFeeEngine.compute_fee_usd(
                    shares=1.0, price=exec_ask, is_maker=False, schedule=sched
                )
            )
            fee_sell_pp = (
                (fill_sell.fee_usd / fill_sell.filled_shares)
                if (fill_sell.filled and fill_sell.filled_shares > 0.0)
                else TimeVersionedFeeEngine.compute_fee_usd(
                    shares=1.0, price=exec_bid, is_maker=False, schedule=sched
                )
            )

            net_gap_buy = (p_skew - exec_ask - fee_buy_pp) if fill_buy.filled else (p_skew - best_ask - fee_buy_pp)
            net_gap_sell = (exec_bid - fee_sell_pp - p_skew) if fill_sell.filled else (best_bid - fee_sell_pp - p_skew)

            cap_1pct_buy_usd = compute_slippage_capacity_usd(
                book=pos_book, side="BUY", tick_size=tick_size, max_slippage_pp=0.01
            )
            cap_1pct_sell_usd = compute_slippage_capacity_usd(
                book=pos_book, side="SELL", tick_size=tick_size, max_slippage_pp=0.01
            )
            cap_1pct_rel_buy_usd = compute_slippage_capacity_usd(
                book=pos_book, side="BUY", tick_size=tick_size, max_slippage_pp=0.01, relative=True
            )
            cap_1pct_rel_sell_usd = compute_slippage_capacity_usd(
                book=pos_book, side="SELL", tick_size=tick_size, max_slippage_pp=0.01, relative=True
            )

            win_out = m.get("winning_outcome")
            has_outcome = win_out in (pos_out, neg_out)
            y_pos = 1 if win_out == pos_out else 0
            cluster_id = f"{asset}:{w_end_ms}"
            eval_slugs.append(slug)
            eval_clusters.add(cluster_id)

            if has_outcome:
                bs_probs_resolved.append(p_bs)
                skew_probs_resolved.append(p_skew)
                mkt_probs_resolved.append(mid_yes)
                outcomes_resolved.append(y_pos)
                clusters_resolved.append(cluster_id)

            # Evaluate executable taker trade on best net-of-fee/slippage side
            chosen_side = "BUY" if net_gap_buy >= net_gap_sell else "SELL"
            chosen_fill = fill_buy if chosen_side == "BUY" else fill_sell
            chosen_net_edge = net_gap_buy if chosen_side == "BUY" else net_gap_sell
            if chosen_net_edge >= min_net_edge and chosen_fill.filled and has_outcome:
                pnl_usd = settle_binary_position(
                    outcome_bought=pos_out,
                    side=chosen_side,
                    filled_shares=chosen_fill.filled_shares,
                    filled_usd=chosen_fill.filled_usd,
                    fee_usd=chosen_fill.fee_usd,
                    winning_outcome=str(win_out),
                )
                decisions.append(
                    {
                        "market_slug": slug,
                        "decision_ts_ns": dec_ts,
                        "model_prob": p_skew,
                        "market_price": mid_yes,
                        "edge": chosen_net_edge,
                        "decision": "TRADE",
                        "skip_reason": None,
                        "side": chosen_side,
                        "outcome": pos_out,
                        "filled_usd": chosen_fill.filled_usd,
                        "avg_fill_price": chosen_fill.avg_fill_price,
                        "fee_usd": chosen_fill.fee_usd,
                        "slippage_pp": chosen_fill.slippage_pp,
                        "realized_outcome": str(win_out),
                        "pnl_usd": pnl_usd,
                        "latency_cost_usd": 0.0,
                        "git_commit": git_commit,
                        "config_hash": cfg_hash,
                        "model_version": "r5_deribit_skew:1.0",
                        "features": {
                            "p_bs": round(p_bs, 6),
                            "p_skew": round(p_skew, 6),
                            "iv_used": round(iv_used, 6),
                            "spot_price": round(surface.spot_price, 4),
                            "T_years": round(t_years, 8),
                        },
                        "utc_hour": dec_dt.hour,
                        "realized_vol": iv_used / math.sqrt(SECONDS_PER_YEAR),
                    }
                )
            else:
                skip_reason = (
                    "unresolved_at_cutoff"
                    if not has_outcome
                    else ("unfilled" if not chosen_fill.filled else "net_edge_below_threshold")
                )
                decisions.append(
                    {
                        "market_slug": slug,
                        "decision_ts_ns": dec_ts,
                        "model_prob": p_skew,
                        "market_price": mid_yes,
                        "edge": chosen_net_edge,
                        "decision": "SKIP",
                        "skip_reason": skip_reason,
                        "side": chosen_side,
                        "outcome": pos_out,
                        "filled_usd": 0.0,
                        "avg_fill_price": None,
                        "fee_usd": 0.0,
                        "slippage_pp": 0.0,
                        "realized_outcome": win_out,
                        "pnl_usd": 0.0,
                        "latency_cost_usd": 0.0,
                        "git_commit": git_commit,
                        "config_hash": cfg_hash,
                        "model_version": "r5_deribit_skew:1.0",
                        "features": {
                            "p_bs": round(p_bs, 6),
                            "p_skew": round(p_skew, 6),
                            "iv_used": round(iv_used, 6),
                        },
                        "utc_hour": dec_dt.hour,
                        "realized_vol": iv_used / math.sqrt(SECONDS_PER_YEAR),
                    }
                )

            comparisons.append(
                {
                    "slug": slug,
                    "asset": asset,
                    "kind": spec["kind"],
                    "strike_low": spec["strike_low"],
                    "strike_high": spec["strike_high"],
                    "decision_ts_ns": dec_ts,
                    "T_years": round(t_years, 6),
                    "deribit_spot": round(surface.spot_price, 2),
                    "deribit_iv": round(iv_used, 5),
                    "p_digital_bs": round(p_bs, 5),
                    "p_digital_skew": round(p_skew, 5),
                    "skew_adj_pp": round(p_skew - p_bs, 5),
                    "poly_best_bid": round(best_bid, 4),
                    "poly_best_ask": round(best_ask, 4),
                    "poly_mid": round(mid_yes, 4),
                    "exec_ask_price": round(exec_ask, 5),
                    "exec_bid_price": round(exec_bid, 5),
                    "buy_slippage_pp": round(fill_buy.slippage_pp, 5),
                    "sell_slippage_pp": round(fill_sell.slippage_pp, 5),
                    "buy_fee_pp": round(fee_buy_pp, 5),
                    "sell_fee_pp": round(fee_sell_pp, 5),
                    "raw_gap_bs_pp": round(p_bs - mid_yes, 5),
                    "raw_gap_skew_pp": round(p_skew - mid_yes, 5),
                    "net_gap_buy_pp": round(net_gap_buy, 5),
                    "net_gap_sell_pp": round(net_gap_sell, 5),
                    "best_net_gap_pp": round(chosen_net_edge, 5),
                    "capacity_1pct_buy_usd": cap_1pct_buy_usd,
                    "capacity_1pct_sell_usd": cap_1pct_sell_usd,
                    "capacity_1pct_rel_buy_usd": cap_1pct_rel_buy_usd,
                    "capacity_1pct_rel_sell_usd": cap_1pct_rel_sell_usd,
                    "winning_outcome": win_out,
                }
            )

        n_evaluated = len(comparisons)
        n_eff = len(set(eval_slugs))
        n_expiry_clusters = len(eval_clusters)
        is_underpowered = n_eff < n_req_2pp
        power_label = POWER_LABEL_UNDERPOWERED if is_underpowered else POWER_LABEL_POWERED
        data_hash = stable_hash(eval_slugs)

        # Record R5-DIGITAL-BS and R5-DIGITAL-SKEW forecast comparisons & R5-DIGITAL-TAKER simulation
        brier_bs = brier_score(bs_probs_resolved, outcomes_resolved) if outcomes_resolved else float("nan")
        brier_skew = brier_score(skew_probs_resolved, outcomes_resolved) if outcomes_resolved else float("nan")
        brier_mkt = brier_score(mkt_probs_resolved, outcomes_resolved) if outcomes_resolved else float("nan")
        ll_bs = log_loss(bs_probs_resolved, outcomes_resolved) if outcomes_resolved else float("nan")
        ll_skew = log_loss(skew_probs_resolved, outcomes_resolved) if outcomes_resolved else float("nan")
        ll_mkt = log_loss(mkt_probs_resolved, outcomes_resolved) if outcomes_resolved else float("nan")

        dm_bs_vs_mkt = (
            diebold_mariano_clustered(
                (np.asarray(bs_probs_resolved) - np.asarray(outcomes_resolved)) ** 2,
                (np.asarray(mkt_probs_resolved) - np.asarray(outcomes_resolved)) ** 2,
                cluster_ids=clusters_resolved,
            )
            if outcomes_resolved
            else {"dm_stat": 0.0, "p_value": 1.0, "mean_diff": 0.0}
        )
        dm_skew_vs_mkt = (
            diebold_mariano_clustered(
                (np.asarray(skew_probs_resolved) - np.asarray(outcomes_resolved)) ** 2,
                (np.asarray(mkt_probs_resolved) - np.asarray(outcomes_resolved)) ** 2,
                cluster_ids=clusters_resolved,
            )
            if outcomes_resolved
            else {"dm_stat": 0.0, "p_value": 1.0, "mean_diff": 0.0}
        )

        # Trial 1: Flat BS forecast evaluation
        t_bs = registry.increment_trial_counter()
        bs_metrics = {
            "n_markets_total": len(candidate_markets),
            "n_markets_excluded": len(excluded_markets),
            "n_trades": 0,
            "n_eff": n_eff,
            "n_req_2pp": n_req_2pp,
            "is_underpowered": is_underpowered,
            "power_label": power_label,
            "brier_model": round(brier_bs, 5) if math.isfinite(brier_bs) else None,
            "brier_market": round(brier_mkt, 5) if math.isfinite(brier_mkt) else None,
            "logloss_model": round(ll_bs, 5) if math.isfinite(ll_bs) else None,
            "logloss_market": round(ll_mkt, 5) if math.isfinite(ll_mkt) else None,
            "dm_brier": dm_bs_vs_mkt,
        }
        registry.record_experiment(
            experiment_id=f"R5-DIGITAL-BS-t{t_bs:04d}-{cfg_hash[:6]}",
            hypothesis_id="R5-DIGITAL-BS",
            trial_number=t_bs,
            git_commit=git_commit,
            config_hash=cfg_hash,
            data_window_hash=data_hash,
            status="completed",
            metrics=bs_metrics,
        )

        # Trial 2: Skew-adjusted smile forecast evaluation
        t_skew = registry.increment_trial_counter()
        skew_metrics = {
            "n_markets_total": len(candidate_markets),
            "n_markets_excluded": len(excluded_markets),
            "n_trades": 0,
            "n_eff": n_eff,
            "n_req_2pp": n_req_2pp,
            "is_underpowered": is_underpowered,
            "power_label": power_label,
            "brier_model": round(brier_skew, 5) if math.isfinite(brier_skew) else None,
            "brier_market": round(brier_mkt, 5) if math.isfinite(brier_mkt) else None,
            "logloss_model": round(ll_skew, 5) if math.isfinite(ll_skew) else None,
            "logloss_market": round(ll_mkt, 5) if math.isfinite(ll_mkt) else None,
            "dm_brier": dm_skew_vs_mkt,
        }
        registry.record_experiment(
            experiment_id=f"R5-DIGITAL-SKEW-t{t_skew:04d}-{cfg_hash[:6]}",
            hypothesis_id="R5-DIGITAL-SKEW",
            trial_number=t_skew,
            git_commit=git_commit,
            config_hash=cfg_hash,
            data_window_hash=data_hash,
            status="completed",
            metrics=skew_metrics,
        )

        # Trial 3: Executable taker replay on skew-adjusted digital edge
        t_taker = registry.increment_trial_counter()
        taker_exp_id = f"R5-DIGITAL-TAKER-t{t_taker:04d}-{cfg_hash[:6]}"
        taker_metrics = summarize_simulation(
            decisions=decisions,
            forecast_probs=skew_probs_resolved,
            market_probs=mkt_probs_resolved,
            outcomes_y=outcomes_resolved,
            n_markets_total=len(candidate_markets),
            n_markets_excluded=len(excluded_markets),
            global_trials=t_taker,
            cluster_ids=clusters_resolved or None,
        )
        # Ensure N_eff reflects total evaluated markets (not only traded subset if trades=0)
        taker_metrics["n_eff_evaluated"] = n_eff
        taker_metrics["n_expiry_clusters"] = n_expiry_clusters
        taker_metrics["regime_slices"] = stratify_amendment1_regimes(decisions)
        registry.record_experiment(
            experiment_id=taker_exp_id,
            hypothesis_id="R5-DIGITAL-TAKER",
            trial_number=t_taker,
            git_commit=git_commit,
            config_hash=cfg_hash,
            data_window_hash=data_hash,
            status="completed",
            metrics=taker_metrics,
        )
        registry.record_decisions(taker_exp_id, decisions)

        cap_buy_vals = [float(c["capacity_1pct_buy_usd"]) for c in comparisons]
        cap_sell_vals = [float(c["capacity_1pct_sell_usd"]) for c in comparisons]
        net_best_vals = [float(c["best_net_gap_pp"]) for c in comparisons]
        raw_skew_vals = [abs(float(c["raw_gap_skew_pp"])) for c in comparisons]

        summary = {
            "status": "completed",
            "generated_utc": dt.datetime.now(dt.UTC).isoformat(),
            "git_commit": git_commit,
            "freeze_ts_ns": freeze_ts_ns,
            "effective_end_ts_ns": effective_end,
            "holdout_unlock": False,
            "decision_offset_from_end_s": decision_offset_from_end_s,
            "min_horizon_seconds": min_horizon_seconds,
            "probe_size_usd": probe_size_usd,
            "min_net_edge": min_net_edge,
            "n_deribit_chain_rows": int(df_chain.height),
            "n_deribit_perp_rows": int(df_perp.height),
            "n_range_markets": len(candidate_markets),
            "n_evaluated": n_evaluated,
            "n_excluded": len(excluded_markets),
            "exclusion_counts": exclusion_counts,
            "n_resolved": len(outcomes_resolved),
            "n_eff": n_eff,
            "n_expiry_clusters": n_expiry_clusters,
            "n_req_2pp": n_req_2pp,
            "n_more_needed": max(0, n_req_2pp - n_eff),
            "is_underpowered": is_underpowered,
            "power_label": power_label,
            "promotion_eligible": bool((not is_underpowered) and taker_metrics.get("promotion_eligible", False)),
            "global_trials": registry.get_trial_count(),
            "mean_abs_raw_gap_skew_pp": _mean_or_none(raw_skew_vals),
            "mean_best_net_gap_pp": _mean_or_none(net_best_vals),
            "mean_capacity_1pct_buy_usd": _mean_or_none(cap_buy_vals, 2),
            "mean_capacity_1pct_sell_usd": _mean_or_none(cap_sell_vals, 2),
            "total_capacity_1pct_buy_usd": round(sum(cap_buy_vals), 2),
            "total_capacity_1pct_sell_usd": round(sum(cap_sell_vals), 2),
            "forecast_metrics": {
                "flat_bs": bs_metrics,
                "skew_adjusted": skew_metrics,
            },
            "taker_simulation": taker_metrics,
            "comparisons": comparisons,
            "excluded_markets": excluded_markets,
        }
        (out_dir / "r5_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
        return summary
    finally:
        registry.close()


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for Track B / R5 Digital Option Surface vs Polymarket study."""
    parser = argparse.ArgumentParser(
        description="Run Track B (R5) Deribit Digital Option Surface vs Longer-Horizon Polymarket study."
    )
    parser.add_argument("--metadata-db", type=Path, default=Path("data/metadata.sqlite"))
    parser.add_argument("--raw-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--cache-dir", type=Path, default=Path("research_out/cache"))
    parser.add_argument("--out-dir", type=Path, default=Path("research_out"))
    parser.add_argument("--freeze-ts-ns", type=int, default=DEFAULT_FREEZE_TS_NS)
    parser.add_argument("--end-ts-ns", type=int, default=None)
    parser.add_argument("--decision-offset-s", type=float, default=3600.0)
    parser.add_argument("--min-horizon-s", type=float, default=3600.0)
    parser.add_argument("--probe-size-usd", type=float, default=50.0)
    parser.add_argument("--min-net-edge", type=float, default=0.015)
    parser.add_argument("--risk-free-rate", type=float, default=0.0)
    args = parser.parse_args(list(argv) if argv is not None else None)

    summary = run_r5_study(
        metadata_db=args.metadata_db,
        raw_dir=args.raw_dir,
        cache_dir=args.cache_dir,
        out_dir=args.out_dir,
        freeze_ts_ns=args.freeze_ts_ns,
        end_ts_ns=args.end_ts_ns,
        decision_offset_from_end_s=args.decision_offset_s,
        min_horizon_seconds=args.min_horizon_s,
        probe_size_usd=args.probe_size_usd,
        min_net_edge=args.min_net_edge,
        risk_free_rate=args.risk_free_rate,
    )
    print(json.dumps(summary, indent=2))
    return 0


__all__ = [
    "LONGER_HORIZON_TIMEFRAMES",
    "POWER_LABEL_POWERED",
    "POWER_LABEL_UNDERPOWERED",
    "SECONDS_PER_YEAR",
    "DeribitVolSurface",
    "IvSmileSlice",
    "bs_call_price",
    "bs_put_price",
    "compute_slippage_capacity_usd",
    "digital_prob_bs",
    "digital_prob_skew",
    "main",
    "parse_range_or_strike_market",
    "run_r5_study",
]

if __name__ == "__main__":
    raise SystemExit(main())
