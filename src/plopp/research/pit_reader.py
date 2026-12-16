"""Point-in-time read-only data access layer with forward holdout enforcement."""

from __future__ import annotations

import bisect
import datetime as dt
import re
import sqlite3
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl

from plopp.research.registry import ExperimentRegistry
from plopp.research.strategy import OrderBookView

# Amendment 2 freeze cutoff: 2026-12-16T21:00:00Z
DEFAULT_FREEZE_TS_NS = 1797454800_000_000_000

_PART_TS_RE = re.compile(r"part-(\d{8}T\d{6}Z)-")


_UNIX_EPOCH = dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc)
_NO_FRAMES_RE = re.compile(r"no frames for ([0-9]+(?:\.[0-9]+)?)s")


class HoldoutAccessError(PermissionError):
    """Raised when attempting to read forward-holdout data without explicit unlock."""


class HoldoutConsumedError(PermissionError):
    """Raised when attempting to re-read a holdout dataset already consumed for final evaluation."""


def _dt_to_epoch_ns(d: dt.datetime) -> int:
    """Convert timezone-aware/naive UTC datetime to exact integer epoch nanoseconds without float64 loss."""
    d_utc = d.astimezone(dt.timezone.utc) if d.tzinfo else d.replace(tzinfo=dt.timezone.utc)
    delta = d_utc - _UNIX_EPOCH
    return (
        delta.days * 86_400_000_000_000
        + delta.seconds * 1_000_000_000
        + delta.microseconds * 1_000
    )


def _parse_iso_ns(val: str | None) -> int | None:
    if not val:
        return None
    s = val.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        return _dt_to_epoch_ns(dt.datetime.fromisoformat(s))
    except ValueError:
        return None


def _part_file_ts_ns(path: Path) -> int | None:
    m = _PART_TS_RE.search(path.name)
    if not m:
        return None
    try:
        parsed = dt.datetime.strptime(m.group(1), "%Y%m%dT%H%M%SZ").replace(tzinfo=dt.timezone.utc)
        return _dt_to_epoch_ns(parsed)
    except ValueError:
        return None


def extract_pit_features_asof(
    *,
    decision_ts_ns: int,
    spot_rows: list[dict[str, Any]],
    poly_up_books: list[dict[str, Any]],
    poly_trades: list[dict[str, Any]],
    binance_trades: list[dict[str, Any]],
    ewma_alpha: float = 0.06,
) -> dict[str, Any]:
    """Pure point-in-time feature extraction using STRICTLY rows with recv_ts_ns <= decision_ts_ns.

    Designed so shuffling or mutating any row with recv_ts_ns > decision_ts_ns produces
    bit-for-bit identical output (verified by unit test).
    """
    valid_spots = sorted(
        (r for r in spot_rows if int(r["recv_ts_ns"]) <= decision_ts_ns),
        key=lambda r: int(r["recv_ts_ns"]),
    )
    valid_books = sorted(
        (r for r in poly_up_books if int(r["recv_ts_ns"]) <= decision_ts_ns),
        key=lambda r: int(r["recv_ts_ns"]),
    )
    valid_pt = [r for r in poly_trades if int(r["recv_ts_ns"]) <= decision_ts_ns]
    valid_bt = [r for r in binance_trades if int(r["recv_ts_ns"]) <= decision_ts_ns]

    spot_price = float(valid_spots[-1]["mid_price"]) if valid_spots else None
    spot_ts = int(valid_spots[-1]["recv_ts_ns"]) if valid_spots else 0

    # Realized vol per sqrt(sec) via EWMA (exponentially weighted squared log returns per sqrt(dt))
    spot_window = valid_spots[-60:]
    log_rets: list[float] = []
    for a, b in zip(spot_window, spot_window[1:]):
        pa, pb = a.get("mid_price"), b.get("mid_price")
        dt_s = (int(b["recv_ts_ns"]) - int(a["recv_ts_ns"])) / 1e9
        if pa and pb and pa > 0 and pb > 0 and dt_s > 0.1:
            import math
            log_rets.append(math.log(pb / pa) / math.sqrt(dt_s))

    if len(log_rets) >= 3:
        decay = 1.0 - max(0.001, min(0.5, ewma_alpha))
        n_r = len(log_rets)
        weights = [decay ** (n_r - 1 - i) for i in range(n_r)]
        w_sum = sum(weights)
        var_ewma = sum(w * (r * r) for w, r in zip(weights, log_rets)) / max(1e-12, w_sum)
        vol_per_sqrt_s = max(1e-6, var_ewma ** 0.5)
    else:
        vol_per_sqrt_s = 0.00025  # ~0.025% / sqrt(s) (~1.5% / hour) fallback

    # Short-horizon vs long-horizon vol ratio (jump / vol-of-vol proxy)
    if len(log_rets) >= 10:
        short_v = (sum(x * x for x in log_rets[-5:]) / 5.0) ** 0.5
        long_v = max(1e-7, (sum(x * x for x in log_rets) / len(log_rets)) ** 0.5)
        vol_ratio = short_v / long_v
    else:
        vol_ratio = 1.0

    # Lead-lag 5s spot return
    ret_5s = 0.0
    if spot_price and valid_spots:
        t5 = decision_ts_ns - 5_000_000_000
        older = [r for r in valid_spots if int(r["recv_ts_ns"]) <= t5]
        if older and older[-1].get("mid_price"):
            p0 = float(older[-1]["mid_price"])
            if p0 > 0:
                ret_5s = (spot_price - p0) / p0

    # Polymarket L2 book imbalance at decision time
    ob_imbalance = 0.0
    if valid_books:
        lb = valid_books[-1]
        bids = lb.get("bids") or []
        asks = lb.get("asks") or []
        b_vol = sum(float(x["size"]) for x in bids[:5])
        a_vol = sum(float(x["size"]) for x in asks[:5])
        if (b_vol + a_vol) > 0:
            ob_imbalance = (b_vol - a_vol) / (b_vol + a_vol)

    # Trade-flow imbalance over last 30s (Binance + Polymarket)
    t30 = decision_ts_ns - 30_000_000_000
    bt_buy = sum(float(r["quantity"]) for r in valid_bt if int(r["recv_ts_ns"]) >= t30 and not r.get("is_buyer_maker"))
    bt_sell = sum(float(r["quantity"]) for r in valid_bt if int(r["recv_ts_ns"]) >= t30 and r.get("is_buyer_maker"))
    trade_flow_imb = (bt_buy - bt_sell) / (bt_buy + bt_sell) if (bt_buy + bt_sell) > 0 else 0.0

    pt_buy = sum(float(r["size"]) for r in valid_pt if int(r["recv_ts_ns"]) >= t30 and str(r.get("side", "")).upper() == "BUY")
    pt_sell = sum(float(r["size"]) for r in valid_pt if int(r["recv_ts_ns"]) >= t30 and str(r.get("side", "")).upper() == "SELL")
    poly_flow_imb = (pt_buy - pt_sell) / (pt_buy + pt_sell) if (pt_buy + pt_sell) > 0 else 0.0

    return {
        "spot_price": spot_price,
        "spot_recv_ts_ns": spot_ts,
        "vol_per_sqrt_s": vol_per_sqrt_s,
        "vol_ratio": vol_ratio,
        "ret_5s": ret_5s,
        "ob_imbalance": ob_imbalance,
        "trade_flow_imb": trade_flow_imb,
        "poly_flow_imb": poly_flow_imb,
    }


@dataclass(slots=True)
class ExclusionReport:
    included_markets: list[dict[str, Any]]
    excluded_markets: list[dict[str, Any]]
    counts_by_reason: dict[str, int]


class PointInTimeReader:
    """Read-only point-in-time data access layer with physical forward-holdout guard."""

    def __init__(
        self,
        *,
        raw_dir: Path = Path("data/raw"),
        metadata_db_path: Path = Path("data/metadata.sqlite"),
        cache_dir: Path = Path("research_out/cache"),
        registry: ExperimentRegistry | None = None,
        freeze_ts_ns: int = DEFAULT_FREEZE_TS_NS,
        dataset_key: str = "forward_holdout_v1.2",
    ) -> None:
        self.raw_dir = raw_dir
        self.metadata_db_path = metadata_db_path
        self.cache_dir = cache_dir
        self.registry = registry
        self.freeze_ts_ns = freeze_ts_ns
        self.dataset_key = dataset_key

    def _guard_access(
        self,
        *,
        caller: str,
        start_ts_ns: int | None,
        end_ts_ns: int | None,
        holdout_unlock: bool,
        unlock_reason: str,
    ) -> int:
        effective_end = end_ts_ns if end_ts_ns is not None else self.freeze_ts_ns
        wants_holdout = effective_end > self.freeze_ts_ns

        if wants_holdout:
            if self.registry is None:
                raise HoldoutAccessError(
                    "Refused access to forward holdout without an ExperimentRegistry "
                    "(required to enforce one-time unlock and data-access audit logging)."
                )
            if self.registry.is_holdout_consumed(self.dataset_key):
                self.registry.log_data_access(
                    caller=caller,
                    start_ts_ns=start_ts_ns,
                    end_ts_ns=effective_end,
                    freeze_ts_ns=self.freeze_ts_ns,
                    holdout_requested=True,
                    allowed=False,
                    reason="holdout_already_consumed",
                )
                raise HoldoutConsumedError(
                    f"Forward holdout '{self.dataset_key}' was already consumed for final evaluation."
                )

            if not holdout_unlock:
                if self.registry:
                    self.registry.log_data_access(
                        caller=caller,
                        start_ts_ns=start_ts_ns,
                        end_ts_ns=effective_end,
                        freeze_ts_ns=self.freeze_ts_ns,
                        holdout_requested=True,
                        allowed=False,
                        reason="missing_holdout_unlock_flag",
                    )
                raise HoldoutAccessError(
                    f"Refused access to data after freeze cutoff {self.freeze_ts_ns}. "
                    "Pass holdout_unlock=True with a documented reason for one-time final evaluation."
                )

            if self.registry:
                self.registry.mark_holdout_consumed(
                    self.dataset_key, self.freeze_ts_ns, unlock_reason or "one_time_final_eval"
                )
                self.registry.log_data_access(
                    caller=caller,
                    start_ts_ns=start_ts_ns,
                    end_ts_ns=effective_end,
                    freeze_ts_ns=self.freeze_ts_ns,
                    holdout_requested=True,
                    allowed=True,
                    reason=f"unlocked_once:{unlock_reason}",
                )
        else:
            if self.registry:
                self.registry.log_data_access(
                    caller=caller,
                    start_ts_ns=start_ts_ns,
                    end_ts_ns=effective_end,
                    freeze_ts_ns=self.freeze_ts_ns,
                    holdout_requested=False,
                    allowed=True,
                    reason="discovery_ok",
                )
        return effective_end

    def load_table(
        self,
        *,
        source: str,
        table: str,
        start_ts_ns: int | None = None,
        end_ts_ns: int | None = None,
        caller: str = "research",
        holdout_unlock: bool = False,
        unlock_reason: str = "",
        use_cache: bool = True,
    ) -> pl.DataFrame:
        """Load rows strictly within [start_ts_ns, effective_end] by local recv_ts_ns."""
        effective_end = self._guard_access(
            caller=f"{caller}:{source}.{table}",
            start_ts_ns=start_ts_ns,
            end_ts_ns=end_ts_ns,
            holdout_unlock=holdout_unlock,
            unlock_reason=unlock_reason,
        )

        # Read-only discovery cache for frozen window (never modifies data/raw/)
        cache_file = self.cache_dir / f"{source}__{table}__le_{self.freeze_ts_ns}.parquet"
        if use_cache and effective_end <= self.freeze_ts_ns and cache_file.exists():
            lf = pl.scan_parquet(str(cache_file))
        else:
            table_dir = self.raw_dir / f"source={source}" / f"table={table}"
            if not table_dir.exists():
                return pl.DataFrame()
            files = sorted(table_dir.rglob("*.parquet"))
            if not files:
                return pl.DataFrame()

            # Pre-filter part files by UTC flush timestamp with a generous 1h margin
            # so buffered rows written slightly past cutoff are never accidentally skipped.
            margin_ns = 3_600_000_000_000
            selected: list[str] = []
            for f in files:
                fts = _part_file_ts_ns(f)
                if fts is not None:
                    if start_ts_ns is not None and fts < (start_ts_ns - margin_ns):
                        continue
                    if fts > (effective_end + margin_ns):
                        continue
                selected.append(str(f))
            if not selected:
                return pl.DataFrame()

            # Build full discovery cache once when loading the whole discovery window
            if use_cache and start_ts_ns is None and effective_end == self.freeze_ts_ns:
                self.cache_dir.mkdir(parents=True, exist_ok=True)
                df_full = (
                    pl.scan_parquet(selected)
                    .filter(pl.col("recv_ts_ns") <= effective_end)
                    .sort("recv_ts_ns")
                    .collect()
                )
                tmp = cache_file.with_suffix(".parquet.tmp")
                df_full.write_parquet(tmp, compression="zstd")
                tmp.replace(cache_file)
                return df_full

            lf = pl.scan_parquet(selected)

        cond = pl.col("recv_ts_ns") <= effective_end
        if start_ts_ns is not None:
            cond = cond & (pl.col("recv_ts_ns") >= start_ts_ns)
        return lf.filter(cond).sort("recv_ts_ns").collect()

    def load_metadata(
        self,
        *,
        end_ts_ns: int | None = None,
        caller: str = "research",
        holdout_unlock: bool = False,
        unlock_reason: str = "",
    ) -> dict[str, list[dict[str, Any]]]:
        """Load markets, gaps, clock_drift, and latency_probes strictly <= effective_end."""
        effective_end = self._guard_access(
            caller=f"{caller}:metadata",
            start_ts_ns=None,
            end_ts_ns=end_ts_ns,
            holdout_unlock=holdout_unlock,
            unlock_reason=unlock_reason,
        )
        if not self.metadata_db_path.exists():
            return {"markets": [], "gaps": [], "clock_drift": [], "latency_probes": []}

        conn = sqlite3.connect(f"file:{self.metadata_db_path}?mode=ro", uri=True)
        conn.row_factory = sqlite3.Row
        try:
            markets = [
                dict(r)
                for r in conn.execute(
                    "SELECT * FROM markets WHERE discovered_ts_ns <= ? ORDER BY event_start_time ASC",
                    (effective_end,),
                ).fetchall()
            ]
            gaps = [
                dict(r)
                for r in conn.execute(
                    "SELECT * FROM gap_events WHERE recv_ts_ns <= ? ORDER BY recv_ts_ns ASC",
                    (effective_end,),
                ).fetchall()
            ]
            drifts = [
                dict(r)
                for r in conn.execute(
                    "SELECT * FROM clock_drift WHERE ts_ns <= ? AND offset_ms IS NOT NULL ORDER BY ts_ns ASC",
                    (effective_end,),
                ).fetchall()
            ]
            probes = [
                dict(r)
                for r in conn.execute(
                    "SELECT * FROM latency_probes WHERE ts_ns <= ? AND rtt_ms IS NOT NULL ORDER BY ts_ns ASC",
                    (effective_end,),
                ).fetchall()
            ]
        finally:
            conn.close()

        # Strip post-cutoff resolution outcomes (never leak future settlement!) and filter end_date <= effective_end
        valid_markets = []
        for m in markets:
            end_ns = _parse_iso_ns(m.get("end_date"))
            if end_ns is not None and end_ns <= effective_end:
                m["start_ts_ns"] = _parse_iso_ns(m.get("event_start_time")) or (end_ns - 900_000_000_000)
                m["end_ts_ns"] = end_ns
                res_ns = m.get("resolved_ts_ns")
                if res_ns is None or int(res_ns) > effective_end:
                    m["winning_outcome"] = None
                    m["final_price"] = None
                    m["resolved_ts_ns"] = None
                    m["closed"] = 0
                    m["resolution_status"] = "active"
                    m["raw_json"] = "{}"
                valid_markets.append(m)

        return {
            "markets": valid_markets,
            "gaps": gaps,
            "clock_drift": drifts,
            "latency_probes": probes,
        }

    @staticmethod
    def _extract_severe_gaps(gaps: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Identify gaps > 5s including silent heartbeat timeouts and unrecovered disconnects."""
        reconnects_by_feed: dict[str, list[int]] = {}
        for g in gaps:
            if g.get("reason") == "ws_reconnected" and g.get("feed") and g.get("recv_ts_ns") is not None:
                reconnects_by_feed.setdefault(str(g["feed"]), []).append(int(g["recv_ts_ns"]))
        for ts_list in reconnects_by_feed.values():
            ts_list.sort()

        severe: list[dict[str, Any]] = []
        for g in gaps:
            dur = g.get("gap_duration_ms")
            if dur is not None and float(dur) > 5000.0:
                severe.append(g)
                continue
            reason = str(g.get("reason") or "")
            if reason == "heartbeat_timeout":
                m_sec = _NO_FRAMES_RE.search(str(g.get("details") or ""))
                if m_sec is None or float(m_sec.group(1)) > 5.0:
                    severe.append(g)
                continue
            if reason in ("ws_closed", "ws_exception") and dur is None:
                ts_ns = int(g["recv_ts_ns"])
                feed = str(g.get("feed") or "")
                recs = reconnects_by_feed.get(feed, [])
                idx = bisect.bisect_left(recs, ts_ns)
                has_quick_reconnect = idx < len(recs) and (recs[idx] - ts_ns) <= 5_000_000_000
                if not has_quick_reconnect:
                    severe.append(g)
        return severe

    @staticmethod
    def evaluate_exclusions(
        *,
        markets: list[dict[str, Any]],
        gaps: list[dict[str, Any]],
        clock_drifts: list[dict[str, Any]],
        books_by_slug: dict[str, list[dict[str, Any]]],
        decision_offset_from_end_s: float = 300.0,
        down_books_by_slug: dict[str, list[dict[str, Any]]] | None = None,
    ) -> ExclusionReport:
        """Apply Amendment 1 mechanical exclusion rules and log exact counts per reason."""
        severe_gaps = PointInTimeReader._extract_severe_gaps(gaps)
        bad_drifts = [int(d["ts_ns"]) for d in clock_drifts if abs(float(d["offset_ms"])) > 100.0]

        included: list[dict[str, Any]] = []
        excluded: list[dict[str, Any]] = []
        counts: dict[str, int] = {}

        def _book_ok(snaps: list[dict[str, Any]], dec_ts: int) -> str | None:
            valid = [s for s in snaps if int(s["recv_ts_ns"]) <= dec_ts]
            if not valid:
                return "unsynced_or_missing_book"
            last_b = valid[-1]
            bb, ba = last_b.get("best_bid"), last_b.get("best_ask")
            if bb is None or ba is None or float(bb) >= float(ba):
                return "unsynced_or_crossed_book"
            return None

        for m in markets:
            slug = m["slug"]
            w_start = int(m["start_ts_ns"])
            w_end = int(m["end_ts_ns"])
            dec_ts = w_end - int(decision_offset_from_end_s * 1_000_000_000)
            reasons: list[str] = []

            if not m.get("winning_outcome") or m.get("price_to_beat") is None:
                reasons.append("unverified_resolution_or_strike")

            if any(w_start <= int(g["recv_ts_ns"]) <= w_end for g in severe_gaps):
                reasons.append("feed_gap_gt_5s")

            if any(w_start <= ts <= w_end for ts in bad_drifts):
                reasons.append("clock_drift_gt_100ms")

            # Check synced non-crossed Up (and Down if supplied) books at decision time
            book_err = _book_ok(books_by_slug.get(slug, []), dec_ts)
            if book_err is None and down_books_by_slug is not None:
                book_err = _book_ok(down_books_by_slug.get(slug, []), dec_ts)
            if book_err is not None:
                reasons.append(book_err)

            if reasons:
                for r in reasons:
                    counts[r] = counts.get(r, 0) + 1
                excluded.append({**m, "exclusion_reasons": reasons})
            else:
                included.append(m)

        return ExclusionReport(
            included_markets=included,
            excluded_markets=excluded,
            counts_by_reason=counts,
        )


def book_row_to_view(row: dict[str, Any] | None) -> OrderBookView:
    """Convert a Parquet book snapshot row to an immutable OrderBookView."""
    if row is None:
        return OrderBookView(bids=(), asks=(), recv_ts_ns=0, synced=False)
    bids = tuple(
        sorted(
            ((float(x["price"]), float(x["size"])) for x in (row.get("bids") or []) if float(x["size"]) > 0),
            key=lambda kv: kv[0],
            reverse=True,
        )
    )
    asks = tuple(
        sorted(
            ((float(x["price"]), float(x["size"])) for x in (row.get("asks") or []) if float(x["size"]) > 0),
            key=lambda kv: kv[0],
        )
    )
    synced = bool(bids and asks and bids[0][0] < asks[0][0])
    return OrderBookView(
        bids=bids,
        asks=asks,
        recv_ts_ns=int(row["recv_ts_ns"]),
        synced=synced,
    )


def slice_trades_for_windows(
    df_trades: pl.DataFrame,
    intervals_ns: list[tuple[int, int]],
) -> list[dict[str, Any]]:
    """Extract only Binance trades falling inside [lo, hi] decision lookback intervals via NumPy searchsorted.

    Avoids calling df.to_dicts() across millions of background ticks (~99% Python heap reduction).
    """
    if df_trades.height == 0 or not intervals_ns:
        return []
    cols = [c for c in ("recv_ts_ns", "quantity", "is_buyer_maker") if c in df_trades.columns]
    df_sel = df_trades.select(cols).sort("recv_ts_ns")
    ts_np = df_sel["recv_ts_ns"].to_numpy()
    qty_np = df_sel["quantity"].to_numpy()
    ibm_np = df_sel["is_buyer_maker"].to_numpy()

    # Merge overlapping intervals cleanly
    ordered = sorted(intervals_ns)
    merged: list[tuple[int, int]] = []
    for lo, hi in ordered:
        if not merged or lo > merged[-1][1]:
            merged.append((lo, hi))
        else:
            merged[-1] = (merged[-1][0], max(merged[-1][1], hi))

    rows: list[dict[str, Any]] = []
    for lo, hi in merged:
        i0 = int(np.searchsorted(ts_np, lo, side="left"))
        i1 = int(np.searchsorted(ts_np, hi, side="right"))
        for idx in range(i0, i1):
            rows.append(
                {
                    "recv_ts_ns": int(ts_np[idx]),
                    "quantity": float(qty_np[idx]),
                    "is_buyer_maker": bool(ibm_np[idx]),
                }
            )
    return rows


def load_study_bundle(
    reader: PointInTimeReader,
    *,
    end_ts_ns: int = DEFAULT_FREEZE_TS_NS,
    caller: str = "research",
    trade_intervals_offsets_s: tuple[tuple[float, float], ...] = ((335.0, 295.0),),
) -> dict[str, Any]:
    """Shared vectorized loader for R1/R2 studies (includes book_deltas, avoids full trades to_dicts)."""
    meta = reader.load_metadata(end_ts_ns=end_ts_ns, caller=caller)
    df_spot = reader.load_table(source="binance", table="binance_book_snapshots", end_ts_ns=end_ts_ns, caller=caller)
    df_poly_snaps = reader.load_table(source="polymarket", table="polymarket_book_snapshots", end_ts_ns=end_ts_ns, caller=caller)
    df_poly_deltas = reader.load_table(source="polymarket", table="polymarket_book_deltas", end_ts_ns=end_ts_ns, caller=caller)
    df_poly_trades = reader.load_table(source="polymarket", table="polymarket_trades", end_ts_ns=end_ts_ns, caller=caller)
    df_bin_trades = reader.load_table(source="binance", table="binance_trades", end_ts_ns=end_ts_ns, caller=caller)

    spot_rows = (
        df_spot.select([c for c in ("recv_ts_ns", "mid_price", "best_bid", "best_ask") if c in df_spot.columns]).to_dicts()
        if df_spot.height
        else []
    )

    intervals: list[tuple[int, int]] = []
    for m in meta["markets"]:
        w_end = int(m["end_ts_ns"])
        for lo_off_s, hi_off_s in trade_intervals_offsets_s:
            intervals.append((w_end - int(lo_off_s * 1_000_000_000), w_end - int(hi_off_s * 1_000_000_000)))
    bt_rows = slice_trades_for_windows(df_bin_trades, intervals)

    poly_snaps_by_slug: dict[str, dict[str, list[dict[str, Any]]]] = {}
    up_books_by_slug: dict[str, list[dict[str, Any]]] = {}
    down_books_by_slug: dict[str, list[dict[str, Any]]] = {}
    if df_poly_snaps.height:
        for r in df_poly_snaps.to_dicts():
            slug = r["market_slug"]
            outc = r["outcome"]
            poly_snaps_by_slug.setdefault(slug, {}).setdefault(outc, []).append(r)
            if outc == "Up":
                up_books_by_slug.setdefault(slug, []).append(r)
            elif outc == "Down":
                down_books_by_slug.setdefault(slug, []).append(r)

    poly_deltas_by_slug: dict[str, dict[str, list[dict[str, Any]]]] = {}
    if df_poly_deltas.height:
        d_cols = [c for c in ("recv_ts_ns", "exchange_ts_ms", "market_slug", "outcome", "side", "price", "size") if c in df_poly_deltas.columns]
        for r in df_poly_deltas.select(d_cols).to_dicts():
            poly_deltas_by_slug.setdefault(r["market_slug"], {}).setdefault(r["outcome"], []).append(r)

    poly_trades_by_slug: dict[str, list[dict[str, Any]]] = {}
    if df_poly_trades.height:
        for r in df_poly_trades.to_dicts():
            poly_trades_by_slug.setdefault(r["market_slug"], []).append(r)

    return {
        "meta": meta,
        "spot_rows": spot_rows,
        "bt_rows": bt_rows,
        "poly_snaps_by_slug": poly_snaps_by_slug,
        "poly_deltas_by_slug": poly_deltas_by_slug,
        "up_books_by_slug": up_books_by_slug,
        "down_books_by_slug": down_books_by_slug,
        "poly_trades_by_slug": poly_trades_by_slug,
    }


def find_asof_row(rows: list[dict[str, Any]], ts_list: list[int], target_ts_ns: int) -> dict[str, Any] | None:
    """O(log N) as-of lookup returning latest row with recv_ts_ns <= target_ts_ns."""
    idx = bisect.bisect_right(ts_list, target_ts_ns) - 1
    return rows[idx] if idx >= 0 else None
