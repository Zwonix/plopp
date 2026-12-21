"""Point-in-time read-only data access layer with forward holdout enforcement."""

from __future__ import annotations

import bisect
import datetime as dt
import math
import os
import re
import sqlite3
import uuid
from collections.abc import Iterator, Sequence
from dataclasses import dataclass, field
from itertools import pairwise
from pathlib import Path
from typing import Any, overload

import numpy as np
import polars as pl

from plopp.research.registry import ExperimentRegistry
from plopp.research.strategy import OrderBookView

# Amendment 2 freeze cutoff: 2026-12-16T21:00:00Z
DEFAULT_FREEZE_TS_NS = 1797454800_000_000_000

_PART_TS_RE = re.compile(r"part-(\d{8}T\d{6}Z)-")
_HOUR_TS_RE = re.compile(r"hour-(\d{4}-\d{2}-\d{2})T(\d{2})-")
_COMPACT_TS_RE = re.compile(r"compact-(\d{4}-\d{2}-\d{2})-")


_UNIX_EPOCH = dt.datetime(1970, 1, 1, tzinfo=dt.UTC)
_NO_FRAMES_RE = re.compile(r"(?:no frames|keepalives_only_for)_?\s*(?:for)?\s*([0-9]+(?:\.[0-9]+)?)s")


class HoldoutAccessError(PermissionError):
    """Raised when attempting to read forward-holdout data without explicit unlock."""


class HoldoutConsumedError(PermissionError):
    """Raised when attempting to re-read a holdout dataset already consumed for final evaluation."""


def _dt_to_epoch_ns(d: dt.datetime) -> int:
    """Convert timezone-aware/naive UTC datetime to exact integer epoch nanoseconds without float64 loss."""
    d_utc = d.astimezone(dt.UTC) if d.tzinfo else d.replace(tzinfo=dt.UTC)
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
        parsed = dt.datetime.strptime(m.group(1), "%Y%m%dT%H%M%SZ").replace(tzinfo=dt.UTC)
        return _dt_to_epoch_ns(parsed)
    except ValueError:
        return None


def _file_may_overlap_window(
    path: Path,
    start_ts_ns: int | None,
    effective_end: int,
) -> bool:
    """Conservatively pre-filter raw/compacted Parquet files against [start_ts_ns, effective_end]."""
    name = path.name
    fts = _part_file_ts_ns(path)
    if fts is not None:
        # 1h margin before start (handles early clock/jitter); 24h margin after end
        # so rows buffered before freeze and flushed after a sleep/outage are never dropped.
        if start_ts_ns is not None and fts < (start_ts_ns - 3_600_000_000_000):
            return False
        return fts <= (effective_end + 86_400_000_000_000)

    m_hour = _HOUR_TS_RE.search(name)
    if m_hour:
        try:
            h_start = _dt_to_epoch_ns(
                dt.datetime.strptime(f"{m_hour.group(1)}T{m_hour.group(2)}", "%Y-%m-%dT%H").replace(tzinfo=dt.UTC)
            )
            h_end = h_start + 3_600_000_000_000
            if start_ts_ns is not None and h_end < (start_ts_ns - 3_600_000_000_000):
                return False
            if h_start > (effective_end + 3_600_000_000_000):
                return False
        except ValueError:
            return True
        return True

    m_day = _COMPACT_TS_RE.search(name)
    if m_day:
        try:
            d_start = _dt_to_epoch_ns(
                dt.datetime.strptime(m_day.group(1), "%Y-%m-%d").replace(tzinfo=dt.UTC)
            )
            d_end = d_start + 86_400_000_000_000
            if start_ts_ns is not None and d_end < (start_ts_ns - 3_600_000_000_000):
                return False
            if d_start > (effective_end + 3_600_000_000_000):
                return False
        except ValueError:
            return True
        return True

    return True


class ColumnarDeltaList(Sequence[dict[str, Any]]):
    """Memory-efficient NumPy-backed Sequence[dict] for millions of polymarket_book_deltas rows."""

    __slots__ = (
        "_ex_ms",
        "_ex_valid",
        "_outcome",
        "_price",
        "_side_codes",
        "_side_extra",
        "_size",
        "_slug",
        "_ts_ns",
    )

    def __init__(
        self,
        *,
        slug: str,
        outcome: str,
        ts_ns: np.ndarray,
        ex_ms: np.ndarray | None,
        ex_valid: np.ndarray | None,
        side_codes: np.ndarray | None,
        side_extra: list[str] | None,
        price: np.ndarray,
        size: np.ndarray,
    ) -> None:
        self._slug = slug
        self._outcome = outcome
        self._ts_ns = ts_ns
        self._ex_ms = ex_ms
        self._ex_valid = ex_valid
        self._side_codes = side_codes
        self._side_extra = side_extra
        self._price = price
        self._size = size

    @classmethod
    def from_polars(cls, df: pl.DataFrame, *, slug: str, outcome: str) -> ColumnarDeltaList:
        ts_ns = df["recv_ts_ns"].to_numpy().astype(np.int64, copy=False)
        if "exchange_ts_ms" in df.columns:
            ex_col = df["exchange_ts_ms"]
            if ex_col.null_count() == 0:
                ex_ms: np.ndarray | None = ex_col.to_numpy().astype(np.int64, copy=False)
                ex_valid: np.ndarray | None = None
            else:
                ex_valid = ex_col.is_not_null().to_numpy()
                ex_ms = ex_col.fill_null(0).to_numpy().astype(np.int64, copy=False)
        else:
            ex_ms = None
            ex_valid = None

        side_codes: np.ndarray | None = None
        side_extra: list[str] | None = None
        if "side" in df.columns:
            side_col = df["side"]
            is_buy_or_sell = bool(((side_col == "BUY") | (side_col == "SELL")).fill_null(False).all())
            if is_buy_or_sell:
                side_codes = (side_col == "SELL").cast(pl.UInt8).to_numpy()
            else:
                side_extra = [str(s or "") for s in side_col.to_list()]
        else:
            side_extra = [""] * df.height

        price = (
            df["price"].to_numpy().astype(np.float64, copy=False)
            if "price" in df.columns
            else np.zeros(df.height, dtype=np.float64)
        )
        size = (
            df["size"].to_numpy().astype(np.float64, copy=False)
            if "size" in df.columns
            else np.zeros(df.height, dtype=np.float64)
        )
        return cls(
            slug=slug,
            outcome=outcome,
            ts_ns=ts_ns,
            ex_ms=ex_ms,
            ex_valid=ex_valid,
            side_codes=side_codes,
            side_extra=side_extra,
            price=price,
            size=size,
        )

    def recv_ts_array(self) -> np.ndarray:
        return self._ts_ns

    def recv_ts_list(self) -> list[int]:
        return self._ts_ns.tolist()

    def _row_dict(self, i: int) -> dict[str, Any]:
        if self._ex_ms is None:
            ex_val: int | None = None
        elif self._ex_valid is not None and not bool(self._ex_valid[i]):
            ex_val = None
        else:
            ex_val = int(self._ex_ms[i])

        if self._side_codes is not None:
            side_val = "SELL" if int(self._side_codes[i]) == 1 else "BUY"
        else:
            side_val = self._side_extra[i] if self._side_extra is not None else ""

        return {
            "recv_ts_ns": int(self._ts_ns[i]),
            "exchange_ts_ms": ex_val,
            "market_slug": self._slug,
            "outcome": self._outcome,
            "side": side_val,
            "price": float(self._price[i]),
            "size": float(self._size[i]),
        }

    def __len__(self) -> int:
        return len(self._ts_ns)

    @overload
    def __getitem__(self, idx: int) -> dict[str, Any]: ...

    @overload
    def __getitem__(self, idx: slice) -> list[dict[str, Any]]: ...

    def __getitem__(self, idx: int | slice) -> dict[str, Any] | list[dict[str, Any]]:
        if isinstance(idx, slice):
            start, stop, step = idx.indices(len(self._ts_ns))
            return [self._row_dict(i) for i in range(start, stop, step)]
        n = len(self._ts_ns)
        if idx < 0:
            idx += n
        if idx < 0 or idx >= n:
            raise IndexError("ColumnarDeltaList index out of range")
        return self._row_dict(idx)

    def __iter__(self) -> Iterator[dict[str, Any]]:
        for i in range(len(self._ts_ns)):
            yield self._row_dict(i)

    def __eq__(self, other: object) -> bool:
        if isinstance(other, Sequence):
            if len(self) != len(other):
                return False
            return all(a == b for a, b in zip(self, other))
        return NotImplemented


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
    for a, b in pairwise(spot_window):
        pa_raw, pb_raw = a.get("mid_price"), b.get("mid_price")
        if pa_raw is None or pb_raw is None:
            continue
        pa, pb = float(pa_raw), float(pb_raw)
        dt_s = (int(b["recv_ts_ns"]) - int(a["recv_ts_ns"])) / 1e9
        if math.isfinite(pa) and math.isfinite(pb) and pa > 0.0 and pb > 0.0 and dt_s > 0.1:
            log_rets.append(math.log(pb / pa) / math.sqrt(dt_s))

    if len(log_rets) >= 3:
        decay = 1.0 - max(0.001, min(0.5, ewma_alpha))
        n_r = len(log_rets)
        w = 1.0
        w_sum = 0.0
        var_num = 0.0
        for i in range(n_r - 1, -1, -1):
            lr = log_rets[i]
            var_num += w * (lr * lr)
            w_sum += w
            w *= decay
        var_ewma = var_num / max(1e-12, w_sum)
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

    # Lead-lag 5s spot return (O(1) backward scan from end of sorted valid_spots)
    ret_5s = 0.0
    if spot_price and spot_price > 0.0 and valid_spots:
        t5 = decision_ts_ns - 5_000_000_000
        for r in reversed(valid_spots):
            if int(r["recv_ts_ns"]) <= t5:
                p0_raw = r.get("mid_price")
                if p0_raw is not None:
                    p0 = float(p0_raw)
                    if math.isfinite(p0) and p0 > 0.0:
                        ret_5s = (spot_price - p0) / p0
                break

    # Polymarket L2 book imbalance at decision time
    ob_imbalance = 0.0
    if valid_books:
        lb = valid_books[-1]
        bids = lb.get("bids") or []
        asks = lb.get("asks") or []
        if len(bids) > 1 and float(bids[0]["price"]) < float(bids[-1]["price"]):
            bids = sorted(bids, key=lambda x: float(x["price"]), reverse=True)
        if len(asks) > 1 and float(asks[0]["price"]) > float(asks[-1]["price"]):
            asks = sorted(asks, key=lambda x: float(x["price"]))
        b_vol = sum(float(x["size"]) for x in bids[:5] if float(x["size"]) > 0.0)
        a_vol = sum(float(x["size"]) for x in asks[:5] if float(x["size"]) > 0.0)
        if (b_vol + a_vol) > 0.0:
            ob_imbalance = (b_vol - a_vol) / (b_vol + a_vol)

    # Trade-flow imbalance over last 30s (single pass per stream)
    t30 = decision_ts_ns - 30_000_000_000
    bt_buy = 0.0
    bt_sell = 0.0
    for r in valid_bt:
        if int(r["recv_ts_ns"]) >= t30:
            qty = float(r["quantity"])
            if r.get("is_buyer_maker"):
                bt_sell += qty
            else:
                bt_buy += qty
    trade_flow_imb = (bt_buy - bt_sell) / (bt_buy + bt_sell) if (bt_buy + bt_sell) > 0.0 else 0.0

    pt_buy = 0.0
    pt_sell = 0.0
    for r in valid_pt:
        if int(r["recv_ts_ns"]) >= t30:
            sz = float(r["size"])
            side_u = str(r.get("side", "")).upper()
            if side_u == "BUY":
                pt_buy += sz
            elif side_u == "SELL":
                pt_sell += sz
    poly_flow_imb = (pt_buy - pt_sell) / (pt_buy + pt_sell) if (pt_buy + pt_sell) > 0.0 else 0.0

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
    counts_by_category: dict[str, int] = field(default_factory=dict)
    book_subreasons: dict[str, int] = field(default_factory=dict)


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
        columns: list[str] | None = None,
        filter_expr: pl.Expr | None = None,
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

            selected = [
                str(f) for f in files if _file_may_overlap_window(f, start_ts_ns, effective_end)
            ]
            if not selected:
                return pl.DataFrame()

            # Build full discovery cache once when loading the whole discovery window without custom filters
            if (
                use_cache
                and start_ts_ns is None
                and effective_end == self.freeze_ts_ns
                and columns is None
                and filter_expr is None
            ):
                self.cache_dir.mkdir(parents=True, exist_ok=True)
                lf_raw = pl.scan_parquet(selected)
                schema_names = lf_raw.collect_schema().names()
                sort_cols = [c for c in ("recv_ts_ns", "monotonic_ns", "local_seq") if c in schema_names]
                df_full = (
                    lf_raw.filter(pl.col("recv_ts_ns") <= effective_end)
                    .sort(sort_cols or ["recv_ts_ns"], maintain_order=True)
                    .collect()
                )
                tmp = cache_file.with_name(f"{cache_file.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp")
                try:
                    df_full.write_parquet(tmp, compression="zstd")
                    tmp.replace(cache_file)
                except OSError:
                    tmp.unlink(missing_ok=True)
                    raise
                return df_full

            lf = pl.scan_parquet(selected)

        cond = pl.col("recv_ts_ns") <= effective_end
        if start_ts_ns is not None:
            cond = cond & (pl.col("recv_ts_ns") >= start_ts_ns)
        if filter_expr is not None:
            cond = cond & filter_expr
        schema_names = lf.collect_schema().names()
        sort_cols = [c for c in ("recv_ts_ns", "monotonic_ns", "local_seq") if c in schema_names]
        lf_filtered = lf.filter(cond).sort(sort_cols or ["recv_ts_ns"], maintain_order=True)
        if columns is not None:
            avail_cols = [c for c in columns if c in schema_names]
            if avail_cols:
                lf_filtered = lf_filtered.select(avail_cols)
        return lf_filtered.collect()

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
                start_ns = _parse_iso_ns(m.get("event_start_time"))
                if start_ns is None:
                    tf = str(m.get("timeframe") or "15m").strip().lower()
                    dur_ns = 300_000_000_000 if tf == "5m" else (3_600_000_000_000 if tf == "1h" else 900_000_000_000)
                    start_ns = end_ns - dur_ns
                m["start_ts_ns"] = start_ns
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
        """Identify gaps > 5s including silent heartbeat/data-stall timeouts, drops, and unrecovered disconnects."""
        reconnects_by_feed: dict[str, list[int]] = {}
        for g in gaps:
            if g.get("reason") == "ws_reconnected" and g.get("feed") and g.get("recv_ts_ns") is not None:
                reconnects_by_feed.setdefault(str(g["feed"]), []).append(int(g["recv_ts_ns"]))
        for ts_list in reconnects_by_feed.values():
            ts_list.sort()

        severe: list[dict[str, Any]] = []
        for g in gaps:
            dur = g.get("gap_duration_ms")
            if dur is not None and math.isfinite(float(dur)) and float(dur) > 5000.0:
                severe.append(g)
                continue
            reason = str(g.get("reason") or "")
            if reason in ("heartbeat_timeout", "data_stall_timeout"):
                m_sec = _NO_FRAMES_RE.search(str(g.get("details") or ""))
                if m_sec is None or float(m_sec.group(1)) > 5.0:
                    severe.append(g)
                continue
            if reason in ("resync_failed", "parquet_queue_full"):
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
    def _extract_severe_gap_intervals(gaps: list[dict[str, Any]]) -> list[tuple[int, int]]:
        """Build merged [start_ns, end_ns] outage intervals for O(log G) market overlap checks."""
        reconnects_by_feed: dict[str, list[int]] = {}
        for g in gaps:
            if g.get("reason") == "ws_reconnected" and g.get("feed") and g.get("recv_ts_ns") is not None:
                reconnects_by_feed.setdefault(str(g["feed"]), []).append(int(g["recv_ts_ns"]))
        for ts_list in reconnects_by_feed.values():
            ts_list.sort()

        raw_intervals: list[tuple[int, int]] = []
        for g in PointInTimeReader._extract_severe_gaps(gaps):
            if g.get("recv_ts_ns") is None:
                continue
            ts_ns = int(g["recv_ts_ns"])
            dur = g.get("gap_duration_ms")
            reason = str(g.get("reason") or "")
            if dur is not None and math.isfinite(float(dur)) and float(dur) > 5000.0:
                dur_ns = int(float(dur) * 1_000_000.0)
                raw_intervals.append((ts_ns - dur_ns, ts_ns))
            elif reason in ("heartbeat_timeout", "data_stall_timeout"):
                m_sec = _NO_FRAMES_RE.search(str(g.get("details") or ""))
                dur_ns = int(float(m_sec.group(1)) * 1_000_000_000.0) if m_sec is not None else 25_000_000_000
                raw_intervals.append((ts_ns - dur_ns, ts_ns))
            elif reason in ("ws_closed", "ws_exception"):
                feed = str(g.get("feed") or "")
                recs = reconnects_by_feed.get(feed, [])
                idx = bisect.bisect_left(recs, ts_ns)
                if idx < len(recs):
                    raw_intervals.append((ts_ns, recs[idx]))
                else:
                    raw_intervals.append((ts_ns, ts_ns))
            else:
                raw_intervals.append((ts_ns, ts_ns))

        if not raw_intervals:
            return []
        raw_intervals.sort()
        merged: list[tuple[int, int]] = [raw_intervals[0]]
        for lo, hi in raw_intervals[1:]:
            if lo <= merged[-1][1]:
                merged[-1] = (merged[-1][0], max(merged[-1][1], hi))
            else:
                merged.append((lo, hi))
        return merged

    @staticmethod
    def evaluate_exclusions(
        *,
        markets: list[dict[str, Any]],
        gaps: list[dict[str, Any]],
        clock_drifts: list[dict[str, Any]],
        books_by_slug: dict[str, list[dict[str, Any]]],
        decision_offset_from_end_s: float = 300.0,
        down_books_by_slug: dict[str, list[dict[str, Any]]] | None = None,
        spot_rows: list[dict[str, Any]] | None = None,
        max_spot_gap_s: float | None = None,
    ) -> ExclusionReport:
        """Apply Amendment 1 mechanical exclusion rules and log exact counts per reason."""
        gap_intervals = PointInTimeReader._extract_severe_gap_intervals(gaps)
        gap_starts = [lo for lo, _ in gap_intervals]

        bad_drifts = sorted(
            int(d["ts_ns"])
            for d in clock_drifts
            if d.get("ts_ns") is not None
            and d.get("offset_ms") is not None
            and math.isfinite(float(d["offset_ms"]))
            and abs(float(d["offset_ms"])) > 100.0
        )

        spot_ts: list[int] | None = None
        if spot_rows is not None:
            spot_ts = sorted(
                int(s["recv_ts_ns"])
                for s in spot_rows
                if s.get("recv_ts_ns") is not None
            )

        included: list[dict[str, Any]] = []
        excluded: list[dict[str, Any]] = []
        counts: dict[str, int] = {}
        category_counts: dict[str, int] = {}
        book_subreasons: dict[str, int] = {}

        def _has_gap_overlap(w_start: int, w_end: int) -> bool:
            if not gap_intervals:
                return False
            idx = bisect.bisect_right(gap_starts, w_end) - 1
            return idx >= 0 and gap_intervals[idx][1] >= w_start

        def _has_bad_drift(w_start: int, w_end: int) -> bool:
            if not bad_drifts:
                return False
            idx = bisect.bisect_left(bad_drifts, w_start)
            return idx < len(bad_drifts) and bad_drifts[idx] <= w_end

        def _book_status(snaps: list[dict[str, Any]], dec_ts: int) -> tuple[str | None, str, str]:
            """Return (reason, subreason, category) where category is 'ok'|'data_invalid'|'untradable'."""
            last_b: dict[str, Any] | None = None
            last_ts = -1
            for s in snaps:
                ts_val = int(s["recv_ts_ns"])
                if ts_val <= dec_ts and ts_val >= last_ts:
                    last_ts = ts_val
                    last_b = s
            if last_b is None:
                return ("unsynced_or_missing_book", "missing_book", "data_invalid")
            bb, ba = last_b.get("best_bid"), last_b.get("best_ask")
            if bb is None and ba is None:
                return ("unsynced_or_crossed_book", "empty_book", "untradable")
            if bb is None or ba is None:
                return ("unsynced_or_crossed_book", "one_sided_book", "untradable")
            bb_f, ba_f = float(bb), float(ba)
            if not math.isfinite(bb_f) or not math.isfinite(ba_f) or bb_f <= 0.0 or ba_f <= 0.0 or bb_f >= ba_f:
                return ("unsynced_or_crossed_book", "crossed_book", "data_invalid")
            return (None, "ok", "ok")

        for m in markets:
            slug = m["slug"]
            w_start = int(m["start_ts_ns"])
            w_end = int(m["end_ts_ns"])
            dec_ts = w_end - int(decision_offset_from_end_s * 1_000_000_000)
            reasons: list[str] = []
            has_data_invalid = False

            p2b = m.get("price_to_beat")
            if (
                not m.get("winning_outcome")
                or p2b is None
                or not math.isfinite(float(p2b))
                or float(p2b) <= 0.0
            ):
                reasons.append("unverified_resolution_or_strike")
                has_data_invalid = True

            if _has_gap_overlap(w_start, w_end):
                reasons.append("feed_gap_gt_5s")
                has_data_invalid = True

            if spot_ts is not None:
                s_idx = bisect.bisect_right(spot_ts, dec_ts) - 1
                if s_idx < 0 or (
                    max_spot_gap_s is not None and (dec_ts - spot_ts[s_idx]) / 1e9 > max_spot_gap_s
                ):
                    if "feed_gap_gt_5s" not in reasons:
                        reasons.append("feed_gap_gt_5s")
                    has_data_invalid = True

            if _has_bad_drift(w_start, w_end):
                reasons.append("clock_drift_gt_100ms")
                has_data_invalid = True

            # Check synced non-crossed Up (and Down if supplied) books at decision time
            up_err, up_sub, up_cat = _book_status(books_by_slug.get(slug, []), dec_ts)
            book_err, book_sub, book_cat = up_err, up_sub, up_cat
            if down_books_by_slug is not None:
                dn_err, dn_sub, dn_cat = _book_status(down_books_by_slug.get(slug, []), dec_ts)
                if book_err is None or (dn_cat == "data_invalid" and book_cat != "data_invalid"):
                    book_err, book_sub, book_cat = dn_err, dn_sub, dn_cat

            if book_err is not None:
                reasons.append(book_err)
                book_subreasons[book_sub] = book_subreasons.get(book_sub, 0) + 1
                if book_cat == "data_invalid":
                    has_data_invalid = True

            if reasons:
                cat = "data_invalid" if has_data_invalid else "untradable"
                for r in reasons:
                    counts[r] = counts.get(r, 0) + 1
                category_counts[cat] = category_counts.get(cat, 0) + 1
                excluded.append(
                    {
                        **m,
                        "exclusion_reasons": reasons,
                        "exclusion_category": cat,
                        "book_state": book_sub,
                    }
                )
            else:
                included.append(m)

        return ExclusionReport(
            included_markets=included,
            excluded_markets=excluded,
            counts_by_reason=counts,
            counts_by_category=category_counts,
            book_subreasons=book_subreasons,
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
    req_cols = ("recv_ts_ns", "quantity", "is_buyer_maker")
    if any(c not in df_trades.columns for c in req_cols):
        return []
    df_sel = df_trades.select(list(req_cols))
    ts_np = df_sel["recv_ts_ns"].to_numpy()
    if len(ts_np) > 1 and not bool(np.all(ts_np[:-1] <= ts_np[1:])):
        df_sel = df_sel.sort("recv_ts_ns")
        ts_np = df_sel["recv_ts_ns"].to_numpy()
    qty_np = df_sel["quantity"].to_numpy()
    ibm_np = df_sel["is_buyer_maker"].to_numpy()

    # Merge overlapping intervals cleanly
    ordered = sorted((min(lo, hi), max(lo, hi)) for lo, hi in intervals_ns)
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
        if i1 <= i0:
            continue
        ts_list = ts_np[i0:i1].tolist()
        qty_list = qty_np[i0:i1].tolist()
        ibm_list = ibm_np[i0:i1].tolist()
        rows.extend(
            {
                "recv_ts_ns": t_val,
                "quantity": q_val,
                "is_buyer_maker": b_val,
            }
            for t_val, q_val, b_val in zip(ts_list, qty_list, ibm_list)
        )
    return rows


def load_study_bundle(
    reader: PointInTimeReader,
    *,
    end_ts_ns: int = DEFAULT_FREEZE_TS_NS,
    caller: str = "research",
    trade_intervals_offsets_s: tuple[tuple[float, float], ...] = ((335.0, 295.0),),
) -> dict[str, Any]:
    """Shared vectorized loader for R1-R4 studies (projection pushdown + NumPy-backed book deltas)."""
    meta = reader.load_metadata(end_ts_ns=end_ts_ns, caller=caller)
    known_slugs = sorted({str(m["slug"]) for m in meta["markets"] if m.get("slug")})

    df_spot = reader.load_table(
        source="binance",
        table="binance_book_snapshots",
        end_ts_ns=end_ts_ns,
        caller=caller,
        columns=["recv_ts_ns", "mid_price", "best_bid", "best_ask"],
    )

    slug_filter = pl.col("market_slug").is_in(known_slugs) if known_slugs else pl.lit(False)
    snap_cols = [
        "recv_ts_ns",
        "exchange_ts_ms",
        "market_slug",
        "outcome",
        "bids",
        "asks",
        "best_bid",
        "best_ask",
        "mid_price",
        "spread",
        "tick_size",
    ]
    df_poly_snaps = reader.load_table(
        source="polymarket",
        table="polymarket_book_snapshots",
        end_ts_ns=end_ts_ns,
        caller=caller,
        columns=snap_cols,
        filter_expr=slug_filter,
    )
    delta_cols = ["recv_ts_ns", "exchange_ts_ms", "market_slug", "outcome", "side", "price", "size"]
    df_poly_deltas = reader.load_table(
        source="polymarket",
        table="polymarket_book_deltas",
        end_ts_ns=end_ts_ns,
        caller=caller,
        columns=delta_cols,
        filter_expr=slug_filter,
    )
    trade_cols = [
        "recv_ts_ns",
        "exchange_ts_ms",
        "market_slug",
        "outcome",
        "side",
        "price",
        "size",
        "fee_rate_bps",
    ]
    df_poly_trades = reader.load_table(
        source="polymarket",
        table="polymarket_trades",
        end_ts_ns=end_ts_ns,
        caller=caller,
        columns=trade_cols,
        filter_expr=slug_filter,
    )

    intervals: list[tuple[int, int]] = []
    for m in meta["markets"]:
        w_end = int(m["end_ts_ns"])
        for lo_off_s, hi_off_s in trade_intervals_offsets_s:
            t_lo = w_end - int(lo_off_s * 1_000_000_000)
            t_hi = w_end - int(hi_off_s * 1_000_000_000)
            intervals.append((min(t_lo, t_hi), max(t_lo, t_hi)))

    if intervals:
        bt_start = min(lo for lo, _ in intervals)
        bt_end = min(end_ts_ns, max(hi for _, hi in intervals))
        df_bin_trades = reader.load_table(
            source="binance",
            table="binance_trades",
            start_ts_ns=bt_start if bt_start <= bt_end else end_ts_ns,
            end_ts_ns=bt_end if bt_start <= bt_end else end_ts_ns,
            caller=caller,
            columns=["recv_ts_ns", "quantity", "is_buyer_maker"],
            filter_expr=None if bt_start <= bt_end else pl.lit(False),
        )
    else:
        df_bin_trades = reader.load_table(
            source="binance",
            table="binance_trades",
            start_ts_ns=end_ts_ns,
            end_ts_ns=end_ts_ns,
            caller=caller,
            columns=["recv_ts_ns", "quantity", "is_buyer_maker"],
            filter_expr=pl.lit(False),
        )

    spot_rows = (
        df_spot.select([c for c in ("recv_ts_ns", "mid_price", "best_bid", "best_ask") if c in df_spot.columns]).to_dicts()
        if df_spot.height
        else []
    )
    bt_rows = slice_trades_for_windows(df_bin_trades, intervals)

    poly_snaps_by_slug: dict[str, dict[str, list[dict[str, Any]]]] = {}
    up_books_by_slug: dict[str, list[dict[str, Any]]] = {}
    down_books_by_slug: dict[str, list[dict[str, Any]]] = {}
    if df_poly_snaps.height:
        for key, sub in df_poly_snaps.partition_by(
            ["market_slug", "outcome"], as_dict=True, maintain_order=True
        ).items():
            slug = str(key[0])
            outc = str(key[1])
            rows = sub.to_dicts()
            poly_snaps_by_slug.setdefault(slug, {})[outc] = rows
            if outc == "Up":
                up_books_by_slug[slug] = list(rows)
            elif outc == "Down":
                down_books_by_slug[slug] = list(rows)

    poly_deltas_by_slug: dict[str, dict[str, Sequence[dict[str, Any]]]] = {}
    if df_poly_deltas.height:
        for key, sub in df_poly_deltas.partition_by(
            ["market_slug", "outcome"], as_dict=True, maintain_order=True
        ).items():
            slug = str(key[0])
            outc = str(key[1])
            poly_deltas_by_slug.setdefault(slug, {})[outc] = ColumnarDeltaList.from_polars(
                sub, slug=slug, outcome=outc
            )

    poly_trades_by_slug: dict[str, list[dict[str, Any]]] = {}
    if df_poly_trades.height:
        for key, sub in df_poly_trades.partition_by(
            "market_slug", as_dict=True, maintain_order=True
        ).items():
            slug = str(key[0])
            poly_trades_by_slug[slug] = sub.to_dicts()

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


def find_asof_row(
    rows: Sequence[dict[str, Any]],
    ts_list: Sequence[int],
    target_ts_ns: int,
) -> dict[str, Any] | None:
    """O(log N) as-of lookup returning latest row with recv_ts_ns <= target_ts_ns."""
    idx = bisect.bisect_right(ts_list, target_ts_ns) - 1
    return rows[idx] if idx >= 0 else None
