"""Time-versioned fee engine using historical API fee_snapshots (never applies today's fee to old data)."""

from __future__ import annotations

import bisect
import json
import logging
import math
import sqlite3
from dataclasses import dataclass
from pathlib import Path
from typing import Any

_log = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class FeeSchedule:
    captured_ts_ns: int
    fee_type: str
    rate: float
    exponent: float
    taker_only: bool
    rebate_rate: float
    clob_base_fee: float | None = None
    fees_enabled: bool = True


DEFAULT_FEE_SCHEDULE = FeeSchedule(
    captured_ts_ns=0,
    fee_type="crypto_btc_5m_15m_fees",
    rate=0.05,
    exponent=1.0,
    taker_only=True,
    rebate_rate=0.2,
    clob_base_fee=1000.0,
)


class TimeVersionedFeeEngine:
    """As-of fee lookup and taker/maker fee calculator."""

    def __init__(self, schedules: list[FeeSchedule]) -> None:
        ordered = sorted(schedules, key=lambda s: s.captured_ts_ns)
        self._schedules = ordered
        self._timestamps = [s.captured_ts_ns for s in ordered]

    @classmethod
    def from_sqlite(
        cls,
        db_path: Path,
        *,
        end_ts_ns: int | None = None,
    ) -> TimeVersionedFeeEngine:
        if not db_path.exists():
            return cls([DEFAULT_FEE_SCHEDULE])
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
        conn.row_factory = sqlite3.Row
        try:
            if end_ts_ns is None:
                rows = conn.execute(
                    """
                    SELECT captured_ts_ns, fee_type, taker_base_fee, clob_base_fee, fee_schedule_json
                    FROM fee_snapshots
                    ORDER BY captured_ts_ns ASC
                    """
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT captured_ts_ns, fee_type, taker_base_fee, clob_base_fee, fee_schedule_json
                    FROM fee_snapshots
                    WHERE captured_ts_ns <= ?
                    ORDER BY captured_ts_ns ASC
                    """,
                    (int(end_ts_ns),),
                ).fetchall()
        finally:
            conn.close()

        schedules: list[FeeSchedule] = []
        for r in rows:
            fs_raw: dict[str, Any] = {}
            if r["fee_schedule_json"]:
                try:
                    parsed = json.loads(r["fee_schedule_json"])
                    if isinstance(parsed, dict):
                        fs_raw = parsed
                except (json.JSONDecodeError, TypeError, ValueError) as exc:
                    _log.warning("invalid_fee_schedule_json: %s", exc)
                    fs_raw = {}
            clob_base = float(r["clob_base_fee"]) if r["clob_base_fee"] is not None else None
            taker_base = float(r["taker_base_fee"]) if r["taker_base_fee"] is not None else None
            if "feesEnabled" in fs_raw and fs_raw["feesEnabled"] is not None:
                fees_enabled = bool(fs_raw["feesEnabled"])
            elif not fs_raw and (taker_base == 0.0 or clob_base == 0.0):
                fees_enabled = False
            else:
                fees_enabled = True

            raw_rate = fs_raw.get("rate")
            raw_exp = fs_raw.get("exponent")
            raw_taker_only = fs_raw.get("takerOnly")
            raw_rebate = fs_raw.get("rebateRate")
            schedules.append(
                FeeSchedule(
                    captured_ts_ns=int(r["captured_ts_ns"]),
                    fee_type=str(r["fee_type"] or "unknown"),
                    rate=float(raw_rate) if raw_rate is not None else 0.05,
                    exponent=float(raw_exp) if raw_exp is not None else 1.0,
                    taker_only=bool(raw_taker_only) if raw_taker_only is not None else True,
                    rebate_rate=float(raw_rebate) if raw_rebate is not None else 0.0,
                    clob_base_fee=clob_base,
                    fees_enabled=fees_enabled,
                )
            )
        return cls(schedules or [DEFAULT_FEE_SCHEDULE])

    def get_schedule_asof(self, ts_ns: int) -> FeeSchedule:
        """Return the latest fee schedule captured at or before ts_ns."""
        if not self._schedules:
            return DEFAULT_FEE_SCHEDULE
        idx = bisect.bisect_right(self._timestamps, ts_ns) - 1
        if idx < 0:
            # Earliest recorded snapshot (before first snapshot was persisted)
            return self._schedules[0]
        return self._schedules[idx]

    @staticmethod
    def compute_fee_usd(
        *,
        shares: float,
        price: float,
        is_maker: bool,
        schedule: FeeSchedule,
        fee_multiplier: float = 1.0,
        include_rebate: bool = False,
    ) -> float:
        """Compute fee in USD (positive = cost paid, negative = rebate received).

        Base case: maker pays 0.0 (no rebate assumed unless include_rebate=True for sensitivity).
        Taker pays: shares * rate * p * (1 - p)^exponent * fee_multiplier.
        """
        if (
            not schedule.fees_enabled
            or not math.isfinite(shares)
            or not math.isfinite(price)
            or not math.isfinite(fee_multiplier)
            or not math.isfinite(schedule.rate)
            or not math.isfinite(schedule.exponent)
            or shares <= 0.0
            or price <= 0.0
            or price >= 1.0
        ):
            return 0.0
        mult = max(0.0, float(fee_multiplier))
        base_curve = shares * schedule.rate * price * ((1.0 - price) ** schedule.exponent)
        if is_maker:
            if schedule.taker_only:
                if include_rebate and schedule.rebate_rate > 0.0:
                    return -base_curve * schedule.rebate_rate
                return 0.0
            return base_curve * mult
        return base_curve * mult
