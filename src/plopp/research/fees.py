"""Time-versioned fee engine using historical API fee_snapshots (never applies today's fee to old data)."""

from __future__ import annotations

import bisect
import json
import logging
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
    def from_sqlite(cls, db_path: Path) -> TimeVersionedFeeEngine:
        if not db_path.exists():
            return cls([DEFAULT_FEE_SCHEDULE])
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
        conn.row_factory = sqlite3.Row
        try:
            rows = conn.execute(
                """
                SELECT captured_ts_ns, fee_type, clob_base_fee, fee_schedule_json
                FROM fee_snapshots
                ORDER BY captured_ts_ns ASC
                """
            ).fetchall()
        finally:
            conn.close()

        schedules: list[FeeSchedule] = []
        for r in rows:
            fs_raw: dict[str, Any] = {}
            if r["fee_schedule_json"]:
                try:
                    fs_raw = json.loads(r["fee_schedule_json"])
                except (json.JSONDecodeError, TypeError, ValueError) as exc:
                    _log.warning("invalid_fee_schedule_json: %s", exc)
                    fs_raw = {}
            schedules.append(
                FeeSchedule(
                    captured_ts_ns=int(r["captured_ts_ns"]),
                    fee_type=str(r["fee_type"] or "unknown"),
                    rate=float(fs_raw.get("rate", 0.05)),
                    exponent=float(fs_raw.get("exponent", 1.0)),
                    taker_only=bool(fs_raw.get("takerOnly", True)),
                    rebate_rate=float(fs_raw.get("rebateRate", 0.0)),
                    clob_base_fee=float(r["clob_base_fee"]) if r["clob_base_fee"] is not None else None,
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
        if not schedule.fees_enabled or shares <= 0.0 or price <= 0.0 or price >= 1.0:
            return 0.0
        base_curve = shares * schedule.rate * price * ((1.0 - price) ** schedule.exponent)
        if is_maker:
            if schedule.taker_only:
                if include_rebate and schedule.rebate_rate > 0.0:
                    return -base_curve * schedule.rebate_rate
                return 0.0
            return base_curve * fee_multiplier
        return base_curve * fee_multiplier
