"""Alert dispatching (Telegram/Discord), rate-limiting, disk checks, and daily 08:00 CET digest."""

from __future__ import annotations

import asyncio
import bisect
import datetime as dt
import json
import math
import os
import re
import time
from collections import deque
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import aiohttp
import psutil
import structlog

from plopp.config import AlertsConfig, AppConfig
from plopp.telemetry.logging import redact_sensitive_text

if TYPE_CHECKING:
    from plopp.storage.metadata_db import MetadataDB

log = structlog.get_logger(__name__)

DAILY_SUMMARY_TIMEZONE = "Europe/Stockholm"
DAILY_SUMMARY_HOUR = 8
DAILY_SUMMARY_MINUTE = 0
DAILY_SUMMARY_WINDOW_MINUTES = 30
TELEGRAM_MAX_MESSAGE_LEN = 4096
DISCORD_MAX_MESSAGE_LEN = 2000
_DISCORD_SAFE_LIMIT = 1900
_TRUNCATED_SUFFIX = "\n... [truncated]"

_UNIX_EPOCH = dt.datetime(1970, 1, 1, tzinfo=dt.UTC)
_NO_FRAMES_RE = re.compile(r"no frames for ([0-9]+(?:\.[0-9]+)?)s")
_ONE_HOUR = dt.timedelta(hours=1)
_TWO_HOURS = dt.timedelta(hours=2)
_ZERO_TD = dt.timedelta(0)


def _last_sunday(year: int, month: int) -> dt.date:
    last_day = dt.date(year, month, 31)
    offset = (last_day.weekday() + 1) % 7
    return last_day - dt.timedelta(days=offset)


class _EuropeStockholmTz(dt.tzinfo):
    """Exact EU CET/CEST fallback tzinfo when host OS lacks IANA tzdata (e.g. Windows)."""

    def _dst_bounds_utc(self, year: int) -> tuple[dt.datetime, dt.datetime]:
        start_utc = dt.datetime.combine(_last_sunday(year, 3), dt.time(1, 0))
        end_utc = dt.datetime.combine(_last_sunday(year, 10), dt.time(1, 0))
        return start_utc, end_utc

    def fromutc(self, d: dt.datetime) -> dt.datetime:
        d_naive = d.replace(tzinfo=None)
        start_utc, end_utc = self._dst_bounds_utc(d_naive.year)
        if start_utc <= d_naive < end_utc:
            return (d_naive + _TWO_HOURS).replace(tzinfo=self, fold=0)
        fold = 1 if end_utc <= d_naive < (end_utc + _ONE_HOUR) else 0
        return (d_naive + _ONE_HOUR).replace(tzinfo=self, fold=fold)

    def dst(self, d: dt.datetime | None) -> dt.timedelta:
        if d is None:
            return _ZERO_TD
        d_naive = d.replace(tzinfo=None)
        spring_local = dt.datetime.combine(_last_sunday(d_naive.year, 3), dt.time(2, 0))
        fall_local = dt.datetime.combine(_last_sunday(d_naive.year, 10), dt.time(2, 0))
        fall_end_local = fall_local + _ONE_HOUR
        if d_naive < spring_local:
            return _ZERO_TD
        if d_naive < fall_local:
            return _ONE_HOUR
        if d_naive < fall_end_local:
            return _ZERO_TD if d.fold else _ONE_HOUR
        return _ZERO_TD

    def utcoffset(self, d: dt.datetime | None) -> dt.timedelta:
        return _ONE_HOUR + self.dst(d)

    def tzname(self, d: dt.datetime | None) -> str:
        return "CEST" if self.dst(d) else "CET"


_FALLBACK_STOCKHOLM_TZ = _EuropeStockholmTz()


def get_stockholm_tz() -> dt.tzinfo:
    """Return ZoneInfo('Europe/Stockholm'), falling back to EU CET/CEST rules if tzdata is missing."""
    try:
        return ZoneInfo(DAILY_SUMMARY_TIMEZONE)
    except ZoneInfoNotFoundError:
        return _FALLBACK_STOCKHOLM_TZ


@dataclass(slots=True)
class DiskStatus:
    path: str
    total_bytes: int
    used_bytes: int
    free_bytes: int
    used_percent: float


def check_disk_usage(path: Path) -> DiskStatus:
    """Return filesystem usage for the deepest existing ancestor of the data path."""
    target = Path(".")
    for candidate in (path, *path.parents):
        if candidate.exists():
            target = candidate.parent if candidate.is_file() else candidate
            break
    if not target.exists():
        target = Path(".")
    usage = psutil.disk_usage(str(target))
    return DiskStatus(
        path=str(target.resolve()),
        total_bytes=int(usage.total),
        used_bytes=int(usage.used),
        free_bytes=int(usage.free),
        used_percent=float(usage.percent),
    )


@dataclass(slots=True, frozen=True)
class DailyScheduleDecision:
    """Outcome of checking whether the daily 08:00 local digest should fire."""

    should_send: bool
    local_dt: dt.datetime
    local_date: dt.date
    tz_abbrev: str
    reason: str


def evaluate_daily_summary_schedule(
    now_utc: dt.datetime,
    last_sent_local_date: dt.date | None,
    *,
    tz: dt.tzinfo | None = None,
    target_hour: int = DAILY_SUMMARY_HOUR,
    target_minute: int = DAILY_SUMMARY_MINUTE,
    window_minutes: int = DAILY_SUMMARY_WINDOW_MINUTES,
) -> DailyScheduleDecision:
    """Evaluate single-send-per-local-day gating around 08:00 Europe/Stockholm."""
    aware_utc = (
        now_utc.replace(tzinfo=dt.UTC)
        if now_utc.tzinfo is None
        else now_utc.astimezone(dt.UTC)
    )
    local_dt = aware_utc.astimezone(tz or get_stockholm_tz())
    local_date = local_dt.date()
    tz_abbrev = local_dt.tzname() or "CET"

    if last_sent_local_date is not None and local_date <= last_sent_local_date:
        return DailyScheduleDecision(
            should_send=False,
            local_dt=local_dt,
            local_date=local_date,
            tz_abbrev=tz_abbrev,
            reason="already_sent_today",
        )

    window_start = local_dt.replace(
        hour=target_hour, minute=target_minute, second=0, microsecond=0
    )
    window_end = window_start + dt.timedelta(minutes=max(1, window_minutes))

    if local_dt < window_start:
        return DailyScheduleDecision(
            should_send=False,
            local_dt=local_dt,
            local_date=local_date,
            tz_abbrev=tz_abbrev,
            reason="before_window",
        )
    if local_dt >= window_end:
        return DailyScheduleDecision(
            should_send=False,
            local_dt=local_dt,
            local_date=local_date,
            tz_abbrev=tz_abbrev,
            reason="outside_window",
        )
    return DailyScheduleDecision(
        should_send=True,
        local_dt=local_dt,
        local_date=local_date,
        tz_abbrev=tz_abbrev,
        reason="due",
    )


class DailySummaryScheduler:
    """Stateful once-per-local-day gate for the 08:00 Europe/Stockholm digest."""

    def __init__(
        self,
        *,
        tz: dt.tzinfo | None = None,
        target_hour: int = DAILY_SUMMARY_HOUR,
        target_minute: int = DAILY_SUMMARY_MINUTE,
        window_minutes: int = DAILY_SUMMARY_WINDOW_MINUTES,
        last_sent_local_date: dt.date | None = None,
        state_path: Path | None = None,
    ) -> None:
        self._tz = tz or get_stockholm_tz()
        self._target_hour = target_hour
        self._target_minute = target_minute
        self._window_minutes = window_minutes
        self._state_path = state_path
        self._last_sent_local_date = last_sent_local_date
        if self._last_sent_local_date is None and self._state_path is not None:
            self._last_sent_local_date = self._load_persisted_date(self._state_path)

    @staticmethod
    def _load_persisted_date(state_path: Path) -> dt.date | None:
        if not state_path.is_file():
            return None
        try:
            raw = json.loads(state_path.read_text(encoding="utf-8"))
            val = raw.get("last_sent_local_date") if isinstance(raw, dict) else None
            return dt.date.fromisoformat(str(val)) if val else None
        except (OSError, json.JSONDecodeError, ValueError, TypeError) as exc:
            log.warning("daily_summary_state_load_failed", path=str(state_path), error=str(exc))
            return None

    def _persist_date(self, local_date: dt.date) -> None:
        if self._state_path is None:
            return
        try:
            self._state_path.parent.mkdir(parents=True, exist_ok=True)
            tmp_path = self._state_path.with_name(f".{self._state_path.name}.tmp")
            payload = json.dumps({"last_sent_local_date": local_date.isoformat()})
            tmp_path.write_text(payload, encoding="utf-8")
            os.replace(tmp_path, self._state_path)
        except OSError as exc:
            log.warning("daily_summary_state_save_failed", path=str(self._state_path), error=str(exc))

    @property
    def last_sent_local_date(self) -> dt.date | None:
        return self._last_sent_local_date

    def check(self, now_utc: dt.datetime | None = None) -> DailyScheduleDecision:
        """Check whether the daily summary should be dispatched for the current time."""
        ref_now = now_utc or dt.datetime.now(dt.UTC)
        return evaluate_daily_summary_schedule(
            ref_now,
            self._last_sent_local_date,
            tz=self._tz,
            target_hour=self._target_hour,
            target_minute=self._target_minute,
            window_minutes=self._window_minutes,
        )

    def mark_sent(self, local_date: dt.date) -> None:
        """Record that local_date has been handled to enforce single-send-per-local-day."""
        if self._last_sent_local_date is None or local_date > self._last_sent_local_date:
            self._last_sent_local_date = local_date
            self._persist_date(local_date)


def _dt_to_epoch_ns(d: dt.datetime) -> int:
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


@dataclass(slots=True, frozen=True)
class QCSummary:
    """Amendment 1 §4 mechanical data-quality pass/fail summary (operational only)."""

    total_markets: int
    passing_markets: int
    excluded_markets: int
    passing_share_pct: float | None
    counts_by_reason: dict[str, int]


def compute_qc_summary(
    *,
    markets: list[dict[str, Any]],
    gaps: list[dict[str, Any]],
    clock_drifts: list[dict[str, Any]],
    now_ns: int | None = None,
    resolution_grace_seconds: float = 120.0,
) -> QCSummary:
    """Compute Amendment 1 §4 QC passing share over closed/ended markets."""
    ref_now_ns = now_ns if now_ns is not None else time.time_ns()
    grace_ns = int(max(0.0, resolution_grace_seconds) * 1_000_000_000)

    severe_gaps = _extract_severe_gaps(gaps)
    bad_drifts_ns = [
        int(d["ts_ns"])
        for d in clock_drifts
        if d.get("offset_ms") is not None and abs(float(d["offset_ms"])) > 100.0
    ]

    passing = 0
    excluded = 0
    counts: dict[str, int] = {}

    for m in markets:
        w_end_ns = (
            int(m["end_ts_ns"])
            if m.get("end_ts_ns") is not None
            else _parse_iso_ns(m.get("end_date"))
        )
        w_start_ns = (
            int(m["start_ts_ns"])
            if m.get("start_ts_ns") is not None
            else _parse_iso_ns(m.get("event_start_time"))
        )
        if w_start_ns is None and w_end_ns is not None:
            w_start_ns = w_end_ns - 900_000_000_000

        res_status = str(m.get("resolution_status") or "").strip().lower()
        is_closed = bool(m.get("closed")) or res_status == "voided_or_stale"
        is_past_grace = w_end_ns is not None and w_end_ns <= (ref_now_ns - grace_ns)
        if not is_closed and not is_past_grace:
            continue

        reasons: list[str] = []
        if not m.get("winning_outcome") or res_status in (
            "voided_or_stale",
            "pending_resolution",
            "unverified",
            "disputed",
        ):
            reasons.append("unverified_resolution")
        elif "price_to_beat" in m and m.get("price_to_beat") is None:
            reasons.append("missing_strike_price")

        if w_start_ns is not None and w_end_ns is not None:
            if any(
                g.get("recv_ts_ns") is not None and w_start_ns <= int(g["recv_ts_ns"]) <= w_end_ns
                for g in severe_gaps
            ):
                reasons.append("feed_gap_gt_5s")
            if any(w_start_ns <= ts <= w_end_ns for ts in bad_drifts_ns):
                reasons.append("clock_drift_gt_100ms")

        if reasons:
            excluded += 1
            for r in reasons:
                counts[r] = counts.get(r, 0) + 1
        else:
            passing += 1

    total = passing + excluded
    share_pct = round((passing / total) * 100.0, 1) if total > 0 else None
    return QCSummary(
        total_markets=total,
        passing_markets=passing,
        excluded_markets=excluded,
        passing_share_pct=share_pct,
        counts_by_reason=counts,
    )


@dataclass(slots=True, frozen=True)
class FeedUptimeEntry:
    """Operational uptime snapshot for a single feed."""

    feed: str
    connected: bool
    uptime_pct: float | None
    gap_count: int
    status: str


def collect_feed_uptimes(
    feeds: list[Any],
    *,
    db_heartbeats: list[dict[str, Any]] | None = None,
    run_elapsed_seconds: float | None = None,
    now_mono: float | None = None,
) -> list[FeedUptimeEntry]:
    """Build uptime % and UP/DOWN status per active feed (live stats or DB fallback)."""
    entries: list[FeedUptimeEntry] = []
    if feeds:
        cur_mono = now_mono if now_mono is not None else time.monotonic()
        for f in feeds:
            st = getattr(f, "stats", f)
            elapsed_s = max(0.0, cur_mono - float(st.started_mono))
            uptime_s = float(st.current_uptime_seconds())
            if elapsed_s > 0.0:
                uptime_pct = round(min(100.0, max(0.0, (uptime_s / elapsed_s) * 100.0)), 1)
            else:
                uptime_pct = 100.0 if st.connected else 0.0
            connected = bool(st.connected)
            entries.append(
                FeedUptimeEntry(
                    feed=str(st.feed),
                    connected=connected,
                    uptime_pct=uptime_pct,
                    gap_count=int(st.gap_count),
                    status="UP" if connected else "DOWN",
                )
            )
        return entries

    for hb in db_heartbeats or []:
        uptime_s = float(hb.get("uptime_seconds") or 0.0)
        db_uptime_pct: float | None = (
            round(min(100.0, max(0.0, (uptime_s / run_elapsed_seconds) * 100.0)), 1)
            if run_elapsed_seconds and run_elapsed_seconds > 0.0
            else None
        )
        connected = bool(hb.get("connected"))
        entries.append(
            FeedUptimeEntry(
                feed=str(hb["feed"]),
                connected=connected,
                uptime_pct=db_uptime_pct,
                gap_count=int(hb.get("gap_count") or 0),
                status="UP" if connected else "DOWN",
            )
        )
    return entries


def estimate_recent_growth_bytes_per_day(
    raw_dir: Path,
    *,
    now_s: float | None = None,
    lookback_days: int = 7,
    min_span_seconds: float = 60.0,
) -> float | None:
    """Estimate recent Parquet disk growth rate in bytes/day, or None if unavailable."""
    if not raw_dir.exists() or not raw_dir.is_dir():
        return None

    days = max(1, lookback_days)
    ref_now_s = now_s if now_s is not None else time.time()
    cutoff_date = (
        dt.datetime.fromtimestamp(ref_now_s, tz=dt.UTC) - dt.timedelta(days=days)
    ).date()
    cutoff_mtime = ref_now_s - (days * 86_400.0)

    samples: list[tuple[float, int]] = []

    def _walk(cur: Path) -> None:
        try:
            with os.scandir(cur) as it:
                for entry in it:
                    try:
                        if entry.is_dir(follow_symlinks=False):
                            if entry.name.startswith("date="):
                                part_str = entry.name.split("=", 1)[-1]
                                try:
                                    if dt.date.fromisoformat(part_str) < cutoff_date:
                                        continue
                                except ValueError:
                                    pass
                            _walk(Path(entry.path))
                        elif entry.is_file(follow_symlinks=False) and entry.name.endswith(".parquet"):
                            st = entry.stat(follow_symlinks=False)
                            mtime = float(st.st_mtime)
                            if mtime >= cutoff_mtime:
                                samples.append((mtime, int(st.st_size)))
                    except OSError:
                        # Tolerate files/dirs removed concurrently by compaction
                        continue
        except OSError:
            return

    _walk(raw_dir)
    if len(samples) < 2:
        return None

    min_mtime = min(m for m, _ in samples)
    max_mtime = max(m for m, _ in samples)
    span_s = max_mtime - min_mtime
    if span_s < min_span_seconds:
        return None

    total_bytes = sum(sz for _, sz in samples)
    if total_bytes <= 0:
        return None

    return total_bytes / (span_s / 86_400.0)


def estimate_disk_full_eta_days(
    free_bytes: int, growth_bytes_per_day: float | None
) -> float | None:
    """Compute estimated days until disk full from free bytes and daily growth rate."""
    if (
        growth_bytes_per_day is None
        or not math.isfinite(growth_bytes_per_day)
        or growth_bytes_per_day <= 0.0
    ):
        return None
    eta = max(0, free_bytes) / growth_bytes_per_day
    if not math.isfinite(eta):
        return None
    return round(eta, 1)


@dataclass(slots=True, frozen=True)
class DailySummaryReport:
    """Operational-only daily summary metrics (contains zero PnL/ROI/strategy data)."""

    region: str
    local_date: dt.date
    tz_abbrev: str
    generated_local_iso: str
    markets_recorded_today: int
    markets_recorded_total: int
    qc: QCSummary
    feed_uptimes: tuple[FeedUptimeEntry, ...]
    disk_used_percent: float
    disk_free_gb: float
    disk_full_eta_days: float | None
    gaps_24h: int
    outages_24h: int
    alerts_24h: int


def build_daily_summary_report(
    *,
    region: str,
    local_dt: dt.datetime,
    markets_recorded_today: int,
    markets_recorded_total: int,
    markets: list[dict[str, Any]],
    gaps: list[dict[str, Any]],
    clock_drifts: list[dict[str, Any]],
    disk: DiskStatus,
    disk_growth_bytes_per_day: float | None = None,
    feeds: list[Any] | None = None,
    db_heartbeats: list[dict[str, Any]] | None = None,
    run_elapsed_seconds: float | None = None,
    alerts_24h: int = 0,
    now_ns: int | None = None,
    now_mono: float | None = None,
) -> DailySummaryReport:
    """Pure builder assembling the 08:00 CET/CEST operational summary report."""
    ref_now_ns = now_ns if now_ns is not None else _dt_to_epoch_ns(local_dt)
    cutoff_24h_ns = ref_now_ns - 86_400 * 1_000_000_000

    qc = compute_qc_summary(
        markets=markets,
        gaps=gaps,
        clock_drifts=clock_drifts,
        now_ns=ref_now_ns,
    )
    uptimes = tuple(
        collect_feed_uptimes(
            feeds or [],
            db_heartbeats=db_heartbeats,
            run_elapsed_seconds=run_elapsed_seconds,
            now_mono=now_mono,
        )
    )
    eta_days = estimate_disk_full_eta_days(disk.free_bytes, disk_growth_bytes_per_day)

    gaps_24h = sum(
        1
        for g in gaps
        if g.get("recv_ts_ns") is not None and cutoff_24h_ns <= int(g["recv_ts_ns"]) <= ref_now_ns
    )
    severe_gaps = _extract_severe_gaps(gaps)
    outages_24h = sum(
        1
        for g in severe_gaps
        if g.get("recv_ts_ns") is not None and cutoff_24h_ns <= int(g["recv_ts_ns"]) <= ref_now_ns
    )
    tz_abbrev = local_dt.tzname() or "CET"

    return DailySummaryReport(
        region=region,
        local_date=local_dt.date(),
        tz_abbrev=tz_abbrev,
        generated_local_iso=f"{local_dt.strftime('%Y-%m-%d %H:%M')} {tz_abbrev}",
        markets_recorded_today=markets_recorded_today,
        markets_recorded_total=markets_recorded_total,
        qc=qc,
        feed_uptimes=uptimes,
        disk_used_percent=round(disk.used_percent, 1),
        disk_free_gb=round(disk.free_bytes / (1024**3), 1),
        disk_full_eta_days=eta_days,
        gaps_24h=gaps_24h,
        outages_24h=outages_24h,
        alerts_24h=alerts_24h,
    )


def format_daily_summary(report: DailySummaryReport) -> str:
    """Format the 08:00 CET/CEST operational summary for Telegram/Discord.

    Strictly contains zero ROI, PnL, win-rate, edge, Brier score, or strategy metrics.
    """
    qc = report.qc
    if qc.total_markets > 0 and qc.passing_share_pct is not None:
        qc_str = f"{qc.passing_share_pct:.1f}% ({qc.passing_markets}/{qc.total_markets})"
        if qc.counts_by_reason:
            reasons = ", ".join(f"{k}={v}" for k, v in sorted(qc.counts_by_reason.items()))
            qc_str += f" [excluded: {reasons}]"
    else:
        qc_str = "N/A (0/0)"

    if report.feed_uptimes:
        feeds_str = ", ".join(
            (
                f"{f.feed} {f.uptime_pct:.1f}% ({f.status})"
                if f.uptime_pct is not None
                else f"{f.feed} N/A ({f.status})"
            )
            for f in report.feed_uptimes
        )
    else:
        feeds_str = "none"

    eta_str = (
        f"{report.disk_full_eta_days:.1f} days"
        if report.disk_full_eta_days is not None
        else "N/A"
    )
    disk_str = (
        f"{report.disk_used_percent:.1f}% used | "
        f"{report.disk_free_gb:.1f} GB free | "
        f"Full ETA: {eta_str}"
    )

    lines = [
        f"Region: {report.region} | {report.generated_local_iso}",
        f"Markets: {report.markets_recorded_today} (24h) / {report.markets_recorded_total} total",
        f"QC Pass (Amendment 1 §4): {qc_str}",
        f"Feeds: {feeds_str}",
        f"Disk: {disk_str}",
        (
            f"Outages/Alerts (24h): {report.gaps_24h} gaps "
            f"({report.outages_24h} >5s) | {report.alerts_24h} alerts"
        ),
    ]
    return "\n".join(lines)


def truncate_alert_text(text: str, max_len: int) -> str:
    """Truncate alert payloads safely within platform limits without altering shorter text."""
    if max_len <= 0:
        return ""
    if len(text) <= max_len:
        return text
    if max_len <= len(_TRUNCATED_SUFFIX):
        return text[:max_len]
    return text[: max_len - len(_TRUNCATED_SUFFIX)] + _TRUNCATED_SUFFIX


class AlertManager:
    """Rate-limited Telegram & Discord alert sender."""

    def __init__(self, config: AlertsConfig, session: aiohttp.ClientSession | None = None) -> None:
        self._cfg = config
        self._session = session
        self._last_sent: dict[str, float] = {}
        self._triggered_events: deque[tuple[int, str, str]] = deque(maxlen=2000)

    @property
    def enabled(self) -> bool:
        has_tg = bool(self._cfg.telegram_bot_token and self._cfg.telegram_chat_id)
        has_dc = bool(self._cfg.discord_webhook_url)
        return has_tg or has_dc

    def _should_send(self, key: str, *, bypass_cooldown: bool = False) -> bool:
        now = time.monotonic()
        last = self._last_sent.get(key)
        if not bypass_cooldown and last is not None and (now - last) < self._cfg.cooldown_seconds:
            return False
        if len(self._last_sent) >= 5000 and key not in self._last_sent:
            oldest_key = min(self._last_sent, key=self._last_sent.__getitem__)
            self._last_sent.pop(oldest_key, None)
        self._last_sent[key] = now
        return True

    def count_recent_alerts(
        self, *, since_ts_ns: int, now_ts_ns: int | None = None
    ) -> int:
        """Count non-digest alerts triggered within [since_ts_ns, now_ts_ns]."""
        upper = now_ts_ns if now_ts_ns is not None else time.time_ns()
        return sum(1 for ts_ns, _, _ in self._triggered_events if since_ts_ns <= ts_ns <= upper)

    async def _post_with_retry(
        self,
        *,
        channel: str,
        url: str,
        payload: dict[str, Any],
        max_attempts: int = 2,
    ) -> bool:
        if self._session is None or self._session.closed:
            return False

        for attempt in range(1, max_attempts + 1):
            try:
                async with self._session.post(
                    url,
                    json=payload,
                    timeout=aiohttp.ClientTimeout(total=8.0),
                ) as resp:
                    if resp.status < 300:
                        return True
                    retryable = resp.status == 429 or resp.status >= 500
                    if retryable and attempt < max_attempts:
                        delay = 0.15
                        if resp.status == 429:
                            ra = resp.headers.get("Retry-After")
                            if ra is not None:
                                try:
                                    delay = min(1.5, max(0.05, float(ra)))
                                except ValueError:
                                    pass
                        await asyncio.sleep(delay)
                        continue
                    log.error(f"{channel}_alert_failed", status=resp.status)
                    return False
            except (aiohttp.ClientError, OSError, TimeoutError) as exc:
                safe_err = redact_sensitive_text(str(exc))
                if self._cfg.telegram_bot_token:
                    safe_err = safe_err.replace(self._cfg.telegram_bot_token, "[REDACTED]")
                if self._cfg.discord_webhook_url:
                    safe_err = safe_err.replace(self._cfg.discord_webhook_url, "[REDACTED]")
                if attempt < max_attempts:
                    await asyncio.sleep(0.15)
                    continue
                log.error(f"{channel}_alert_error", error=safe_err)
                return False
        return False

    async def send(
        self,
        key: str,
        title: str,
        body: str,
        severity: str = "WARN",
        *,
        bypass_cooldown: bool = False,
        ts_ns: int | None = None,
    ) -> bool:
        """Send an alert if not in cooldown; always logs locally."""
        if not self._should_send(key, bypass_cooldown=bypass_cooldown):
            return False

        if not key.startswith("daily_summary:"):
            self._triggered_events.append(
                (ts_ns if ts_ns is not None else time.time_ns(), key, severity)
            )

        if severity == "INFO":
            log.info("alert_triggered", alert_key=key, severity=severity, title=title, body=body)
        else:
            log.warning("alert_triggered", alert_key=key, severity=severity, title=title, body=body)

        if not self.enabled or self._session is None or self._session.closed:
            return False

        text = f"[{severity}] Plopp: {title}\n{body}"
        deliveries: list[Any] = []

        if self._cfg.telegram_bot_token and self._cfg.telegram_chat_id:
            url = f"https://api.telegram.org/bot{self._cfg.telegram_bot_token}/sendMessage"
            tg_payload = {
                "chat_id": self._cfg.telegram_chat_id,
                "text": truncate_alert_text(text, TELEGRAM_MAX_MESSAGE_LEN),
            }
            deliveries.append(
                self._post_with_retry(channel="telegram", url=url, payload=tg_payload)
            )

        if self._cfg.discord_webhook_url:
            dc_payload = {
                "content": truncate_alert_text(text, _DISCORD_SAFE_LIMIT),
            }
            deliveries.append(
                self._post_with_retry(
                    channel="discord",
                    url=self._cfg.discord_webhook_url,
                    payload=dc_payload,
                )
            )

        if not deliveries:
            return False
        results = await asyncio.gather(*deliveries)
        return any(results)


async def dispatch_daily_summary_if_due(
    *,
    config: AppConfig,
    db: MetadataDB,
    alerts: AlertManager,
    feeds: list[Any],
    scheduler: DailySummaryScheduler,
    now_utc: dt.datetime | None = None,
) -> bool:
    """Check schedule and dispatch the daily 08:00 Europe/Stockholm digest if due."""
    ref_utc = (
        now_utc.replace(tzinfo=dt.UTC)
        if now_utc is not None and now_utc.tzinfo is None
        else (now_utc.astimezone(dt.UTC) if now_utc is not None else dt.datetime.now(dt.UTC))
    )
    decision = scheduler.check(ref_utc)
    if not decision.should_send:
        return False

    scheduler.mark_sent(decision.local_date)
    now_ns_val = _dt_to_epoch_ns(ref_utc)
    snapshot = await db.get_daily_summary_snapshot(now_ns=now_ns_val)
    disk = await asyncio.to_thread(check_disk_usage, config.data_dir)
    growth_bpd = await asyncio.to_thread(
        estimate_recent_growth_bytes_per_day,
        config.raw_data_dir,
        now_s=ref_utc.timestamp(),
    )
    alerts_24h = alerts.count_recent_alerts(
        since_ts_ns=snapshot["cutoff_24h_ns"],
        now_ts_ns=now_ns_val,
    )

    report = build_daily_summary_report(
        region=config.region,
        local_dt=decision.local_dt,
        markets_recorded_today=int(snapshot["markets_recorded_today"]),
        markets_recorded_total=int(snapshot["markets_recorded_total"]),
        markets=snapshot["markets"],
        gaps=snapshot["gaps"],
        clock_drifts=snapshot["bad_clock_drifts"],
        disk=disk,
        disk_growth_bytes_per_day=growth_bpd,
        feeds=feeds,
        db_heartbeats=snapshot["feed_heartbeats"],
        run_elapsed_seconds=snapshot["run_elapsed_seconds"],
        alerts_24h=alerts_24h,
        now_ns=now_ns_val,
    )
    title = f"Daily Summary ({decision.local_date.isoformat()} {decision.tz_abbrev})"
    body = format_daily_summary(report)
    return await alerts.send(
        f"daily_summary:{decision.local_date.isoformat()}",
        title,
        body,
        severity="INFO",
        bypass_cooldown=True,
    )
