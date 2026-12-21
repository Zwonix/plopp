"""Read-only server-side aggregation, downsampling, status evaluation, and plain-language telemetry."""

from __future__ import annotations

import bisect
import datetime as dt
import math
import os
import re
import sqlite3
import time
from pathlib import Path
from typing import Any

from plopp.config import DashboardThresholds, timeframe_to_seconds

_SLUG_TF_RE = re.compile(r"-(\d+[mhd])-\d+$")
_SEVERE_REASONS = frozenset({"heartbeat_timeout", "ws_closed", "ws_exception"})


def infer_interval_seconds(market: dict[str, Any] | None, default: int = 900) -> int:
    """Infer market window duration in seconds from interval_s, timeframe, or slug."""
    if not market:
        return default
    raw_interval = market.get("interval_s")
    if raw_interval is not None:
        try:
            val = int(raw_interval)
            if val > 0:
                return val
        except (TypeError, ValueError):
            pass
    tf = market.get("timeframe")
    if isinstance(tf, str) and tf.strip():
        try:
            return timeframe_to_seconds(tf)
        except (TypeError, ValueError):
            pass
    slug = str(market.get("slug") or "").strip().lower()
    m = _SLUG_TF_RE.search(slug)
    if m:
        try:
            return timeframe_to_seconds(m.group(1))
        except (TypeError, ValueError):
            pass
    start_s = _fmt_iso_ts_s(market.get("event_start_time"))
    end_s = _fmt_iso_ts_s(market.get("end_date"))
    if start_s is not None and end_s is not None and end_s > start_s:
        return max(1, round(end_s - start_s))
    return default


def downsample_series(
    points: list[dict[str, Any]],
    max_points: int,
    value_key: str | None = None,
) -> list[dict[str, Any]]:
    """Downsample a chronological list to <= max_points while preserving extrema & endpoints."""
    if max_points <= 0 or len(points) <= max_points:
        return list(points)
    if max_points == 1:
        return [points[-1]]
    if max_points == 2:
        return [points[0], points[-1]]
    if max_points == 3:
        return [points[0], points[len(points) // 2], points[-1]]

    # Always keep first & last; split middle into buckets and pick min/max when value_key is given
    middle = points[1:-1]
    budget = max_points - 2
    if value_key is None:
        step = len(middle) / budget
        sampled = [middle[min(len(middle) - 1, int(i * step))] for i in range(budget)]
        return [points[0], *sampled, points[-1]]

    # Extrema-preserving LTTB-lite: pairs of (min, max) per bucket
    n_buckets = max(1, budget // 2)
    bucket_size = len(middle) / n_buckets
    out: list[dict[str, Any]] = [points[0]]
    for b in range(n_buckets):
        start = int(b * bucket_size)
        end = min(len(middle), int((b + 1) * bucket_size))
        if end <= start:
            continue
        chunk = middle[start:end]
        numeric = [
            (idx, float(item[value_key]))
            for idx, item in enumerate(chunk)
            if item.get(value_key) is not None
        ]
        if not numeric:
            out.append(chunk[0])
            continue
        min_idx = min(numeric, key=lambda t: t[1])[0]
        max_idx = max(numeric, key=lambda t: t[1])[0]
        if min_idx == max_idx:
            out.append(chunk[min_idx])
        elif min_idx < max_idx:
            out.append(chunk[min_idx])
            out.append(chunk[max_idx])
        else:
            out.append(chunk[max_idx])
            out.append(chunk[min_idx])
    out.append(points[-1])
    return out[:max_points]


def _fmt_hhmm_utc(ts_ns: int | None) -> str:
    if not ts_ns:
        return "--:--"
    return dt.datetime.fromtimestamp(ts_ns / 1e9, tz=dt.UTC).strftime("%H:%M")


def _fmt_iso_ts_s(val: str | None) -> float | None:
    if not val:
        return None
    s = val.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        return dt.datetime.fromisoformat(s).timestamp()
    except ValueError:
        return None


def _human_feed_name(feed: str, lang: str = "sv") -> str:
    mapping = {
        "polymarket_clob": ("Polymarket-flödet", "Polymarket feed"),
        "binance_spot": ("Binance-flödet", "Binance feed"),
    }
    sv, en = mapping.get(feed, (feed, feed))
    return sv if lang == "sv" else en


def evaluate_system_status(
    *,
    feeds: list[dict[str, Any]],
    recent_gaps: list[dict[str, Any]],
    latest_drift_ms: float | None,
    disk_used_pct: float,
    thresholds: DashboardThresholds,
    mode: str,
    now_ns: int,
) -> dict[str, Any]:
    """Compute plain-language hero status banner (green / yellow / red)."""
    uptime_vals = [float(f["uptime_pct"]) for f in feeds if f.get("uptime_pct") is not None]
    uptime_24h = round(min(uptime_vals), 2) if uptime_vals else (100.0 if feeds else 0.0)

    last_incident_ns: int | None = None
    if recent_gaps:
        last_incident_ns = max(int(g["recv_ts_ns"]) for g in recent_gaps)
    since_last_s = (
        max(0.0, (now_ns - last_incident_ns) / 1e9) if last_incident_ns is not None else None
    )

    if mode == "historical" and not feeds:
        return {
            "level": "warn",
            "headline_sv": "Historiskt visningsläge",
            "headline_en": "Historical read-only view",
            "reason_sv": "Ingen live-inspelning är aktiv just nu; visar sparad historisk data.",
            "reason_en": "No live recorder is running right now; displaying previously saved data.",
            "uptime_24h_pct": uptime_24h,
            "time_since_last_incident_s": since_last_s,
        }

    # Check ERROR conditions first (live feeds disconnected / severe drift / disk crit / low uptime)
    if mode in ("live", "demo"):
        disconnected = [f for f in feeds if not f.get("connected")]
        if disconnected:
            names_sv = ", ".join(_human_feed_name(f["feed"], "sv") for f in disconnected)
            names_en = ", ".join(_human_feed_name(f["feed"], "en") for f in disconnected)
            return {
                "level": "error",
                "headline_sv": "Inspelningen har problem",
                "headline_en": "Recording has issues",
                "reason_sv": f"{names_sv} är frånkopplat just nu och försöker återansluta automatiskt.",
                "reason_en": f"{names_en} is currently disconnected and attempting automatic reconnect.",
                "uptime_24h_pct": uptime_24h,
                "time_since_last_incident_s": since_last_s,
            }

        for f in feeds:
            lns = f.get("last_msg_ts_ns")
            if lns is not None:
                age_s = (now_ns - int(lns)) / 1e9
                if age_s >= thresholds.error_stale_seconds:
                    return {
                        "level": "error",
                        "headline_sv": "Inspelningen har problem",
                        "headline_en": "Recording has issues",
                        "reason_sv": f"{_human_feed_name(f['feed'], 'sv')} har inte skickat data på {age_s:.0f} sekunder.",
                        "reason_en": f"{_human_feed_name(f['feed'], 'en')} has been silent for {age_s:.0f} seconds.",
                        "uptime_24h_pct": uptime_24h,
                        "time_since_last_incident_s": since_last_s,
                    }

    if disk_used_pct >= thresholds.error_disk_pct:
        return {
            "level": "error",
            "headline_sv": "Inspelningen har problem",
            "headline_en": "Recording has issues",
            "reason_sv": f"Disken är nästan full ({disk_used_pct:.1f}% använd) — frigör utrymme snarast.",
            "reason_en": f"Disk is nearly full ({disk_used_pct:.1f}% used) — free space immediately.",
            "uptime_24h_pct": uptime_24h,
            "time_since_last_incident_s": since_last_s,
        }

    if latest_drift_ms is not None and abs(latest_drift_ms) >= thresholds.error_drift_ms:
        return {
            "level": "error",
            "headline_sv": "Inspelningen har problem",
            "headline_en": "Recording has issues",
            "reason_sv": f"Systemklockan driver med {latest_drift_ms:+.1f} ms (gräns {thresholds.error_drift_ms:.0f} ms).",
            "reason_en": f"System clock drift is {latest_drift_ms:+.1f} ms (limit {thresholds.error_drift_ms:.0f} ms).",
            "uptime_24h_pct": uptime_24h,
            "time_since_last_incident_s": since_last_s,
        }

    if feeds and uptime_24h < thresholds.error_uptime_pct:
        return {
            "level": "error",
            "headline_sv": "Inspelningen har problem",
            "headline_en": "Recording has issues",
            "reason_sv": f"Upptiden har sjunkit till {uptime_24h:.1f}% på grund av upprepade avbrott.",
            "reason_en": f"Feed uptime dropped to {uptime_24h:.1f}% due to repeated outages.",
            "uptime_24h_pct": uptime_24h,
            "time_since_last_incident_s": since_last_s,
        }

    # Check WARN conditions
    if disk_used_pct >= thresholds.warn_disk_pct:
        return {
            "level": "warn",
            "headline_sv": "Något behöver uppmärksamhet",
            "headline_en": "Something needs attention",
            "reason_sv": f"Disken börjar bli full ({disk_used_pct:.1f}% använd).",
            "reason_en": f"Disk usage is elevated ({disk_used_pct:.1f}% used).",
            "uptime_24h_pct": uptime_24h,
            "time_since_last_incident_s": since_last_s,
        }

    if latest_drift_ms is not None and abs(latest_drift_ms) >= thresholds.warn_drift_ms:
        return {
            "level": "warn",
            "headline_sv": "Något behöver uppmärksamhet",
            "headline_en": "Something needs attention",
            "reason_sv": f"Klockavvikelsen är {latest_drift_ms:+.1f} ms — kontrollera NTP/chrony.",
            "reason_en": f"Clock drift is {latest_drift_ms:+.1f} ms — check NTP/chrony.",
            "uptime_24h_pct": uptime_24h,
            "time_since_last_incident_s": since_last_s,
        }

    if mode in ("live", "demo"):
        for f in feeds:
            lns = f.get("last_msg_ts_ns")
            if lns is not None:
                age_s = (now_ns - int(lns)) / 1e9
                if age_s >= thresholds.warn_stale_seconds:
                    return {
                        "level": "warn",
                        "headline_sv": "Något behöver uppmärksamhet",
                        "headline_en": "Something needs attention",
                        "reason_sv": f"{_human_feed_name(f['feed'], 'sv')} har varit tyst i {age_s:.0f} sekunder.",
                        "reason_en": f"{_human_feed_name(f['feed'], 'en')} has been quiet for {age_s:.0f} seconds.",
                        "uptime_24h_pct": uptime_24h,
                        "time_since_last_incident_s": since_last_s,
                    }

    # Recent gap within last 24h (> warn_gap_seconds or severe disconnect reason)
    cutoff_24h_ns = now_ns - 86400 * 1_000_000_000
    gaps_24h = [g for g in recent_gaps if int(g["recv_ts_ns"]) >= cutoff_24h_ns]
    severe_24h = [
        g
        for g in gaps_24h
        if (g.get("gap_duration_ms") or 0.0) / 1000.0 >= thresholds.warn_gap_seconds
        or str(g.get("reason") or "") in _SEVERE_REASONS
    ]
    if severe_24h:
        latest = max(severe_24h, key=lambda g: int(g["recv_ts_ns"]))
        raw_dur = latest.get("gap_duration_ms")
        dur_s = float(raw_dur) / 1000.0 if raw_dur is not None else None
        hhmm = _fmt_hhmm_utc(int(latest["recv_ts_ns"]))
        if dur_s is not None and dur_s > 0:
            reason_sv = f"{_human_feed_name(latest['feed'], 'sv')} tystnade i {dur_s:.0f} sekunder kl {hhmm} UTC men återanslöts automatiskt."
            reason_en = f"{_human_feed_name(latest['feed'], 'en')} paused for {dur_s:.0f} seconds at {hhmm} UTC and reconnected automatically."
        else:
            reason_sv = f"{_human_feed_name(latest['feed'], 'sv')} hade ett avbrott ({latest.get('reason', 'gap')}) kl {hhmm} UTC och återanslöts automatiskt."
            reason_en = f"{_human_feed_name(latest['feed'], 'en')} experienced an interruption ({latest.get('reason', 'gap')}) at {hhmm} UTC and reconnected automatically."
        return {
            "level": "warn",
            "headline_sv": "Något behöver uppmärksamhet",
            "headline_en": "Something needs attention",
            "reason_sv": reason_sv,
            "reason_en": reason_en,
            "uptime_24h_pct": uptime_24h,
            "time_since_last_incident_s": since_last_s,
        }

    if feeds and uptime_24h < thresholds.warn_uptime_pct:
        return {
            "level": "warn",
            "headline_sv": "Något behöver uppmärksamhet",
            "headline_en": "Something needs attention",
            "reason_sv": f"Upptiden senaste dygnet är {uptime_24h:.2f}% (mål {thresholds.warn_uptime_pct:.0f}%).",
            "reason_en": f"24h uptime is {uptime_24h:.2f}% (target {thresholds.warn_uptime_pct:.0f}%).",
            "uptime_24h_pct": uptime_24h,
            "time_since_last_incident_s": since_last_s,
        }

    if mode == "historical":
        return {
            "level": "warn",
            "headline_sv": "Historiskt visningsläge",
            "headline_en": "Historical read-only view",
            "reason_sv": "Ingen live-inspelning är aktiv just nu; visar sparad historisk data.",
            "reason_en": "No live recorder is running right now; displaying previously saved data.",
            "uptime_24h_pct": uptime_24h,
            "time_since_last_incident_s": since_last_s,
        }

    # All clear!
    if gaps_24h:
        latest = max(gaps_24h, key=lambda g: int(g["recv_ts_ns"]))
        hhmm = _fmt_hhmm_utc(int(latest["recv_ts_ns"]))
        return {
            "level": "ok",
            "headline_sv": "Allt fungerar",
            "headline_en": "Everything is running smoothly",
            "reason_sv": f"Alla flöden är aktiva. En kort självkorrigering skedde kl {hhmm} UTC utan dataförlust.",
            "reason_en": f"All feeds are active. A brief auto-resync occurred at {hhmm} UTC.",
            "uptime_24h_pct": uptime_24h,
            "time_since_last_incident_s": since_last_s,
        }

    return {
        "level": "ok",
        "headline_sv": "Allt fungerar",
        "headline_en": "Everything is running smoothly",
        "reason_sv": "Alla marknadsflöden tar emot data i realtid utan avbrott.",
        "reason_en": "All market feeds are streaming live with zero active interruptions.",
        "uptime_24h_pct": uptime_24h,
        "time_since_last_incident_s": since_last_s,
    }


def build_calendar_progress(
    *,
    raw_dir: Path,
    markets_list: list[dict[str, Any]],
    gap_events: list[dict[str, Any]],
    thresholds: DashboardThresholds,
) -> dict[str, Any]:
    """Build 28-day recording progress ring and day-by-day calendar strip."""
    recorded_dates: set[str] = set()
    if raw_dir.exists():
        try:
            for d in raw_dir.glob("source=*/table=*/date=*"):
                if d.is_dir():
                    d_part = d.name.split("=", 1)[-1]
                    try:
                        dt.date.fromisoformat(d_part)
                    except ValueError:
                        continue
                    recorded_dates.add(d_part)
        except OSError:
            pass

    mkts_by_date: dict[str, int] = {}
    for m in markets_list:
        ts_ns = m.get("discovered_ts_ns")
        if ts_ns:
            d_str = dt.datetime.fromtimestamp(ts_ns / 1e9, tz=dt.UTC).strftime("%Y-%m-%d")
            mkts_by_date[d_str] = mkts_by_date.get(d_str, 0) + 1
            recorded_dates.add(d_str)

    gaps_by_date: dict[str, int] = {}
    for g in gap_events:
        d_str = dt.datetime.fromtimestamp(g["recv_ts_ns"] / 1e9, tz=dt.UTC).strftime("%Y-%m-%d")
        gaps_by_date[d_str] = gaps_by_date.get(d_str, 0) + 1

    today = dt.datetime.now(dt.UTC).date()
    if recorded_dates:
        start_date = dt.date.fromisoformat(min(recorded_dates))
    else:
        start_date = today

    target_days = thresholds.target_days
    cutoff_day_index = round(target_days * thresholds.holdout_ratio)  # e.g. 21
    cutoff_date = (start_date + dt.timedelta(days=cutoff_day_index)).isoformat()

    calendar: list[dict[str, Any]] = []
    days_recorded = 0
    for idx in range(target_days):
        cur_date = start_date + dt.timedelta(days=idx)
        d_str = cur_date.isoformat()
        mkt_cnt = mkts_by_date.get(d_str, 0)
        gap_cnt = gaps_by_date.get(d_str, 0)

        if cur_date > today or (d_str not in recorded_dates and cur_date >= today):
            status = "future"
        elif d_str not in recorded_dates:
            status = "partial"
        else:
            days_recorded += 1
            if gap_cnt >= 3:
                status = "gaps"
            elif mkt_cnt >= 48 or cur_date < today:
                status = "complete"
            else:
                status = "partial"

        calendar.append(
            {
                "day_number": idx + 1,
                "date_utc": d_str,
                "status": status,
                "markets_count": mkt_cnt,
                "gap_count": gap_cnt,
                "is_holdout": idx >= cutoff_day_index,
            }
        )

    progress_pct = round(min(100.0, (days_recorded / max(1, target_days)) * 100.0), 1)
    return {
        "days_recorded": days_recorded,
        "target_days": target_days,
        "min_days": thresholds.min_days,
        "progress_pct": progress_pct,
        "holdout_ratio": thresholds.holdout_ratio,
        "holdout_cutoff_day": cutoff_day_index,
        "holdout_cutoff_date": cutoff_date,
        "calendar": calendar,
    }


def compute_quality_and_power(
    *,
    markets_list: list[dict[str, Any]],
    gap_events: list[dict[str, Any]],
    clock_drift_history: list[dict[str, Any]],
    thresholds: DashboardThresholds,
) -> dict[str, Any]:
    """Apply Amendment 1 exclusion rules mechanically & compute Module J power progress."""
    total = len(markets_list)
    resolved = 0
    up_count = 0
    down_count = 0
    passing = 0
    excluded = 0

    bad_drift_ns = sorted(
        int(d["ts_ns"])
        for d in clock_drift_history
        if d.get("offset_ms") is not None and abs(float(d["offset_ms"])) > thresholds.error_drift_ms
    )
    severe_gap_ns = sorted(
        int(g["recv_ts_ns"])
        for g in gap_events
        if (g.get("gap_duration_ms") or 0.0) / 1000.0 > thresholds.warn_gap_seconds
        or str(g.get("reason") or "") in _SEVERE_REASONS
    )

    def _has_in_range(sorted_ts: list[int], lo: int, hi: int) -> bool:
        if not sorted_ts:
            return False
        idx = bisect.bisect_left(sorted_ts, lo)
        return idx < len(sorted_ts) and sorted_ts[idx] <= hi

    for m in markets_list:
        if m.get("winning_outcome"):
            resolved += 1
            if m["winning_outcome"] == "Up":
                up_count += 1
            elif m["winning_outcome"] == "Down":
                down_count += 1

        end_s = _fmt_iso_ts_s(m.get("end_date"))
        start_s = _fmt_iso_ts_s(m.get("event_start_time"))
        if start_s is None and end_s is not None:
            start_s = end_s - float(infer_interval_seconds(m))

        res_status = str(m.get("resolution_status") or "").strip().lower()
        is_excluded = False
        if (m.get("closed") or res_status == "voided_or_stale") and not m.get("winning_outcome"):
            is_excluded = True
        elif start_s is not None and end_s is not None:
            w_start_ns = int(start_s * 1e9)
            w_end_ns = int(end_s * 1e9)
            if _has_in_range(severe_gap_ns, w_start_ns, w_end_ns) or _has_in_range(
                bad_drift_ns, w_start_ns, w_end_ns
            ):
                is_excluded = True

        if is_excluded:
            excluded += 1
        else:
            passing += 1

    quality_pct = round((passing / total) * 100.0, 1) if total > 0 else 100.0
    target_n = thresholds.power_target_markets
    return {
        "total_markets": total,
        "resolved_markets": resolved,
        "up_count": up_count,
        "down_count": down_count,
        "passing_windows": passing,
        "excluded_windows": excluded,
        "quality_score_pct": quality_pct,
        "power_target_markets": target_n,
        "power_pct": round(min(100.0, (resolved / max(1, target_n)) * 100.0), 1),
        "remaining_markets": max(0, target_n - resolved),
    }


def build_feed_health_cards(
    *,
    feeds: list[dict[str, Any]],
    live: dict[str, Any] | None,
    latest_drift: dict[str, Any] | None,
    disk: dict[str, Any],
    backup_dir: Path,
    thresholds: DashboardThresholds,
    mode: str,
    now_ns: int,
) -> list[dict[str, Any]]:
    """Build the 7 visual feed-health cards with plain explanations and sparklines."""
    live_feeds = {f["feed"]: f for f in (live or {}).get("feeds", [])}
    db_feeds = {f["feed"]: f for f in feeds}
    hist = (live or {}).get("price_history", [])
    poly_spark = [round(float(p.get("poly_msg_rate", 0.0)), 2) for p in hist[-30:]]
    bin_spark = [round(float(p.get("binance_msg_rate", 0.0)), 2) for p in hist[-30:]]

    def _feed_card(
        cid: str,
        icon: str,
        label_sv: str,
        label_en: str,
        feed_key: str,
        spark: list[float],
        rate_scale: float = 1.0,
    ) -> dict[str, Any]:
        lf = live_feeds.get(feed_key) or db_feeds.get(feed_key)
        if lf is None:
            return {
                "id": cid,
                "icon": icon,
                "label_sv": label_sv,
                "label_en": label_en,
                "status": "warn",
                "rate_per_s": 0.0,
                "sparkline": spark,
                "last_age_s": None,
                "value_text": "--",
                "explanation_sv": "Ingen data inspelad ännu.",
                "explanation_en": "No data recorded yet.",
                "action_sv": "Starta inspelningen om den inte redan körs.",
                "action_en": "Start the recorder if it is not running.",
            }
        connected = bool(lf.get("connected"))
        lns = lf.get("last_msg_ts_ns")
        age_s = round(max(0.0, (now_ns - int(lns)) / 1e9), 1) if lns else None
        raw_rate = float(lf.get("instant_msg_rate", lf.get("msg_rate_per_s", 0.0)))
        rate = round(raw_rate * rate_scale, 1)

        status = "ok"
        expl_sv = "Tar emot uppdateringar normalt."
        expl_en = "Receiving updates normally."
        act_sv = ""
        act_en = ""

        if mode in ("live", "demo") and not connected:
            status = "error"
            expl_sv = "Anslutningen är bruten just nu."
            expl_en = "Connection is currently offline."
            act_sv = "Vänta på automatisk återanslutning eller kontrollera nätverket."
            act_en = "Wait for auto-reconnect or check network connectivity."
        elif mode in ("live", "demo") and age_s is not None and age_s >= thresholds.error_stale_seconds:
            status = "error"
            expl_sv = f"Tyst i {age_s:.0f} s."
            expl_en = f"Silent for {age_s:.0f} s."
            act_sv = "Kontrollera loggarna om det fortsätter."
            act_en = "Check logs if this persists."
        elif mode in ("live", "demo") and age_s is not None and age_s >= thresholds.warn_stale_seconds:
            status = "warn"
            expl_sv = f"Inga nya meddelanden på {age_s:.0f} s."
            expl_en = f"No new messages for {age_s:.0f} s."
            act_sv = "Avvakta några sekunder."
            act_en = "Wait a few seconds."
        elif mode == "historical":
            status = "ok" if lf.get("total_messages", 0) > 0 else "warn"
            expl_sv = f"{int(lf.get('total_messages', 0)):,} meddelanden sparade."
            expl_en = f"{int(lf.get('total_messages', 0)):,} messages saved."

        return {
            "id": cid,
            "icon": icon,
            "label_sv": label_sv,
            "label_en": label_en,
            "status": status,
            "rate_per_s": rate,
            "sparkline": spark,
            "last_age_s": age_s,
            "value_text": f"{rate} /s",
            "explanation_sv": expl_sv,
            "explanation_en": expl_en,
            "action_sv": act_sv,
            "action_en": act_en,
        }

    cards = [
        _feed_card("polymarket_book", "book", "Polymarket CLOB (totalt)", "Polymarket CLOB (combined)", "polymarket_clob", poly_spark, 1.0),
        _feed_card("polymarket_trades", "trade", "Polymarket avslut (CLOB-ström)", "Polymarket Trades (CLOB feed)", "polymarket_clob", poly_spark, 1.0),
        _feed_card("binance_depth", "book", "Binance Spot (totalt)", "Binance Spot (combined)", "binance_spot", bin_spark, 1.0),
        _feed_card("binance_trades", "trade", "Binance avslut (Spot-ström)", "Binance Trades (Spot feed)", "binance_spot", bin_spark, 1.0),
    ]

    # 5. Clock sync
    drift_ms = latest_drift.get("offset_ms") if latest_drift else None
    drift_age_s = (
        round(max(0.0, (now_ns - int(latest_drift["ts_ns"])) / 1e9), 1)
        if latest_drift and latest_drift.get("ts_ns")
        else None
    )
    if drift_ms is None:
        c_status, c_val = "warn", "-- ms"
        c_sv, c_en = "Väntar på klockmätning.", "Waiting for clock probe."
        c_act_sv, c_act_en = "Kontrollera att NTP fungerar.", "Verify NTP reachability."
    elif abs(float(drift_ms)) >= thresholds.error_drift_ms:
        c_status, c_val = "error", f"{float(drift_ms):+.1f} ms"
        c_sv, c_en = "Klockan driver för mycket.", "Clock drift exceeds safe limit."
        c_act_sv, c_act_en = "Aktivera chrony / Windows Time-synk.", "Enable chrony / Windows Time sync."
    elif abs(float(drift_ms)) >= thresholds.warn_drift_ms:
        c_status, c_val = "warn", f"{float(drift_ms):+.1f} ms"
        c_sv, c_en = "Måttlig klockavvikelse.", "Moderate clock offset."
        c_act_sv, c_act_en = "Övervaka NTP-synk.", "Monitor NTP synchronization."
    else:
        c_status, c_val = "ok", f"{float(drift_ms):+.1f} ms"
        c_sv, c_en = "Klockan är exakt synkad.", "Clock is accurately synced."
        c_act_sv, c_act_en = "", ""
    cards.append(
        {
            "id": "clock_sync",
            "icon": "clock",
            "label_sv": "Klocksynk",
            "label_en": "Clock Sync",
            "status": c_status,
            "rate_per_s": None,
            "sparkline": [],
            "last_age_s": drift_age_s,
            "value_text": c_val,
            "explanation_sv": c_sv,
            "explanation_en": c_en,
            "action_sv": c_act_sv,
            "action_en": c_act_en,
        }
    )

    # 6. Disk space
    used_pct = float(disk.get("used_percent", 0.0))
    if used_pct >= thresholds.error_disk_pct:
        d_status = "error"
        d_sv, d_en = "Disken är kritiskt full.", "Disk is critically full."
        d_act_sv, d_act_en = "Flytta gamla backuper eller rensa utrymme.", "Archive backups or free disk space."
    elif used_pct >= thresholds.warn_disk_pct:
        d_status = "warn"
        d_sv, d_en = "Diskutrymmet minskar.", "Disk space is getting low."
        d_act_sv, d_act_en = "Planera att frigöra utrymme snart.", "Plan to free space soon."
    else:
        d_status = "ok"
        d_sv, d_en = f"{disk.get('free_gb', '--')} GB ledigt.", f"{disk.get('free_gb', '--')} GB free."
        d_act_sv, d_act_en = "", ""
    cards.append(
        {
            "id": "disk",
            "icon": "disk",
            "label_sv": "Diskutrymme",
            "label_en": "Disk Space",
            "status": d_status,
            "rate_per_s": None,
            "sparkline": [],
            "last_age_s": 0.0,
            "value_text": f"{used_pct:.1f}%",
            "explanation_sv": d_sv,
            "explanation_en": d_en,
            "action_sv": d_act_sv,
            "action_en": d_act_en,
        }
    )

    # 7. Backups
    archives = sorted(backup_dir.glob("plopp-backup-*.tar.gz")) if backup_dir.exists() else []
    if archives:
        latest_bkp = archives[-1]
        b_age_s = max(0.0, time.time() - latest_bkp.stat().st_mtime)
        if b_age_s > 48 * 3600:
            b_status = "warn"
            b_sv = "Senaste backup är äldre än 48 timmar."
            b_en = "Latest backup is older than 48 hours."
            b_act_sv, b_act_en = "Kör `plopp backup`.", "Run `plopp backup`."
        else:
            b_status = "ok"
            b_sv = f"{len(archives)} komprimerad backup sparad."
            b_en = f"{len(archives)} compressed backup(s) saved."
            b_act_sv, b_act_en = "", ""
        b_val = f"{len(archives)} st"
    else:
        b_age_s = None
        b_status = "warn"
        b_sv = "Ingen daglig backup har körts än."
        b_en = "No daily backup archive created yet."
        b_act_sv = "Kör `plopp backup` efter första dygnet."
        b_act_en = "Run `plopp backup` after the first closed day."
        b_val = "0 st"

    cards.append(
        {
            "id": "backups",
            "icon": "backup",
            "label_sv": "Backuper",
            "label_en": "Backups",
            "status": b_status,
            "rate_per_s": None,
            "sparkline": [],
            "last_age_s": round(b_age_s, 1) if b_age_s is not None else None,
            "value_text": b_val,
            "explanation_sv": b_sv,
            "explanation_en": b_en,
            "action_sv": b_act_sv,
            "action_en": b_act_en,
        }
    )

    return cards


def _percentile(sorted_vals: list[float], pct: float) -> float | None:
    if not sorted_vals:
        return None
    if len(sorted_vals) == 1:
        return round(sorted_vals[0], 2)
    idx = (len(sorted_vals) - 1) * pct
    lo = math.floor(idx)
    hi = math.ceil(idx)
    if lo == hi:
        return round(sorted_vals[lo], 2)
    frac = idx - lo
    return round(sorted_vals[lo] * (1.0 - frac) + sorted_vals[hi] * frac, 2)


def compute_latency_detail(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    """Compute p50, p95, verdict, and capped sparkline per endpoint."""
    rows = conn.execute(
        """
        SELECT ts_ns, region, target, rtt_ms
        FROM (
            SELECT id, ts_ns, region, target, rtt_ms,
                   ROW_NUMBER() OVER (PARTITION BY region, target ORDER BY id DESC) AS rn
            FROM latency_probes
            WHERE rtt_ms IS NOT NULL
        )
        WHERE rn <= 500
        ORDER BY id DESC
        """
    ).fetchall()

    grouped: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for r in reversed(rows):
        key = (str(r["region"]), str(r["target"]))
        grouped.setdefault(key, []).append({"ts_ns": int(r["ts_ns"]), "rtt_ms": float(r["rtt_ms"])})

    out: list[dict[str, Any]] = []
    for (region, target), pts in sorted(grouped.items()):
        vals = sorted(p["rtt_ms"] for p in pts)
        p50 = _percentile(vals, 0.50) or 0.0
        p95 = _percentile(vals, 0.95) or 0.0
        avg = round(sum(vals) / len(vals), 2)
        if p50 < 80.0:
            verdict_sv, verdict_en, badge = "snabb", "fast", "ok"
        elif p50 <= 200.0:
            verdict_sv, verdict_en, badge = "okej", "okay", "warn"
        else:
            verdict_sv, verdict_en, badge = "långsam", "slow", "error"

        sampled = downsample_series(pts, 40, "rtt_ms")
        out.append(
            {
                "region": region,
                "target": target,
                "samples": len(vals),
                "p50_ms": p50,
                "p95_ms": p95,
                "avg_ms": avg,
                "verdict_sv": verdict_sv,
                "verdict_en": verdict_en,
                "badge": badge,
                "sparkline": [round(p["rtt_ms"], 2) for p in sampled],
            }
        )
    return out


def compute_data_growth(raw_dir: Path, free_bytes: int) -> dict[str, Any]:
    """Compute cumulative MB growth series, per-source breakdown, and disk-full ETA."""
    if not raw_dir.exists():
        return {
            "series": [],
            "by_source": [],
            "growth_mb_per_day": 0.0,
            "projected_days_left": None,
        }

    hourly_bytes: dict[str, int] = {}
    by_source: dict[str, dict[str, Any]] = {}
    min_mtime = None
    max_mtime = None
    total_bytes = 0

    def _walk_parquet(root: Path) -> None:
        nonlocal min_mtime, max_mtime, total_bytes
        try:
            with os.scandir(root) as it:
                for entry in it:
                    try:
                        if entry.is_dir(follow_symlinks=False):
                            _walk_parquet(Path(entry.path))
                        elif entry.is_file(follow_symlinks=False) and entry.name.endswith(".parquet"):
                            st = entry.stat(follow_symlinks=False)
                            sz = int(st.st_size)
                            total_bytes += sz
                            mtime = float(st.st_mtime)
                            min_mtime = mtime if min_mtime is None else min(min_mtime, mtime)
                            max_mtime = mtime if max_mtime is None else max(max_mtime, mtime)

                            pq_parts = Path(entry.path).parts
                            src = "other"
                            for part in pq_parts:
                                if part.startswith("source="):
                                    src = part.split("=", 1)[-1]
                                    break
                            e = by_source.setdefault(
                                src, {"source": src, "files": 0, "size_mb": 0.0, "_bytes": 0}
                            )
                            e["files"] += 1
                            e["_bytes"] += sz

                            hour_key = dt.datetime.fromtimestamp(mtime, tz=dt.UTC).strftime(
                                "%Y-%m-%d %H:00"
                            )
                            hourly_bytes[hour_key] = hourly_bytes.get(hour_key, 0) + sz
                    except OSError:
                        continue
        except OSError:
            return

    _walk_parquet(raw_dir)

    src_list = []
    for v in sorted(by_source.values(), key=lambda x: x["_bytes"], reverse=True):
        src_list.append(
            {"source": v["source"], "files": v["files"], "size_mb": round(v["_bytes"] / (1024**2), 3)}
        )

    cum = 0
    raw_series: list[dict[str, Any]] = []
    for hour_key in sorted(hourly_bytes.keys()):
        cum += hourly_bytes[hour_key]
        raw_series.append({"label": hour_key[5:], "total_mb": round(cum / (1024**2), 3)})

    series = downsample_series(raw_series, 60, "total_mb")

    growth_mb_per_day = 0.0
    projected_days_left: float | None = None
    if min_mtime is not None and max_mtime is not None and total_bytes > 0:
        span_days = max(1.0 / 24.0, (max_mtime - min_mtime) / 86400.0)
        growth_mb_per_day = round((total_bytes / (1024**2)) / span_days, 2)
        if growth_mb_per_day > 0.01:
            free_mb = free_bytes / (1024**2)
            projected_days_left = round(free_mb / growth_mb_per_day, 1)

    return {
        "series": series,
        "by_source": src_list,
        "growth_mb_per_day": growth_mb_per_day,
        "projected_days_left": projected_days_left,
    }


def build_plain_event_feed(
    *,
    markets_list: list[dict[str, Any]],
    gap_events: list[dict[str, Any]],
    live_events: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Produce a plain-language Swedish/English scrolling event log."""
    items: list[dict[str, Any]] = []

    for m in markets_list[:20]:
        ts_ns = m.get("discovered_ts_ns")
        if ts_ns:
            items.append(
                {
                    "ts_ms": int(ts_ns // 1_000_000),
                    "severity": "info",
                    "text_sv": f"Ny marknad hittad: {m['slug']}",
                    "text_en": f"New market discovered: {m['slug']}",
                }
            )
        if m.get("winning_outcome") and m.get("resolved_ts_ns"):
            items.append(
                {
                    "ts_ms": int(m["resolved_ts_ns"] // 1_000_000),
                    "severity": "ok",
                    "text_sv": f"Marknaden avgjordes: {m['winning_outcome']} ({m['slug']})",
                    "text_en": f"Market resolved: {m['winning_outcome']} ({m['slug']})",
                }
            )

    for g in gap_events[:20]:
        dur = g.get("gap_duration_ms")
        dur_str = f" ({dur / 1000.0:.1f} s)" if dur else ""
        items.append(
            {
                "ts_ms": int(g["recv_ts_ns"] // 1_000_000),
                "severity": "warn",
                "text_sv": f"{_human_feed_name(g['feed'], 'sv')}: {g['reason']}{dur_str} — reparerat automatiskt",
                "text_en": f"{_human_feed_name(g['feed'], 'en')}: {g['reason']}{dur_str} — auto-repaired",
            }
        )

    for ev in live_events[:20]:
        items.append(
            {
                "ts_ms": int(ev["ts_ms"]),
                "severity": str(ev.get("severity", "info")).lower(),
                "text_sv": f"{ev['kind']}: {ev['summary']}",
                "text_en": f"{ev['kind']}: {ev['summary']}",
            }
        )

    items.sort(key=lambda x: x["ts_ms"], reverse=True)
    return items[:40]
