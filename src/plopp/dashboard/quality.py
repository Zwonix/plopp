"""Data-quality metrics aggregator, Rich CLI report, and real-time HTTP/SSE dashboard."""

from __future__ import annotations

import asyncio
import base64
import datetime as dt
import hmac
import json
import os
import sqlite3
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any

import structlog
from aiohttp import web
from rich.console import Console
from rich.table import Table

from plopp.config import AppConfig
from plopp.dashboard.analytics import (
    build_calendar_progress,
    build_feed_health_cards,
    build_plain_event_feed,
    compute_data_growth,
    compute_latency_detail,
    compute_quality_and_power,
    downsample_series,
    evaluate_system_status,
)
from plopp.telemetry.alerts import check_disk_usage

if TYPE_CHECKING:
    from plopp.dashboard.demo import DemoDataGenerator
    from plopp.dashboard.live_state import LiveStateHub

_log = structlog.get_logger(__name__)
_STATIC_DIR = Path(__file__).parent / "static"
_ALLOWED_STATIC = {
    "styles.css": "text/css; charset=utf-8",
    "app.js": "application/javascript; charset=utf-8",
    "vendor/chart.umd.min.js": "application/javascript; charset=utf-8",
}

_GROWTH_CACHE: dict[str, tuple[float, dict[str, Any]]] = {}
_RAW_SCAN_CACHE: dict[str, tuple[float, dict[str, Any]]] = {}
_RO_LIVE_CACHE: dict[str, tuple[float, dict[str, Any] | None]] = {}
_RAW_CACHE_MIN_FILES = 500
_RAW_CACHE_TTL_S = 60.0
_RO_LIVE_TTL_S = 2.5


def _has_active_recorder(
    run_row: dict[str, Any] | sqlite3.Row | None,
    feeds: list[dict[str, Any]],
    now_ns_val: int,
) -> bool:
    """Detect active recorder process across isolated OS processes via open run + fresh heartbeat."""
    if not run_row or run_row["stopped_ts_ns"] is not None:
        return False
    if not feeds:
        return False
    return any(
        f.get("updated_ts_ns") is not None and (now_ns_val - int(f["updated_ts_ns"])) <= 90_000_000_000
        for f in feeds
    )


def _latest_parquet_rows(raw_dir: Path, source: str, table: str, *, max_files: int = 8, max_rows: int = 180) -> list[dict[str, Any]]:
    """Read newest rows strictly read-only from only the latest partition/files (fast ~3ms tail)."""
    import pyarrow.parquet as pq

    tbl_dir = raw_dir / f"source={source}" / f"table={table}"
    if not tbl_dir.is_dir():
        return []
    date_dirs = sorted(
        (d for d in tbl_dir.iterdir() if d.is_dir() and d.name.startswith("date=")),
        key=lambda d: d.name,
        reverse=True,
    )
    rows: list[dict[str, Any]] = []
    for ddir in date_dirs[:2]:
        files = sorted(
            (f for f in ddir.iterdir() if f.is_file() and f.name.endswith(".parquet")),
            key=lambda f: f.name,
            reverse=True,
        )
        for fp in files[:max_files]:
            try:
                tbl = pq.read_table(fp)
                rows.extend(tbl.to_pylist())
                if len(rows) >= max_rows:
                    break
            except (OSError, ValueError):
                continue
        # Stay on today's partition if we already got snapshots from it (avoids 3h midnight jumps)
        if rows or len(rows) >= max_rows:
            break
    rows.sort(key=lambda r: int(r.get("recv_ts_ns") or 0))
    return rows[-max_rows:]


def _build_ro_live_snapshot(
    *,
    config: AppConfig,
    run_row: dict[str, Any] | None,
    feeds: list[dict[str, Any]],
    markets_list: list[dict[str, Any]],
    fee_snapshots_list: list[dict[str, Any]],
) -> dict[str, Any] | None:
    """Synthesize a live telemetry snapshot read-only when dashboard runs in an isolated process."""
    cache_key = str(config.data_dir.resolve())
    now_m = time.monotonic()
    cached = _RO_LIVE_CACHE.get(cache_key)
    if cached is not None and (now_m - cached[0]) < _RO_LIVE_TTL_S:
        return cached[1]

    raw_dir = config.raw_data_dir
    poly_snaps = _latest_parquet_rows(raw_dir, "polymarket", "polymarket_book_snapshots", max_files=8, max_rows=360)
    poly_bba = _latest_parquet_rows(raw_dir, "polymarket", "polymarket_best_bid_ask", max_files=6, max_rows=240)
    bin_snaps = _latest_parquet_rows(raw_dir, "binance", "binance_book_snapshots", max_files=8, max_rows=240)
    poly_trades = _latest_parquet_rows(raw_dir, "polymarket", "polymarket_trades", max_files=4, max_rows=30)
    bin_trades = _latest_parquet_rows(raw_dir, "binance", "binance_trades", max_files=4, max_rows=30)

    # Pick active live market: prefer non-closed window with end_ts > now_s and earliest expiry
    now_s = time.time()
    best_mkt: dict[str, Any] | None = None
    live_candidates: list[tuple[float, dict[str, Any]]] = []
    fallback_candidates: list[tuple[float, dict[str, Any]]] = []
    for m in markets_list:
        end_str = m.get("end_date")
        end_ts = 0.0
        if end_str:
            try:
                s = str(end_str).strip()
                if s.endswith("Z"):
                    s = s[:-1] + "+00:00"
                end_ts = dt.datetime.fromisoformat(s).timestamp()
            except ValueError:
                end_ts = 0.0
        if not m.get("closed") and end_ts > now_s:
            live_candidates.append((end_ts, m))
        elif not m.get("closed") or end_ts >= now_s - 60.0:
            fallback_candidates.append((end_ts if end_ts > 0 else now_s + 900.0, m))
    if live_candidates:
        live_candidates.sort(key=lambda x: x[0])
        best_mkt_end, best_mkt = live_candidates[0]
    elif fallback_candidates:
        fallback_candidates.sort(key=lambda x: x[0])
        best_mkt_end, best_mkt = fallback_candidates[0]
    elif markets_list:
        best_mkt = markets_list[0]
        best_mkt_end = 0.0
    else:
        best_mkt_end = 0.0

    # Latest Polymarket Up & Down book snapshots for active market
    outcomes_map: dict[str, dict[str, Any]] = {}
    target_slug = best_mkt.get("slug") if best_mkt else (poly_snaps[-1]["market_slug"] if poly_snaps else None)
    for row in poly_snaps:
        if target_slug and row.get("market_slug") != target_slug:
            continue
        out = str(row.get("outcome") or "Up")
        outcomes_map[out] = {
            "asset_id": row.get("asset_id"),
            "synced": True,
            "tick_size": row.get("tick_size") or 0.01,
            "best_bid": row.get("best_bid"),
            "best_ask": row.get("best_ask"),
            "mid_price": row.get("mid_price"),
            "spread": row.get("spread"),
            "bids": list(row.get("bids") or [])[:12],
            "asks": list(row.get("asks") or [])[:12],
            "recv_ts_ns": row.get("recv_ts_ns"),
        }
    for row in poly_bba:
        if target_slug and row.get("market_slug") != target_slug:
            continue
        out = str(row.get("outcome") or "Up")
        cur = outcomes_map.get(out)
        if cur and int(row.get("recv_ts_ns") or 0) > int(cur.get("recv_ts_ns") or 0):
            bb, ba = row.get("best_bid"), row.get("best_ask")
            if bb is not None and ba is not None and 0.0 < bb < ba < 1.0:
                cur["best_bid"] = bb
                cur["best_ask"] = ba
                cur["mid_price"] = round((bb + ba) / 2.0, 4)
                cur["spread"] = round(ba - bb, 4)

    tf = str((best_mkt or {}).get("timeframe") or "15m")
    tf_secs = {"5m": 300, "15m": 900, "1h": 3600, "4h": 14400, "1d": 86400}.get(tf, 900)
    fee_json = next(
        (fs.get("fee_schedule_json") for fs in fee_snapshots_list if fs.get("fee_schedule_json")),
        None,
    )
    active_markets = []
    if best_mkt or outcomes_map:
        active_markets.append(
            {
                "slug": target_slug or "--",
                "condition_id": (best_mkt or {}).get("condition_id", ""),
                "question": (best_mkt or {}).get("question", target_slug or "Bitcoin Up or Down"),
                "timeframe": tf,
                "interval_s": tf_secs,
                "price_to_beat": (best_mkt or {}).get("price_to_beat"),
                "event_start_time": (best_mkt or {}).get("event_start_time"),
                "end_date": (best_mkt or {}).get("end_date"),
                "resolution_source": (best_mkt or {}).get("resolution_source"),
                "fee_type": (best_mkt or {}).get("fee_type"),
                "fee_schedule_json": fee_json,
                "end_ts": best_mkt_end if best_mkt_end > 0 else None,
                "outcomes": outcomes_map,
            }
        )

    bin_latest = bin_snaps[-1] if bin_snaps else None
    bin_data: dict[str, Any] = {}
    if bin_latest:
        bin_data = {
            "symbol": bin_latest.get("symbol", "BTCUSDT"),
            "synced": True,
            "last_update_id": bin_latest.get("last_update_id"),
            "best_bid": bin_latest.get("best_bid"),
            "best_ask": bin_latest.get("best_ask"),
            "mid_price": bin_latest.get("mid_price"),
            "spread": bin_latest.get("spread"),
            "bids": list(bin_latest.get("bids") or [])[:12],
            "asks": list(bin_latest.get("asks") or [])[:12],
        }

    # Build combined price_history strictly scoped to the active window (or recent 25m)
    window_start_ns = int((best_mkt_end - tf_secs) * 1_000_000_000) if best_mkt_end > tf_secs else 0
    recent_floor_ns = time.time_ns() - 25 * 60 * 1_000_000_000
    hist_floor_ns = max(window_start_ns, recent_floor_ns) if window_start_ns > 0 else recent_floor_ns

    poly_up_series = [
        (int(r["recv_ts_ns"]), r.get("mid_price"))
        for r in poly_snaps
        if (not target_slug or r.get("market_slug") == target_slug)
        and str(r.get("outcome") or "") == "Up"
        and r.get("mid_price") is not None
    ]
    p_idx = 0
    last_up: float | None = poly_up_series[0][1] if poly_up_series else None
    strike_val = (best_mkt or {}).get("price_to_beat")
    price_history: list[dict[str, Any]] = []
    filtered_bins = [r for r in bin_snaps if int(r["recv_ts_ns"]) >= hist_floor_ns] or bin_snaps[-30:]
    for b_row in filtered_bins[-90:]:
        ts_ns = int(b_row["recv_ts_ns"])
        while p_idx < len(poly_up_series) and poly_up_series[p_idx][0] <= ts_ns:
            last_up = poly_up_series[p_idx][1]
            p_idx += 1
        price_history.append(
            {
                "ts_ms": ts_ns // 1_000_000,
                "btc_mid": b_row.get("mid_price"),
                "poly_up_mid": last_up,
                "price_to_beat": strike_val,
                "active_slug": target_slug,
            }
        )

    merged_trades: list[dict[str, Any]] = []
    for tr in poly_trades:
        merged_trades.append(
            {
                "ts_ms": int(tr.get("exchange_ts_ms") or (int(tr["recv_ts_ns"]) // 1_000_000)),
                "source": "polymarket",
                "market": f"{tr.get('market_slug', '')} ({tr.get('outcome', '')})",
                "side": tr.get("side", ""),
                "price": tr.get("price"),
                "size": tr.get("size"),
            }
        )
    for tr in bin_trades:
        merged_trades.append(
            {
                "ts_ms": int(tr.get("trade_ts_ms") or (int(tr["recv_ts_ns"]) // 1_000_000)),
                "source": "binance",
                "market": tr.get("symbol", "BTCUSDT"),
                "side": "SELL" if tr.get("is_buyer_maker") else "BUY",
                "price": tr.get("price"),
                "size": tr.get("quantity"),
            }
        )
    merged_trades.sort(key=lambda t: int(t.get("ts_ms") or 0), reverse=True)

    run_started_ns = int((run_row or {}).get("started_ts_ns") or 0)
    snap: dict[str, Any] = {
        "run_id": str((run_row or {}).get("run_id") or ""),
        "region": config.region,
        "uptime_s": round(max(0.0, (time.time_ns() - run_started_ns) / 1e9), 1) if run_started_ns else 0.0,
        "writer": {},
        "feeds": [
            {
                "feed": f["feed"],
                "connected": f.get("connected", False),
                "uptime_seconds": f.get("uptime_seconds", 0.0),
                "total_messages": f.get("total_messages", 0),
                "avg_msg_rate": f.get("msg_rate_per_s", 0.0),
                "instant_msg_rate": f.get("msg_rate_per_s", 0.0),
                "gap_count": f.get("gap_count", 0),
                "last_msg_ts_ns": f.get("last_msg_ts_ns"),
            }
            for f in feeds
        ],
        "active_markets": active_markets,
        "binance": bin_data,
        "price_history": price_history,
        "recent_trades": merged_trades[:40],
        "recent_events": [],
    }
    _RO_LIVE_CACHE[cache_key] = (now_m, snap)
    return snap


def _dir_size_bytes(path: Path) -> int:
    if not path.exists():
        return 0
    total = 0

    def _walk(p: Path) -> None:
        nonlocal total
        with os.scandir(p) as it:
            for entry in it:
                if entry.is_dir(follow_symlinks=False):
                    _walk(Path(entry.path))
                elif entry.is_file(follow_symlinks=False) and entry.name.endswith(".parquet"):
                    total += int(entry.stat(follow_symlinks=False).st_size)

    _walk(path)
    return total


def _scan_raw_parquet_metrics(
    raw_dir: Path, free_bytes: int, *, use_cache: bool = True
) -> dict[str, Any]:
    """Single-pass os.scandir summary of .parquet files, ignoring non-Parquet archives (.rar/.tmp)."""
    key = str(raw_dir.resolve())
    now_m = time.monotonic()
    if use_cache:
        cached = _RAW_SCAN_CACHE.get(key)
        if cached is not None:
            cached_ts, cached_val = cached
            if (
                cached_val.get("parquet_file_count", 0) >= _RAW_CACHE_MIN_FILES
                and (now_m - cached_ts) < _RAW_CACHE_TTL_S
            ):
                return cached_val

    if not raw_dir.exists():
        return {
            "raw_bytes": 0,
            "parquet_file_count": 0,
            "partitions": {},
            "partitions_detail": [],
            "data_growth": compute_data_growth(raw_dir, free_bytes),
        }

    total_bytes = 0
    file_count = 0
    table_counts: dict[str, int] = {}
    table_bytes: dict[tuple[str, str], int] = {}
    hourly_bytes: dict[str, int] = {}
    by_source: dict[str, dict[str, Any]] = {}
    min_mtime: float | None = None
    max_mtime: float | None = None

    def _walk(cur_dir: Path, cur_src: str = "other", cur_tbl: str | None = None) -> None:
        nonlocal total_bytes, file_count, min_mtime, max_mtime
        with os.scandir(cur_dir) as it:
            for entry in it:
                name = entry.name
                if entry.is_dir(follow_symlinks=False):
                    nxt_src = name.split("=", 1)[-1] if name.startswith("source=") else cur_src
                    nxt_tbl = name.split("=", 1)[-1] if name.startswith("table=") else cur_tbl
                    _walk(Path(entry.path), nxt_src, nxt_tbl)
                elif entry.is_file(follow_symlinks=False) and name.endswith(".parquet"):
                    st = entry.stat(follow_symlinks=False)
                    sz = int(st.st_size)
                    mtime = float(st.st_mtime)
                    total_bytes += sz
                    file_count += 1
                    min_mtime = mtime if min_mtime is None else min(min_mtime, mtime)
                    max_mtime = mtime if max_mtime is None else max(max_mtime, mtime)

                    if cur_tbl is not None:
                        tkey = f"{cur_src}.{cur_tbl}"
                        table_counts[tkey] = table_counts.get(tkey, 0) + 1
                        table_bytes[(cur_src, cur_tbl)] = table_bytes.get((cur_src, cur_tbl), 0) + sz

                    s_ent = by_source.setdefault(
                        cur_src, {"source": cur_src, "files": 0, "size_mb": 0.0, "_bytes": 0}
                    )
                    s_ent["files"] += 1
                    s_ent["_bytes"] += sz

                    hour_key = dt.datetime.fromtimestamp(mtime, tz=dt.UTC).strftime(
                        "%Y-%m-%d %H:00"
                    )
                    hourly_bytes[hour_key] = hourly_bytes.get(hour_key, 0) + sz

    _walk(raw_dir)

    partitions_detail = [
        {
            "source": src,
            "table": tbl,
            "files": table_counts.get(f"{src}.{tbl}", 0),
            "size_mb": round(sz / (1024**2), 3),
        }
        for (src, tbl), sz in sorted(table_bytes.items())
    ]

    src_list = [
        {"source": v["source"], "files": v["files"], "size_mb": round(v["_bytes"] / (1024**2), 3)}
        for v in sorted(by_source.values(), key=lambda x: x["_bytes"], reverse=True)
    ]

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

    res = {
        "raw_bytes": total_bytes,
        "parquet_file_count": file_count,
        "partitions": table_counts,
        "partitions_detail": partitions_detail,
        "data_growth": {
            "series": series,
            "by_source": src_list,
            "growth_mb_per_day": growth_mb_per_day,
            "projected_days_left": projected_days_left,
        },
    }
    _RAW_SCAN_CACHE[key] = (now_m, res)
    return res


def _cached_data_growth(raw_dir: Path, free_bytes: int) -> dict[str, Any]:
    key = str(raw_dir.resolve())
    now_m = time.monotonic()
    cached = _GROWTH_CACHE.get(key)
    if cached is not None and (now_m - cached[0]) < 15.0:
        return cached[1]
    res = compute_data_growth(raw_dir, free_bytes)
    _GROWTH_CACHE[key] = (now_m, res)
    return res


def _load_research_summary(db_path: Path = Path("research_out/experiments.sqlite")) -> dict[str, Any]:
    """Read-only summary of Phase 2 experiments for the Dashboard 'Forskning' section."""
    n_req_2pp = 4900
    empty: dict[str, Any] = {
        "global_trials": 0,
        "experiments_count": 0,
        "hypotheses_count": 0,
        "best": None,
        "recent": [],
        "n_req_2pp": n_req_2pp,
        "n_more_needed": n_req_2pp,
        "is_underpowered": True,
        "power_label": "UNDERPOWERED (PILOT - insufficient sample)",
    }
    if not db_path.exists():
        return empty
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        tr = conn.execute("SELECT value FROM global_counters WHERE name = 'global_trials'").fetchone()
        trials = int(tr["value"]) if tr else 0
        n_exp = int(conn.execute("SELECT COUNT(*) FROM experiments").fetchone()[0])
        n_hyp = int(conn.execute("SELECT COUNT(*) FROM hypotheses").fetchone()[0])
        best_row = conn.execute(
            """
            SELECT experiment_id, hypothesis_id, trial_number, n_trades,
                   net_roi, ci_low, ci_high, brier_model, brier_market, deflated_sharpe, created_utc
            FROM experiments
            WHERE status = 'completed' AND net_roi IS NOT NULL AND n_trades > 0
            ORDER BY ci_low DESC, net_roi DESC
            LIMIT 1
            """
        ).fetchone()
        recent = [
            dict(r)
            for r in conn.execute(
                """
                SELECT experiment_id, hypothesis_id, trial_number, n_trades,
                       net_roi, ci_low, ci_high, brier_model, brier_market, created_utc
                FROM experiments
                ORDER BY trial_number DESC
                LIMIT 8
                """
            ).fetchall()
        ]
        best_dict = dict(best_row) if best_row else None
        best_n_eff = int(best_dict["n_trades"]) if best_dict and best_dict.get("n_trades") else 0
        is_underpowered = best_n_eff < n_req_2pp
        return {
            "global_trials": trials,
            "experiments_count": n_exp,
            "hypotheses_count": n_hyp,
            "best": best_dict,
            "recent": recent,
            "n_req_2pp": n_req_2pp,
            "n_more_needed": max(0, n_req_2pp - best_n_eff),
            "is_underpowered": is_underpowered,
            "power_label": "UNDERPOWERED (PILOT - insufficient sample)" if is_underpowered else "POWERED",
        }
    except (sqlite3.Error, KeyError, TypeError, ValueError) as exc:
        _log.warning("research_summary_read_failed", path=str(db_path), error=str(exc))
        return empty
    finally:
        conn.close()


def _read_health_sql_snapshot(db_path: Path) -> tuple[list[dict[str, Any]], list[dict[str, Any]], dict[str, Any] | None, bool]:
    """Read lightweight feed, recent-gap, active-run, and clock-drift rows for health checks."""
    feeds: list[dict[str, Any]] = []
    gap_events_recent: list[dict[str, Any]] = []
    latest_drift: dict[str, Any] | None = None
    is_live_run = False
    if not db_path.exists():
        return feeds, gap_events_recent, latest_drift, False

    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        run_row = conn.execute(
            "SELECT started_ts_ns, stopped_ts_ns FROM recorder_runs ORDER BY started_ts_ns DESC LIMIT 1"
        ).fetchone()
        run_elapsed_s = None
        now_ns_val = time.time_ns()
        if run_row:
            end_ns = run_row["stopped_ts_ns"] or now_ns_val
            run_elapsed_s = max(1.0, (end_ns - run_row["started_ts_ns"]) / 1e9)

        for r in conn.execute("SELECT * FROM feed_heartbeats ORDER BY feed").fetchall():
            uptime_s = float(r["uptime_seconds"])
            uptime_pct = min(100.0, (uptime_s / run_elapsed_s) * 100.0) if run_elapsed_s else None
            msg_rate = float(r["total_messages"]) / uptime_s if uptime_s > 0 else 0.0
            feeds.append(
                {
                    "feed": r["feed"],
                    "connected": bool(r["connected"]),
                    "uptime_seconds": round(uptime_s, 1),
                    "uptime_pct": round(uptime_pct, 2) if uptime_pct is not None else None,
                    "total_messages": int(r["total_messages"]),
                    "msg_rate_per_s": round(msg_rate, 2),
                    "gap_count": int(r["gap_count"]),
                    "last_msg_ts_ns": r["last_msg_ts_ns"],
                    "updated_ts_ns": r["updated_ts_ns"],
                }
            )
        is_live_run = _has_active_recorder(run_row, feeds, now_ns_val)

        for r in conn.execute(
            """
            SELECT id, recv_ts_ns, feed, stream, reason, expected_seq, actual_seq, gap_duration_ms, details
            FROM gap_events
            WHERE reason != 'book_integrity_mismatch' OR COALESCE(gap_duration_ms, 0.0) > 5000.0
            ORDER BY id DESC
            LIMIT 200
            """
        ).fetchall():
            gap_events_recent.append(dict(r))

        if not gap_events_recent:
            for r in conn.execute(
                """
                SELECT id, recv_ts_ns, feed, stream, reason, expected_seq, actual_seq, gap_duration_ms, details
                FROM gap_events
                ORDER BY id DESC
                LIMIT 200
                """
            ).fetchall():
                gap_events_recent.append(dict(r))

        cd_row = conn.execute(
            "SELECT ts_ns, source, offset_ms, error FROM clock_drift ORDER BY id DESC LIMIT 1"
        ).fetchone()
        if cd_row:
            latest_drift = dict(cd_row)
    finally:
        conn.close()
    return feeds, gap_events_recent, latest_drift, is_live_run


def _merge_banner_feeds(
    feeds: list[dict[str, Any]], live_snapshot: dict[str, Any] | None
) -> list[dict[str, Any]]:
    if live_snapshot and live_snapshot.get("feeds"):
        return [
            {
                **lf,
                "uptime_pct": next(
                    (f.get("uptime_pct") for f in feeds if f["feed"] == lf["feed"]),
                    100.0 if lf.get("connected") else 0.0,
                ),
            }
            for lf in live_snapshot["feeds"]
        ]
    return feeds


def collect_fast_health(
    config: AppConfig,
    live_state: LiveStateHub | None = None,
    demo_generator: DemoDataGenerator | None = None,
) -> dict[str, Any]:
    """Zero-Parquet-scan /health evaluator (safe for 5s Docker healthcheck even at 3M+ files)."""
    if demo_generator is not None:
        payload = demo_generator.snapshot()
        banner = payload.get("banner", {})
        level = banner.get("level", "ok")
        return {
            "status": level,
            "code": 200,
            "region": config.region,
            "mode": payload.get("mode", "demo"),
            "uptime_24h_pct": banner.get("uptime_24h_pct"),
        }

    disk = check_disk_usage(config.data_dir)
    feeds, gap_events_recent, latest_drift, has_active_run = _read_health_sql_snapshot(
        config.metadata_db_path
    )
    mode = "live" if (live_state is not None or has_active_run) else "historical"
    live_snapshot = live_state.snapshot() if live_state is not None else None
    banner_feeds = _merge_banner_feeds(feeds, live_snapshot)
    banner = evaluate_system_status(
        feeds=banner_feeds,
        recent_gaps=gap_events_recent,
        latest_drift_ms=latest_drift.get("offset_ms") if latest_drift else None,
        disk_used_pct=round(disk.used_percent, 2),
        thresholds=config.telemetry.dashboard_thresholds,
        mode=mode,
        now_ns=time.time_ns(),
    )
    level = banner.get("level", "ok")
    status_code = 503 if mode == "live" and level == "error" else 200
    return {
        "status": level,
        "code": status_code,
        "region": config.region,
        "mode": mode,
        "uptime_24h_pct": banner.get("uptime_24h_pct"),
    }


def collect_quality_metrics(
    config: AppConfig,
    live_state: LiveStateHub | None = None,
) -> dict[str, Any]:
    """Read SQLite metadata, Parquet partition stats, and optional live state."""
    db_path = config.metadata_db_path
    disk = check_disk_usage(config.data_dir)
    raw_scan = _scan_raw_parquet_metrics(config.raw_data_dir, disk.free_bytes)
    raw_bytes = int(raw_scan["raw_bytes"])
    parquet_file_count = int(raw_scan["parquet_file_count"])
    table_counts: dict[str, int] = raw_scan["partitions"]
    partitions_detail: list[dict[str, Any]] = raw_scan["partitions_detail"]
    data_growth: dict[str, Any] = raw_scan["data_growth"]

    feeds: list[dict[str, Any]] = []
    gaps_summary: list[dict[str, Any]] = []
    gap_events_recent: list[dict[str, Any]] = []
    latest_drift: dict[str, Any] | None = None
    drift_stats: dict[str, Any] = {}
    clock_drift_history: list[dict[str, Any]] = []
    latency_stats: list[dict[str, Any]] = []
    latency_detail: list[dict[str, Any]] = []
    market_summary: dict[str, int] = {"total": 0, "resolved": 0, "active": 0}
    markets_list: list[dict[str, Any]] = []
    fee_snapshot_count = 0
    fee_snapshots_list: list[dict[str, Any]] = []
    outage_gaps: list[dict[str, Any]] = []
    bad_drifts_full: list[dict[str, Any]] = []
    markets_all_light: list[dict[str, Any]] = []
    thresholds = config.telemetry.dashboard_thresholds

    runs: list[dict[str, Any]] = []
    if db_path.exists():
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
        conn.row_factory = sqlite3.Row
        try:
            run_row = conn.execute(
                "SELECT started_ts_ns, stopped_ts_ns FROM recorder_runs ORDER BY started_ts_ns DESC LIMIT 1"
            ).fetchone()
            run_elapsed_s = None
            if run_row:
                end_ns = run_row["stopped_ts_ns"] or int(
                    dt.datetime.now(dt.UTC).timestamp() * 1e9
                )
                run_elapsed_s = max(1.0, (end_ns - run_row["started_ts_ns"]) / 1e9)

            for r in conn.execute("SELECT * FROM feed_heartbeats ORDER BY feed").fetchall():
                uptime_s = float(r["uptime_seconds"])
                uptime_pct = (
                    min(100.0, (uptime_s / run_elapsed_s) * 100.0) if run_elapsed_s else None
                )
                msg_rate = float(r["total_messages"]) / uptime_s if uptime_s > 0 else 0.0
                feeds.append(
                    {
                        "feed": r["feed"],
                        "connected": bool(r["connected"]),
                        "uptime_seconds": round(uptime_s, 1),
                        "uptime_pct": round(uptime_pct, 2) if uptime_pct is not None else None,
                        "total_messages": int(r["total_messages"]),
                        "msg_rate_per_s": round(msg_rate, 2),
                        "gap_count": int(r["gap_count"]),
                        "last_msg_ts_ns": r["last_msg_ts_ns"],
                        "updated_ts_ns": r["updated_ts_ns"],
                    }
                )

            for r in conn.execute(
                """
                SELECT feed, reason, COUNT(*) AS cnt, COALESCE(SUM(gap_duration_ms), 0.0) AS total_ms
                FROM gap_events
                GROUP BY feed, reason
                ORDER BY cnt DESC
                """
            ).fetchall():
                gaps_summary.append(dict(r))

            for r in conn.execute(
                """
                SELECT id, recv_ts_ns, feed, stream, reason, expected_seq, actual_seq, gap_duration_ms, details
                FROM gap_events
                WHERE reason != 'book_integrity_mismatch' OR COALESCE(gap_duration_ms, 0.0) > 5000.0
                ORDER BY id DESC
                LIMIT 2000
                """
            ).fetchall():
                outage_gaps.append(dict(r))

            gap_events_recent = outage_gaps[:200] if outage_gaps else []
            if not gap_events_recent:
                for r in conn.execute(
                    """
                    SELECT id, recv_ts_ns, feed, stream, reason, expected_seq, actual_seq, gap_duration_ms, details
                    FROM gap_events
                    ORDER BY id DESC
                    LIMIT 200
                    """
                ).fetchall():
                    gap_events_recent.append(dict(r))

            cd_row = conn.execute(
                "SELECT ts_ns, source, offset_ms, error FROM clock_drift ORDER BY id DESC LIMIT 1"
            ).fetchone()
            if cd_row:
                latest_drift = dict(cd_row)
            cd_agg = conn.execute(
                "SELECT COUNT(*) AS n, MAX(ABS(offset_ms)) AS max_abs_ms, AVG(offset_ms) AS mean_ms FROM clock_drift WHERE offset_ms IS NOT NULL"
            ).fetchone()
            if cd_agg:
                drift_stats = dict(cd_agg)

            for r in conn.execute(
                "SELECT ts_ns, offset_ms FROM clock_drift WHERE offset_ms IS NOT NULL AND ABS(offset_ms) > ?",
                (thresholds.error_drift_ms,),
            ).fetchall():
                bad_drifts_full.append(dict(r))

            cd_hist_rows = conn.execute(
                """
                SELECT ts_ns, source, offset_ms, error
                FROM clock_drift
                ORDER BY id DESC
                LIMIT 120
                """
            ).fetchall()
            clock_drift_history = downsample_series(
                [dict(r) for r in reversed(cd_hist_rows)], 60, "offset_ms"
            )

            for r in conn.execute(
                """
                SELECT region, target, COUNT(*) AS n,
                       ROUND(AVG(rtt_ms), 2) AS avg_ms,
                       ROUND(MIN(rtt_ms), 2) AS min_ms,
                       ROUND(MAX(rtt_ms), 2) AS max_ms
                FROM latency_probes
                WHERE rtt_ms IS NOT NULL
                GROUP BY region, target
                ORDER BY region, target
                """
            ).fetchall():
                latency_stats.append(dict(r))

            latency_detail = compute_latency_detail(conn)

            m_row = conn.execute(
                """
                SELECT COUNT(*) AS total,
                       SUM(CASE WHEN winning_outcome IS NOT NULL THEN 1 ELSE 0 END) AS resolved,
                       SUM(CASE WHEN closed = 0 THEN 1 ELSE 0 END) AS active
                FROM markets
                """
            ).fetchone()
            if m_row:
                market_summary = {
                    "total": int(m_row["total"] or 0),
                    "resolved": int(m_row["resolved"] or 0),
                    "active": int(m_row["active"] or 0),
                }

            for r in conn.execute(
                """
                SELECT slug, asset, timeframe, question, resolution_source,
                       price_to_beat, final_price, event_start_time, end_date,
                       tick_size, min_order_size, fee_type, closed,
                       resolution_status, winning_outcome, discovered_ts_ns, resolved_ts_ns
                FROM markets
                ORDER BY COALESCE(end_date, '') DESC, discovered_ts_ns DESC
                LIMIT 100
                """
            ).fetchall():
                markets_list.append(dict(r))

            for r in conn.execute(
                """
                SELECT slug, event_start_time, end_date, closed, winning_outcome, discovered_ts_ns
                FROM markets
                ORDER BY discovered_ts_ns ASC
                """
            ).fetchall():
                markets_all_light.append(dict(r))

            fs_row = conn.execute("SELECT COUNT(*) AS cnt FROM fee_snapshots").fetchone()
            if fs_row:
                fee_snapshot_count = int(fs_row["cnt"] or 0)

            for r in conn.execute(
                """
                SELECT captured_ts_ns, market_slug, token_id, fee_type,
                       taker_base_fee, maker_base_fee, rebates_share_bps,
                       clob_base_fee, fee_schedule_json
                FROM fee_snapshots
                ORDER BY id DESC
                LIMIT 30
                """
            ).fetchall():
                fee_snapshots_list.append(dict(r))

            for r in conn.execute(
                """
                SELECT run_id, region, started_ts_ns, stopped_ts_ns, clean_shutdown
                FROM recorder_runs
                ORDER BY started_ts_ns DESC
                LIMIT 10
                """
            ).fetchall():
                runs.append(dict(r))
        finally:
            conn.close()

    now_ns = time.time_ns()
    latest_run = runs[0] if runs else None
    mode = "live" if (live_state is not None or _has_active_recorder(latest_run, feeds, now_ns)) else "historical"
    live_snapshot: dict[str, Any] | None = None
    if live_state is not None:
        live_snapshot = live_state.snapshot()
    elif mode == "live":
        live_snapshot = _build_ro_live_snapshot(
            config=config,
            run_row=latest_run,
            feeds=feeds,
            markets_list=markets_list,
            fee_snapshots_list=fee_snapshots_list,
        )
    if live_snapshot and live_snapshot.get("price_history"):
        live_snapshot["price_history"] = downsample_series(
            live_snapshot["price_history"], 180, "btc_mid"
        )
    disk_dict: dict[str, Any] = {
        "used_percent": round(disk.used_percent, 2),
        "free_gb": round(disk.free_bytes / (1024**3), 2),
        "raw_data_mb": round(raw_bytes / (1024**2), 3),
        "parquet_file_count": parquet_file_count,
        "partitions": table_counts,
        "partitions_detail": partitions_detail,
    }

    # Prefer live feed stats when evaluating live banner
    banner_feeds = _merge_banner_feeds(feeds, live_snapshot)
    banner = evaluate_system_status(
        feeds=banner_feeds,
        recent_gaps=outage_gaps or gap_events_recent,
        latest_drift_ms=latest_drift.get("offset_ms") if latest_drift else None,
        disk_used_pct=float(disk_dict["used_percent"]),
        thresholds=thresholds,
        mode=mode,
        now_ns=now_ns,
    )
    progress = build_calendar_progress(
        raw_dir=config.raw_data_dir,
        markets_list=markets_all_light or markets_list,
        gap_events=outage_gaps or gap_events_recent,
        thresholds=thresholds,
    )
    collected = compute_quality_and_power(
        markets_list=markets_all_light or markets_list,
        gap_events=outage_gaps or gap_events_recent,
        clock_drift_history=bad_drifts_full or clock_drift_history,
        thresholds=thresholds,
    )
    feed_cards = build_feed_health_cards(
        feeds=feeds,
        live=live_snapshot,
        latest_drift=latest_drift,
        disk=disk_dict,
        backup_dir=config.backup_dir,
        thresholds=thresholds,
        mode=mode,
        now_ns=now_ns,
    )
    plain_events = build_plain_event_feed(
        markets_list=markets_list,
        gap_events=gap_events_recent,
        live_events=(live_snapshot or {}).get("recent_events", []),
    )

    return {
        "mode": mode,
        "region": config.region,
        "generated_utc": dt.datetime.now(dt.UTC).isoformat(),
        "thresholds": thresholds.model_dump(),
        "banner": banner,
        "progress": progress,
        "feed_cards": feed_cards,
        "latency_detail": latency_detail,
        "data_growth": data_growth,
        "collected": collected,
        "plain_events": plain_events,
        "research": _load_research_summary(),
        "disk": disk_dict,
        "feeds": feeds,
        "gaps": gaps_summary,
        "gap_events_recent": gap_events_recent[:100],
        "clock_drift": {
            "latest": latest_drift,
            "stats": drift_stats,
            "history": clock_drift_history,
        },
        "latency_probes": latency_stats,
        "markets": market_summary,
        "markets_list": markets_list[:100],
        "fee_snapshots": fee_snapshot_count,
        "fee_snapshots_list": fee_snapshots_list,
        "runs": runs,
        "live": live_snapshot,
    }


def print_quality_report(config: AppConfig) -> None:
    """Render a clean Rich data-quality report to stdout."""
    m = collect_quality_metrics(config)
    console = Console()
    console.print(
        f"\n[bold cyan]Plopp Data Quality Report[/bold cyan]  region={m['region']}  utc={m['generated_utc']}"
    )
    console.print(
        f"Disk: {m['disk']['used_percent']}% used ({m['disk']['free_gb']} GB free) | "
        f"Raw Parquet: {m['disk']['raw_data_mb']} MB across {m['disk']['parquet_file_count']} files | "
        f"Markets: {m['markets']['total']} total ({m['markets']['resolved']} resolved, {m['markets']['active']} active) | "
        f"Fee snapshots: {m['fee_snapshots']}"
    )

    feed_tbl = Table(title="Feed Uptime & Rates")
    for col in ["Feed", "Connected", "Uptime (s)", "Uptime %", "Messages", "Rate (msg/s)", "Gaps"]:
        feed_tbl.add_column(col)
    for f in m["feeds"]:
        feed_tbl.add_row(
            f["feed"],
            "YES" if f["connected"] else "NO",
            str(f["uptime_seconds"]),
            str(f["uptime_pct"]) if f["uptime_pct"] is not None else "-",
            str(f["total_messages"]),
            str(f["msg_rate_per_s"]),
            str(f["gap_count"]),
        )
    console.print(feed_tbl)

    if m["latency_probes"]:
        lat_tbl = Table(title="Endpoint RTT Latency by Region")
        for col in ["Region", "Target", "Samples", "Avg (ms)", "Min (ms)", "Max (ms)"]:
            lat_tbl.add_column(col)
        for row in m["latency_probes"]:
            lat_tbl.add_row(
                row["region"],
                row["target"],
                str(row["n"]),
                str(row["avg_ms"]),
                str(row["min_ms"]),
                str(row["max_ms"]),
            )
        console.print(lat_tbl)

    latest_cd = m["clock_drift"]["latest"]
    if latest_cd:
        console.print(
            f"Clock Drift: latest={latest_cd.get('offset_ms')} ms ({latest_cd.get('source')}) | "
            f"max_abs={m['clock_drift']['stats'].get('max_abs_ms')} ms"
        )

    if m["gaps"]:
        gap_tbl = Table(title="Recorded Gap Markers")
        for col in ["Feed", "Reason", "Count", "Total Duration (ms)"]:
            gap_tbl.add_column(col)
        for g in m["gaps"]:
            gap_tbl.add_row(g["feed"], g["reason"], str(g["cnt"]), f"{g['total_ms']:.1f}")
        console.print(gap_tbl)


def _session_cookie_digest(token: str) -> str:
    return hmac.new(token.encode("utf-8"), b"plopp-dash-session-v1", "sha256").hexdigest()


def _check_auth_token(request: web.Request, expected_token: str) -> bool:
    if not expected_token:
        return True
    sess_cookie = request.cookies.get("plopp_session", "")
    if sess_cookie and hmac.compare_digest(sess_cookie, _session_cookie_digest(expected_token)):
        return True
    auth = request.headers.get("Authorization", "")
    if auth.startswith("Bearer "):
        return hmac.compare_digest(auth[7:].strip(), expected_token)
    if auth.startswith("Basic "):
        try:
            decoded = base64.b64decode(auth[6:].strip()).decode("utf-8")
            _, _, pwd = decoded.partition(":")
            candidate = pwd if ":" in decoded else decoded
            return hmac.compare_digest(candidate, expected_token)
        except (ValueError, UnicodeDecodeError):
            return False
    return False


def create_dashboard_app(
    config: AppConfig,
    live_state: LiveStateHub | None = None,
    demo_generator: DemoDataGenerator | None = None,
) -> web.Application:
    """Create the read-only aiohttp dashboard web application with REST + SSE endpoints."""

    @web.middleware
    async def security_headers_middleware(request: web.Request, handler):
        resp = await handler(request)
        resp.headers.setdefault("X-Content-Type-Options", "nosniff")
        resp.headers.setdefault("X-Frame-Options", "DENY")
        resp.headers.setdefault("Referrer-Policy", "no-referrer")
        resp.headers.setdefault(
            "Content-Security-Policy",
            "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; "
            "img-src 'self' data: blob:; connect-src 'self'",
        )
        return resp

    @web.middleware
    async def auth_middleware(request: web.Request, handler):
        if request.path in ("/health", "/api/auth"):
            return await handler(request)
        token = config.telemetry.dashboard_auth_token
        if token and not _check_auth_token(request, token):
            return web.Response(
                status=401,
                text="Unauthorized",
                headers={"WWW-Authenticate": 'Basic realm="Plopp Dashboard"'},
            )
        return await handler(request)

    app = web.Application(middlewares=[security_headers_middleware, auth_middleware])
    shutdown_event = asyncio.Event()
    active_streams: set[web.StreamResponse] = set()

    async def on_shutdown(_app: web.Application) -> None:
        shutdown_event.set()
        for resp in list(active_streams):
            try:
                await resp.write_eof()
            except (OSError, ConnectionResetError) as exc:
                _log.debug("sse_stream_eof_ignored", error=str(exc))

    app.on_shutdown.append(on_shutdown)

    def _current_snapshot_sync() -> dict[str, Any]:
        if demo_generator is not None:
            return demo_generator.snapshot()
        return collect_quality_metrics(config, live_state)

    async def handle_health(_: web.Request) -> web.Response:
        res = await asyncio.to_thread(collect_fast_health, config, live_state, demo_generator)
        return web.json_response(res, status=int(res["code"]))

    async def handle_api_auth(request: web.Request) -> web.Response:
        expected = config.telemetry.dashboard_auth_token
        if not expected:
            return web.json_response({"authenticated": True})
        try:
            body = await request.json()
        except (json.JSONDecodeError, ValueError, TypeError):
            body = {}
        tok = str(body.get("token") or "")
        if not tok or not hmac.compare_digest(tok, expected):
            return web.json_response({"error": "Unauthorized"}, status=401)
        resp = web.json_response({"authenticated": True})
        resp.set_cookie(
            "plopp_session",
            _session_cookie_digest(expected),
            httponly=True,
            samesite="Strict",
            path="/",
        )
        return resp

    async def handle_api_status(_: web.Request) -> web.Response:
        payload = await asyncio.to_thread(_current_snapshot_sync)
        return web.json_response(payload)

    async def handle_api_incidents(request: web.Request) -> web.Response:
        window = request.query.get("window", "24h")
        hours = 168 if window == "7d" else 24
        cutoff_ns = time.time_ns() - hours * 3600 * 1_000_000_000
        payload = await asyncio.to_thread(_current_snapshot_sync)
        events = [
            e
            for e in payload.get("gap_events_recent", [])
            if int(e["recv_ts_ns"]) >= cutoff_ns
        ]
        return web.json_response({"window": window, "events": events})

    async def handle_api_stream(request: web.Request) -> web.StreamResponse:
        resp = web.StreamResponse(
            status=200,
            headers={
                "Content-Type": "text/event-stream",
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",
            },
        )
        await resp.prepare(request)
        active_streams.add(resp)
        is_fast = demo_generator is not None or live_state is not None
        interval = 1.0 if is_fast else 5.0
        cached_base: dict[str, Any] | None = None
        last_db_refresh = 0.0
        loop = asyncio.get_running_loop()

        try:
            while not shutdown_event.is_set():
                if demo_generator is not None:
                    payload = await asyncio.to_thread(demo_generator.snapshot)
                elif live_state is not None:
                    now_m = loop.time()
                    if cached_base is None or (now_m - last_db_refresh) >= 5.0:
                        cached_base = await asyncio.to_thread(collect_quality_metrics, config, live_state)
                        last_db_refresh = now_m
                    payload = dict(cached_base)
                    live_snap = live_state.snapshot()
                    if live_snap.get("price_history"):
                        live_snap["price_history"] = downsample_series(
                            live_snap["price_history"], 180, "btc_mid"
                        )
                    payload["live"] = live_snap
                    payload["generated_utc"] = dt.datetime.now(dt.UTC).isoformat()
                else:
                    payload = await asyncio.to_thread(collect_quality_metrics, config, None)
                    interval = 2.0 if payload.get("mode") == "live" else 5.0

                frame = f"data: {json.dumps(payload)}\n\n".encode()
                await resp.write(frame)
                try:
                    await asyncio.wait_for(shutdown_event.wait(), timeout=interval)
                except TimeoutError:
                    pass
        except (asyncio.CancelledError, ConnectionResetError, BrokenPipeError):
            pass
        finally:
            active_streams.discard(resp)
        return resp

    async def handle_index(_: web.Request) -> web.Response:
        index_path = _STATIC_DIR / "index.html"
        return web.Response(
            text=index_path.read_text(encoding="utf-8"),
            content_type="text/html",
        )

    async def handle_static(request: web.Request) -> web.Response:
        name = request.match_info.get("filename", "")
        content_type = _ALLOWED_STATIC.get(name)
        if content_type is None:
            raise web.HTTPNotFound()
        file_path = _STATIC_DIR / name
        if not file_path.is_file():
            raise web.HTTPNotFound()
        return web.Response(
            text=file_path.read_text(encoding="utf-8"),
            content_type=content_type.split(";")[0],
            charset="utf-8",
        )

    app.router.add_get("/health", handle_health)
    app.router.add_post("/api/auth", handle_api_auth)
    app.router.add_get("/api/status", handle_api_status)
    app.router.add_get("/api/incidents", handle_api_incidents)
    app.router.add_get("/api/stream", handle_api_stream)
    app.router.add_get("/static/{filename:.+}", handle_static)
    app.router.add_get("/", handle_index)
    return app
