"""Data-quality metrics aggregator, Rich CLI report, and real-time HTTP/SSE dashboard."""

from __future__ import annotations

import asyncio
import datetime as dt
import json
import sqlite3
from pathlib import Path
from typing import TYPE_CHECKING, Any

from aiohttp import web
from rich.console import Console
from rich.table import Table

from plopp.config import AppConfig
from plopp.telemetry.alerts import check_disk_usage

if TYPE_CHECKING:
    from plopp.dashboard.live_state import LiveStateHub

_STATIC_DIR = Path(__file__).parent / "static"
_ALLOWED_STATIC = {
    "styles.css": "text/css; charset=utf-8",
    "app.js": "application/javascript; charset=utf-8",
}


def _dir_size_bytes(path: Path) -> int:
    if not path.exists():
        return 0
    return sum(p.stat().st_size for p in path.rglob("*") if p.is_file())


def collect_quality_metrics(
    config: AppConfig,
    live_state: LiveStateHub | None = None,
) -> dict[str, Any]:
    """Read SQLite metadata, Parquet partition stats, and optional live state."""
    db_path = config.metadata_db_path
    disk = check_disk_usage(config.data_dir)
    raw_bytes = _dir_size_bytes(config.raw_data_dir)
    parquet_files = (
        list(config.raw_data_dir.rglob("*.parquet")) if config.raw_data_dir.exists() else []
    )

    table_counts: dict[str, int] = {}
    partitions_detail: list[dict[str, Any]] = []
    if config.raw_data_dir.exists():
        for tbl_dir in sorted(config.raw_data_dir.glob("source=*/table=*")):
            if tbl_dir.is_dir():
                src = tbl_dir.parent.name.split("=", 1)[-1]
                tbl = tbl_dir.name.split("=", 1)[-1]
                key = f"{src}.{tbl}"
                files = list(tbl_dir.rglob("*.parquet"))
                size_bytes = sum(f.stat().st_size for f in files if f.is_file())
                table_counts[key] = table_counts.get(key, 0) + len(files)
                partitions_detail.append(
                    {
                        "source": src,
                        "table": tbl,
                        "files": len(files),
                        "size_mb": round(size_bytes / (1024**2), 3),
                    }
                )

    feeds: list[dict[str, Any]] = []
    gaps_summary: list[dict[str, Any]] = []
    gap_events_recent: list[dict[str, Any]] = []
    latest_drift: dict[str, Any] | None = None
    drift_stats: dict[str, Any] = {}
    clock_drift_history: list[dict[str, Any]] = []
    latency_stats: list[dict[str, Any]] = []
    market_summary: dict[str, int] = {"total": 0, "resolved": 0, "active": 0}
    markets_list: list[dict[str, Any]] = []
    fee_snapshot_count = 0
    fee_snapshots_list: list[dict[str, Any]] = []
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
                    dt.datetime.now(dt.timezone.utc).timestamp() * 1e9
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
                ORDER BY id DESC
                LIMIT 100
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

            cd_hist_rows = conn.execute(
                """
                SELECT ts_ns, source, offset_ms, error
                FROM clock_drift
                ORDER BY id DESC
                LIMIT 120
                """
            ).fetchall()
            clock_drift_history = [dict(r) for r in reversed(cd_hist_rows)]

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

    live_snapshot = live_state.snapshot() if live_state is not None else None

    return {
        "mode": "live" if live_state is not None else "historical",
        "region": config.region,
        "generated_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        "disk": {
            "used_percent": round(disk.used_percent, 2),
            "free_gb": round(disk.free_bytes / (1024**3), 2),
            "raw_data_mb": round(raw_bytes / (1024**2), 3),
            "parquet_file_count": len(parquet_files),
            "partitions": table_counts,
            "partitions_detail": partitions_detail,
        },
        "feeds": feeds,
        "gaps": gaps_summary,
        "gap_events_recent": gap_events_recent,
        "clock_drift": {
            "latest": latest_drift,
            "stats": drift_stats,
            "history": clock_drift_history,
        },
        "latency_probes": latency_stats,
        "markets": market_summary,
        "markets_list": markets_list,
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


def create_dashboard_app(
    config: AppConfig,
    live_state: LiveStateHub | None = None,
) -> web.Application:
    """Create the aiohttp dashboard web application with REST + SSE endpoints."""
    app = web.Application()
    shutdown_event = asyncio.Event()
    active_streams: set[web.StreamResponse] = set()

    async def on_shutdown(_app: web.Application) -> None:
        shutdown_event.set()
        for resp in list(active_streams):
            try:
                await resp.write_eof()
            except Exception:
                pass

    app.on_shutdown.append(on_shutdown)

    async def handle_health(_: web.Request) -> web.Response:
        return web.json_response(
            {
                "status": "ok",
                "region": config.region,
                "mode": "live" if live_state is not None else "historical",
            }
        )

    async def handle_api_status(_: web.Request) -> web.Response:
        payload = await asyncio.to_thread(collect_quality_metrics, config, live_state)
        return web.json_response(payload)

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
        interval = 0.5 if live_state is not None else 5.0
        cached_base: dict[str, Any] | None = None
        last_db_refresh = 0.0
        loop = asyncio.get_running_loop()
        try:
            while not shutdown_event.is_set():
                now_m = loop.time()
                if cached_base is None or (now_m - last_db_refresh) >= 5.0:
                    cached_base = await asyncio.to_thread(collect_quality_metrics, config, None)
                    last_db_refresh = now_m
                payload = dict(cached_base)
                if live_state is not None:
                    payload["mode"] = "live"
                    payload["live"] = live_state.snapshot()
                payload["generated_utc"] = dt.datetime.now(dt.timezone.utc).isoformat()
                frame = f"data: {json.dumps(payload)}\n\n".encode("utf-8")
                await resp.write(frame)
                try:
                    await asyncio.wait_for(shutdown_event.wait(), timeout=interval)
                except asyncio.TimeoutError:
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
    app.router.add_get("/api/status", handle_api_status)
    app.router.add_get("/api/stream", handle_api_stream)
    app.router.add_get("/static/{filename}", handle_static)
    app.router.add_get("/", handle_index)
    return app
