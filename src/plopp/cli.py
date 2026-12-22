"""CLI entrypoint for Plopp recorder, quality dashboard, replay, and backups."""

from __future__ import annotations

import asyncio
import datetime as dt
import math
import threading
from pathlib import Path
from typing import Annotated

import typer
from aiohttp import web

from plopp.config import AppConfig, load_config
from plopp.dashboard.demo import DemoDataGenerator
from plopp.dashboard.quality import (
    collect_quality_metrics,
    create_dashboard_app,
    print_quality_report,
)
from plopp.recorder import RecorderAlreadyRunningError, RecorderOrchestrator
from plopp.replay.replayer import MarketDataReplayer
from plopp.research.pit_reader import DEFAULT_FREEZE_TS_NS
from plopp.research.shadow import run_shadow_cli
from plopp.storage.backup import (
    create_backup,
    find_latest_backup,
    run_daily_backup_loop,
    verify_backup_archive,
)
from plopp.storage.compaction import (
    CompactionResult,
    compact_closed_hours,
    compact_closed_partitions,
    run_compaction_loop,
)
from plopp.telemetry.logging import configure_logging

app = typer.Typer(
    name="plopp",
    help="Read-only Polymarket & spot crypto microstructure recorder and replay tool.",
    no_args_is_help=True,
)


def _load_cfg_or_exit(config: Path | None) -> AppConfig:
    try:
        return load_config(config)
    except (FileNotFoundError, TypeError, ValueError) as exc:
        typer.echo(f"Configuration error: {exc}", err=True)
        raise typer.Exit(code=1) from exc


def _validate_positive_finite(value: float, option_name: str) -> None:
    if not math.isfinite(value) or value <= 0.0:
        raise typer.BadParameter(f"{option_name} must be finite and > 0 (got {value!r}).")


def _validate_non_negative_finite(value: float, option_name: str) -> None:
    if not math.isfinite(value) or value < 0.0:
        raise typer.BadParameter(f"{option_name} must be finite and >= 0 (got {value!r}).")


def _validate_iso_date(date_str: str | None) -> str | None:
    if date_str is None:
        return None
    cleaned = date_str.strip()
    try:
        dt.date.fromisoformat(cleaned)
    except ValueError as exc:
        raise typer.BadParameter(f"--date must be YYYY-MM-DD (got {date_str!r}).") from exc
    return cleaned


@app.command()
def record(
    config: Annotated[Path | None, typer.Option("--config", "-c", help="Path to YAML config file.")] = None,
    duration: Annotated[
        float | None,
        typer.Option("--duration", "-d", help="Optional run duration in seconds (default: run until stopped)."),
    ] = None,
    no_dashboard: Annotated[
        bool,
        typer.Option("--no-dashboard", help="Disable the embedded HTTP quality dashboard."),
    ] = False,
) -> None:
    """Start the Milestone 1 read-only market data recorder."""
    if duration is not None:
        _validate_positive_finite(duration, "--duration")
    cfg = _load_cfg_or_exit(config)
    configure_logging(cfg.log_level, cfg.log_format)
    orch = RecorderOrchestrator(
        cfg,
        duration_seconds=duration,
        enable_dashboard=not no_dashboard,
    )
    try:
        asyncio.run(orch.run())
    except RecorderAlreadyRunningError as exc:
        typer.echo(f"Error: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    except KeyboardInterrupt:
        pass


@app.command("quality-report")
def quality_report(
    config: Annotated[Path | None, typer.Option("--config", "-c", help="Path to YAML config file.")] = None,
) -> None:
    """Print a data-quality summary report from recorded SQLite & Parquet files."""
    cfg = _load_cfg_or_exit(config)
    print_quality_report(cfg)


@app.command()
def dashboard(
    config: Annotated[Path | None, typer.Option("--config", "-c", help="Path to YAML config file.")] = None,
    demo: Annotated[
        bool,
        typer.Option("--demo", help="Run with realistic synthetic demo data (no recorder needed)."),
    ] = False,
    host: Annotated[
        str | None,
        typer.Option("--host", help="Bind host override (default from config: 127.0.0.1)."),
    ] = None,
    port: Annotated[
        int | None,
        typer.Option("--port", help="Bind port override (default from config: 8787)."),
    ] = None,
) -> None:
    """Run the standalone read-only HTTP data-quality dashboard."""
    if port is not None and not (1 <= port <= 65535):
        raise typer.BadParameter(f"--port must be between 1 and 65535 (got {port}).")
    if host is not None and not host.strip():
        raise typer.BadParameter("--host must not be empty.")
    cfg = _load_cfg_or_exit(config)
    configure_logging(cfg.log_level, cfg.log_format)
    demo_gen = DemoDataGenerator(cfg) if demo else None
    if not demo:
        threading.Thread(
            target=lambda: collect_quality_metrics(cfg),
            name="plopp-dash-warm",
            daemon=True,
        ).start()
    dash_app = create_dashboard_app(cfg, demo_generator=demo_gen)
    bind_host = host.strip() if host is not None else cfg.telemetry.dashboard_host
    bind_port = port if port is not None else cfg.telemetry.dashboard_port
    web.run_app(dash_app, host=bind_host, port=bind_port)


@app.command()
def replay(
    config: Annotated[Path | None, typer.Option("--config", "-c", help="Path to YAML config file.")] = None,
    date: Annotated[
        str | None,
        typer.Option("--date", help="Filter UTC date partition (YYYY-MM-DD)."),
    ] = None,
    speed: Annotated[
        float,
        typer.Option("--speed", help="Replay speed multiplier (0 = unthrottled)."),
    ] = 1.0,
    limit: Annotated[
        int,
        typer.Option("--limit", help="Maximum events to print (0 = unlimited)."),
    ] = 25,
) -> None:
    """Stream recorded Parquet events back in original chronological order."""
    norm_date = _validate_iso_date(date)
    _validate_non_negative_finite(speed, "--speed")
    if limit < 0:
        raise typer.BadParameter(f"--limit must be >= 0 (got {limit}).")
    cfg = _load_cfg_or_exit(config)
    replayer = MarketDataReplayer(cfg.raw_data_dir, date_filter=norm_date)

    async def _run() -> None:
        count = 0
        async for ev in replayer.stream(speed=speed, limit=limit if limit > 0 else None):
            ts_iso = dt.datetime.fromtimestamp(
                ev.recv_ts_ns / 1_000_000_000, tz=dt.UTC
            ).isoformat()
            gap_tag = " [GAP]" if ev.is_gap_marker else ""
            summary_keys = {
                k: ev.record[k]
                for k in (
                    "market_slug",
                    "outcome",
                    "symbol",
                    "price",
                    "best_bid",
                    "best_ask",
                    "side",
                    "reason",
                    "metric_type",
                    "value",
                )
                if k in ev.record and ev.record[k] is not None
            }
            typer.echo(f"{ts_iso} | {ev.source}.{ev.table}{gap_tag} | {summary_keys}")
            count += 1
        typer.echo(f"Replayed {count} events.")

    asyncio.run(_run())


@app.command()
def backup(
    config: Annotated[Path | None, typer.Option("--config", "-c", help="Path to YAML config file.")] = None,
    date: Annotated[
        str | None,
        typer.Option("--date", help="Specific UTC date partition (YYYY-MM-DD); default archives all closed partitions."),
    ] = None,
    daily: Annotated[
        bool,
        typer.Option("--daily", help="Keep running and execute daily scheduled backups at 00:05 UTC."),
    ] = False,
    loop: Annotated[
        bool,
        typer.Option(
            "--loop/--once",
            help="Keep running daily scheduled backups at 00:05 UTC (default: --once).",
        ),
    ] = False,
    keep_last: Annotated[
        int,
        typer.Option("--keep-last", help="Number of daily .tar.gz archives to retain."),
    ] = 14,
) -> None:
    """Create a compressed .tar.gz backup of closed UTC partitions and SQLite metadata."""
    norm_date = _validate_iso_date(date)
    if keep_last < 0:
        raise typer.BadParameter(f"--keep-last must be >= 0 (got {keep_last}).")
    cfg = _load_cfg_or_exit(config)
    configure_logging(cfg.log_level, cfg.log_format)
    exp_db = Path("research_out/experiments.sqlite")
    if daily or loop:
        typer.echo("Starting daily backup scheduler (00:05 UTC, Ctrl+C to stop)...")
        try:
            asyncio.run(
                run_daily_backup_loop(
                    raw_dir=cfg.raw_data_dir,
                    metadata_db_path=cfg.metadata_db_path,
                    backup_dir=cfg.backup_dir,
                    experiments_db_path=exp_db,
                    keep_last=keep_last,
                    run_immediately=True,
                )
            )
        except KeyboardInterrupt:
            pass
        return

    archive = create_backup(
        raw_dir=cfg.raw_data_dir,
        metadata_db_path=cfg.metadata_db_path,
        backup_dir=cfg.backup_dir,
        experiments_db_path=exp_db,
        target_date=norm_date,
        keep_last=keep_last,
    )
    typer.echo(f"Backup written to {archive}")


@app.command("restore-check")
def restore_check(
    config: Annotated[Path | None, typer.Option("--config", "-c", help="Path to YAML config file.")] = None,
    archive: Annotated[
        Path | None,
        typer.Option(
            "--archive",
            "-a",
            help="Specific backup .tar.gz archive to verify (default: latest archive in --backups-dir).",
        ),
    ] = None,
    backups_dir: Annotated[
        Path | None,
        typer.Option(
            "--backups-dir",
            help="Directory containing backup archives when --archive is omitted (default: config backup_dir).",
        ),
    ] = None,
    check_parquet: Annotated[
        bool,
        typer.Option(
            "--check-parquet/--no-check-parquet",
            help="Verify every extracted .parquet file with PyArrow.",
        ),
    ] = True,
) -> None:
    """Safely extract a backup archive into a temporary directory and verify SQLite + Parquet integrity."""
    cfg = _load_cfg_or_exit(config)
    target_archive = archive
    if target_archive is None:
        search_dir = backups_dir if backups_dir is not None else cfg.backup_dir
        target_archive = find_latest_backup(search_dir)
        if target_archive is None:
            typer.echo(f"Restore check FAILED: no backup archive found in {search_dir}")
            raise typer.Exit(code=1)

    res = verify_backup_archive(target_archive, check_parquet=check_parquet)
    sqlite_summary = (
        f"{res.sqlite_integrity} (markets={res.markets_count})"
        if res.metadata_present
        else "not present"
    )
    pq_summary = (
        f"{res.parquet_files_ok}/{res.parquet_files_checked} files ok, "
        f"{res.parquet_rows_verified} rows, {res.parquet_files_corrupted} corrupted"
        if check_parquet
        else "skipped"
    )
    status = "OK" if res.ok else "FAILED"
    typer.echo(f"Restore check {status}: {res.archive_path}")
    typer.echo(f"  SQLite metadata.sqlite: {sqlite_summary}")
    typer.echo(f"  Parquet verification: {pq_summary}")
    if not res.ok:
        for err in res.errors:
            typer.echo(f"  Error: {err}")
        raise typer.Exit(code=1)


def _echo_compaction_results(results: list[CompactionResult], label: str) -> None:
    compacted = [r for r in results if r.status in ("compacted", "dry_run")]
    if not compacted:
        return
    total_before = sum(r.bytes_before for r in compacted)
    total_after = sum(r.bytes_after for r in compacted)
    files_before = sum(r.files_before for r in compacted)
    files_after = sum(r.files_after for r in compacted)
    for r in compacted:
        mb_b = r.bytes_before / (1024 * 1024)
        mb_a = r.bytes_after / (1024 * 1024)
        typer.echo(
            f"{r.status}: {r.source}.{r.table} @ {r.date} | "
            f"{r.files_before} -> {r.files_after} files | {mb_b:.2f} -> {mb_a:.2f} MB | {r.rows:,} rows"
        )
    freed_mb = (total_before - total_after) / (1024 * 1024)
    typer.echo(
        f"Summary ({label}): {len(compacted)} scopes ({files_before} -> {files_after} files), "
        f"{freed_mb:.2f} MB saved."
    )


@app.command()
def compact(
    config: Annotated[Path | None, typer.Option("--config", "-c", help="Path to YAML config file.")] = None,
    date: Annotated[
        str | None,
        typer.Option("--date", help="Specific UTC date partition (YYYY-MM-DD)."),
    ] = None,
    hourly: Annotated[
        bool,
        typer.Option("--hourly/--no-hourly", help="Also compact finished past UTC hours of today."),
    ] = True,
    watch: Annotated[
        bool,
        typer.Option("--watch", help="Run continuously in background compacting past hours and closed days."),
    ] = False,
    interval: Annotated[
        float,
        typer.Option("--interval", help="Seconds between passes in --watch mode (default: 1800s)."),
    ] = 1800.0,
    dry_run: Annotated[
        bool,
        typer.Option("--dry-run", help="Report eligible scopes without modifying any files."),
    ] = False,
    force: Annotated[
        bool,
        typer.Option("--force", help="Re-compact already compacted closed scopes."),
    ] = False,
) -> None:
    """Losslessly compact small Parquet files across closed UTC days and past intraday hours."""
    norm_date = _validate_iso_date(date)
    _validate_positive_finite(interval, "--interval")
    cfg = _load_cfg_or_exit(config)
    configure_logging(cfg.log_level, cfg.log_format)
    if watch:
        typer.echo(f"Starting compaction daemon every {interval:.0f}s (hourly={hourly}, Ctrl+C to stop)...")
        try:
            asyncio.run(
                run_compaction_loop(
                    cfg.raw_data_dir,
                    interval_seconds=interval,
                    include_hours=hourly,
                    run_immediately=True,
                )
            )
        except KeyboardInterrupt:
            pass
        return

    day_res = compact_closed_partitions(
        cfg.raw_data_dir,
        target_date=norm_date,
        dry_run=dry_run,
        force=force,
    )
    _echo_compaction_results(day_res, "days")

    hr_res: list[CompactionResult] = []
    if hourly:
        hr_res = compact_closed_hours(
            cfg.raw_data_dir,
            target_date=norm_date,
            dry_run=dry_run,
            force=force,
        )
        _echo_compaction_results(hr_res, "hours")

    any_work = any(r.status in ("compacted", "dry_run") for r in day_res) or any(
        r.status in ("compacted", "dry_run") for r in hr_res
    )
    if not any_work:
        typer.echo("Summary: 0 partitions needed compaction.")


@app.command()
def shadow(
    bankroll: Annotated[
        float,
        typer.Option("--bankroll", help="Virtual bankroll in USD (read-only simulation, default: 25.0)."),
    ] = 25.0,
    duration_hours: Annotated[
        float,
        typer.Option("--duration-hours", help="Duration to run in hours (default: 18.0)."),
    ] = 18.0,
    strategy: Annotated[
        str,
        typer.Option(
            "--strategy",
            help="Shared strategy identifier (naive_phi, naive_phi_twap, buy_favorite, passive_observer, passive_maker).",
        ),
    ] = "naive_phi",
    decision_offset_s: Annotated[
        float,
        typer.Option("--decision-offset-s", "--offset-s", help="Seconds before expiry for decisions (default: 300)."),
    ] = 300.0,
    timeframes: Annotated[
        str,
        typer.Option("--timeframes", help="Comma-separated Polymarket timeframes (default: 15m)."),
    ] = "15m",
    max_bet_usd: Annotated[
        float | None,
        typer.Option("--max-bet-usd", help="Optional virtual max bet cap in USD (default: 10% of bankroll)."),
    ] = None,
    min_net_edge_pp: Annotated[
        float,
        typer.Option("--min-net-edge-pp", help="Minimum net edge in probability points (default: 0.02)."),
    ] = 0.02,
    max_spread: Annotated[
        float,
        typer.Option("--max-spread", help="Maximum executable book spread allowed (default: 0.05)."),
    ] = 0.05,
    stale_lockout_s: Annotated[
        float,
        typer.Option("--stale-lockout-s", help="Lockout if public feed data exceeds age in seconds."),
    ] = 10.0,
    db_out: Annotated[
        Path,
        typer.Option("--db-out", help="SQLite WAL path for virtual shadow outputs (outside data/)."),
    ] = Path("research_out/shadow_paper.sqlite"),
    report_out: Annotated[
        Path,
        typer.Option("--report-out", help="JSON summary output path for virtual shadow dry-run."),
    ] = Path("research_out/shadow_report.json"),
    run_id: Annotated[
        str | None,
        typer.Option("--run-id", help="Optional shadow run ID for --resume or --status."),
    ] = None,
    resume: Annotated[
        bool,
        typer.Option("--resume", help="Resume an existing virtual run from SQLite state."),
    ] = False,
    dry_smoke: Annotated[
        bool,
        typer.Option("--dry-smoke", help="Run 18h-equivalent synthetic offline smoke drill."),
    ] = False,
    replay_smoke: Annotated[
        bool,
        typer.Option("--replay-smoke", help="Run offline smoke drill against recorded data."),
    ] = False,
    smoke_windows: Annotated[
        int,
        typer.Option("--smoke-windows", help="Number of windows in --dry-smoke (72 = 18h of 15m)."),
    ] = 72,
    raw_dir: Annotated[
        Path,
        typer.Option("--raw-dir", help="Read-only Parquet directory for --replay-smoke."),
    ] = Path("data/raw"),
    metadata_db: Annotated[
        Path,
        typer.Option("--metadata-db", help="Read-only SQLite path for --replay-smoke."),
    ] = Path("data/metadata.sqlite"),
    cache_dir: Annotated[
        Path,
        typer.Option("--cache-dir", help="Read-only discovery cache dir for --replay-smoke."),
    ] = Path("research_out/cache"),
    freeze_ts_ns: Annotated[
        int,
        typer.Option("--freeze-ts-ns", help="Discovery freeze cutoff in ns for --replay-smoke."),
    ] = DEFAULT_FREEZE_TS_NS,
    status: Annotated[
        bool,
        typer.Option("--status", help="Inspect current shadow_paper.sqlite summary and exit."),
    ] = False,
) -> None:
    """Run read-only virtual-bankroll ($25 / 18h) shadow paper dry-run over public feeds (no keys/orders)."""
    _validate_positive_finite(bankroll, "--bankroll")
    _validate_positive_finite(duration_hours, "--duration-hours")
    _validate_positive_finite(decision_offset_s, "--decision-offset-s")
    if max_bet_usd is not None:
        _validate_positive_finite(max_bet_usd, "--max-bet-usd")
    _validate_non_negative_finite(min_net_edge_pp, "--min-net-edge-pp")
    _validate_positive_finite(max_spread, "--max-spread")
    _validate_positive_finite(stale_lockout_s, "--stale-lockout-s")

    argv: list[str] = [
        "--bankroll",
        str(bankroll),
        "--duration-hours",
        str(duration_hours),
        "--strategy",
        strategy,
        "--decision-offset-s",
        str(decision_offset_s),
        "--timeframes",
        timeframes,
        "--min-net-edge-pp",
        str(min_net_edge_pp),
        "--max-spread",
        str(max_spread),
        "--stale-lockout-s",
        str(stale_lockout_s),
        "--db-out",
        str(db_out),
        "--report-out",
        str(report_out),
        "--smoke-windows",
        str(smoke_windows),
        "--raw-dir",
        str(raw_dir),
        "--metadata-db",
        str(metadata_db),
        "--cache-dir",
        str(cache_dir),
        "--freeze-ts-ns",
        str(freeze_ts_ns),
    ]
    if max_bet_usd is not None:
        argv.extend(["--max-bet-usd", str(max_bet_usd)])
    if run_id is not None:
        argv.extend(["--run-id", run_id])
    if resume:
        argv.append("--resume")
    if dry_smoke:
        argv.append("--dry-smoke")
    if replay_smoke:
        argv.append("--replay-smoke")
    if status:
        argv.append("--status")

    try:
        rc = run_shadow_cli(argv)
    except (ValueError, RuntimeError) as exc:
        typer.echo(f"Shadow dry-run error: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    if rc != 0:
        raise typer.Exit(code=rc)


@app.command(
    "live",
    context_settings={"allow_extra_args": True, "ignore_unknown_options": True, "help_option_names": []},
)
def live(ctx: typer.Context) -> None:
    """Isolated optional live execution controller ($25 capped, dry-run by default)."""
    from plopp.live.executor import run_live_cli

    rc = int(run_live_cli(list(ctx.args)))
    if rc != 0:
        raise typer.Exit(code=rc)


def main() -> None:
    app()


if __name__ == "__main__":
    main()
