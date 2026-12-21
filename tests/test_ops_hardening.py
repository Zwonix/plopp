"""Operational hardening tests for config, clock, alerts, logging, recorder, CLI, and Docker/packaging."""

from __future__ import annotations

import ast
import asyncio
import datetime as dt
import json
import logging
import os
import signal
import socket
import struct
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any

import aiohttp
import pytest
import structlog
import yaml
from aiohttp import web
from aiohttp.test_utils import TestServer
from pydantic import ValidationError
from typer.testing import CliRunner

from plopp.cli import app as cli_app
from plopp.config import (
    AlertsConfig,
    AppConfig,
    BinanceConfig,
    DashboardThresholds,
    PolymarketConfig,
    StorageConfig,
    TelemetryConfig,
    effective_timeframes,
    load_config,
)
from plopp.recorder import (
    RecorderAlreadyRunningError,
    RecorderLock,
    RecorderOrchestrator,
)
from plopp.storage.metadata_db import MetadataDB
from plopp.telemetry import clock as clock_mod
from plopp.telemetry.alerts import (
    DISCORD_MAX_MESSAGE_LEN,
    TELEGRAM_MAX_MESSAGE_LEN,
    AlertManager,
    DailySummaryScheduler,
    _EuropeStockholmTz,
    check_disk_usage,
    dispatch_daily_summary_if_due,
    estimate_disk_full_eta_days,
    estimate_recent_growth_bytes_per_day,
)
from plopp.telemetry.clock import (
    _NTP_EPOCH_DELTA,
    _run_cmd,
    _sntp_query_sync,
    _validate_sntp_header,
    parse_sntp_response,
    probe_clock_drift,
    probe_endpoint_latencies,
)
from plopp.telemetry.logging import configure_logging, redact_sensitive_text

cli_runner = CliRunner()


# ---------------------------------------------------------------------------
# 1. Config & .env blank-override / validator hardening
# ---------------------------------------------------------------------------


def test_config_blank_and_whitespace_env_and_dotenv_never_clobber_yaml(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    yaml_cfg = tmp_path / "cfg.yaml"
    yaml_cfg.write_text(
        yaml.safe_dump(
            {
                "region": "eu-yaml-prod",
                "storage": {"batch_size": 2500, "flush_interval_seconds": 30.0},
                "alerts": {
                    "telegram_bot_token": "yaml-bot-tok",
                    "telegram_chat_id": "yaml-chat-1",
                },
                "telemetry": {"dashboard_port": 9001},
                "polymarket": {"ping_interval_seconds": 30.0, "heartbeat_timeout_seconds": 60.0},
            }
        )
        + "\nalerts_extra: null\n",
        encoding="utf-8",
    )
    (tmp_path / ".env").write_text(
        'PLOPP_REGION=\n'
        'PLOPP_ALERTS__TELEGRAM_BOT_TOKEN=""\n'
        'PLOPP_ALERTS__TELEGRAM_CHAT_ID="   "\n'
        'PLOPP_STORAGE__BATCH_SIZE=\n'
        'PLOPP_STORAGE__FLUSH_INTERVAL_SECONDS="  "\n'
        'PLOPP_TELEMETRY__DASHBOARD_PORT=\n'
        'PLOPP_POLYMARKET__TIMEFRAMES=\n'
        'PLOPP_DATA_DIR=\n'
        '# Partial env override against YAML heartbeat_timeout_seconds=60.0 (35 > default 25!)\n'
        'PLOPP_POLYMARKET__PING_INTERVAL_SECONDS=35.0\n',
        encoding="utf-8",
    )
    monkeypatch.setenv("PLOPP_REGION", "   ")
    monkeypatch.setenv("PLOPP_ALERTS__TELEGRAM_BOT_TOKEN", "")
    monkeypatch.setenv("PLOPP_STORAGE__BATCH_SIZE", "   ")
    monkeypatch.chdir(tmp_path)

    cfg = load_config(yaml_cfg)
    assert cfg.region == "eu-yaml-prod"
    assert cfg.storage.batch_size == 2500
    assert cfg.storage.flush_interval_seconds == 30.0
    assert cfg.alerts.telegram_bot_token == "yaml-bot-tok"
    assert cfg.alerts.telegram_chat_id == "yaml-chat-1"
    assert cfg.telemetry.dashboard_port == 9001
    assert cfg.polymarket.ping_interval_seconds == 35.0
    assert cfg.polymarket.heartbeat_timeout_seconds == 60.0

    # Null nested YAML section does not break loading (in clean directory without .env)
    sub = tmp_path / "clean_dir"
    sub.mkdir()
    monkeypatch.chdir(sub)
    null_yaml = sub / "null_section.yaml"
    null_yaml.write_text("region: eu-null\nalerts:\ntelemetry:\n", encoding="utf-8")
    cfg2 = load_config(null_yaml)
    assert cfg2.region == "eu-null"
    assert cfg2.alerts.cooldown_seconds == 300.0

    # Direct AppConfig() also ignores whitespace env vars
    direct = AppConfig()
    assert direct.region == "eu-north-se-local"
    assert direct.storage.batch_size == 5000


def test_config_strict_range_and_cross_field_validators() -> None:
    with pytest.raises(ValidationError):
        StorageConfig(batch_size=0)
    with pytest.raises(ValidationError):
        StorageConfig(queue_maxsize=0)
    with pytest.raises(ValidationError):
        StorageConfig(flush_interval_seconds=0.0)
    with pytest.raises(ValidationError):
        StorageConfig(flush_interval_seconds=float("nan"))
    with pytest.raises(ValidationError):
        StorageConfig(compression="invalid-codec")

    with pytest.raises(ValidationError):
        PolymarketConfig(ping_interval_seconds=25.0, heartbeat_timeout_seconds=25.0)
    with pytest.raises(ValidationError):
        PolymarketConfig(ping_interval_seconds=30.0, heartbeat_timeout_seconds=10.0)
    with pytest.raises(ValidationError):
        PolymarketConfig(timeframes=[])
    with pytest.raises(ValidationError):
        PolymarketConfig(clob_ws_url="https://not-ws")

    with pytest.raises(ValidationError):
        BinanceConfig(depth_limit=0)
    with pytest.raises(ValidationError):
        TelemetryConfig(dashboard_port=70000)
    with pytest.raises(ValidationError):
        TelemetryConfig(disk_warn_percent=90.0, disk_crit_percent=80.0)
    with pytest.raises(ValidationError):
        DashboardThresholds(holdout_ratio=1.0)
    with pytest.raises(ValidationError):
        AlertsConfig(cooldown_seconds=-1.0)
    with pytest.raises(ValidationError):
        AlertsConfig(discord_webhook_url="ftp://bad-scheme")
    with pytest.raises(ValidationError):
        AppConfig(log_level="TRACE")
    with pytest.raises(ValidationError):
        AppConfig(log_format="xml")


def test_default_yaml_remains_strictly_15m_only() -> None:
    root = Path(__file__).resolve().parents[1]
    default_yaml = root / "config" / "default.yaml"
    raw = yaml.safe_load(default_yaml.read_text(encoding="utf-8"))
    assert "timeframes" not in raw["polymarket"]
    cfg = load_config(default_yaml)
    assert effective_timeframes(cfg.polymarket) == [("15m", 900)]


# ---------------------------------------------------------------------------
# 2. Telemetry clock non-blocking & NTP safety
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_clock_run_cmd_timeout_kills_process_and_does_not_stall_loop() -> None:
    ticks = 0
    done_ticking = False

    async def _ticker() -> None:
        nonlocal ticks
        while not done_ticking:
            ticks += 1
            await asyncio.sleep(0.02)

    ticker_task = asyncio.create_task(_ticker())
    try:
        rc, out = await _run_cmd(
            [sys.executable, "-c", "import time; time.sleep(5)"],
            timeout=0.15,
        )
        assert rc == -1
        assert out == "timeout"
        assert ticks >= 3
    finally:
        done_ticking = True
        await ticker_task


@pytest.mark.asyncio
async def test_probe_clock_drift_handles_subprocess_not_implemented_and_sntp_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(clock_mod.shutil, "which", lambda cmd: f"/usr/bin/{cmd}")

    async def _raise_not_impl(*_args: Any, **_kwargs: Any) -> tuple[int, str]:
        raise NotImplementedError("no subprocess in loop")

    def _slow_sntp(*_args: Any, **_kwargs: Any) -> float:
        time.sleep(0.25)
        return 1.5

    monkeypatch.setattr(clock_mod, "_run_cmd", _raise_not_impl)
    monkeypatch.setattr(clock_mod, "_sntp_query_sync", _slow_sntp)

    # Confirm event loop stays responsive during SNTP thread call
    ticks = 0

    async def _tick_once() -> None:
        nonlocal ticks
        for _ in range(4):
            ticks += 1
            await asyncio.sleep(0.02)

    sample, _ = await asyncio.gather(probe_clock_drift("127.0.0.1"), _tick_once())
    assert sample.source == "sntp:127.0.0.1"
    assert sample.offset_ms == 1.5
    assert ticks == 4


def test_sntp_header_validation_and_local_udp_query() -> None:
    # Unsynchronized LI=3 rejected
    bad_li = bytearray(48)
    bad_li[0] = (3 << 6) | (3 << 3) | 4
    bad_li[1] = 2
    with pytest.raises(ValueError, match="unsynchronized"):
        _validate_sntp_header(bytes(bad_li))

    # Kiss-o'-Death stratum 0 rejected
    bad_stratum = bytearray(48)
    bad_stratum[0] = (0 << 6) | (3 << 3) | 4
    bad_stratum[1] = 0
    with pytest.raises(ValueError, match="stratum"):
        _validate_sntp_header(bytes(bad_stratum))

    # Zero timestamp rejected
    zero_pkt = bytearray(48)
    with pytest.raises(ValueError, match="zero timestamp"):
        parse_sntp_response(bytes(zero_pkt), 1_000_000_000, 1_010_000_000)

    # End-to-end loopback UDP SNTP response
    srv = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    srv.bind(("127.0.0.1", 0))
    srv.settimeout(2.0)
    port = srv.getsockname()[1]

    def _serve_once() -> None:
        try:
            _req, addr = srv.recvfrom(1024)
            now_s = time.time()
            sec = int(now_s) + _NTP_EPOCH_DELTA
            frac = int((now_s - int(now_s)) * (2**32))
            resp = bytearray(48)
            resp[0] = (0 << 6) | (3 << 3) | 4  # LI=0, VN=3, Mode=4 (server)
            resp[1] = 2  # Stratum 2
            struct.pack_into("!II", resp, 32, sec, frac)
            struct.pack_into("!II", resp, 40, sec, frac)
            srv.sendto(bytes(resp), addr)
        finally:
            srv.close()

    t = threading.Thread(target=_serve_once, daemon=True)
    t.start()
    offset_ms = _sntp_query_sync("127.0.0.1", timeout=2.0, port=port)
    t.join(timeout=2.0)
    assert abs(offset_ms) < 500.0


@pytest.mark.asyncio
async def test_probe_endpoint_latencies_runs_concurrently() -> None:
    async def slow_ok(_request: web.Request) -> web.Response:
        await asyncio.sleep(0.15)
        return web.json_response({"ok": True})

    app = web.Application()
    app.router.add_get("/events", slow_ok)
    app.router.add_get("/time", slow_ok)
    app.router.add_get("/api/v3/time", slow_ok)

    async with TestServer(app) as server:
        base = str(server.make_url("")).rstrip("/")
        cfg = AppConfig(
            polymarket=PolymarketConfig(gamma_base_url=base, clob_base_url=base),
            binance=BinanceConfig(rest_base_url=base),
        )
        t0 = time.monotonic()
        async with aiohttp.ClientSession() as session:
            samples = await probe_endpoint_latencies(session, cfg)
        elapsed = time.monotonic() - t0
        assert [s.target for s in samples] == ["polymarket_gamma", "polymarket_clob", "binance_rest"]
        assert all(s.status_code == 200 and s.rtt_ms is not None for s in samples)
        assert elapsed < 0.40  # concurrent ~0.15s instead of sequential ~0.45s


# ---------------------------------------------------------------------------
# 3. Alerts truncation, retry, secret scrubbing, disk checks, daily persistence
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_alerts_payload_truncation_retry_and_secret_scrubbing(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    tg_payloads: list[dict[str, Any]] = []
    dc_payloads: list[dict[str, Any]] = []
    tg_attempts = 0

    async def handle_tg(request: web.Request) -> web.Response:
        nonlocal tg_attempts
        tg_attempts += 1
        tg_payloads.append(await request.json())
        if tg_attempts == 1:
            return web.Response(status=503, text="busy")
        return web.json_response({"ok": True})

    async def handle_dc(request: web.Request) -> web.Response:
        dc_payloads.append(await request.json())
        return web.Response(status=204)

    app = web.Application()
    app.router.add_post("/botSUPER_SECRET_TG_TOKEN/sendMessage", handle_tg)
    app.router.add_post("/api/webhooks/12345/SUPER_SECRET_DC_HOOK", handle_dc)

    async with TestServer(app) as server:
        base = str(server.make_url("")).rstrip("/")
        orig_post = aiohttp.ClientSession.post

        def _rewrite(self: aiohttp.ClientSession, url: str, *args: Any, **kwargs: Any) -> Any:
            if url.startswith("https://api.telegram.org/"):
                url = url.replace("https://api.telegram.org", base)
            return orig_post(self, url, *args, **kwargs)

        monkeypatch.setattr(aiohttp.ClientSession, "post", _rewrite)
        cfg = AlertsConfig(
            telegram_bot_token="SUPER_SECRET_TG_TOKEN",
            telegram_chat_id="chat-1",
            discord_webhook_url=f"{base}/api/webhooks/12345/SUPER_SECRET_DC_HOOK",
        )
        long_body = "A" * 5000
        async with aiohttp.ClientSession() as session:
            mgr = AlertManager(cfg, session=session)
            ok = await mgr.send("long-alert", "Huge payload", long_body, severity="WARN")
            assert ok is True
            assert tg_attempts == 2  # retried transient 503 once
            assert len(tg_payloads[-1]["text"]) <= TELEGRAM_MAX_MESSAGE_LEN
            assert tg_payloads[-1]["text"].endswith("... [truncated]")
            assert len(dc_payloads[-1]["content"]) <= DISCORD_MAX_MESSAGE_LEN
            assert dc_payloads[-1]["content"].endswith("... [truncated]")

        # Verify exception logging scrubs bot token and discord webhook secret
        def _boom(*_args: Any, **_kwargs: Any) -> Any:
            raise aiohttp.ClientConnectionError(
                "failed POST https://api.telegram.org/botSUPER_SECRET_TG_TOKEN/sendMessage "
                f"and {base}/api/webhooks/12345/SUPER_SECRET_DC_HOOK"
            )

        monkeypatch.setattr(aiohttp.ClientSession, "post", _boom)
        configure_logging("INFO", "json")
        with caplog.at_level(logging.ERROR):
            async with aiohttp.ClientSession() as session:
                mgr2 = AlertManager(cfg, session=session)
                assert await mgr2.send("boom", "Fail", "err", bypass_cooldown=True) is False
        joined = "\n".join(rec.getMessage() for rec in caplog.records)
        assert "SUPER_SECRET_TG_TOKEN" not in joined
        assert "SUPER_SECRET_DC_HOOK" not in joined


@pytest.mark.asyncio
async def test_daily_summary_scheduler_persists_across_restarts_in_window(
    tmp_path: Path,
) -> None:
    db = MetadataDB(tmp_path / "metadata.sqlite")
    await db.connect()
    state_path = tmp_path / ".daily_summary_state.json"
    cfg = AppConfig(data_dir=tmp_path, metadata_db_path=tmp_path / "metadata.sqlite")

    try:
        tz = _EuropeStockholmTz()
        alerts = AlertManager(AlertsConfig())
        sched1 = DailySummaryScheduler(tz=tz, state_path=state_path)
        now1 = dt.datetime(2026, 12, 21, 7, 5, tzinfo=dt.UTC)  # 08:05 CET
        await dispatch_daily_summary_if_due(
            config=cfg, db=db, alerts=alerts, feeds=[], scheduler=sched1, now_utc=now1
        )
        assert state_path.is_file()

        # Simulate process restart at 08:15 CET (still inside [08:00, 08:30) window!)
        sched2 = DailySummaryScheduler(tz=tz, state_path=state_path)
        assert sched2.last_sent_local_date == dt.date(2026, 12, 21)
        decision = sched2.check(dt.datetime(2026, 12, 21, 7, 15, tzinfo=dt.UTC))
        assert decision.should_send is False
        assert decision.reason == "already_sent_today"

        # Next day 08:00 CET fires cleanly
        next_day = sched2.check(dt.datetime(2026, 12, 22, 7, 0, tzinfo=dt.UTC))
        assert next_day.should_send is True
    finally:
        await db.close()


def test_disk_usage_and_eta_edge_cases(tmp_path: Path) -> None:
    deep_missing = tmp_path / "a" / "b" / "c" / "raw"
    status = check_disk_usage(deep_missing)
    assert Path(status.path) == tmp_path.resolve()
    assert status.total_bytes > 0

    file_target = tmp_path / "marker.txt"
    file_target.write_text("hi", encoding="utf-8")
    assert Path(check_disk_usage(file_target).path) == tmp_path.resolve()

    assert estimate_disk_full_eta_days(1000, None) is None
    assert estimate_disk_full_eta_days(1000, 0.0) is None
    assert estimate_disk_full_eta_days(1000, -5.0) is None
    assert estimate_disk_full_eta_days(1000, float("nan")) is None
    assert estimate_disk_full_eta_days(1000, float("inf")) is None
    assert estimate_recent_growth_bytes_per_day(file_target) is None


# ---------------------------------------------------------------------------
# 4. Logging secret redaction
# ---------------------------------------------------------------------------


def test_logging_redacts_secrets_and_preserves_market_token_ids(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging("INFO", "json")
    slog = structlog.get_logger("test.redaction")
    slog.info(
        "test_event",
        telegram_bot_token="123456:ABC-SECRET",
        discord_webhook_url="https://discord.com/api/webhooks/999/xyz_secret",
        dashboard_auth_token="dash-secret-99",
        token_id="public-market-asset-12345",
        authorization="Bearer my-jwt-secret",
        url="https://api.telegram.org/bot999:SECRET/sendMessage?token=abc123",
    )
    err = capsys.readouterr().err
    payload = json.loads(err.strip().splitlines()[-1])
    assert payload["telegram_bot_token"] == "[REDACTED]"
    assert payload["discord_webhook_url"] == "[REDACTED]"
    assert payload["dashboard_auth_token"] == "[REDACTED]"
    assert payload["authorization"] == "[REDACTED]"
    assert payload["token_id"] == "public-market-asset-12345"
    assert "999:SECRET" not in payload["url"]
    assert "abc123" not in payload["url"]
    assert "my-jwt-secret" not in redact_sensitive_text("Authorization: Bearer my-jwt-secret")


# ---------------------------------------------------------------------------
# 5. RecorderLock stale recovery, signal cleanup, and orchestrator crash/cancel cleanup
# ---------------------------------------------------------------------------


def test_recorder_lock_recovers_stale_same_pid_file_and_exposes_live_owner(tmp_path: Path) -> None:
    lock_path = tmp_path / "metadata.lock"
    # Simulate container crash with SIGKILL where leftover lock file holds identical PID
    lock_path.write_text(f"pid={os.getpid()} run_id=crashed-prev-run\n", encoding="utf-8")

    lock1 = RecorderLock(lock_path, run_id="recovered-run-1")
    lock1.acquire()
    try:
        assert "recovered-run-1" in lock_path.read_text(encoding="utf-8")
        lock2 = RecorderLock(lock_path, run_id="contender-2")
        with pytest.raises(RecorderAlreadyRunningError) as exc_info:
            lock2.acquire()
        assert "recovered-run-1" in str(exc_info.value)
        assert f"pid={os.getpid()}" in str(exc_info.value)
    finally:
        lock1.release()


@pytest.mark.asyncio
async def test_recorder_orchestrator_finally_cleanup_on_cancel_and_restores_signals(
    tmp_data_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cfg = AppConfig(
        data_dir=tmp_data_dir,
        metadata_db_path=tmp_data_dir / "metadata.sqlite",
    )
    cfg.telemetry.clock_drift_poll_seconds = 99999.0
    cfg.telemetry.latency_probe_interval_seconds = 99999.0
    cfg.telemetry.disk_poll_seconds = 99999.0

    # Stub feed/discovery run loops so test runs purely offline without sockets
    async def _idle_run(self: Any) -> None:
        await self._stop_event.wait()

    monkeypatch.setattr("plopp.recorder.PolymarketDiscovery.run", _idle_run)
    monkeypatch.setattr("plopp.recorder.PolymarketClobFeed.run", _idle_run)
    monkeypatch.setattr("plopp.recorder.BinanceSpotFeed.run", _idle_run)

    prev_sigint = signal.getsignal(signal.SIGINT)
    orch = RecorderOrchestrator(cfg, duration_seconds=60.0, enable_dashboard=False)
    task = asyncio.create_task(orch.run())
    await asyncio.sleep(0.15)

    # Simulate abrupt cancellation mid-run
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    # Signal handler must be restored (not pointing at closed loop/orch)
    assert signal.getsignal(signal.SIGINT) == prev_sigint

    # Lock must be released so a subsequent instance can acquire immediately
    re_lock = RecorderLock(cfg.metadata_db_path.with_suffix(".lock"), run_id="post-cancel")
    re_lock.acquire()
    re_lock.release()

    # MetadataDB must record stopped_ts_ns and clean_shutdown=0 on abrupt cancellation
    db = MetadataDB(cfg.metadata_db_path)
    await db.connect()
    try:
        async with db.conn.execute(
            "SELECT clean_shutdown, stopped_ts_ns FROM recorder_runs WHERE run_id = ?",
            (orch._run_id,),
        ) as cur:
            row = await cur.fetchone()
        assert row is not None
        assert row["stopped_ts_ns"] is not None
        assert row["clean_shutdown"] == 0
    finally:
        await db.close()


# ---------------------------------------------------------------------------
# 6. CLI, run_plopp.py, Dockerfile & packaging consistency
# ---------------------------------------------------------------------------


def test_cli_input_validation_and_missing_config(tmp_path: Path) -> None:
    missing = tmp_path / "does_not_exist.yaml"
    res_missing = cli_runner.invoke(cli_app, ["quality-report", "-c", str(missing)])
    assert res_missing.exit_code != 0
    assert "Configuration error" in res_missing.output

    res_dur = cli_runner.invoke(cli_app, ["record", "-d", "-5"])
    assert res_dur.exit_code != 0

    res_date = cli_runner.invoke(cli_app, ["replay", "--date", "2026-99-99"])
    assert res_date.exit_code != 0

    res_port = cli_runner.invoke(cli_app, ["dashboard", "--port", "99999"])
    assert res_port.exit_code != 0


def test_run_plopp_flags_and_subprocess_isolation(tmp_path: Path) -> None:
    root = Path(__file__).resolve().parents[1]
    launcher = root / "run_plopp.py"

    # --help shows --separate-dashboard
    help_res = subprocess.run(
        [sys.executable, str(launcher), "--help"],
        check=False,
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert help_res.returncode == 0
    assert "--separate-dashboard" in help_res.stdout

    # Negative --duration fails cleanly
    bad_dur = subprocess.run(
        [sys.executable, str(launcher), "-d", "0"],
        check=False,
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert bad_dur.returncode != 0

    # Relative -c path outside ROOT_DIR resolves cleanly before chdir(ROOT_DIR)
    missing_rel = "nonexistent_ops_test_cfg.yaml"
    bad_cfg = subprocess.run(
        [sys.executable, str(launcher), "-c", missing_rel],
        check=False,
        cwd=str(tmp_path),
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert bad_cfg.returncode == 1
    assert "Configuration error" in bad_cfg.stderr


def test_dockerfile_tzdata_user_healthcheck_and_lockfile_consistency() -> None:
    root = Path(__file__).resolve().parents[1]
    dockerfile = (root / "Dockerfile").read_text(encoding="utf-8")
    assert "tzdata" in dockerfile
    assert "USER plopp" in dockerfile
    assert "requirements-lock.txt" in dockerfile

    # Parse HEALTHCHECK CMD python -c payload and verify valid Python syntax
    hc_line = next(line for line in dockerfile.splitlines() if 'CMD ["python", "-c",' in line)
    cmd_list = json.loads(hc_line.split("CMD ", 1)[1])
    assert cmd_list[0] == "python" and cmd_list[1] == "-c"
    ast.parse(cmd_list[2])

    # Every runtime dependency in pyproject.toml is pinned in requirements-lock.txt
    lock_pkgs = {
        line.split("==", 1)[0].strip().lower().replace("_", "-")
        for line in (root / "requirements-lock.txt").read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.strip().startswith("#")
    }
    import tomllib

    pyproj = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))
    for dep in pyproj["project"]["dependencies"]:
        pkg_name = dep.split(">=")[0].split("==")[0].split("<")[0].strip().lower().replace("_", "-")
        assert pkg_name in lock_pkgs, f"{pkg_name} missing from requirements-lock.txt"
    assert "annotated-doc" in lock_pkgs
    assert "polars-runtime-32" in lock_pkgs
