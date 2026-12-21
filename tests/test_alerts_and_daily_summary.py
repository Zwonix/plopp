"""Unit tests for daily 08:00 CET/CEST operational summary, scheduling, QC share, and alerts."""

from __future__ import annotations

import asyncio
import datetime as dt
import os
import time
from pathlib import Path
from typing import Any

import aiohttp
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

from plopp.config import AlertsConfig, AppConfig, StorageConfig
from plopp.feeds.base import FeedStats
from plopp.recorder import RecorderOrchestrator
from plopp.storage.metadata_db import MetadataDB
from plopp.storage.parquet_writer import ParquetBatchWriter
from plopp.telemetry import alerts as alerts_mod
from plopp.telemetry.alerts import (
    AlertManager,
    DailySummaryScheduler,
    DiskStatus,
    _dt_to_epoch_ns,
    _EuropeStockholmTz,
    build_daily_summary_report,
    compute_qc_summary,
    dispatch_daily_summary_if_due,
    estimate_disk_full_eta_days,
    estimate_recent_growth_bytes_per_day,
    evaluate_daily_summary_schedule,
    format_daily_summary,
    get_stockholm_tz,
)

_FORBIDDEN_PROFITABILITY_TOKENS = (
    "roi",
    "pnl",
    "p&l",
    "win-rate",
    "win_rate",
    "win rate",
    "winning",
    "edge",
    "brier",
    "sharpe",
    "profit",
    "kelly",
    "up_count",
    "down_count",
)


def _iso_from_ns(ts_ns: int) -> str:
    return (
        dt.datetime.fromtimestamp(ts_ns / 1_000_000_000, tz=dt.UTC)
        .isoformat()
        .replace("+00:00", "Z")
    )


def _make_market(
    slug: str,
    *,
    start_ns: int,
    end_ns: int,
    discovered_ns: int | None = None,
    closed: bool = True,
    winning_outcome: str | None = "Up",
    resolution_status: str = "resolved",
    price_to_beat: float | None = 90000.0,
) -> dict[str, Any]:
    return {
        "condition_id": f"cid-{slug}",
        "market_id": f"mid-{slug}",
        "slug": slug,
        "asset": "btc",
        "timeframe": "15m",
        "question": f"Will BTC go up ({slug})?",
        "description": "test",
        "resolution_source": "chainlink",
        "price_to_beat": price_to_beat,
        "final_price": 90100.0 if winning_outcome == "Up" else 89900.0,
        "event_start_time": _iso_from_ns(start_ns),
        "end_date": _iso_from_ns(end_ns),
        "outcomes": ["Up", "Down"],
        "clob_token_ids": [f"{slug}-up", f"{slug}-down"],
        "tick_size": 0.01,
        "min_order_size": 5.0,
        "fees_enabled": True,
        "fee_type": "crypto",
        "closed": closed,
        "resolution_status": resolution_status,
        "winning_outcome": winning_outcome,
        "discovered_ts_ns": discovered_ns if discovered_ns is not None else start_ns,
        "resolved_ts_ns": end_ns if winning_outcome is not None else None,
        "updated_ts_ns": end_ns,
        "raw_json": "{}",
    }


def test_europe_stockholm_cet_and_cest_dst_transitions() -> None:
    """UTC <-> Europe/Stockholm transitions must handle CET (UTC+1) and CEST (UTC+2)."""
    tz = _EuropeStockholmTz()

    # Winter (CET = UTC+1)
    winter = dt.datetime(2026, 12, 21, 7, 0, tzinfo=dt.UTC).astimezone(tz)
    assert winter.hour == 8
    assert winter.tzname() == "CET"
    assert winter.utcoffset() == dt.timedelta(hours=1)

    # Summer (CEST = UTC+2)
    summer = dt.datetime(2026, 7, 1, 6, 0, tzinfo=dt.UTC).astimezone(tz)
    assert summer.hour == 8
    assert summer.tzname() == "CEST"
    assert summer.utcoffset() == dt.timedelta(hours=2)

    # Spring forward: 2026-03-29 00:59 UTC = 01:59 CET; 01:00 UTC = 03:00 CEST
    pre_spring = dt.datetime(2026, 3, 29, 0, 59, tzinfo=dt.UTC).astimezone(tz)
    post_spring = dt.datetime(2026, 3, 29, 1, 0, tzinfo=dt.UTC).astimezone(tz)
    assert (pre_spring.hour, pre_spring.minute, pre_spring.tzname()) == (1, 59, "CET")
    assert (post_spring.hour, post_spring.minute, post_spring.tzname()) == (3, 0, "CEST")

    # Fall back: 2026-10-25 00:59 UTC = 02:59 CEST (fold=0); 01:00 UTC = 02:00 CET (fold=1)
    pre_fall = dt.datetime(2026, 10, 25, 0, 59, tzinfo=dt.UTC).astimezone(tz)
    post_fall = dt.datetime(2026, 10, 25, 1, 0, tzinfo=dt.UTC).astimezone(tz)
    assert (pre_fall.hour, pre_fall.minute, pre_fall.tzname(), pre_fall.fold) == (2, 59, "CEST", 0)
    assert (post_fall.hour, post_fall.minute, post_fall.tzname(), post_fall.fold) == (2, 0, "CET", 1)

    # get_stockholm_tz() also resolves cleanly on this platform
    resolved = get_stockholm_tz()
    assert dt.datetime(2026, 12, 21, 7, 0, tzinfo=dt.UTC).astimezone(resolved).hour == 8
    assert dt.datetime(2026, 7, 1, 6, 0, tzinfo=dt.UTC).astimezone(resolved).hour == 8


def test_daily_summary_schedule_cet_cest_window_and_single_send_gating() -> None:
    """Scheduling fires at 08:00 Europe/Stockholm, rejects outside window, never double-fires."""
    tz = _EuropeStockholmTz()

    # Winter CET: 08:00 CET is 07:00 UTC
    d_before = evaluate_daily_summary_schedule(
        dt.datetime(2026, 12, 21, 6, 59, 59, tzinfo=dt.UTC),
        None,
        tz=tz,
    )
    assert d_before.should_send is False
    assert d_before.reason == "before_window"

    d_exact = evaluate_daily_summary_schedule(
        dt.datetime(2026, 12, 21, 7, 0, 0, tzinfo=dt.UTC),
        None,
        tz=tz,
    )
    assert d_exact.should_send is True
    assert d_exact.reason == "due"
    assert d_exact.local_date == dt.date(2026, 12, 21)
    assert d_exact.tz_abbrev == "CET"

    # Same local date already sent -> blocked even inside 30-min window
    d_dup = evaluate_daily_summary_schedule(
        dt.datetime(2026, 12, 21, 7, 10, 0, tzinfo=dt.UTC),
        dt.date(2026, 12, 21),
        tz=tz,
    )
    assert d_dup.should_send is False
    assert d_dup.reason == "already_sent_today"

    # Outside window (08:30 CET = 07:30 UTC)
    d_late = evaluate_daily_summary_schedule(
        dt.datetime(2026, 12, 21, 7, 30, 0, tzinfo=dt.UTC),
        None,
        tz=tz,
    )
    assert d_late.should_send is False
    assert d_late.reason == "outside_window"

    # Summer CEST: 08:00 CEST is 06:00 UTC (07:00 UTC is already 09:00 CEST -> outside window!)
    s_before = evaluate_daily_summary_schedule(
        dt.datetime(2026, 7, 1, 5, 59, 59, tzinfo=dt.UTC),
        None,
        tz=tz,
    )
    assert s_before.should_send is False
    assert s_before.reason == "before_window"

    s_exact = evaluate_daily_summary_schedule(
        dt.datetime(2026, 7, 1, 6, 0, 0, tzinfo=dt.UTC),
        None,
        tz=tz,
    )
    assert s_exact.should_send is True
    assert s_exact.tz_abbrev == "CEST"
    assert s_exact.local_date == dt.date(2026, 7, 1)

    s_outside = evaluate_daily_summary_schedule(
        dt.datetime(2026, 7, 1, 7, 0, 0, tzinfo=dt.UTC),
        None,
        tz=tz,
    )
    assert s_outside.should_send is False
    assert s_outside.reason == "outside_window"

    # Stateful DailySummaryScheduler progression across consecutive days (including DST transition)
    sched = DailySummaryScheduler(tz=tz)
    assert sched.check(dt.datetime(2026, 3, 29, 5, 59, tzinfo=dt.UTC)).should_send is False
    first = sched.check(dt.datetime(2026, 3, 29, 6, 2, tzinfo=dt.UTC))
    assert first.should_send is True
    assert first.tz_abbrev == "CEST"
    sched.mark_sent(first.local_date)
    assert sched.check(dt.datetime(2026, 3, 29, 6, 5, tzinfo=dt.UTC)).should_send is False

    # Next day fires again cleanly
    nxt = sched.check(dt.datetime(2026, 3, 30, 6, 0, tzinfo=dt.UTC))
    assert nxt.should_send is True
    assert nxt.local_date == dt.date(2026, 3, 30)


def test_qc_summary_amendment1_rules_and_active_grace() -> None:
    """QC passing share enforces Amendment 1 §4 exclusions without penalizing open markets."""
    base_ns = _dt_to_epoch_ns(dt.datetime(2026, 12, 21, 7, 0, tzinfo=dt.UTC))
    w = 900_000_000_000  # 15m

    markets = [
        # 1. Clean pass
        _make_market("m-ok-1", start_ns=base_ns - 6 * w, end_ns=base_ns - 5 * w),
        # 2. Clean pass even with <= 100ms drift and quick (<5s) ws reconnect
        _make_market("m-ok-2", start_ns=base_ns - 5 * w, end_ns=base_ns - 4 * w),
        # 3. Excluded: gap > 5s
        _make_market("m-bad-gap", start_ns=base_ns - 4 * w, end_ns=base_ns - 3 * w),
        # 4. Excluded: silent heartbeat timeout (>5s)
        _make_market("m-bad-hb", start_ns=base_ns - 3 * w, end_ns=base_ns - 2 * w),
        # 5. Excluded: clock drift > 100ms
        _make_market("m-bad-drift", start_ns=base_ns - 2 * w, end_ns=base_ns - 1 * w),
        # 6. Excluded: closed market missing resolution outcome
        _make_market(
            "m-bad-res",
            start_ns=base_ns - 1 * w,
            end_ns=base_ns - 180_000_000_000,
            winning_outcome=None,
            resolution_status="pending_resolution",
        ),
        # 7. Active/open market ending in future -> NOT penalized in QC denominator
        _make_market(
            "m-active",
            start_ns=base_ns,
            end_ns=base_ns + w,
            closed=False,
            winning_outcome=None,
            resolution_status="active",
        ),
    ]

    gaps = [
        # Quick disconnect + reconnect within 2s in m-ok-2 -> should PASS
        {
            "recv_ts_ns": base_ns - 5 * w + 100_000_000_000,
            "feed": "binance_spot",
            "reason": "ws_closed",
            "gap_duration_ms": None,
            "details": "",
        },
        {
            "recv_ts_ns": base_ns - 5 * w + 102_000_000_000,
            "feed": "binance_spot",
            "reason": "ws_reconnected",
            "gap_duration_ms": 2000.0,
            "details": "",
        },
        # Gap > 5s in m-bad-gap
        {
            "recv_ts_ns": base_ns - 4 * w + 200_000_000_000,
            "feed": "polymarket_clob",
            "reason": "ws_reconnected",
            "gap_duration_ms": 7200.0,
            "details": "",
        },
        # Silent heartbeat timeout (25s) in m-bad-hb
        {
            "recv_ts_ns": base_ns - 3 * w + 300_000_000_000,
            "feed": "polymarket_clob",
            "reason": "heartbeat_timeout",
            "gap_duration_ms": None,
            "details": "no frames for 25.0s",
        },
    ]

    drifts = [
        {"ts_ns": base_ns - 5 * w + 50_000_000_000, "offset_ms": 95.0},   # <= 100ms OK
        {"ts_ns": base_ns - 2 * w + 50_000_000_000, "offset_ms": -125.0}, # > 100ms BAD
    ]

    qc = compute_qc_summary(
        markets=markets,
        gaps=gaps,
        clock_drifts=drifts,
        now_ns=base_ns,
    )
    assert qc.total_markets == 6
    assert qc.passing_markets == 2
    assert qc.excluded_markets == 4
    assert qc.passing_share_pct == 33.3
    assert qc.counts_by_reason == {
        "feed_gap_gt_5s": 2,
        "clock_drift_gt_100ms": 1,
        "unverified_resolution": 1,
    }


def test_disk_growth_eta_and_summary_formatting_no_profitability_leakage(tmp_path: Path) -> None:
    """Formatting includes all operational fields, disk ETA ('N/A' or days), and zero PnL/ROI."""
    raw_dir = tmp_path / "raw"
    assert estimate_recent_growth_bytes_per_day(raw_dir) is None
    assert estimate_disk_full_eta_days(10 * 1024**3, None) is None

    # Create 2 parquet files spanning 1.0 day (1000 bytes total -> 1000 bytes/day)
    part_dir = raw_dir / "source=binance" / "table=binance_trades" / "date=2026-12-20"
    part_dir.mkdir(parents=True, exist_ok=True)
    f1 = part_dir / "part-1.parquet"
    f2 = part_dir / "part-2.parquet"
    f1.write_bytes(b"x" * 400)
    f2.write_bytes(b"y" * 600)
    ref_utc = dt.datetime(2026, 12, 21, 7, 0, tzinfo=dt.UTC)
    t_now = ref_utc.timestamp()
    os.utime(f1, (t_now - 86_400.0, t_now - 86_400.0))
    os.utime(f2, (t_now, t_now))

    growth = estimate_recent_growth_bytes_per_day(raw_dir, now_s=t_now)
    assert growth is not None
    assert abs(growth - 1000.0) < 1e-6
    eta = estimate_disk_full_eta_days(5000, growth)
    assert eta == 5.0

    # Feed stats + report formatting
    now_mono = time.monotonic()
    st_poly = FeedStats(
        feed="polymarket_clob",
        connected=True,
        connect_count=1,
        total_messages=5000,
        gap_count=1,
        accumulated_uptime_s=99.0,
        started_mono=now_mono - 100.0,
    )
    st_bin = FeedStats(
        feed="binance_spot",
        connected=False,
        connect_count=2,
        total_messages=10000,
        gap_count=0,
        accumulated_uptime_s=80.0,
        started_mono=now_mono - 100.0,
    )

    ref_ns = _dt_to_epoch_ns(ref_utc)
    local_dt = ref_utc.astimezone(_EuropeStockholmTz())
    mkts = [
        _make_market("m1", start_ns=ref_ns - 3600_000_000_000, end_ns=ref_ns - 2700_000_000_000),
        _make_market("m2", start_ns=ref_ns - 2700_000_000_000, end_ns=ref_ns - 1800_000_000_000),
    ]
    disk = DiskStatus(
        path=str(tmp_path),
        total_bytes=100 * 1024**3,
        used_bytes=42 * 1024**3,
        free_bytes=58 * 1024**3,
        used_percent=42.0,
    )

    report = build_daily_summary_report(
        region="eu-north-se-local",
        local_dt=local_dt,
        markets_recorded_today=96,
        markets_recorded_total=480,
        markets=mkts,
        gaps=[
            {
                "recv_ts_ns": ref_ns - 100_000_000_000,
                "feed": "polymarket_clob",
                "reason": "sequence_gap",
                "gap_duration_ms": 25.0,
                "details": "",
            }
        ],
        clock_drifts=[],
        disk=disk,
        disk_growth_bytes_per_day=None,
        feeds=[st_poly, st_bin],
        alerts_24h=2,
        now_ns=ref_ns,
        now_mono=now_mono,
    )
    rendered = format_daily_summary(report)

    assert "Markets: 96 (24h) / 480 total" in rendered
    assert "QC Pass (Amendment 1 §4): 100.0% (2/2)" in rendered
    assert "polymarket_clob 99.0% (UP)" in rendered
    assert "binance_spot 80.0% (DOWN)" in rendered
    assert "42.0% used | 58.0 GB free | Full ETA: N/A" in rendered
    assert "Outages/Alerts (24h): 1 gaps (0 >5s) | 2 alerts" in rendered

    lowered = rendered.lower()
    for tok in _FORBIDDEN_PROFITABILITY_TOKENS:
        assert tok not in lowered, f"Forbidden profitability token {tok!r} leaked into digest"


@pytest.mark.asyncio
async def test_alert_manager_bypass_cooldown_and_mocked_telegram_discord_dispatch(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AlertManager dispatches daily digest via Telegram & Discord and respects bypass_cooldown."""
    captured_tg: list[dict[str, Any]] = []
    captured_dc: list[dict[str, Any]] = []
    tg_status = 200
    dc_status = 200

    async def handle_tg(request: web.Request) -> web.Response:
        captured_tg.append(await request.json())
        return web.json_response({"ok": tg_status < 300}, status=tg_status)

    async def handle_dc(request: web.Request) -> web.Response:
        captured_dc.append(await request.json())
        return web.Response(status=dc_status, text="ok")

    app = web.Application()
    app.router.add_post("/bot123/sendMessage", handle_tg)
    app.router.add_post("/discord-webhook", handle_dc)

    db = MetadataDB(tmp_path / "metadata.sqlite")
    await db.connect()

    ref_utc = dt.datetime(2026, 12, 21, 7, 0, tzinfo=dt.UTC)
    ref_ns = _dt_to_epoch_ns(ref_utc)
    # 1 market within last 24h, 1 market 48h ago
    await db.upsert_market(
        _make_market(
            "m-recent",
            start_ns=ref_ns - 3600_000_000_000,
            end_ns=ref_ns - 2700_000_000_000,
            discovered_ns=ref_ns - 3600_000_000_000,
        )
    )
    await db.upsert_market(
        _make_market(
            "m-old",
            start_ns=ref_ns - 48 * 3600_000_000_000,
            end_ns=ref_ns - 47 * 3600_000_000_000,
            discovered_ns=ref_ns - 48 * 3600_000_000_000,
        )
    )
    await db.insert_gap_event(
        {
            "recv_ts_ns": ref_ns - 1800_000_000_000,
            "feed": "binance_spot",
            "stream": "depth",
            "reason": "ws_reconnected",
            "gap_duration_ms": 6200.0,
            "details": "",
        }
    )

    try:
        async with TestServer(app) as server:
            base = str(server.make_url("")).rstrip("/")
            orig_post = aiohttp.ClientSession.post

            def _rewritten_post(
                self: aiohttp.ClientSession, url: str, *args: Any, **kwargs: Any
            ) -> Any:
                if url.startswith("https://api.telegram.org/"):
                    url = f"{base}/bot123/sendMessage"
                return orig_post(self, url, *args, **kwargs)

            monkeypatch.setattr(aiohttp.ClientSession, "post", _rewritten_post)

            cfg = AppConfig(
                region="eu-test",
                data_dir=tmp_path,
                metadata_db_path=tmp_path / "metadata.sqlite",
                alerts=AlertsConfig(
                    telegram_bot_token="123",
                    telegram_chat_id="chat-99",
                    discord_webhook_url=f"{base}/discord-webhook",
                    cooldown_seconds=3600.0,
                ),
            )

            async with aiohttp.ClientSession() as session:
                mgr = AlertManager(cfg.alerts, session=session)
                # Regular alert respects cooldown; bypass_cooldown=True overrides it
                assert await mgr.send("k1", "T1", "B1", ts_ns=ref_ns - 600_000_000_000) is True
                assert await mgr.send("k1", "T2", "B2", ts_ns=ref_ns - 300_000_000_000) is False
                assert (
                    await mgr.send(
                        "k1",
                        "T3",
                        "B3",
                        bypass_cooldown=True,
                        ts_ns=ref_ns - 100_000_000_000,
                    )
                    is True
                )

                captured_tg.clear()
                captured_dc.clear()

                scheduler = DailySummaryScheduler(tz=_EuropeStockholmTz())
                feed_stats = FeedStats(feed="polymarket_clob", connected=True, connect_count=1)
                # Before 08:00 CET -> does not fire
                assert (
                    await dispatch_daily_summary_if_due(
                        config=cfg,
                        db=db,
                        alerts=mgr,
                        feeds=[feed_stats],
                        scheduler=scheduler,
                        now_utc=dt.datetime(2026, 12, 21, 6, 59, tzinfo=dt.UTC),
                    )
                    is False
                )
                assert not captured_tg and not captured_dc

                # At 08:00 CET -> dispatches once to both Telegram & Discord
                assert (
                    await dispatch_daily_summary_if_due(
                        config=cfg,
                        db=db,
                        alerts=mgr,
                        feeds=[feed_stats],
                        scheduler=scheduler,
                        now_utc=ref_utc,
                    )
                    is True
                )
                assert len(captured_tg) == 1
                assert len(captured_dc) == 1
                assert captured_tg[0]["chat_id"] == "chat-99"
                tg_text = captured_tg[0]["text"]
                dc_text = captured_dc[0]["content"]
                assert "[INFO] Plopp: Daily Summary (2026-12-21 CET)" in tg_text
                assert "Markets: 1 (24h) / 2 total" in tg_text
                assert "QC Pass (Amendment 1 §4): 100.0% (2/2)" in tg_text
                assert "Outages/Alerts (24h): 1 gaps (1 >5s) | 2 alerts" in tg_text
                assert tg_text == dc_text
                for tok in _FORBIDDEN_PROFITABILITY_TOKENS:
                    assert tok not in tg_text.lower()

                # Same day 08:05 CET -> single-send gating blocks duplicate
                assert (
                    await dispatch_daily_summary_if_due(
                        config=cfg,
                        db=db,
                        alerts=mgr,
                        feeds=[feed_stats],
                        scheduler=scheduler,
                        now_utc=dt.datetime(2026, 12, 21, 7, 5, tzinfo=dt.UTC),
                    )
                    is False
                )
                assert len(captured_tg) == 1

                # Graceful network error handling: Telegram fails (500), Discord still succeeds
                tg_status = 500
                assert (
                    await mgr.send(
                        "daily_summary:test-partial",
                        "Test Partial",
                        "body",
                        severity="INFO",
                        bypass_cooldown=True,
                    )
                    is True
                )
                assert len(captured_dc) == 2

                # Both fail (500) -> returns False without raising
                dc_status = 500
                assert (
                    await mgr.send(
                        "daily_summary:test-both-fail",
                        "Test Fail",
                        "body",
                        severity="INFO",
                        bypass_cooldown=True,
                    )
                    is False
                )
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_alert_manager_network_exception_does_not_raise(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Connection exceptions on Telegram/Discord are caught and logged without crashing."""

    def _boom_post(*_args: Any, **_kwargs: Any) -> Any:
        raise aiohttp.ClientConnectionError("network unreachable")

    monkeypatch.setattr(aiohttp.ClientSession, "post", _boom_post)
    cfg = AlertsConfig(
        telegram_bot_token="tok",
        telegram_chat_id="cid",
        discord_webhook_url="https://discord.example/hook",
    )
    async with aiohttp.ClientSession() as session:
        mgr = AlertManager(cfg, session=session)
        res = await mgr.send("daily_summary:2026-12-21", "Daily", "body", severity="INFO", bypass_cooldown=True)
        assert res is False
        assert "daily_summary:2026-12-21" in mgr._last_sent


@pytest.mark.asyncio
async def test_recorder_telemetry_loop_daily_summary_safe_when_unconfigured_or_error(
    tmp_data_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Recorder._telemetry_loop triggers daily digest cleanly and never crashes on errors."""
    cfg = AppConfig(
        data_dir=tmp_data_dir,
        metadata_db_path=tmp_data_dir / "meta.sqlite",
    )
    # Prevent real network/subprocess probes in _telemetry_loop
    cfg.telemetry.clock_drift_poll_seconds = 99999.0
    cfg.telemetry.latency_probe_interval_seconds = 99999.0
    cfg.telemetry.disk_poll_seconds = 99999.0

    db = MetadataDB(cfg.metadata_db_path)
    await db.connect()
    writer = ParquetBatchWriter(
        cfg.raw_data_dir, StorageConfig(batch_size=10, flush_interval_seconds=60.0)
    )
    orch = RecorderOrchestrator(cfg, enable_dashboard=False)
    alerts = AlertManager(AlertsConfig())  # Unconfigured Telegram/Discord
    scheduler = DailySummaryScheduler(tz=_EuropeStockholmTz())

    class _DummyFeed:
        def __init__(self, name: str) -> None:
            self.stats = FeedStats(feed=name, connected=True, connect_count=1)

    feeds = [_DummyFeed("polymarket_clob"), _DummyFeed("binance_spot")]
    fixed_now = dt.datetime(2026, 12, 21, 7, 0, tzinfo=dt.UTC)

    try:
        # 1. Run one telemetry loop iteration at 08:00 CET with unconfigured alerts
        async def _stop_soon() -> None:
            await asyncio.sleep(0.05)
            orch.request_stop()

        stopper = asyncio.create_task(_stop_soon())
        async with aiohttp.ClientSession() as session:
            await orch._telemetry_loop(
                session=session,
                db=db,
                writer=writer,
                alerts=alerts,
                feeds=feeds,
                daily_scheduler=scheduler,
                now_utc_fn=lambda: fixed_now,
            )
        await stopper
        assert scheduler.last_sent_local_date == dt.date(2026, 12, 21)
        assert "daily_summary:2026-12-21" in alerts._last_sent

        # 2. Unexpected error inside dispatch_daily_summary_if_due must never crash recorder
        async def _raise_dispatch(**_kwargs: Any) -> bool:
            raise RuntimeError("synthetic dispatch failure")

        monkeypatch.setattr("plopp.recorder.dispatch_daily_summary_if_due", _raise_dispatch)
        # Also test direct _maybe_send_daily_summary isolation
        ok = await orch._maybe_send_daily_summary(
            db=db,
            alerts=alerts,
            feeds=feeds,
            scheduler=DailySummaryScheduler(tz=_EuropeStockholmTz()),
            now_utc=fixed_now,
        )
        assert ok is False
        assert alerts_mod.DAILY_SUMMARY_TIMEZONE == "Europe/Stockholm"
    finally:
        await db.close()
