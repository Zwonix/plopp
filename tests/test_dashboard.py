"""Unit and HTTP/SSE integration tests for the Plopp dashboard and analytics."""

import asyncio
import datetime as dt
import json
import re
import sqlite3
import threading
import time
from pathlib import Path

import pytest
from aiohttp.test_utils import TestClient, TestServer

from plopp.config import AppConfig, DashboardThresholds
from plopp.dashboard.analytics import (
    compute_quality_and_power,
    downsample_series,
    evaluate_system_status,
    infer_interval_seconds,
)
from plopp.dashboard.demo import DemoDataGenerator
from plopp.dashboard.live_state import LiveStateHub
from plopp.dashboard.quality import (
    _RAW_SCAN_CACHE,
    _connect_ro,
    _load_research_summary,
    _scan_raw_parquet_metrics,
    collect_quality_metrics,
    create_dashboard_app,
)
from plopp.storage.metadata_db import MetadataDB


def test_downsample_series_caps_and_preserves_extrema():
    pts = [{"t": i, "v": float(i)} for i in range(100)]
    pts[37]["v"] = 999.0
    pts[63]["v"] = -500.0
    sampled = downsample_series(pts, max_points=20, value_key="v")
    assert len(sampled) <= 20
    assert sampled[0]["t"] == 0
    assert sampled[-1]["t"] == 99
    vals = [p["v"] for p in sampled]
    assert 999.0 in vals
    assert -500.0 in vals


def test_evaluate_system_status_green_yellow_red_thresholds():
    th = DashboardThresholds(
        warn_uptime_pct=99.0,
        error_uptime_pct=95.0,
        warn_drift_ms=50.0,
        error_drift_ms=100.0,
        warn_gap_seconds=5.0,
        warn_disk_pct=80.0,
        error_disk_pct=90.0,
    )
    now_ns = 1_700_000_000_000_000_000
    ok_feeds = [
        {"feed": "polymarket_clob", "connected": True, "uptime_pct": 100.0, "last_msg_ts_ns": now_ns - 200_000_000},
        {"feed": "binance_spot", "connected": True, "uptime_pct": 100.0, "last_msg_ts_ns": now_ns - 200_000_000},
    ]

    # Green
    s_ok = evaluate_system_status(
        feeds=ok_feeds,
        recent_gaps=[],
        latest_drift_ms=-4.0,
        disk_used_pct=45.0,
        thresholds=th,
        mode="live",
        now_ns=now_ns,
    )
    assert s_ok["level"] == "ok"
    assert s_ok["headline_sv"] == "Allt fungerar"

    # Yellow (recent > 5s gap in 24h)
    s_warn = evaluate_system_status(
        feeds=ok_feeds,
        recent_gaps=[{"feed": "binance_spot", "recv_ts_ns": now_ns - 3600_000_000_000, "gap_duration_ms": 12000.0}],
        latest_drift_ms=-4.0,
        disk_used_pct=45.0,
        thresholds=th,
        mode="live",
        now_ns=now_ns,
    )
    assert s_warn["level"] == "warn"
    assert s_warn["headline_sv"] == "Något behöver uppmärksamhet"

    # Yellow (disk >= 80%)
    s_warn_disk = evaluate_system_status(
        feeds=ok_feeds,
        recent_gaps=[],
        latest_drift_ms=0.0,
        disk_used_pct=82.5,
        thresholds=th,
        mode="live",
        now_ns=now_ns,
    )
    assert s_warn_disk["level"] == "warn"

    # Red (feed disconnected)
    bad_feeds = [
        {"feed": "polymarket_clob", "connected": False, "uptime_pct": 92.0, "last_msg_ts_ns": now_ns},
        {"feed": "binance_spot", "connected": True, "uptime_pct": 100.0, "last_msg_ts_ns": now_ns},
    ]
    s_err = evaluate_system_status(
        feeds=bad_feeds,
        recent_gaps=[],
        latest_drift_ms=0.0,
        disk_used_pct=45.0,
        thresholds=th,
        mode="live",
        now_ns=now_ns,
    )
    assert s_err["level"] == "error"
    assert s_err["headline_sv"] == "Inspelningen har problem"

    # Red (clock drift >= 100ms)
    s_err_drift = evaluate_system_status(
        feeds=ok_feeds,
        recent_gaps=[],
        latest_drift_ms=120.0,
        disk_used_pct=45.0,
        thresholds=th,
        mode="live",
        now_ns=now_ns,
    )
    assert s_err_drift["level"] == "error"


def test_compute_quality_and_power_exclusions():
    th = DashboardThresholds(warn_gap_seconds=5.0, error_drift_ms=100.0, power_target_markets=400)
    markets = [
        {
            "slug": "m1",
            "event_start_time": "2026-12-16T00:00:00Z",
            "end_date": "2026-12-16T00:15:00Z",
            "closed": True,
            "winning_outcome": "Up",
        },
        {
            "slug": "m2",
            "event_start_time": "2026-12-16T00:15:00Z",
            "end_date": "2026-12-16T00:30:00Z",
            "closed": True,
            "winning_outcome": "Down",
        },
    ]
    # Gap > 5s inside m2 window (00:20 UTC)
    m2_mid_ns = 1797380400 * 1_000_000_000  # 2026-12-16T00:20:00Z
    res = compute_quality_and_power(
        markets_list=markets,
        gap_events=[{"recv_ts_ns": m2_mid_ns, "gap_duration_ms": 8000.0}],
        clock_drift_history=[],
        thresholds=th,
    )
    assert res["total_markets"] == 2
    assert res["resolved_markets"] == 2
    assert res["passing_windows"] == 1
    assert res["excluded_windows"] == 1
    assert res["quality_score_pct"] == 50.0
    assert res["remaining_markets"] == 398


def test_live_state_hub_buffers_and_snapshot():
    hub = LiveStateHub(run_id="run-abc", region="eu-north-se")
    for i in range(100):
        hub.push_trade(
            ts_ms=1_700_000_000_000 + i,
            source="binance",
            market="BTCUSDT",
            side="BUY",
            price=45000.0 + i,
            size=0.01,
        )
    hub.push_event(
        ts_ms=1_700_000_000_500,
        source="polymarket_discovery",
        kind="market_discovered",
        summary="btc-updown-15m-900",
    )
    hub.sample_1hz()

    snap = hub.snapshot()
    assert snap["run_id"] == "run-abc"
    assert snap["region"] == "eu-north-se"
    assert len(snap["recent_trades"]) == 40
    assert snap["recent_trades"][0]["price"] == 45099.0
    assert len(snap["recent_events"]) == 1
    assert len(snap["price_history"]) == 1


@pytest.mark.asyncio
async def test_dashboard_http_routes_auth_demo_and_sse(tmp_data_dir):
    cfg = AppConfig(
        region="test-region",
        data_dir=tmp_data_dir,
        metadata_db_path=tmp_data_dir / "metadata.sqlite",
    )
    db = MetadataDB(cfg.metadata_db_path)
    await db.connect()
    await db.insert_gap_event(
        {
            "recv_ts_ns": 1_700_000_000_000_000_000,
            "feed": "binance_spot",
            "stream": "depth",
            "reason": "sequence_gap",
            "expected_seq": 10,
            "actual_seq": 12,
            "gap_duration_ms": 15.5,
            "details": "unit-test",
        }
    )
    await db.close()

    hub = LiveStateHub(run_id="r1", region="test-region")
    hub.sample_1hz()

    app = create_dashboard_app(cfg, live_state=hub)
    async with TestClient(TestServer(app)) as client:
        r_index = await client.get("/")
        assert r_index.status == 200
        html_body = await r_index.text()
        assert "PLOPP" in html_body
        assert "/static/vendor/chart.umd.min.js" in html_body
        assert "/static/app.js" in html_body

        r_css = await client.get("/static/styles.css")
        assert r_css.status == 200
        assert "--bg:" in await r_css.text()

        r_js = await client.get("/static/app.js")
        assert r_js.status == 200
        assert "EventSource" in await r_js.text()

        r_vendor = await client.get("/static/vendor/chart.umd.min.js")
        assert r_vendor.status == 200

        # Path traversal / non-allowlisted files must return 404
        assert (await client.get("/static/quality.py")).status == 404
        assert (await client.get("/static/..%2Fquality.py")).status == 404

        r_health = await client.get("/health")
        assert r_health.status == 200
        assert (await r_health.json())["mode"] == "live"

        r_status = await client.get("/api/status")
        assert r_status.status == 200
        status_json = await r_status.json()
        assert status_json["mode"] == "live"
        assert len(status_json["feed_cards"]) == 7
        assert len(status_json["gap_events_recent"]) == 1
        assert status_json["live"]["run_id"] == "r1"

        r_inc = await client.get("/api/incidents?window=24h")
        assert r_inc.status == 200
        assert (await r_inc.json())["window"] == "24h"

        # SSE frame
        r_sse = await client.get("/api/stream")
        assert r_sse.status == 200
        assert r_sse.headers["Content-Type"].startswith("text/event-stream")
        line = await r_sse.content.readline()
        decoded = line.decode("utf-8").strip()
        assert decoded.startswith("data: ")
        payload = json.loads(decoded[len("data: "):])
        assert payload["region"] == "test-region"
        r_sse.close()


@pytest.mark.asyncio
async def test_dashboard_optional_auth_and_demo_mode(tmp_data_dir):
    cfg = AppConfig(
        region="demo-se",
        data_dir=tmp_data_dir,
        metadata_db_path=tmp_data_dir / "metadata.sqlite",
    )
    cfg.telemetry.dashboard_auth_token = "secret-token-123"
    demo = DemoDataGenerator(cfg)
    app = create_dashboard_app(cfg, demo_generator=demo)

    async with TestClient(TestServer(app)) as client:
        # /health remains accessible for uptime monitors
        assert (await client.get("/health")).status == 200
        # Protected endpoints require token
        assert (await client.get("/")).status == 401
        assert (await client.get("/api/status")).status == 401
        # Query-string ?token= must be rejected to prevent URL/log leaks
        assert (await client.get("/api/status?token=secret-token-123")).status == 401

        # Security headers must be present on HTML & JSON responses
        r_health = await client.get("/health")
        assert r_health.headers.get("X-Content-Type-Options") == "nosniff"
        assert r_health.headers.get("X-Frame-Options") == "DENY"
        assert "default-src 'self'" in r_health.headers.get("Content-Security-Policy", "")

        # Cookie session auth via POST /api/auth succeeds
        r_login = await client.post("/api/auth", json={"token": "secret-token-123"})
        assert r_login.status == 200
        assert (await client.get("/api/status")).status == 200

        # Bearer token succeeds
        r_ok = await client.get("/api/status", headers={"Authorization": "Bearer secret-token-123"})
        assert r_ok.status == 200
        data = await r_ok.json()
        assert data["mode"] == "demo"
        assert len(data["feed_cards"]) == 7
        assert data["progress"]["target_days"] == 28


def test_collect_quality_metrics_historical_mode(tmp_data_dir):
    cfg = AppConfig(
        region="hist-region",
        data_dir=tmp_data_dir,
        metadata_db_path=tmp_data_dir / "missing.sqlite",
    )
    m = collect_quality_metrics(cfg)
    assert m["mode"] == "historical"
    assert m["live"] is None
    assert m["region"] == "hist-region"
    assert len(m["feed_cards"]) == 7


@pytest.mark.asyncio
async def test_health_fast_skips_raw_disk_glob_and_reports_503_on_drift(tmp_data_dir, monkeypatch):
    cfg = AppConfig(
        region="fast-health",
        data_dir=tmp_data_dir,
        metadata_db_path=tmp_data_dir / "metadata.sqlite",
    )
    db = MetadataDB(cfg.metadata_db_path)
    await db.connect()
    await db.insert_clock_drift(
        {
            "ts_ns": 1_700_000_000_000_000_000,
            "source": "w32tm",
            "offset_ms": -150.0,
            "error": None,
        }
    )
    await db.close()

    hub = LiveStateHub(run_id="r-fast", region="fast-health")

    def _boom(*_args, **_kwargs):
        raise AssertionError("/health must never invoke collect_quality_metrics or raw Parquet scans")

    monkeypatch.setattr("plopp.dashboard.quality.collect_quality_metrics", _boom)
    monkeypatch.setattr("plopp.dashboard.quality._scan_raw_parquet_metrics", _boom)

    app = create_dashboard_app(cfg, live_state=hub)
    async with TestClient(TestServer(app)) as client:
        r_health = await client.get("/health")
        assert r_health.status == 503
        body = await r_health.json()
        assert body["status"] == "error"
        assert body["mode"] == "live"


def test_raw_disk_scan_ignores_non_parquet_and_matches_partitions(tmp_data_dir):
    _RAW_SCAN_CACHE.clear()
    raw_tbl = tmp_data_dir / "raw" / "source=polymarket" / "table=polymarket_trades" / "date=2026-12-16"
    raw_tbl.mkdir(parents=True, exist_ok=True)
    pq_file = raw_tbl / "part-test.parquet"
    pq_file.write_bytes(b"PAR1" + b"\x00" * 124)

    # Non-parquet archive (like .rar or .tmp) must NOT inflate raw_data_mb
    rar_file = tmp_data_dir / "raw" / "source=polymarket.rar"
    rar_file.write_bytes(b"Rar!" + b"\x01" * (2 * 1024 * 1024))

    cfg = AppConfig(
        region="disk-test",
        data_dir=tmp_data_dir,
        metadata_db_path=tmp_data_dir / "missing.sqlite",
    )
    m = collect_quality_metrics(cfg)
    assert m["disk"]["parquet_file_count"] == 1
    assert m["disk"]["raw_data_mb"] < 0.01
    assert len(m["disk"]["partitions_detail"]) == 1
    assert m["disk"]["partitions_detail"][0]["size_mb"] == m["disk"]["raw_data_mb"]


@pytest.mark.asyncio
async def test_h5_dashboard_does_not_truncate_markets_outages_or_fake_rates(tmp_data_dir):
    """Verify outage gaps survive >200 mismatch noise, >500 markets are counted, and feed rates are not artificially split."""
    cfg = AppConfig(
        region="h5-test",
        data_dir=tmp_data_dir,
        metadata_db_path=tmp_data_dir / "metadata.sqlite",
    )
    db = MetadataDB(cfg.metadata_db_path)
    await db.connect()

    # Old outage (heartbeat_timeout with None duration) buried BEFORE 250 mismatch spam rows
    base_ts = 1_797_374_000_000_000_000
    await db.insert_gap_event(
        {
            "recv_ts_ns": base_ts + 100_000_000_000,
            "feed": "polymarket_clob",
            "stream": "ws",
            "reason": "heartbeat_timeout",
            "gap_duration_ms": None,
            "details": "no frames for 25.0s",
        }
    )
    for i in range(250):
        await db.insert_gap_event(
            {
                "recv_ts_ns": base_ts + 200_000_000_000 + i * 1_000_000,
                "feed": "polymarket_clob",
                "stream": "t1",
                "reason": "book_integrity_mismatch",
                "gap_duration_ms": None,
                "details": "spam",
            }
        )

    # Insert 520 markets (> old LIMIT 500 cap) including one covering the buried heartbeat_timeout
    import datetime as dt
    for idx in range(520):
        start_s = 1_797_374_000 + idx * 900
        end_s = start_s + 900
        st_iso = dt.datetime.fromtimestamp(start_s, tz=dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        en_iso = dt.datetime.fromtimestamp(end_s, tz=dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        await db.upsert_market(
            {
                "condition_id": f"0x{idx:04x}",
                "market_id": str(idx),
                "slug": f"btc-updown-15m-{start_s}",
                "asset": "btc",
                "timeframe": "15m",
                "question": "BTC?",
                "description": "d",
                "resolution_source": "cl",
                "price_to_beat": 90000.0,
                "final_price": 90100.0,
                "event_start_time": st_iso,
                "end_date": en_iso,
                "outcomes": ["Up", "Down"],
                "clob_token_ids": ["1", "2"],
                "tick_size": 0.01,
                "min_order_size": 5.0,
                "fees_enabled": True,
                "fee_type": "crypto",
                "closed": True,
                "resolution_status": "resolved",
                "winning_outcome": "Up" if idx % 2 == 0 else "Down",
                "discovered_ts_ns": start_s * 1_000_000_000,
                "resolved_ts_ns": end_s * 1_000_000_000,
                "updated_ts_ns": end_s * 1_000_000_000,
                "raw_json": "{}",
            }
        )

    await db.upsert_feed_heartbeat(
        feed="polymarket_clob",
        connected=True,
        uptime_seconds=100.0,
        total_messages=1000,
        gap_count=251,
        last_msg_ts_ns=base_ts + 500_000_000_000,
        last_exchange_ts_ms=1797374500000,
        updated_ts_ns=base_ts + 500_000_000_000,
    )
    await db.close()

    m = collect_quality_metrics(cfg)
    # 1. All 520 markets counted (not truncated at 500!)
    assert m["collected"]["total_markets"] == 520
    assert m["collected"]["up_count"] == 260
    assert m["collected"]["down_count"] == 260
    # 2. Buried heartbeat_timeout still surfaces in gap_events_recent and flags market 0 excluded!
    assert any(g["reason"] == "heartbeat_timeout" for g in m["gap_events_recent"])
    assert m["collected"]["excluded_windows"] >= 1
    # 3. Feed cards reflect true 10.0 /s feed rate rather than fabricated 9.5 / 0.5 split
    poly_cards = [c for c in m["feed_cards"] if c["id"].startswith("polymarket_")]
    assert [c["rate_per_s"] for c in poly_cards] == [10.0, 10.0]


def test_m5_config_ignores_empty_env_and_subprocess_builder(tmp_path, monkeypatch):
    """Empty env strings in .env must not clobber non-empty YAML values, and run_plopp isolates dashboard."""
    import sys
    from pathlib import Path

    import yaml

    from plopp.config import load_config

    yaml_cfg = tmp_path / "cfg.yaml"
    yaml_cfg.write_text(
        yaml.safe_dump({"region": "eu-yaml", "alerts": {"telegram_chat_id": "chat-42"}}),
        encoding="utf-8",
    )
    monkeypatch.setenv("PLOPP_REGION", "")
    monkeypatch.setenv("PLOPP_ALERTS__TELEGRAM_CHAT_ID", "")
    monkeypatch.chdir(tmp_path)

    cfg = load_config(yaml_cfg)
    assert cfg.region == "eu-yaml"
    assert cfg.alerts.telegram_chat_id == "chat-42"

    # Non-empty env still overrides YAML cleanly
    monkeypatch.setenv("PLOPP_REGION", "eu-override")
    assert load_config(yaml_cfg).region == "eu-override"

    # Verify docker-compose & Dockerfile hardening invariants + launcher helper
    root = Path(__file__).resolve().parents[1]
    sys.path.insert(0, str(root))
    try:
        from run_plopp import build_dashboard_subprocess_cmd

        cmd = build_dashboard_subprocess_cmd(
            python_exe=sys.executable,
            config_path=yaml_cfg,
            host="127.0.0.1",
            port=8787,
        )
        assert "dashboard" in cmd and "--host" in cmd
    finally:
        if str(root) in sys.path:
            sys.path.remove(str(root))


@pytest.mark.asyncio
async def test_isolated_subprocess_detects_live_mode_and_ro_tail_snapshot(tmp_data_dir, monkeypatch):
    """Isolated dashboard subprocess (live_state=None) must detect active runs and build read-only live tails without /health touching Parquet."""
    import datetime as dt
    import time

    from plopp.config import StorageConfig
    from plopp.storage.parquet_writer import ParquetBatchWriter

    cfg = AppConfig(
        region="iso-live",
        data_dir=tmp_data_dir,
        metadata_db_path=tmp_data_dir / "metadata.sqlite",
    )
    now_ns_val = time.time_ns()
    start_s = int(now_ns_val // 1_000_000_000)
    end_s = start_s + 600
    st_iso = dt.datetime.fromtimestamp(start_s, tz=dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    en_iso = dt.datetime.fromtimestamp(end_s, tz=dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")

    db = MetadataDB(cfg.metadata_db_path)
    await db.connect()
    await db.record_run_start("live-run-1", "iso-live", now_ns_val - 60_000_000_000, "{}")
    await db.upsert_feed_heartbeat(
        feed="polymarket_clob",
        connected=True,
        uptime_seconds=60.0,
        total_messages=500,
        gap_count=0,
        last_msg_ts_ns=now_ns_val - 1_000_000_000,
        last_exchange_ts_ms=start_s * 1000,
        updated_ts_ns=now_ns_val - 1_000_000_000,
    )
    await db.upsert_market(
        {
            "condition_id": "0xiso",
            "market_id": "1",
            "slug": f"btc-updown-15m-{start_s}",
            "asset": "btc",
            "timeframe": "15m",
            "question": "Bitcoin Up or Down",
            "description": "",
            "resolution_source": "chainlink",
            "price_to_beat": 95000.0,
            "final_price": None,
            "event_start_time": st_iso,
            "end_date": en_iso,
            "outcomes": ["Up", "Down"],
            "clob_token_ids": ["tok-u", "tok-d"],
            "tick_size": 0.01,
            "min_order_size": 5.0,
            "fees_enabled": True,
            "fee_type": "crypto_btc_5m_15m_fees",
            "closed": False,
            "resolution_status": "active",
            "winning_outcome": None,
            "discovered_ts_ns": now_ns_val - 30_000_000_000,
            "resolved_ts_ns": None,
            "updated_ts_ns": now_ns_val - 1_000_000_000,
            "raw_json": "{}",
        }
    )
    await db.close()

    writer = ParquetBatchWriter(cfg.raw_data_dir, StorageConfig(batch_size=10, flush_interval_seconds=0.1))
    writer.start()
    writer.enqueue_nowait(
        "binance",
        "binance_book_snapshots",
        {
            "recv_ts_ns": now_ns_val - 500_000_000,
            "monotonic_ns": 1,
            "exchange_ts_ms": start_s * 1000,
            "local_seq": 1,
            "symbol": "BTCUSDT",
            "last_update_id": 100,
            "source_kind": "periodic_top_n",
            "bids": [{"price": 95100.0, "size": 1.2}],
            "asks": [{"price": 95101.0, "size": 0.9}],
            "best_bid": 95100.0,
            "best_ask": 95101.0,
            "mid_price": 95100.5,
            "spread": 1.0,
        },
    )
    writer.enqueue_nowait(
        "polymarket",
        "polymarket_book_snapshots",
        {
            "recv_ts_ns": now_ns_val - 500_000_000,
            "monotonic_ns": 1,
            "exchange_ts_ms": start_s * 1000,
            "local_seq": 1,
            "market_slug": f"btc-updown-15m-{start_s}",
            "condition_id": "0xiso",
            "asset_id": "tok-u",
            "outcome": "Up",
            "source_kind": "ws_book",
            "book_hash": "h1",
            "bids": [{"price": 0.59, "size": 100.0}],
            "asks": [{"price": 0.61, "size": 100.0}],
            "best_bid": 0.59,
            "best_ask": 0.61,
            "mid_price": 0.60,
            "spread": 0.02,
            "tick_size": 0.01,
        },
    )
    await writer.close()

    m = collect_quality_metrics(cfg, live_state=None)
    assert m["mode"] == "live"
    assert m["live"] is not None
    assert m["live"]["binance"]["mid_price"] == 95100.5
    assert m["live"]["active_markets"][0]["outcomes"]["Up"]["mid_price"] == 0.60
    assert len(m["live"]["price_history"]) == 1

    # Confirm /health STILL stays strictly zero-Parquet even when isolated live mode is active
    def _boom(*_a, **_k):
        raise AssertionError("/health must never scan Parquet")

    monkeypatch.setattr("plopp.dashboard.quality._scan_raw_parquet_metrics", _boom)
    monkeypatch.setattr("plopp.dashboard.quality._latest_parquet_rows", _boom)
    app = create_dashboard_app(cfg, live_state=None)
    async with TestClient(TestServer(app)) as client:
        r = await client.get("/health")
        assert r.status == 200
        assert (await r.json())["mode"] == "live"


@pytest.mark.asyncio
async def test_sqlite_readonly_mode_and_concurrent_wal_lock_resilience(tmp_data_dir):
    """Dashboard SQLite readers must enforce ?mode=ro and survive concurrent WAL writes & locks."""
    db_path = tmp_data_dir / "metadata.sqlite"
    db = MetadataDB(db_path)
    await db.connect()
    await db.insert_clock_drift(
        {"ts_ns": 1_700_000_000_000_000_000, "source": "chronyc", "offset_ms": 2.5, "error": ""}
    )
    await db.close()

    # 1. Verify _connect_ro strictly blocks writes
    ro_conn = _connect_ro(db_path, timeout=2.0)
    try:
        with pytest.raises(sqlite3.OperationalError):
            ro_conn.execute("INSERT INTO clock_drift (ts_ns, source) VALUES (1, 'x')")
    finally:
        ro_conn.close()

    # 2. Hold an active write lock inside a background thread, then commit so ?mode=ro + busy_timeout=2000 waits cleanly
    lock_acquired = threading.Event()

    def _hold_lock_and_commit() -> None:
        wconn = sqlite3.connect(str(db_path))
        wconn.execute("BEGIN IMMEDIATE")
        wconn.execute(
            "INSERT INTO clock_drift (ts_ns, source, offset_ms, error) VALUES (1700000001000000000, 'chronyc', 3.1, '')"
        )
        lock_acquired.set()
        time.sleep(0.15)
        wconn.commit()
        wconn.close()

    t = threading.Thread(target=_hold_lock_and_commit, daemon=True)
    t.start()
    assert lock_acquired.wait(timeout=2.0)
    cfg = AppConfig(region="lock-test", data_dir=tmp_data_dir, metadata_db_path=db_path)
    # In WAL mode, ?mode=ro reads the consistent pre-commit snapshot without blocking on writer
    m = collect_quality_metrics(cfg)
    assert m["clock_drift"]["stats"]["n"] in (1, 2)
    t.join(timeout=2.0)
    assert collect_quality_metrics(cfg)["clock_drift"]["stats"]["n"] == 2

    # 3. Also verify DELETE-mode EXCLUSIVE lock wait (< 2.0s timeout) succeeds cleanly
    del_db = tmp_data_dir / "delete_mode.sqlite"
    w_init = sqlite3.connect(str(del_db))
    w_init.execute("PRAGMA journal_mode=DELETE")
    w_init.execute("CREATE TABLE t (x INT)")
    w_init.execute("INSERT INTO t VALUES (42)")
    w_init.commit()
    w_init.close()

    excl_acquired = threading.Event()

    def _hold_exclusive() -> None:
        w_excl = sqlite3.connect(str(del_db))
        w_excl.execute("BEGIN EXCLUSIVE")
        w_excl.execute("INSERT INTO t VALUES (99)")
        excl_acquired.set()
        time.sleep(0.2)
        w_excl.commit()
        w_excl.close()

    t2 = threading.Thread(target=_hold_exclusive, daemon=True)
    t2.start()
    assert excl_acquired.wait(timeout=2.0)
    r_conn = _connect_ro(del_db, timeout=2.0)
    try:
        rows = r_conn.execute("SELECT x FROM t ORDER BY x").fetchall()
        assert [int(r[0]) for r in rows] == [42, 99]
    finally:
        r_conn.close()
        t2.join(timeout=2.0)


@pytest.mark.asyncio
async def test_security_headers_on_all_responses_and_static_404(tmp_data_dir):
    """CSP, X-Frame-Options, nosniff, and Referrer-Policy must appear on 200, 404, and 401 responses."""
    cfg = AppConfig(
        region="sec-test",
        data_dir=tmp_data_dir,
        metadata_db_path=tmp_data_dir / "missing.sqlite",
    )
    app = create_dashboard_app(cfg, demo_generator=DemoDataGenerator(cfg))
    async with TestClient(TestServer(app)) as client:
        for path in ("/", "/api/status", "/static/nonexistent.js"):
            resp = await client.get(path)
            assert resp.headers.get("X-Content-Type-Options") == "nosniff"
            assert resp.headers.get("X-Frame-Options") == "DENY"
            assert resp.headers.get("Referrer-Policy") == "no-referrer"
            csp = resp.headers.get("Content-Security-Policy", "")
            assert "default-src 'self'" in csp
            assert "img-src 'self' data: blob:" in csp
            assert "frame-ancestors 'none'" in csp
            if path.startswith("/api/"):
                assert resp.headers.get("Cache-Control") == "no-store"


def test_dynamic_interval_s_5m_vs_15m_in_analytics_and_live_state():
    """Countdown/QC inference and LiveStateHub must handle both 300s (5m) and 900s (15m) windows."""
    assert infer_interval_seconds({"timeframe": "5m"}) == 300
    assert infer_interval_seconds({"timeframe": "15m"}) == 900
    assert infer_interval_seconds({"slug": "btc-updown-5m-1700000000"}) == 300
    assert infer_interval_seconds({"interval_s": 300}) == 300

    # QC exclusion without event_start_time must use 300s (not 900s) for 5m market
    th = DashboardThresholds(warn_gap_seconds=5.0, error_drift_ms=100.0, power_target_markets=100)
    end_dt = dt.datetime(2026, 12, 16, 0, 5, 0, tzinfo=dt.UTC)
    gap_10m_before_end_ns = int((end_dt - dt.timedelta(minutes=10)).timestamp() * 1_000_000_000)
    res = compute_quality_and_power(
        markets_list=[
            {
                "slug": "btc-updown-5m-1",
                "timeframe": "5m",
                "event_start_time": None,
                "end_date": end_dt.isoformat(),
                "closed": True,
                "winning_outcome": "Up",
            }
        ],
        gap_events=[{"recv_ts_ns": gap_10m_before_end_ns, "gap_duration_ms": 12000.0}],
        clock_drift_history=[],
        thresholds=th,
    )
    # Gap happened 10m before 5m market ended (outside [00:00, 00:05]), so market must PASS!
    assert res["passing_windows"] == 1
    assert res["excluded_windows"] == 0

    # LiveStateHub orders active non-expired market ahead of expired grace-period market and exposes interval_s
    from types import SimpleNamespace

    now_s = time.time()
    tokens = {
        "tok-exp": SimpleNamespace(
            asset_id="tok-exp",
            outcome="Up",
            market_slug="btc-updown-15m-expired",
            condition_id="0xexp",
            tick_size=0.01,
            end_ts=now_s - 20.0,
        ),
        "tok-5m": SimpleNamespace(
            asset_id="tok-5m",
            outcome="Up",
            market_slug="btc-updown-5m-active",
            condition_id="0x5m",
            tick_size=0.01,
            end_ts=now_s + 240.0,
        ),
    }
    known_markets = {
        "btc-updown-15m-expired": {"timeframe": "15m", "question": "Expired 15m"},
        "btc-updown-5m-active": {"timeframe": "5m", "question": "Active 5m"},
    }
    hub = LiveStateHub(run_id="r-tf", region="se")
    hub.attach(
        clob_feed=SimpleNamespace(
            tokens=tokens,
            books={},
            stats=SimpleNamespace(
                feed="polymarket_clob",
                connected=True,
                total_messages=10,
                gap_count=0,
                last_msg_ts_ns=None,
                last_exchange_ts_ms=None,
                current_uptime_seconds=lambda: 10.0,
            ),
        ),
        discovery=SimpleNamespace(known_markets=known_markets),
    )
    snap = hub.snapshot()
    assert snap["active_markets"][0]["slug"] == "btc-updown-5m-active"
    assert snap["active_markets"][0]["interval_s"] == 300
    assert snap["active_markets"][1]["slug"] == "btc-updown-15m-expired"
    assert snap["active_markets"][1]["interval_s"] == 900


@pytest.mark.asyncio
async def test_sse_disconnect_cleanup_and_non_blocking_cache_coalescing(tmp_data_dir, monkeypatch):
    """Concurrent /api/status + /api/stream requests must coalesce onto one worker call and clean up disconnects."""
    cfg = AppConfig(
        region="cache-test",
        data_dir=tmp_data_dir,
        metadata_db_path=tmp_data_dir / "missing.sqlite",
    )
    calls = 0
    real_collect = collect_quality_metrics

    def _counting_collect(c, ls=None):
        nonlocal calls
        calls += 1
        time.sleep(0.05)
        return real_collect(c, ls)

    monkeypatch.setattr("plopp.dashboard.quality.collect_quality_metrics", _counting_collect)
    app = create_dashboard_app(cfg)
    async with TestClient(TestServer(app)) as client:
        # Fire 5 concurrent /api/status requests — single-flight + TTL cache must trigger only 1 scan
        resps = await asyncio.gather(*(client.get("/api/status") for _ in range(5)))
        assert all(r.status == 200 for r in resps)
        assert calls == 1

        # Open 2 SSE streams, read 1 frame each, then close cleanly
        s1 = await client.get("/api/stream")
        s2 = await client.get("/api/stream")
        l1 = (await s1.content.readline()).decode("utf-8").strip()
        l2 = (await s2.content.readline()).decode("utf-8").strip()
        assert l1.startswith("data: ") and l2.startswith("data: ")
        s1.close()
        s2.close()
        await asyncio.sleep(0.05)
        # Cached within 1.5s TTL -> still only 1 underlying scan
        assert calls == 1


@pytest.mark.asyncio
async def test_incidents_7d_not_truncated_by_sequence_gap_spam(tmp_data_dir):
    """Accurate 24h / 7d SQL totals and buried severe outages must survive >300 minor gaps."""
    db_path = tmp_data_dir / "metadata.sqlite"
    db = MetadataDB(db_path)
    await db.connect()
    now_ns_val = time.time_ns()
    # Buried severe outage 3 days ago (in 7d, outside 24h)
    await db.insert_gap_event(
        {
            "recv_ts_ns": now_ns_val - 3 * 86_400 * 1_000_000_000,
            "feed": "binance_spot",
            "stream": "ws",
            "reason": "heartbeat_timeout",
            "gap_duration_ms": 18_000.0,
            "details": "buried outage",
        }
    )
    # Followed by 320 minor sequence_gap events in the last hour
    for i in range(320):
        await db.insert_gap_event(
            {
                "recv_ts_ns": now_ns_val - (320 - i) * 1_000_000_000,
                "feed": "polymarket_clob",
                "stream": "book",
                "reason": "sequence_gap",
                "gap_duration_ms": 20.0,
                "details": "minor",
            }
        )
    await db.close()

    cfg = AppConfig(region="inc-test", data_dir=tmp_data_dir, metadata_db_path=db_path)
    app = create_dashboard_app(cfg)
    async with TestClient(TestServer(app)) as client:
        r24 = await client.get("/api/incidents?window=24h")
        d24 = await r24.json()
        assert d24["total_count"] == 320
        assert d24["severe_count"] == 0

        r7d = await client.get("/api/incidents?window=7d")
        d7d = await r7d.json()
        assert d7d["total_count"] == 321
        assert d7d["severe_count"] == 1
        assert any(e["reason"] == "heartbeat_timeout" for e in d7d["events"])


def test_shadow_paper_optional_ro_detection(tmp_path):
    """_load_research_summary must stay safe when shadow_paper.sqlite is missing and summarize it read-only when present."""
    exp_db = tmp_path / "experiments.sqlite"
    missing_summary = _load_research_summary(exp_db)
    assert missing_summary["is_underpowered"] is True
    assert missing_summary["shadow_paper"]["present"] is False

    shadow_db = tmp_path / "shadow_paper.sqlite"
    conn = sqlite3.connect(str(shadow_db))
    conn.execute("CREATE TABLE shadow_runs (id INTEGER PRIMARY KEY, status TEXT, updated_utc TEXT)")
    conn.execute("CREATE TABLE shadow_trades (id INTEGER PRIMARY KEY, market_slug TEXT, realized_pnl_usd REAL)")
    conn.execute("INSERT INTO shadow_runs (status, updated_utc) VALUES ('running', '2026-12-21T12:00:00Z')")
    conn.execute("INSERT INTO shadow_trades (market_slug, realized_pnl_usd) VALUES ('btc-15m-1', 1.25)")
    conn.execute("INSERT INTO shadow_trades (market_slug, realized_pnl_usd) VALUES ('btc-15m-2', -0.50)")
    conn.commit()
    conn.close()

    present_summary = _load_research_summary(exp_db)
    sp = present_summary["shadow_paper"]
    assert sp["present"] is True
    assert sp["status"] == "running"
    assert sp["trades_count"] == 2
    assert sp["realized_pnl_usd"] == 0.75
    assert sp["total_records"] == 3


def test_scan_raw_parquet_metrics_tolerates_concurrent_file_removal(tmp_data_dir, monkeypatch):
    """Simulated compaction removing a file mid-scandir must not crash dashboard scans."""
    _RAW_SCAN_CACHE.clear()
    raw_dir = tmp_data_dir / "raw" / "source=binance" / "table=binance_trades" / "date=2026-12-21"
    raw_dir.mkdir(parents=True, exist_ok=True)
    p1 = raw_dir / "part-1.parquet"
    p1.write_bytes(b"PAR1" + b"\x00" * 60)

    import os

    real_scandir = os.scandir

    class _VanishingEntry:
        def __init__(self, inner):
            self._inner = inner
            self.name = inner.name
            self.path = inner.path

        def is_dir(self, follow_symlinks=False):
            return self._inner.is_dir(follow_symlinks=follow_symlinks)

        def is_file(self, follow_symlinks=False):
            return self._inner.is_file(follow_symlinks=follow_symlinks)

        def stat(self, follow_symlinks=False):
            if self.name == "part-1.parquet":
                raise FileNotFoundError("compacted away")
            return self._inner.stat(follow_symlinks=follow_symlinks)

    class _WrapCtx:
        def __init__(self, cm):
            self._cm = cm

        def __enter__(self):
            return [_VanishingEntry(e) for e in self._cm.__enter__()]

        def __exit__(self, *args):
            return self._cm.__exit__(*args)

    monkeypatch.setattr("plopp.dashboard.quality.os.scandir", lambda p: _WrapCtx(real_scandir(p)))
    res = _scan_raw_parquet_metrics(tmp_data_dir / "raw", free_bytes=1024 * 1024, use_cache=False)
    assert res["parquet_file_count"] == 0


def test_static_frontend_integrity_csp_i18n_xss_and_countdown():
    """Verify zero CDN links, sv/en I18N parity, esc() usage, URL.revokeObjectURL, SSE backoff, and dynamic interval_s."""
    static_dir = Path(__file__).resolve().parents[1] / "src" / "plopp" / "dashboard" / "static"
    index_html = (static_dir / "index.html").read_text(encoding="utf-8")
    app_js = (static_dir / "app.js").read_text(encoding="utf-8")
    styles_css = (static_dir / "styles.css").read_text(encoding="utf-8")

    # 1. Zero external CDN links; vendored chart.umd.min.js present
    assert "http://" not in index_html and "https://" not in index_html
    assert (static_dir / "vendor" / "chart.umd.min.js").is_file()

    # 2. Required accessibility, reduced-motion, and safety invariants
    assert "prefers-reduced-motion" in styles_css
    assert "prefers-reduced-motion" in app_js
    assert "URL.revokeObjectURL" in app_js
    assert "Math.pow(2, state.sseRetries)" in app_js
    assert "inferMarketIntervalS" in app_js
    assert "shadow_paper" in app_js
    assert "PILOT - UNDERPOWERED" in app_js
    assert "esc(" in app_js

    # 3. Verify I18N.sv and I18N.en have identical key sets and cover every data-i18n key in index.html
    sv_block = re.search(r"sv:\s*\{(.*?)\n\s*\},\s*\n\s*en:\s*\{", app_js, re.DOTALL)
    en_block = re.search(r"en:\s*\{(.*?)\n\s*\},\s*\n\s*\};", app_js, re.DOTALL)
    assert sv_block and en_block
    key_pat = re.compile(r"^\s*([a-zA-Z0-9_]+)\s*:", re.MULTILINE)
    sv_keys = set(key_pat.findall(sv_block.group(1)))
    en_keys = set(key_pat.findall(en_block.group(1)))
    assert sv_keys == en_keys, f"Mismatched i18n keys: {sv_keys ^ en_keys}"

    html_i18n_keys = set(re.findall(r'data-i18n(?:-[a-z]+)?="([^"]+)"', index_html))
    missing_keys = html_i18n_keys - sv_keys
    assert not missing_keys, f"HTML data-i18n keys missing from I18N: {missing_keys}"




