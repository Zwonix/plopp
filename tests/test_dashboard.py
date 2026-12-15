"""Unit and HTTP/SSE integration tests for the Plopp web dashboard."""

import json

import pytest
from aiohttp.test_utils import TestClient, TestServer

from plopp.config import AppConfig
from plopp.dashboard.live_state import LiveStateHub
from plopp.dashboard.quality import collect_quality_metrics, create_dashboard_app
from plopp.storage.metadata_db import MetadataDB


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
async def test_dashboard_http_routes_and_sse_stream(tmp_data_dir):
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
        assert "/static/app.js" in html_body

        r_css = await client.get("/static/styles.css")
        assert r_css.status == 200
        assert "--bg:" in await r_css.text()

        r_js = await client.get("/static/app.js")
        assert r_js.status == 200
        assert "EventSource" in await r_js.text()

        # Path traversal / non-allowlisted files must return 404
        r_bad1 = await client.get("/static/quality.py")
        assert r_bad1.status == 404
        r_bad2 = await client.get("/static/..%2Fquality.py")
        assert r_bad2.status == 404

        r_health = await client.get("/health")
        assert r_health.status == 200
        assert (await r_health.json())["mode"] == "live"

        r_status = await client.get("/api/status")
        assert r_status.status == 200
        status_json = await r_status.json()
        assert status_json["mode"] == "live"
        assert len(status_json["gap_events_recent"]) == 1
        assert status_json["live"]["run_id"] == "r1"

        # Read one SSE data frame from /api/stream
        r_sse = await client.get("/api/stream")
        assert r_sse.status == 200
        assert r_sse.headers["Content-Type"].startswith("text/event-stream")
        line = await r_sse.content.readline()
        decoded = line.decode("utf-8").strip()
        assert decoded.startswith("data: ")
        payload = json.loads(decoded[len("data: "):])
        assert payload["region"] == "test-region"
        assert payload["live"]["run_id"] == "r1"
        r_sse.close()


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
