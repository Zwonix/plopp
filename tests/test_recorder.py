"""Unit tests for RecorderLock single-instance safety, child-task supervision, and alerts."""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from plopp.config import AlertsConfig, AppConfig
from plopp.recorder import (
    RecorderAlreadyRunningError,
    RecorderLock,
    RecorderOrchestrator,
)
from plopp.telemetry.alerts import AlertManager


def test_recorder_lock_prevents_concurrent_instances_and_releases(tmp_path: Path) -> None:
    """Second RecorderLock on the same lock path must fail cleanly until released."""
    lock_path = tmp_path / "metadata.lock"
    l1 = RecorderLock(lock_path, run_id="run-1")
    l2 = RecorderLock(lock_path, run_id="run-2")

    l1.acquire()
    try:
        with pytest.raises(RecorderAlreadyRunningError):
            l2.acquire()
    finally:
        l1.release()

    # Re-acquiring succeeds once released
    l2.acquire()
    l2.release()


@pytest.mark.asyncio
async def test_supervise_until_stop_detects_crashed_worker_and_triggers_alert(tmp_data_dir: Path) -> None:
    """A crashed worker task must wake the orchestrator immediately and emit a CRIT alert."""
    cfg = AppConfig(data_dir=tmp_data_dir, metadata_db_path=tmp_data_dir / "meta.sqlite")
    orch = RecorderOrchestrator(cfg, duration_seconds=30.0, enable_dashboard=False)
    alerts = AlertManager(AlertsConfig(cooldown_seconds=60.0))

    async def _good_worker() -> None:
        await orch._stop_event.wait()

    async def _bad_worker() -> None:
        await asyncio.sleep(0.05)
        raise RuntimeError("synthetic writer crash")

    t_good = asyncio.create_task(_good_worker(), name="good-worker")
    t_bad = asyncio.create_task(_bad_worker(), name="bad-worker")
    try:
        err = await asyncio.wait_for(orch._supervise_until_stop([t_good, t_bad], alerts), timeout=3.0)
        assert isinstance(err, RuntimeError)
        assert "synthetic writer crash" in str(err)
        assert orch._stop_event.is_set()
        assert "worker_crash:bad-worker" in alerts._last_sent
    finally:
        orch.request_stop()
        await asyncio.gather(t_good, t_bad, return_exceptions=True)


@pytest.mark.asyncio
async def test_supervise_until_stop_honors_duration_limit(tmp_data_dir: Path) -> None:
    """Normal duration expiry returns None cleanly without marking crash."""
    cfg = AppConfig(data_dir=tmp_data_dir, metadata_db_path=tmp_data_dir / "meta.sqlite")
    orch = RecorderOrchestrator(cfg, duration_seconds=0.1, enable_dashboard=False)
    alerts = AlertManager(AlertsConfig(cooldown_seconds=60.0))

    async def _idle_worker() -> None:
        await orch._stop_event.wait()

    t_idle = asyncio.create_task(_idle_worker(), name="idle-worker")
    try:
        err = await asyncio.wait_for(orch._supervise_until_stop([t_idle], alerts), timeout=2.0)
        assert err is None
        assert orch._stop_event.is_set()
    finally:
        await asyncio.gather(t_idle, return_exceptions=True)


@pytest.mark.asyncio
async def test_alert_manager_cooldown_scoping() -> None:
    """Per-source cooldown keys suppress duplicates without silencing distinct sources."""
    mgr = AlertManager(AlertsConfig(cooldown_seconds=300.0))
    # First alert for source A triggers local log & records cooldown (returns False because no webhook configured)
    await mgr.send("clock_drift:chronyc", "Drift A", "55ms")
    await mgr.send("clock_drift:sntp", "Drift B", "60ms")
    assert "clock_drift:chronyc" in mgr._last_sent
    assert "clock_drift:sntp" in mgr._last_sent
    assert mgr._should_send("clock_drift:chronyc") is False
    assert mgr._should_send("clock_drift:other") is True


def test_build_optional_feeds_dormant_by_default_and_enabled_when_configured(tmp_data_dir: Path) -> None:
    """Milestone 2 optional feeds remain completely dormant unless explicitly enabled."""
    import aiohttp

    from plopp.config import CoinbaseConfig, DeribitConfig, KrakenConfig, OracleConfig
    from plopp.storage.metadata_db import MetadataDB
    from plopp.storage.parquet_writer import ParquetBatchWriter

    cfg_default = AppConfig(data_dir=tmp_data_dir, metadata_db_path=tmp_data_dir / "meta.sqlite")
    orch_default = RecorderOrchestrator(cfg_default, enable_dashboard=False)

    async def _run_check() -> None:
        db = MetadataDB(tmp_data_dir / "meta.sqlite")
        await db.connect()
        writer = ParquetBatchWriter(tmp_data_dir / "raw", cfg_default.storage, db=db)
        try:
            async with aiohttp.ClientSession() as session:
                dormant = orch_default._build_optional_feeds(session=session, db=db, writer=writer)
                assert dormant == []

                cfg_enabled = AppConfig(
                    data_dir=tmp_data_dir,
                    metadata_db_path=tmp_data_dir / "meta.sqlite",
                    coinbase=CoinbaseConfig(enabled=True),
                    kraken=KrakenConfig(enabled=True),
                    oracle=OracleConfig(enabled=True),
                    deribit=DeribitConfig(enabled=True),
                )
                orch_enabled = RecorderOrchestrator(cfg_enabled, enable_dashboard=False)
                enabled = orch_enabled._build_optional_feeds(session=session, db=db, writer=writer)
                assert [name for name, _ in enabled] == [
                    "coinbase-spot",
                    "kraken-spot",
                    "resolution-oracle",
                    "deribit-context",
                ]
        finally:
            await writer.close()
            await db.close()

    asyncio.run(_run_check())
