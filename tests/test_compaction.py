"""Unit and integration tests for lossless Parquet partition compaction."""

from __future__ import annotations

import datetime as dt
import os
import time
from pathlib import Path

import pytest
from typer.testing import CliRunner

from plopp.cli import app as cli_app
from plopp.config import StorageConfig
from plopp.dashboard.quality import _latest_parquet_rows
from plopp.replay.replayer import MarketDataReplayer
from plopp.research.pit_reader import PointInTimeReader
from plopp.storage.backup import create_backup
from plopp.storage.compaction import (
    CompactionAlreadyRunningError,
    CompactionLock,
    PartitionDigest,
    compact_closed_hours,
    compact_closed_partitions,
)
from plopp.storage.parquet_writer import ParquetBatchWriter


def _seed_closed_day(raw_dir: Path, day_ts_ns: int, *, n_batches: int = 12) -> None:
    """Write small per-batch part files on a closed UTC day."""
    writer = ParquetBatchWriter(raw_dir, StorageConfig(batch_size=2, flush_interval_seconds=60.0))
    for i in range(n_batches):
        ts_ns = day_ts_ns + i * 5_000_000_000
        writer._write_partition_batch(
            ("binance", "binance_book_snapshots", dt.datetime.fromtimestamp(day_ts_ns / 1e9, tz=dt.UTC).strftime("%Y-%m-%d")),
            [
                {
                    "recv_ts_ns": ts_ns,
                    "monotonic_ns": i + 1,
                    "exchange_ts_ms": ts_ns // 1_000_000,
                    "local_seq": i * 2 + 1,
                    "symbol": "BTCUSDT",
                    "last_update_id": 1000 + i * 2,
                    "source_kind": "periodic_top_n",
                    "bids": [{"price": 90000.0 + i, "size": 1.5}],
                    "asks": [{"price": 90001.0 + i, "size": 1.2}],
                    "best_bid": 90000.0 + i,
                    "best_ask": 90001.0 + i,
                    "mid_price": 90000.5 + i,
                    "spread": 1.0,
                }
            ],
        )
        writer._write_partition_batch(
            ("polymarket", "polymarket_trades", dt.datetime.fromtimestamp(day_ts_ns / 1e9, tz=dt.UTC).strftime("%Y-%m-%d")),
            [
                {
                    "recv_ts_ns": ts_ns + 100_000,
                    "monotonic_ns": i + 100,
                    "exchange_ts_ms": (ts_ns + 100_000) // 1_000_000,
                    "local_seq": i + 1,
                    "market_slug": "btc-updown-15m-test",
                    "condition_id": "0xabc",
                    "asset_id": "123",
                    "outcome": "Up",
                    "side": "BUY",
                    "price": 0.55,
                    "size": 10.0,
                    "fee_rate_bps": 0.0,
                }
            ],
        )


def test_compaction_skips_active_today_and_recent_files(tmp_path: Path):
    raw_dir = tmp_path / "raw"
    now_dt = dt.datetime.now(dt.UTC)
    today_ns = int(now_dt.replace(hour=1, minute=0, second=0, microsecond=0).timestamp()) * 1_000_000_000
    yday_dt = now_dt - dt.timedelta(days=1)
    yday_ns = int(yday_dt.replace(hour=1, minute=0, second=0, microsecond=0).timestamp()) * 1_000_000_000

    _seed_closed_day(raw_dir, today_ns, n_batches=3)
    _seed_closed_day(raw_dir, yday_ns, n_batches=3)

    # With min_age_seconds=120 against live clock: today skipped as active_today, yesterday skipped as too_recent
    res = compact_closed_partitions(raw_dir, min_age_seconds=120.0)
    by_tbl = {(r.table, r.date): r for r in res}
    assert by_tbl[("binance_book_snapshots", now_dt.strftime("%Y-%m-%d"))].reason == "active_today"
    assert by_tbl[("binance_book_snapshots", yday_dt.strftime("%Y-%m-%d"))].reason == "too_recent"


@pytest.mark.asyncio
async def test_compaction_is_lossless_and_preserves_replay_and_pit_slicing(tmp_path: Path):
    raw_dir = tmp_path / "raw"
    closed_dt = (dt.datetime.now(dt.UTC) - dt.timedelta(days=2)).replace(hour=12, minute=0, second=0, microsecond=0)
    closed_str = closed_dt.strftime("%Y-%m-%d")
    closed_ns = int(closed_dt.timestamp()) * 1_000_000_000
    _seed_closed_day(raw_dir, closed_ns, n_batches=10)
    old_mtime = time.time() - 300.0
    for f in raw_dir.rglob("*.parquet"):
        os.utime(f, (old_mtime, old_mtime))

    import polars as pl

    part_tr = raw_dir / "source=polymarket" / "table=polymarket_trades" / f"date={closed_str}"
    df_before = pl.read_parquet(sorted(part_tr.glob("*.parquet"))).sort("recv_ts_ns")
    reader = PointInTimeReader(
        raw_dir=raw_dir,
        metadata_db_path=tmp_path / "missing.sqlite",
        cache_dir=tmp_path / "cache",
        freeze_ts_ns=closed_ns + 100_000_000_000,
    )

    res = compact_closed_partitions(
        raw_dir,
        max_rows_per_file=4,  # force multi-part rotation: 10 rows -> 3 files (4, 4, 2)
        chunk_rows=3,
        row_group_size=2,
    )
    compacted = [r for r in res if r.status == "compacted"]
    assert len(compacted) == 2
    for r in compacted:
        assert r.files_before == 10
        assert r.files_after == 3
        assert r.rows == 10

    # Verify idempotency on second pass
    res2 = compact_closed_partitions(raw_dir)
    assert all(r.status == "skipped" and r.reason == "already_compacted" for r in res2)

    # Verify Replay preserves chronological order and all 20 events
    replayer = MarketDataReplayer(raw_dir, date_filter=closed_str)
    events = [ev async for ev in replayer.stream(speed=0.0)]
    assert len(events) == 20
    assert [ev.recv_ts_ns for ev in events] == sorted(ev.recv_ts_ns for ev in events)

    # Verify PointInTimeReader returns bit-identical rows before & after and slices accurately
    df_after = reader.load_table(source="polymarket", table="polymarket_trades", use_cache=False)
    assert df_before.equals(df_after)

    pit_mid_ns = closed_ns + 5 * 5_000_000_000
    df_sub = reader.load_table(
        source="polymarket",
        table="polymarket_trades",
        start_ts_ns=pit_mid_ns,
        end_ts_ns=pit_mid_ns + 10_500_000_000,
        use_cache=False,
    )
    assert df_sub.height == 3  # batches 5, 6, 7


def test_compaction_rolls_back_cleanly_on_verification_failure(tmp_path: Path, monkeypatch):
    raw_dir = tmp_path / "raw"
    closed_dt = (dt.datetime.now(dt.UTC) - dt.timedelta(days=2)).replace(hour=12, minute=0, second=0, microsecond=0)
    closed_str = closed_dt.strftime("%Y-%m-%d")
    _seed_closed_day(raw_dir, int(closed_dt.timestamp()) * 1_000_000_000, n_batches=4)
    old_mtime = time.time() - 300.0
    for f in raw_dir.rglob("*.parquet"):
        os.utime(f, (old_mtime, old_mtime))

    part_dir = raw_dir / "source=binance" / "table=binance_book_snapshots" / f"date={closed_str}"
    orig_files = sorted(f.name for f in part_dir.glob("*.parquet"))
    assert len(orig_files) == 4

    # Sabotage verifier to prove source files are never deleted on mismatch
    monkeypatch.setattr(
        "plopp.storage.compaction._verify_parquet_files",
        lambda *_a, **_k: PartitionDigest(rows=999, ts_count=999, min_ts_ns=0, max_ts_ns=0, sum_ts_mod64=1),
    )

    with pytest.raises(RuntimeError, match="Lossless compaction verification failed"):
        compact_closed_partitions(raw_dir, target_date=closed_str)

    assert sorted(f.name for f in part_dir.glob("*.parquet")) == orig_files
    assert list(part_dir.glob("*.tmp")) == []


def test_cli_compact_dry_run_command(tmp_path: Path):
    cfg_file = tmp_path / "cfg.yaml"
    cfg_file.write_text(f"data_dir: '{(tmp_path / 'data').as_posix()}'\n", encoding="utf-8")
    raw_dir = tmp_path / "data" / "raw"
    old_dt = dt.datetime.now(dt.UTC) - dt.timedelta(days=2)
    _seed_closed_day(raw_dir, int(old_dt.replace(hour=1).timestamp()) * 1_000_000_000, n_batches=2)
    old_mtime = time.time() - 300.0
    for f in raw_dir.rglob("*.parquet"):
        os.utime(f, (old_mtime, old_mtime))

    runner = CliRunner()
    res = runner.invoke(cli_app, ["compact", "--config", str(cfg_file), "--dry-run"])
    assert res.exit_code == 0
    assert "dry_run:" in res.stdout
    assert "2 -> 1 files" in res.stdout


@pytest.mark.asyncio
async def test_hourly_compaction_dashboard_order_day_rollover_lock_and_prebackup(tmp_path: Path):
    """Verify closed hours compact safely, keep live part files first, and roll cleanly into daily files."""
    raw_dir = tmp_path / "raw"
    # Build simulated "today" = yesterday 05:20:00Z with parts stamped 02Z (old), 03Z (too recent), and 05Z (active)
    sim_now = (dt.datetime.now(dt.UTC) - dt.timedelta(days=1)).replace(
        hour=5, minute=20, second=0, microsecond=0
    )
    day_str = sim_now.strftime("%Y-%m-%d")
    day_compact = sim_now.strftime("%Y%m%d")
    part_dir = raw_dir / "source=polymarket" / "table=polymarket_trades" / f"date={day_str}"
    part_dir.mkdir(parents=True, exist_ok=True)

    writer = ParquetBatchWriter(raw_dir, StorageConfig(batch_size=1, flush_interval_seconds=60.0))

    def _emit_at(hh: int, idx: int, recv_s_offset: int, age_s: float) -> None:
        base_ts_ns = int(sim_now.replace(hour=hh, minute=1, second=idx).timestamp()) * 1_000_000_000 + recv_s_offset
        before = set(part_dir.glob("*.parquet"))
        writer._write_partition_batch(
            ("polymarket", "polymarket_trades", day_str),
            [
                {
                    "recv_ts_ns": base_ts_ns,
                    "monotonic_ns": hh * 100 + idx,
                    "exchange_ts_ms": base_ts_ns // 1_000_000,
                    "local_seq": hh * 100 + idx,
                    "market_slug": "btc-updown-15m-hr",
                    "condition_id": "0x1",
                    "asset_id": "1",
                    "outcome": "Up",
                    "side": "BUY",
                    "price": 0.55 + idx * 0.01,
                    "size": 10.0,
                    "fee_rate_bps": 0.0,
                }
            ],
        )
        created = (set(part_dir.glob("*.parquet")) - before).pop()
        target = part_dir / f"part-{day_compact}T{hh:02d}01{idx:02d}Z-testrun-{idx:06d}.parquet"
        os.replace(created, target)
        mt = sim_now.timestamp() - age_s
        os.utime(target, (mt, mt))

    # Hour 02: 3 files aged 400s (>300s) -> eligible
    for i in range(3):
        _emit_at(2, i, i, age_s=400.0)
    # Hour 03: 2 files aged 120s (<300s) -> skipped too_recent
    for i in range(2):
        _emit_at(3, i, i, age_s=120.0)
    # Hour 05: active hour aged 5s -> skipped active_hour
    _emit_at(5, 0, 0, age_s=5.0)

    hr_res = compact_closed_hours(raw_dir, min_age_seconds=300.0, now_utc=sim_now)
    by_scope = {r.date: r for r in hr_res}
    assert by_scope[f"{day_str}T02"].status == "compacted"
    assert by_scope[f"{day_str}T02"].files_before == 3
    assert by_scope[f"{day_str}T02"].files_after == 1
    assert by_scope[f"{day_str}T03"].reason == "too_recent"
    assert by_scope[f"{day_str}T05"].reason == "active_hour"

    # Second pass skips compacted hour cleanly
    hr_res2 = compact_closed_hours(raw_dir, min_age_seconds=300.0, now_utc=sim_now)
    assert {r.date: r.reason for r in hr_res2}[f"{day_str}T02"] == "already_compacted"

    # Dashboard _latest_parquet_rows must still read latest live part (hour 05) first!
    tail_rows = _latest_parquet_rows(raw_dir, "polymarket", "polymarket_trades", max_files=1, max_rows=10)
    assert len(tail_rows) == 1
    assert tail_rows[0]["local_seq"] == 500

    # Replay & PointInTimeReader still see all 6 events in order
    replayer = MarketDataReplayer(raw_dir, date_filter=day_str)
    events = [ev async for ev in replayer.stream(speed=0.0)]
    assert len(events) == 6
    assert [ev.recv_ts_ns for ev in events] == sorted(ev.recv_ts_ns for ev in events)

    # Next day rollover + backup auto-compacts mixed hour-* + part-* into single compact-YYYY-MM-DD-0000.parquet
    next_day = dt.datetime.now(dt.UTC) + dt.timedelta(days=1)
    day_res = compact_closed_partitions(raw_dir, min_age_seconds=120.0, now_utc=next_day)
    assert len(day_res) == 1
    assert day_res[0].status == "compacted"
    assert day_res[0].files_before == 4  # 1 hour-02 + 2 part-03 + 1 part-05
    assert day_res[0].files_after == 1
    assert day_res[0].rows == 6

    # CompactionLock rejects concurrent compaction
    lock_path = tmp_path / ".compact.lock"
    with (
        CompactionLock(lock_path),
        pytest.raises(CompactionAlreadyRunningError),
        CompactionLock(lock_path),
    ):
        pass

    # Pre-backup hook archives cleanly
    bdir = tmp_path / "backups"
    archive = create_backup(
        raw_dir=raw_dir,
        metadata_db_path=tmp_path / "missing.sqlite",
        backup_dir=bdir,
        target_date=day_str,
    )
    assert archive.exists()
