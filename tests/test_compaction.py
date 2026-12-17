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
from plopp.replay.replayer import MarketDataReplayer
from plopp.research.pit_reader import PointInTimeReader
from plopp.storage.compaction import PartitionDigest, compact_closed_partitions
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
