"""Unit tests for append-only Parquet partitioning, SQLite metadata, and chronological replay."""

import datetime as dt

import polars as pl
import pytest

from plopp.config import StorageConfig
from plopp.replay.replayer import MarketDataReplayer
from plopp.storage.backup import create_backup
from plopp.storage.metadata_db import MetadataDB
from plopp.storage.parquet_writer import ParquetBatchWriter


@pytest.mark.asyncio
async def test_parquet_append_only_and_polars_scan(tmp_data_dir):
    raw_dir = tmp_data_dir / "raw"
    cfg = StorageConfig(batch_size=2, flush_interval_seconds=0.1)

    # First writer run
    w1 = ParquetBatchWriter(raw_dir, cfg, run_id="run11111")
    w1.start()
    w1.enqueue_nowait(
        "binance",
        "binance_trades",
        {
            "recv_ts_ns": 1_797_374_100_000_000_000,
            "monotonic_ns": 10,
            "exchange_ts_ms": 1797374100000,
            "trade_ts_ms": 1797374100000,
            "local_seq": 1,
            "symbol": "BTCUSDT",
            "agg_trade_id": 100,
            "first_trade_id": 100,
            "last_trade_id": 100,
            "price": 45000.0,
            "quantity": 0.5,
            "is_buyer_maker": False,
        },
    )
    await w1.close()

    files_after_run1 = list(raw_dir.rglob("*.parquet"))
    assert len(files_after_run1) == 1

    # Second writer run appends a NEW part file and never overwrites run1's file
    w2 = ParquetBatchWriter(raw_dir, cfg, run_id="run22222")
    w2.start()
    w2.enqueue_nowait(
        "binance",
        "binance_trades",
        {
            "recv_ts_ns": 1_797_374_101_000_000_000,
            "monotonic_ns": 20,
            "exchange_ts_ms": 1797374101000,
            "trade_ts_ms": 1797374101000,
            "local_seq": 1,
            "symbol": "BTCUSDT",
            "agg_trade_id": 101,
            "first_trade_id": 101,
            "last_trade_id": 101,
            "price": 45010.0,
            "quantity": 0.25,
            "is_buyer_maker": True,
        },
    )
    await w2.close()

    files_after_run2 = list(raw_dir.rglob("*.parquet"))
    assert len(files_after_run2) == 2
    assert files_after_run1[0] in files_after_run2

    df = pl.read_parquet(str(raw_dir / "source=binance/table=binance_trades/date=*/*.parquet"))
    assert df.height == 2
    assert sorted(df["agg_trade_id"].to_list()) == [100, 101]


@pytest.mark.asyncio
async def test_replayer_merges_multiple_sources_in_order(tmp_data_dir):
    raw_dir = tmp_data_dir / "raw"
    cfg = StorageConfig(batch_size=10, flush_interval_seconds=0.1)
    writer = ParquetBatchWriter(raw_dir, cfg, run_id="rep00001")
    writer.start()

    writer.enqueue_nowait(
        "binance",
        "binance_trades",
        {
            "recv_ts_ns": 300,
            "monotonic_ns": 3,
            "exchange_ts_ms": 1,
            "trade_ts_ms": 1,
            "local_seq": 1,
            "symbol": "BTCUSDT",
            "agg_trade_id": 1,
            "first_trade_id": 1,
            "last_trade_id": 1,
            "price": 45000.0,
            "quantity": 1.0,
            "is_buyer_maker": False,
        },
    )
    writer.enqueue_nowait(
        "polymarket",
        "polymarket_trades",
        {
            "recv_ts_ns": 100,
            "monotonic_ns": 1,
            "exchange_ts_ms": 1,
            "local_seq": 1,
            "market_slug": "btc-updown-15m-100",
            "condition_id": "0x1",
            "asset_id": "a1",
            "outcome": "Up",
            "side": "BUY",
            "price": 0.55,
            "size": 10.0,
            "fee_rate_bps": 1000.0,
        },
    )
    writer.enqueue_nowait(
        "system",
        "system_gap_events",
        {
            "recv_ts_ns": 200,
            "monotonic_ns": 2,
            "feed": "binance_spot",
            "stream": "depth",
            "reason": "sequence_gap",
            "expected_seq": 10,
            "actual_seq": 12,
            "gap_duration_ms": None,
            "details": "test",
        },
    )
    await writer.close()

    replayer = MarketDataReplayer(raw_dir)
    events = [ev async for ev in replayer.stream(speed=0.0)]
    assert [e.recv_ts_ns for e in events] == [100, 200, 300]
    assert [e.table for e in events] == ["polymarket_trades", "system_gap_events", "binance_trades"]
    assert [e.is_gap_marker for e in events] == [False, True, False]

    import sqlite3
    import tarfile

    # Verify backup archive creation on that UTC date partition (1970-01-01)
    # including SQLite metadata + experiments snapshots and strictly POSIX arcnames
    meta_db = tmp_data_dir / "metadata.sqlite"
    exp_db = tmp_data_dir / "experiments.sqlite"
    for p, tbl in ((meta_db, "m"), (exp_db, "e")):
        c = sqlite3.connect(str(p))
        c.execute(f"CREATE TABLE {tbl} (id INTEGER PRIMARY KEY)")
        c.execute(f"INSERT INTO {tbl} VALUES (1)")
        c.commit()
        c.close()

    bdir = tmp_data_dir / "backups"
    archive = create_backup(
        raw_dir=raw_dir,
        metadata_db_path=meta_db,
        experiments_db_path=exp_db,
        backup_dir=bdir,
        target_date="1970-01-01",
    )
    assert archive.exists()
    with tarfile.open(archive, "r:gz") as tf:
        names = tf.getnames()
    assert "metadata.sqlite" in names
    assert "research_out/experiments.sqlite" in names
    assert any(n.startswith("raw/source=binance/table=binance_trades/date=1970-01-01/") for n in names)
    assert all("\\" not in n for n in names)

    # Verify retention pruning and UTC schedule calculation
    from plopp.storage.backup import prune_old_backups, seconds_until_next_utc

    for i in range(5):
        (bdir / f"plopp-backup-2026-01-0{i + 1}.tar.gz").write_bytes(b"x")
    removed = prune_old_backups(bdir, keep_last=2)
    assert len(removed) == 4  # 1 (1970-01-01) + 5 = 6 -> keep 2
    assert len(list(bdir.glob("plopp-backup-*.tar.gz"))) == 2
    wait_s = seconds_until_next_utc(
        hour=0,
        minute=5,
        now_utc=dt.datetime(2026, 12, 16, 23, 55, 0, tzinfo=dt.UTC),
    )
    assert wait_s == 600.0


@pytest.mark.asyncio
async def test_replayer_streams_batches_and_orders_across_batches(tmp_data_dir):
    """Verify O5 ParquetFile.iter_batches streaming orders multi-batch rows cleanly."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    from plopp.storage.schemas import SCHEMAS

    raw_dir = tmp_data_dir / "raw"
    part_dir = raw_dir / "source=binance" / "table=binance_trades" / "date=2026-12-16"
    part_dir.mkdir(parents=True, exist_ok=True)
    n = 5000
    # Slightly interleave reversed order within chunks across >2048 rows (multiple batches)
    ts_vals = [1_000_000 + (i ^ 1) for i in range(n)]
    tbl = pa.Table.from_pydict(
        {
            "recv_ts_ns": ts_vals,
            "monotonic_ns": list(range(n)),
            "exchange_ts_ms": [1] * n,
            "trade_ts_ms": [1] * n,
            "local_seq": list(range(n)),
            "symbol": ["BTCUSDT"] * n,
            "agg_trade_id": list(range(n)),
            "first_trade_id": list(range(n)),
            "last_trade_id": list(range(n)),
            "price": [90000.0] * n,
            "quantity": [0.1] * n,
            "is_buyer_maker": [False] * n,
        },
        schema=SCHEMAS["binance_trades"],
    )
    pq.write_table(tbl, part_dir / "part-big.parquet", compression="zstd")

    rep = MarketDataReplayer(raw_dir)
    events = [ev async for ev in rep.stream(speed=0.0)]
    assert len(events) == n
    assert [e.recv_ts_ns for e in events] == sorted(ts_vals)


@pytest.mark.asyncio
async def test_metadata_db_clock_drift_and_latency_indexes_used(tmp_data_dir):
    """Verify M3 SQLite indexes exist and are utilized by EXPLAIN QUERY PLAN."""
    import sqlite3

    db_path = tmp_data_dir / "idx_meta.sqlite"
    db = MetadataDB(db_path)
    await db.connect()
    await db.insert_clock_drift({"ts_ns": 1000, "source": "w32tm", "offset_ms": 1.0, "error": None})
    await db.insert_latency_probe({"ts_ns": 1000, "region": "eu", "target": "clob", "rtt_ms": 20.0, "status_code": 200})
    await db.close()

    conn = sqlite3.connect(str(db_path))
    try:
        cd_plan = " ".join(str(r) for r in conn.execute("EXPLAIN QUERY PLAN SELECT * FROM clock_drift WHERE ts_ns <= 2000").fetchall())
        lp_plan = " ".join(str(r) for r in conn.execute("EXPLAIN QUERY PLAN SELECT * FROM latency_probes WHERE ts_ns <= 2000").fetchall())
        assert "idx_clock_drift_ts" in cd_plan
        assert "idx_latency_probes_ts" in lp_plan
    finally:
        conn.close()




@pytest.mark.asyncio
async def test_metadata_db_upsert_and_unresolved_resume(tmp_data_dir):
    db = MetadataDB(tmp_data_dir / "meta.sqlite")
    await db.connect()

    await db.upsert_market(
        {
            "condition_id": "0xc1",
            "market_id": "1",
            "slug": "btc-updown-15m-900",
            "asset": "btc",
            "timeframe": "15m",
            "question": "BTC Up?",
            "description": "desc",
            "resolution_source": "chainlink",
            "price_to_beat": 45000.0,
            "final_price": None,
            "event_start_time": "2026-12-15T00:00:00Z",
            "end_date": "2026-12-15T00:15:00Z",
            "outcomes": ["Up", "Down"],
            "clob_token_ids": ["t1", "t2"],
            "tick_size": 0.01,
            "min_order_size": 5.0,
            "fees_enabled": True,
            "fee_type": "crypto_btc_5m_15m_fees",
            "closed": False,
            "resolution_status": "active",
            "winning_outcome": None,
            "discovered_ts_ns": 100,
            "resolved_ts_ns": None,
            "updated_ts_ns": 100,
            "raw_json": "{}",
        }
    )
    unresolved = await db.get_unresolved_markets()
    assert len(unresolved) == 1

    # Update to resolved
    await db.upsert_market(
        {
            "condition_id": "0xc1",
            "market_id": "1",
            "slug": "btc-updown-15m-900",
            "asset": "btc",
            "timeframe": "15m",
            "question": "BTC Up?",
            "description": "desc",
            "resolution_source": "chainlink",
            "price_to_beat": 45000.0,
            "final_price": 45100.0,
            "event_start_time": "2026-12-15T00:00:00Z",
            "end_date": "2026-12-15T00:15:00Z",
            "outcomes": ["Up", "Down"],
            "clob_token_ids": ["t1", "t2"],
            "tick_size": 0.01,
            "min_order_size": 5.0,
            "fees_enabled": True,
            "fee_type": "crypto_btc_5m_15m_fees",
            "closed": True,
            "resolution_status": "resolved",
            "winning_outcome": "Up",
            "discovered_ts_ns": 100,
            "resolved_ts_ns": 200,
            "updated_ts_ns": 200,
            "raw_json": "{}",
        }
    )
    unresolved_after = await db.get_unresolved_markets()
    assert len(unresolved_after) == 0
    await db.close()


@pytest.mark.asyncio
async def test_h8_queue_full_emits_gap_marker_and_o4_fast_close_and_date_cache(tmp_data_dir):
    """QueueFull must persist parquet_queue_full gap markers to Parquet+SQLite; close must wake instantly."""
    import time

    raw_dir = tmp_data_dir / "raw"
    db = MetadataDB(tmp_data_dir / "meta.sqlite")
    await db.connect()
    # Long 60s flush interval tests instant stop wakeup + QueueFull gap marker bypass
    cfg = StorageConfig(queue_maxsize=1, batch_size=10, flush_interval_seconds=60.0)
    writer = ParquetBatchWriter(raw_dir, cfg, run_id="overflow1", db=db)

    # Test O4 UTC day boundary equivalence
    t_before = int(dt.datetime(2026, 12, 16, 23, 59, 59, tzinfo=dt.UTC).timestamp()) * 1_000_000_000 + 999_999_999
    t_after = int(dt.datetime(2026, 12, 17, 0, 0, 0, tzinfo=dt.UTC).timestamp()) * 1_000_000_000
    assert writer._date_from_ns_cached(t_before) == "2026-12-16"
    assert writer._date_from_ns_cached(t_after) == "2026-12-17"

    writer.start()
    row = {
        "recv_ts_ns": t_after,
        "monotonic_ns": 1,
        "exchange_ts_ms": 1,
        "trade_ts_ms": 1,
        "local_seq": 1,
        "symbol": "BTCUSDT",
        "agg_trade_id": 1,
        "first_trade_id": 1,
        "last_trade_id": 1,
        "price": 50000.0,
        "quantity": 0.1,
        "is_buyer_maker": False,
    }
    assert writer.enqueue_nowait("binance", "binance_trades", row) is True
    assert writer.enqueue_nowait("binance", "binance_trades", row) is False
    assert writer.dropped_rows == 1

    t0 = time.monotonic()
    await writer.close()
    assert (time.monotonic() - t0) < 2.0  # Never blocks for 60s flush_interval_seconds

    gap_files = list((raw_dir / "source=system" / "table=system_gap_events").rglob("*.parquet"))
    assert len(gap_files) == 1
    df_gaps = pl.read_parquet(str(gap_files[0]))
    assert df_gaps.height == 1
    assert df_gaps["reason"][0] == "parquet_queue_full"

    async with db.conn.execute("SELECT reason, feed, stream FROM gap_events") as cur:
        db_gaps = [dict(r) for r in await cur.fetchall()]
    await db.close()
    assert len(db_gaps) == 1
    assert db_gaps[0]["reason"] == "parquet_queue_full"
    assert db_gaps[0]["stream"] == "binance_trades"


@pytest.mark.asyncio
async def test_replayer_tie_breaking_empty_corrupt_and_pause_resume(tmp_data_dir):
    """Verify stable heap tie-breaking on equal timestamps, empty/corrupt file handling, and pause/resume."""
    import asyncio

    import pyarrow as pa
    import pyarrow.parquet as pq

    from plopp.storage.schemas import SCHEMAS

    raw_dir = tmp_data_dir / "raw"
    part_dir_b = raw_dir / "source=binance" / "table=binance_trades" / "date=2026-12-16"
    part_dir_p = raw_dir / "source=polymarket" / "table=polymarket_trades" / "date=2026-12-16"
    part_dir_b.mkdir(parents=True, exist_ok=True)
    part_dir_p.mkdir(parents=True, exist_ok=True)

    # 1. Valid rows with identical recv_ts_ns=500 across two sources (must not compare dicts in heapq)
    bt_rows = [
        {
            "recv_ts_ns": 500,
            "monotonic_ns": 1,
            "exchange_ts_ms": 1,
            "trade_ts_ms": 1,
            "local_seq": i,
            "symbol": "BTCUSDT",
            "agg_trade_id": i,
            "first_trade_id": i,
            "last_trade_id": i,
            "price": 90000.0 + i,
            "quantity": 0.1,
            "is_buyer_maker": False,
        }
        for i in range(3)
    ]
    pt_rows = [
        {
            "recv_ts_ns": 500,
            "monotonic_ns": 1,
            "exchange_ts_ms": 1,
            "local_seq": 10,
            "market_slug": "m1",
            "condition_id": "0x1",
            "asset_id": "a1",
            "outcome": "Up",
            "side": "BUY",
            "price": 0.55,
            "size": 10.0,
            "fee_rate_bps": 0.0,
        },
        {
            "recv_ts_ns": 900,
            "monotonic_ns": 2,
            "exchange_ts_ms": 2,
            "local_seq": 11,
            "market_slug": "m1",
            "condition_id": "0x1",
            "asset_id": "a1",
            "outcome": "Up",
            "side": "SELL",
            "price": 0.54,
            "size": 5.0,
            "fee_rate_bps": 0.0,
        },
    ]
    pq.write_table(pa.Table.from_pylist(bt_rows, schema=SCHEMAS["binance_trades"]), part_dir_b / "part-1.parquet")
    pq.write_table(pa.Table.from_pylist([], schema=SCHEMAS["binance_trades"]), part_dir_b / "part-2-empty.parquet")
    (part_dir_b / "part-3-corrupt.parquet").write_bytes(b"NOT_A_PARQUET_FILE")
    pq.write_table(pa.Table.from_pylist(pt_rows, schema=SCHEMAS["polymarket_trades"]), part_dir_p / "part-1.parquet")

    rep = MarketDataReplayer(raw_dir, skip_corrupted=True)
    events = [ev async for ev in rep.stream(speed=0.0)]
    assert len(events) == 5
    assert [e.recv_ts_ns for e in events] == [500, 500, 500, 500, 900]
    assert len(rep.corrupted_files) == 1
    assert "part-3-corrupt.parquet" in rep.corrupted_files[0][0]

    # Strict mode raises on corrupted file
    rep_strict = MarketDataReplayer(raw_dir, skip_corrupted=False)
    with pytest.raises(pa.ArrowException):
        _ = [ev async for ev in rep_strict.stream(speed=0.0)]

    # 2. Pause/resume & time bounds
    rep_pr = MarketDataReplayer(raw_dir, sources={"polymarket"}, skip_corrupted=True)
    seen: list[int] = []

    async def _consume() -> None:
        async for ev in rep_pr.stream(speed=0.0):
            seen.append(ev.recv_ts_ns)
            if len(seen) == 1:
                rep_pr.pause()

    task = asyncio.create_task(_consume())
    await asyncio.sleep(0.05)
    assert rep_pr.paused is True
    assert seen == [500]
    rep_pr.resume()
    await asyncio.wait_for(task, timeout=2.0)
    assert rep_pr.paused is False
    assert seen == [500, 900]

    # Time-bounded stream
    bounded = [ev.recv_ts_ns async for ev in rep_pr.stream(speed=0.0, start_ts_ns=600, end_ts_ns=900)]
    assert bounded == [900]


