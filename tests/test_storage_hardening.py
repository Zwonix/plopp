"""Hardening tests for ParquetBatchWriter and MetadataDB reliability, concurrency, and edges."""

from __future__ import annotations

import asyncio
import datetime as dt
import sqlite3
from pathlib import Path
from typing import Any

import polars as pl
import pyarrow.parquet as pq
import pytest

from plopp.config import StorageConfig
from plopp.storage.metadata_db import MetadataDB
from plopp.storage.parquet_writer import ParquetBatchWriter


def _sample_binance_trade(recv_ts_ns: int, seq: int = 1) -> dict[str, Any]:
    return {
        "recv_ts_ns": recv_ts_ns,
        "monotonic_ns": seq,
        "exchange_ts_ms": recv_ts_ns // 1_000_000,
        "trade_ts_ms": recv_ts_ns // 1_000_000,
        "local_seq": seq,
        "symbol": "BTCUSDT",
        "agg_trade_id": seq,
        "first_trade_id": seq,
        "last_trade_id": seq,
        "price": 90000.0,
        "quantity": 0.1,
        "is_buyer_maker": False,
    }


def _sample_market(
    *,
    condition_id: str = "0xcond_hardening",
    slug: str = "btc-updown-15m-1700000000",
    price_to_beat: float | None = 90000.0,
    final_price: float | None = None,
    closed: bool = False,
    resolution_status: str | None = "active",
    winning_outcome: str | None = None,
    resolved_ts_ns: int | None = None,
    updated_ts_ns: int = 100,
    raw_json: str = '{"gamma": true}',
) -> dict[str, Any]:
    return {
        "condition_id": condition_id,
        "market_id": "mkt-1",
        "slug": slug,
        "asset": "btc",
        "timeframe": "15m",
        "question": "BTC Up?",
        "description": "Test",
        "resolution_source": "chainlink",
        "price_to_beat": price_to_beat,
        "final_price": final_price,
        "event_start_time": "2026-12-15T00:00:00Z",
        "end_date": "2026-12-15T00:15:00Z",
        "outcomes": ["Up", "Down"],
        "clob_token_ids": ["tok-up", "tok-dn"],
        "tick_size": 0.01,
        "min_order_size": 5.0,
        "fees_enabled": True,
        "fee_type": "crypto_btc_5m_15m_fees",
        "closed": closed,
        "resolution_status": resolution_status,
        "winning_outcome": winning_outcome,
        "discovered_ts_ns": 100,
        "resolved_ts_ns": resolved_ts_ns,
        "updated_ts_ns": updated_ts_ns,
        "raw_json": raw_json,
    }


def test_date_from_ns_exact_midnight_and_negative_timestamps(tmp_path: Path) -> None:
    writer = ParquetBatchWriter(tmp_path / "raw", StorageConfig())

    t_before = (
        int(dt.datetime(2026, 12, 16, 23, 59, 59, tzinfo=dt.UTC).timestamp()) * 1_000_000_000
        + 999_999_999
    )
    t_after = int(dt.datetime(2026, 12, 17, 0, 0, 0, tzinfo=dt.UTC).timestamp()) * 1_000_000_000

    assert writer._date_from_ns(t_before) == "2026-12-16"
    assert writer._date_from_ns_cached(t_before) == "2026-12-16"
    assert writer._date_from_ns(t_after) == "2026-12-17"
    assert writer._date_from_ns_cached(t_after) == "2026-12-17"

    # Early and negative (pre-1970) timestamps must not crash on Windows or shift date
    assert writer._date_from_ns(0) == "1970-01-01"
    assert writer._date_from_ns_cached(0) == "1970-01-01"
    assert writer._date_from_ns(-1) == "1969-12-31"
    assert writer._date_from_ns_cached(-1) == "1969-12-31"
    assert writer._date_from_ns(-86_400_000_000_001) == "1969-12-30"
    assert writer._date_from_ns_cached(-86_400_000_000_001) == "1969-12-30"


@pytest.mark.asyncio
async def test_writer_start_cleans_writer_tmp_orphans_but_keeps_compactor_tmps(
    tmp_path: Path,
) -> None:
    raw_dir = tmp_path / "raw"
    part_dir = raw_dir / "source=binance" / "table=binance_trades" / "date=2026-12-16"
    part_dir.mkdir(parents=True, exist_ok=True)

    writer_orphan_1 = part_dir / ".part-20261216T010000Z-deadbeef-000001.parquet.tmp"
    writer_orphan_2 = part_dir / "orphan-crash.parquet.tmp"
    compactor_tmp_1 = part_dir / ".compact-2026-12-15-0000.parquet.tmp"
    compactor_tmp_2 = part_dir / ".hour-2026-12-16T01-0000.parquet.tmp"
    for fp in (writer_orphan_1, writer_orphan_2, compactor_tmp_1, compactor_tmp_2):
        fp.write_bytes(b"partial")

    writer = ParquetBatchWriter(raw_dir, StorageConfig(batch_size=10, flush_interval_seconds=1.0))
    writer.start()
    await writer.close()

    assert not writer_orphan_1.exists()
    assert not writer_orphan_2.exists()
    assert compactor_tmp_1.exists()
    assert compactor_tmp_2.exists()


@pytest.mark.asyncio
async def test_writer_handles_disk_full_oserror_with_gap_marker_and_zero_orphans(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw_dir = tmp_path / "raw"
    db = MetadataDB(tmp_path / "meta.sqlite")
    await db.connect()

    def _raise_enospc(*_args: Any, **_kwargs: Any) -> None:
        raise OSError(28, "No space left on device")

    monkeypatch.setattr("plopp.storage.parquet_writer.pq.write_table", _raise_enospc)

    cfg = StorageConfig(queue_maxsize=50, batch_size=3, flush_interval_seconds=60.0)
    writer = ParquetBatchWriter(raw_dir, cfg, run_id="enospc01", db=db)
    writer.start()

    base_ns = 1_797_374_100_000_000_000
    for i in range(4):
        assert writer.enqueue_nowait("binance", "binance_trades", _sample_binance_trade(base_ns + i, i + 1))

    await writer.close()

    assert writer.dropped_rows == 4
    assert writer.write_errors >= 1
    assert list(raw_dir.rglob("*.tmp")) == []

    async with db.conn.execute(
        "SELECT feed, stream, reason, details FROM gap_events ORDER BY id ASC"
    ) as cur:
        gaps = [dict(r) for r in await cur.fetchall()]
    await db.close()

    write_err_gaps = [g for g in gaps if g["reason"] == "parquet_write_error"]
    assert write_err_gaps
    assert write_err_gaps[0]["feed"] == "binance"
    assert write_err_gaps[0]["stream"] == "binance_trades"
    assert "No space left on device" in write_err_gaps[0]["details"]


@pytest.mark.asyncio
async def test_writer_flushes_debounced_overflow_summary_and_all_queued_rows_on_close(
    tmp_path: Path,
) -> None:
    raw_dir = tmp_path / "raw"
    db = MetadataDB(tmp_path / "meta.sqlite")
    await db.connect()

    # Phase 1: QueueFull burst inside debounce window leaves _overflow_dropped_window > 0 until close()
    cfg_small = StorageConfig(queue_maxsize=1, batch_size=10, flush_interval_seconds=60.0)
    w_ovf = ParquetBatchWriter(raw_dir, cfg_small, run_id="ovf2", db=db)
    base_ns = 1_797_374_100_000_000_000
    assert w_ovf.enqueue_nowait("binance", "binance_trades", _sample_binance_trade(base_ns, 1)) is True
    assert w_ovf.enqueue_nowait("binance", "binance_trades", _sample_binance_trade(base_ns + 1, 2)) is False
    assert w_ovf.enqueue_nowait("binance", "binance_trades", _sample_binance_trade(base_ns + 2, 3)) is False
    assert w_ovf.enqueue_nowait("binance", "binance_trades", _sample_binance_trade(base_ns + 3, 4)) is False
    w_ovf.start()
    await w_ovf.close()

    assert w_ovf.dropped_rows == 3
    assert w_ovf.total_written >= 1
    gap_files = list((raw_dir / "source=system" / "table=system_gap_events").rglob("*.parquet"))
    assert gap_files
    df_gaps = pl.read_parquet([str(f) for f in gap_files])
    # First drop emitted dropped=1 immediately; close() flushed trailing dropped=2 summary
    assert df_gaps.height == 2
    assert any("dropped=2 total_dropped=3" in d for d in df_gaps["details"].to_list())

    # Phase 2: Multi-batch graceful drain flushes 100% of queued rows
    raw_dir_2 = tmp_path / "raw2"
    cfg_drain = StorageConfig(queue_maxsize=500, batch_size=17, flush_interval_seconds=60.0)
    w_drain = ParquetBatchWriter(raw_dir_2, cfg_drain, run_id="drain01")
    w_drain.start()
    for i in range(120):
        assert w_drain.enqueue_nowait(
            "binance", "binance_trades", _sample_binance_trade(base_ns + i * 1000, i + 1)
        )
    await w_drain.close()

    assert w_drain.total_written == 120
    assert w_drain.dropped_rows == 0
    written_files = list((raw_dir_2 / "source=binance" / "table=binance_trades").rglob("*.parquet"))
    assert written_files
    for wf in written_files:
        with pq.ParquetFile(wf, page_checksum_verification=True) as pf:
            assert sum(b.num_rows for b in pf.iter_batches()) > 0
    df_trades = pl.read_parquet(str(raw_dir_2 / "source=binance/table=binance_trades/date=*/*.parquet"))
    assert df_trades.height == 120
    await db.close()


@pytest.mark.asyncio
async def test_metadata_db_pragmas_indexes_upsert_preservation_and_wal_contention(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "meta.sqlite"
    async with MetadataDB(db_path) as db:
        busy_row = await (await db.conn.execute("PRAGMA busy_timeout")).fetchone()
        mode_row = await (await db.conn.execute("PRAGMA journal_mode")).fetchone()
        assert busy_row is not None and int(busy_row[0]) == 5000
        assert mode_row is not None and str(mode_row[0]).lower() == "wal"

        # Poll 1: discovered with price_to_beat & rich raw_json
        await db.upsert_market(
            _sample_market(
                price_to_beat=91234.5,
                final_price=None,
                closed=False,
                resolution_status="active",
                winning_outcome=None,
                updated_ts_ns=100,
                raw_json='{"gamma":"full_payload"}',
            )
        )
        # Poll 2: resolved, but Gamma omits price_to_beat on this poll -> must preserve 91234.5
        await db.upsert_market(
            _sample_market(
                price_to_beat=None,
                final_price=91500.0,
                closed=True,
                resolution_status="resolved",
                winning_outcome="Up",
                resolved_ts_ns=200,
                updated_ts_ns=200,
                raw_json='{"gamma":"resolved_payload"}',
            )
        )
        # Poll 3: stale/partial re-poll with None fields & "{}" -> must NOT revert resolved market!
        await db.upsert_market(
            _sample_market(
                price_to_beat=None,
                final_price=None,
                closed=False,
                resolution_status="active",
                winning_outcome=None,
                resolved_ts_ns=None,
                updated_ts_ns=150,
                raw_json="{}",
            )
        )

        row = await (
            await db.conn.execute(
                "SELECT * FROM markets WHERE condition_id = ?", ("0xcond_hardening",)
            )
        ).fetchone()
        assert row is not None
        assert row["price_to_beat"] == pytest.approx(91234.5)
        assert row["final_price"] == pytest.approx(91500.0)
        assert row["winning_outcome"] == "Up"
        assert row["resolution_status"] == "resolved"
        assert int(row["closed"]) == 1
        assert int(row["resolved_ts_ns"]) == 200
        assert int(row["updated_ts_ns"]) == 200
        assert row["raw_json"] == '{"gamma":"resolved_payload"}'
        assert await db.get_unresolved_markets() == []

        # Concurrent coroutine writes must serialize cleanly without transaction interleaving errors
        await asyncio.gather(
            *[
                db.insert_gap_event(
                    {
                        "recv_ts_ns": 1000 + i,
                        "feed": "binance_spot" if i % 2 == 0 else "polymarket_clob",
                        "stream": "ws",
                        "reason": "sequence_gap",
                        "details": f"i={i}",
                    }
                )
                for i in range(25)
            ],
            *[
                db.insert_latency_probe(
                    {
                        "ts_ns": 1000 + i,
                        "region": "eu-north",
                        "target": "clob",
                        "rtt_ms": 12.0 + i,
                        "status_code": 200,
                    }
                )
                for i in range(10)
            ],
        )

        # Concurrent sync WAL reader/writer contention while MetadataDB writes
        ext_conn = sqlite3.connect(str(db_path), timeout=5.0)
        ext_conn.execute("PRAGMA busy_timeout=5000")
        try:
            cnt = ext_conn.execute("SELECT COUNT(*) FROM gap_events").fetchone()[0]
            assert cnt == 25
            await db.insert_clock_drift(
                {"ts_ns": 5000, "source": "ntp", "offset_ms": 2.5, "error": ""}
            )
            await db.record_run_start("run-1", "eu-north", 1000, "{}")
        finally:
            ext_conn.close()

        await db.checkpoint("TRUNCATE")

    # Verify all query plans leverage indexes (no unindexed scans on key queries)
    check_conn = sqlite3.connect(str(db_path))
    try:
        plans = {
            "markets_disc": " ".join(
                str(r)
                for r in check_conn.execute(
                    "EXPLAIN QUERY PLAN SELECT * FROM markets WHERE discovered_ts_ns <= 500"
                ).fetchall()
            ),
            "gaps_recv": " ".join(
                str(r)
                for r in check_conn.execute(
                    "EXPLAIN QUERY PLAN SELECT * FROM gap_events WHERE recv_ts_ns <= 5000"
                ).fetchall()
            ),
            "gaps_group": " ".join(
                str(r)
                for r in check_conn.execute(
                    "EXPLAIN QUERY PLAN SELECT feed, reason, COUNT(*) FROM gap_events GROUP BY feed, reason"
                ).fetchall()
            ),
            "runs_latest": " ".join(
                str(r)
                for r in check_conn.execute(
                    "EXPLAIN QUERY PLAN SELECT started_ts_ns, stopped_ts_ns FROM recorder_runs ORDER BY started_ts_ns DESC LIMIT 1"
                ).fetchall()
            ),
            "clock_drift": " ".join(
                str(r)
                for r in check_conn.execute(
                    "EXPLAIN QUERY PLAN SELECT * FROM clock_drift WHERE ts_ns <= 2000"
                ).fetchall()
            ),
            "latency_ts": " ".join(
                str(r)
                for r in check_conn.execute(
                    "EXPLAIN QUERY PLAN SELECT * FROM latency_probes WHERE ts_ns <= 2000"
                ).fetchall()
            ),
        }
        assert "idx_markets_discovered_ts" in plans["markets_disc"]
        assert "idx_gap_events_recv_ts" in plans["gaps_recv"]
        assert "idx_gap_events_feed_reason" in plans["gaps_group"]
        assert "idx_recorder_runs_started_ts" in plans["runs_latest"]
        assert "idx_clock_drift_ts" in plans["clock_drift"]
        assert "idx_latency_probes_ts" in plans["latency_ts"]
    finally:
        check_conn.close()
