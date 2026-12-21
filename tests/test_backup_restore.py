"""Unit tests for backup restore verification, CLI restore-check/backup --loop, and Compose hardening."""

from __future__ import annotations

import datetime as dt
import io
import sqlite3
import tarfile
from pathlib import Path
from typing import Any

import pytest
import yaml
from typer.testing import CliRunner

from plopp.cli import app as cli_app
from plopp.config import StorageConfig
from plopp.storage.backup import (
    RestoreCheckResult,
    create_backup,
    verify_backup_archive,
)
from plopp.storage.metadata_db import MetadataDB
from plopp.storage.parquet_writer import ParquetBatchWriter

runner = CliRunner()


async def _seed_metadata_and_parquet(base_dir: Path, *, num_markets: int = 2) -> tuple[Path, Path, str]:
    """Create a real SQLite MetadataDB and closed-day Parquet partitions under base_dir."""
    data_dir = base_dir / "data"
    raw_dir = data_dir / "raw"
    meta_db = data_dir / "metadata.sqlite"

    db = MetadataDB(meta_db)
    await db.connect()
    for idx in range(num_markets):
        await db.upsert_market(
            {
                "condition_id": f"0xcond{idx}",
                "market_id": str(idx + 1),
                "slug": f"btc-updown-15m-{1700000000 + idx * 900}",
                "asset": "btc",
                "timeframe": "15m",
                "question": f"BTC Up {idx}?",
                "description": "Test market",
                "resolution_source": "chainlink",
                "price_to_beat": 90000.0 + idx,
                "final_price": None,
                "event_start_time": "2026-12-15T00:00:00Z",
                "end_date": "2026-12-15T00:15:00Z",
                "outcomes": ["Up", "Down"],
                "clob_token_ids": [f"tok-up-{idx}", f"tok-dn-{idx}"],
                "tick_size": 0.01,
                "min_order_size": 5.0,
                "fees_enabled": True,
                "fee_type": "crypto_btc_5m_15m_fees",
                "closed": False,
                "resolution_status": "active",
                "winning_outcome": None,
                "discovered_ts_ns": 1_000 + idx,
                "resolved_ts_ns": None,
                "updated_ts_ns": 1_000 + idx,
                "raw_json": "{}",
            }
        )
    await db.close()

    closed_dt = (dt.datetime.now(dt.UTC) - dt.timedelta(days=2)).replace(
        hour=12, minute=0, second=0, microsecond=0
    )
    closed_str = closed_dt.strftime("%Y-%m-%d")
    base_ns = int(closed_dt.timestamp()) * 1_000_000_000

    writer = ParquetBatchWriter(raw_dir, StorageConfig(batch_size=10, flush_interval_seconds=60.0))
    writer._write_partition_batch(
        ("binance", "binance_trades", closed_str),
        [
            {
                "recv_ts_ns": base_ns + i * 1_000_000,
                "monotonic_ns": 10 + i,
                "exchange_ts_ms": (base_ns // 1_000_000) + i,
                "trade_ts_ms": (base_ns // 1_000_000) + i,
                "local_seq": i + 1,
                "symbol": "BTCUSDT",
                "agg_trade_id": 100 + i,
                "first_trade_id": 100 + i,
                "last_trade_id": 100 + i,
                "price": 90000.0 + i,
                "quantity": 0.1,
                "is_buyer_maker": False,
            }
            for i in range(3)
        ],
    )
    writer._write_partition_batch(
        ("polymarket", "polymarket_trades", closed_str),
        [
            {
                "recv_ts_ns": base_ns + i * 1_000_000,
                "monotonic_ns": 100 + i,
                "exchange_ts_ms": (base_ns // 1_000_000) + i,
                "local_seq": i + 1,
                "market_slug": "btc-updown-15m-test",
                "condition_id": "0xcond0",
                "asset_id": "tok-up-0",
                "outcome": "Up",
                "side": "BUY",
                "price": 0.55,
                "size": 10.0,
                "fee_rate_bps": 0.0,
            }
            for i in range(2)
        ],
    )
    return raw_dir, meta_db, closed_str


def _write_cfg(base_dir: Path) -> Path:
    data_dir = base_dir / "data"
    backup_dir = base_dir / "backups"
    meta_db = data_dir / "metadata.sqlite"
    cfg_path = base_dir / "cfg.yaml"
    cfg_path.write_text(
        "\n".join(
            [
                "region: test-vps",
                f"data_dir: '{data_dir.as_posix()}'",
                f"metadata_db_path: '{meta_db.as_posix()}'",
                f"backup_dir: '{backup_dir.as_posix()}'",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    return cfg_path


def _add_tar_bytes(tar: tarfile.TarFile, arcname: str, payload: bytes) -> None:
    info = tarfile.TarInfo(name=arcname)
    info.size = len(payload)
    tar.addfile(info, io.BytesIO(payload))


@pytest.mark.asyncio
async def test_verify_backup_archive_valid_sqlite_and_parquet(tmp_path: Path) -> None:
    raw_dir, meta_db, closed_str = await _seed_metadata_and_parquet(tmp_path, num_markets=2)
    backup_dir = tmp_path / "backups"

    archive = create_backup(
        raw_dir=raw_dir,
        metadata_db_path=meta_db,
        backup_dir=backup_dir,
        target_date=closed_str,
        compact_before_backup=False,
    )
    assert archive.exists()

    res = verify_backup_archive(archive)
    assert isinstance(res, RestoreCheckResult)
    assert res.ok is True
    assert res.metadata_present is True
    assert res.sqlite_integrity_ok is True
    assert res.sqlite_integrity == "ok"
    assert res.markets_count == 2
    assert res.parquet_files_checked == 2
    assert res.parquet_files_ok == 2
    assert res.parquet_files_corrupted == 0
    assert res.parquet_rows_verified == 5
    assert res.errors == ()

    # check_parquet=False skips PyArrow verification while still checking SQLite
    res_no_pq = verify_backup_archive(archive, check_parquet=False)
    assert res_no_pq.ok is True
    assert res_no_pq.sqlite_integrity_ok is True
    assert res_no_pq.markets_count == 2
    assert res_no_pq.parquet_files_checked == 0
    assert res_no_pq.parquet_rows_verified == 0


def test_verify_backup_archive_missing_and_corrupt_tar(tmp_path: Path) -> None:
    missing = verify_backup_archive(tmp_path / "does-not-exist.tar.gz")
    assert missing.ok is False
    assert missing.errors

    bad_tar = tmp_path / "bad.tar.gz"
    bad_tar.write_bytes(b"definitely-not-a-gzip-tarball")
    corrupt = verify_backup_archive(bad_tar)
    assert corrupt.ok is False
    assert corrupt.errors


def test_verify_backup_archive_rejects_path_traversal_and_symlinks(tmp_path: Path) -> None:
    escaped_file = tmp_path / "pwned.txt"
    traversal_tar = tmp_path / "traversal.tar.gz"
    with tarfile.open(traversal_tar, "w:gz") as tar:
        _add_tar_bytes(tar, "../pwned.txt", b"evil")

    res = verify_backup_archive(traversal_tar)
    assert res.ok is False
    assert not escaped_file.exists()
    assert any("traversal" in err.lower() or "unsafe" in err.lower() for err in res.errors)

    symlink_tar = tmp_path / "symlink.tar.gz"
    with tarfile.open(symlink_tar, "w:gz") as tar:
        sym = tarfile.TarInfo(name="metadata.sqlite")
        sym.type = tarfile.SYMTYPE
        sym.linkname = "/etc/passwd"
        tar.addfile(sym)

    sym_res = verify_backup_archive(symlink_tar)
    assert sym_res.ok is False
    assert any("unsafe" in err.lower() for err in sym_res.errors)


@pytest.mark.asyncio
async def test_verify_backup_archive_detects_corrupted_sqlite_and_parquet(tmp_path: Path) -> None:
    raw_dir, meta_db, _ = await _seed_metadata_and_parquet(tmp_path, num_markets=1)
    valid_pq = next(raw_dir.rglob("*.parquet"))

    # Case 1: Corrupted SQLite bytes inside otherwise valid tarball
    bad_sqlite_tar = tmp_path / "bad-sqlite.tar.gz"
    raw_db = bytearray(meta_db.read_bytes())
    # Corrupt B-tree interior bytes past the SQLite file header so PRAGMA integrity_check fails
    assert len(raw_db) > 4096
    for pos in range(4096, min(len(raw_db), 6144)):
        raw_db[pos] ^= 0xFF
    with tarfile.open(bad_sqlite_tar, "w:gz") as tar:
        _add_tar_bytes(tar, "metadata.sqlite", bytes(raw_db))
        tar.add(valid_pq, arcname="raw/source=binance/table=binance_trades/date=2026-12-15/part.parquet")

    res_sqlite = verify_backup_archive(bad_sqlite_tar)
    assert res_sqlite.ok is False
    assert res_sqlite.metadata_present is True
    assert res_sqlite.sqlite_integrity_ok is False
    assert res_sqlite.parquet_files_checked == 1
    assert res_sqlite.parquet_files_ok == 1
    assert any("sqlite" in err.lower() for err in res_sqlite.errors)

    # Case 2: Valid SQLite + corrupted Parquet bytes inside tarball
    bad_pq_tar = tmp_path / "bad-parquet.tar.gz"
    with tarfile.open(bad_pq_tar, "w:gz") as tar:
        tar.add(meta_db, arcname="metadata.sqlite")
        _add_tar_bytes(
            tar,
            "raw/source=binance/table=binance_trades/date=2026-12-15/corrupt.parquet",
            b"PAR1-corrupted-payload",
        )

    res_pq = verify_backup_archive(bad_pq_tar)
    assert res_pq.ok is False
    assert res_pq.metadata_present is True
    assert res_pq.sqlite_integrity_ok is True
    assert res_pq.markets_count == 1
    assert res_pq.parquet_files_checked == 1
    assert res_pq.parquet_files_ok == 0
    assert res_pq.parquet_files_corrupted == 1
    assert any("parquet" in err.lower() for err in res_pq.errors)

    # Case 3: Truncated 0-byte metadata.sqlite must also fail
    zero_sqlite_tar = tmp_path / "zero-sqlite.tar.gz"
    with tarfile.open(zero_sqlite_tar, "w:gz") as tar:
        _add_tar_bytes(tar, "metadata.sqlite", b"")
    res_zero = verify_backup_archive(zero_sqlite_tar)
    assert res_zero.ok is False
    assert res_zero.sqlite_integrity_ok is False


def test_cli_restore_check_and_backup_loop_flag(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import asyncio

    _raw_dir, meta_db, closed_str = asyncio.run(_seed_metadata_and_parquet(tmp_path, num_markets=2))
    cfg_path = _write_cfg(tmp_path)
    backup_dir = tmp_path / "backups"

    # One-shot backup via --once
    once_res = runner.invoke(
        cli_app,
        ["backup", "-c", str(cfg_path), "--date", closed_str, "--once", "--keep-last", "5"],
    )
    assert once_res.exit_code == 0, once_res.output
    archives = list(backup_dir.glob("plopp-backup-*.tar.gz"))
    assert len(archives) == 1

    # Explicit --archive check passes with exit 0
    chk_archive = runner.invoke(cli_app, ["restore-check", "--archive", str(archives[0])])
    assert chk_archive.exit_code == 0, chk_archive.output
    assert "Restore check OK" in chk_archive.stdout
    assert "markets=2" in chk_archive.stdout
    assert "2/2 files ok, 5 rows" in chk_archive.stdout

    # Auto-pick latest archive from --backups-dir (including plopp_backup_*.tar.gz naming)
    old_bad = backup_dir / "plopp-backup-2026-01-01.tar.gz"
    old_bad.write_bytes(b"corrupt")
    latest_good = backup_dir / "plopp_backup_2099-12-31.tar.gz"
    latest_good.write_bytes(archives[0].read_bytes())

    chk_dir = runner.invoke(
        cli_app,
        ["restore-check", "-c", str(cfg_path), "--backups-dir", str(backup_dir)],
    )
    assert chk_dir.exit_code == 0, chk_dir.output
    assert "plopp_backup_2099-12-31.tar.gz" in chk_dir.stdout

    # Failing archive exits non-zero
    chk_fail = runner.invoke(cli_app, ["restore-check", "--archive", str(old_bad)])
    assert chk_fail.exit_code != 0
    assert "FAILED" in chk_fail.output

    # Empty backups dir exits non-zero
    empty_dir = tmp_path / "empty_backups"
    empty_dir.mkdir()
    chk_empty = runner.invoke(
        cli_app,
        ["restore-check", "-c", str(cfg_path), "--backups-dir", str(empty_dir)],
    )
    assert chk_empty.exit_code != 0

    # Verify --loop triggers run_daily_backup_loop
    called: dict[str, Any] = {}

    async def _fake_loop(**kwargs: Any) -> None:
        called.update(kwargs)

    monkeypatch.setattr("plopp.cli.run_daily_backup_loop", _fake_loop)
    loop_res = runner.invoke(cli_app, ["backup", "-c", str(cfg_path), "--loop", "--keep-last", "7"])
    assert loop_res.exit_code == 0, loop_res.output
    assert called["backup_dir"] == backup_dir
    assert called["keep_last"] == 7
    assert called["run_immediately"] is True

    # Verify SQLite handle inside temp helper wasn't left open
    conn = sqlite3.connect(str(meta_db))
    conn.close()


def test_docker_compose_yaml_services_and_hardening() -> None:
    compose_path = Path(__file__).resolve().parents[1] / "docker-compose.yml"
    doc = yaml.safe_load(compose_path.read_text(encoding="utf-8"))
    assert isinstance(doc, dict)
    services = doc["services"]
    assert set(services.keys()) == {"recorder", "dashboard", "compactor", "backup"}

    for name, svc in services.items():
        assert svc["restart"] == "unless-stopped", f"{name} restart policy"
        assert "TZ=UTC" in svc["environment"], f"{name} TZ=UTC"
        logging_cfg = svc["logging"]
        assert logging_cfg["driver"] == "json-file", f"{name} log driver"
        assert logging_cfg["options"]["max-size"] == "25m", f"{name} log max-size"
        assert logging_cfg["options"]["max-file"] == "5", f"{name} log max-file"

    assert services["dashboard"]["ports"] == ["127.0.0.1:8787:8787"]

    compactor = services["compactor"]
    assert compactor["command"] == [
        "compact",
        "--config",
        "/app/config/default.yaml",
        "--watch",
        "--interval",
        "1800",
    ]
    assert compactor["mem_limit"] == "512m"
    assert "./data:/app/data" in compactor["volumes"]

    backup_svc = services["backup"]
    assert backup_svc["command"] == [
        "backup",
        "--config",
        "/app/config/default.yaml",
        "--loop",
    ]
    assert backup_svc["mem_limit"] == "512m"
    assert "./data:/app/data" in backup_svc["volumes"]
    assert "./backups:/app/backups" in backup_svc["volumes"]


@pytest.mark.asyncio
async def test_backup_disk_preflight_wal_consistency_and_prune_edge_cases(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from collections import namedtuple

    from plopp.storage.backup import InsufficientDiskSpaceError, prune_old_backups

    raw_dir, meta_db, closed_str = await _seed_metadata_and_parquet(tmp_path, num_markets=2)
    backup_dir = tmp_path / "backups"

    # Keep an active WAL writer open with uncommitted checkpoint data so WAL backup is exercised
    live_conn = sqlite3.connect(str(meta_db))
    live_conn.execute("PRAGMA journal_mode=WAL")
    live_conn.execute(
        "UPDATE markets SET final_price = 90999.0 WHERE condition_id = '0xcond0'"
    )
    live_conn.commit()

    exp_db = tmp_path / "research_out" / "experiments.sqlite"
    exp_db.parent.mkdir(parents=True, exist_ok=True)
    ec = sqlite3.connect(str(exp_db))
    ec.execute("CREATE TABLE experiments (id INTEGER PRIMARY KEY)")
    ec.execute("INSERT INTO experiments VALUES (42)")
    ec.commit()
    ec.close()

    try:
        # 1. Pre-flight disk check aborts cleanly without writing snapshots or tarballs when disk nearly full
        Usage = namedtuple("Usage", ["total", "used", "free"])
        monkeypatch.setattr(
            "plopp.storage.backup.shutil.disk_usage",
            lambda _p: Usage(total=10_000_000_000, used=9_999_999_000, free=1000),
        )
        with pytest.raises(InsufficientDiskSpaceError, match="Insufficient free disk space"):
            create_backup(
                raw_dir=raw_dir,
                metadata_db_path=meta_db,
                experiments_db_path=exp_db,
                backup_dir=backup_dir,
                target_date=closed_str,
                compact_before_backup=False,
            )
        assert list(backup_dir.glob("*")) == []
        monkeypatch.undo()

        # 2. Normal backup succeeds with live WAL + optional experiments.sqlite
        archive = create_backup(
            raw_dir=raw_dir,
            metadata_db_path=meta_db,
            experiments_db_path=exp_db,
            backup_dir=backup_dir,
            target_date=closed_str,
            compact_before_backup=False,
        )
        res = verify_backup_archive(archive)
        assert res.ok is True
        assert res.experiments_present is True
        assert res.experiments_integrity_ok is True
        assert res.experiments_integrity == "ok"
    finally:
        live_conn.close()

    # 3. prune_old_backups skips directories matching archive glob and keeps keep_last files
    fake_dir = backup_dir / "plopp-backup-2020-01-01.tar.gz"
    fake_dir.mkdir(exist_ok=True)
    (backup_dir / "plopp-backup-2026-01-01.tar.gz").write_bytes(b"a")
    (backup_dir / "plopp-backup-2026-01-02.tar.gz").write_bytes(b"b")
    removed = prune_old_backups(backup_dir, keep_last=1)
    assert len(removed) == 2
    assert fake_dir.is_dir()


def test_restore_check_hardlink_empty_archive_corrupt_experiments_and_truncated_row_group(
    tmp_path: Path,
) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    from plopp.storage.schemas import SCHEMAS

    # 1. Hardlink (LNKTYPE) must be rejected
    hardlink_tar = tmp_path / "hardlink.tar.gz"
    with tarfile.open(hardlink_tar, "w:gz") as tar:
        _add_tar_bytes(tar, "seed.txt", b"ok")
        lnk = tarfile.TarInfo(name="metadata.sqlite")
        lnk.type = tarfile.LNKTYPE
        lnk.linkname = "/etc/passwd"
        tar.addfile(lnk)
    hl_res = verify_backup_archive(hardlink_tar)
    assert hl_res.ok is False
    assert any("hardlink" in err.lower() or "unsafe" in err.lower() for err in hl_res.errors)

    # 2. Empty archive (0 files) must fail
    empty_tar = tmp_path / "empty.tar.gz"
    with tarfile.open(empty_tar, "w:gz"):
        pass
    empty_res = verify_backup_archive(empty_tar)
    assert empty_res.ok is False
    assert any("empty" in err.lower() for err in empty_res.errors)

    # 3. Corrupt experiments.sqlite inside archive must fail
    bad_exp_tar = tmp_path / "bad-exp.tar.gz"
    with tarfile.open(bad_exp_tar, "w:gz") as tar:
        _add_tar_bytes(tar, "research_out/experiments.sqlite", b"not-sqlite-bytes")
    exp_res = verify_backup_archive(bad_exp_tar)
    assert exp_res.ok is False
    assert exp_res.experiments_present is True
    assert exp_res.experiments_integrity_ok is False

    # 4. Truncated row-group / file and CRC-bitflipped data page inside Parquet must both fail
    good_pq = tmp_path / "good.parquet"
    schema = SCHEMAS["binance_trades"]
    rows = [
        {
            "recv_ts_ns": 1_000_000 + i,
            "monotonic_ns": i + 1,
            "exchange_ts_ms": 1,
            "trade_ts_ms": 1,
            "local_seq": i + 1,
            "symbol": "BTCUSDT",
            "agg_trade_id": i + 1,
            "first_trade_id": i + 1,
            "last_trade_id": i + 1,
            "price": 90000.0 + i,
            "quantity": 0.5,
            "is_buyer_maker": False,
        }
        for i in range(500)
    ]
    pq.write_table(
        pa.Table.from_pylist(rows, schema=schema),
        good_pq,
        compression="zstd",
        row_group_size=250,
        write_page_checksum=True,
    )
    raw_pq = bytearray(good_pq.read_bytes())
    assert len(raw_pq) > 512

    # 4a. Bitflip inside data page caught by page_checksum_verification=True
    corrupt_crc_pq = bytearray(raw_pq)
    mid = len(corrupt_crc_pq) // 3
    for j in range(mid, min(mid + 64, len(corrupt_crc_pq) - 64)):
        corrupt_crc_pq[j] ^= 0xFF

    # 4b. Truncated multi-row-group Parquet file
    truncated_pq = bytes(raw_pq[: len(raw_pq) // 2])

    trunc_tar = tmp_path / "corrupt-rg.tar.gz"
    with tarfile.open(trunc_tar, "w:gz") as tar:
        _add_tar_bytes(
            tar,
            "raw/source=binance/table=binance_trades/date=2026-12-15/corrupt_crc.parquet",
            bytes(corrupt_crc_pq),
        )
        _add_tar_bytes(
            tar,
            "raw/source=binance/table=binance_trades/date=2026-12-15/truncated.parquet",
            truncated_pq,
        )
    trunc_res = verify_backup_archive(trunc_tar)
    assert trunc_res.ok is False
    assert trunc_res.parquet_files_checked == 2
    assert trunc_res.parquet_files_corrupted == 2
