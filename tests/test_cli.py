"""CLI command tests covering Typer option parsing and read-only subcommands."""

from __future__ import annotations

import datetime as dt
from pathlib import Path

from typer.testing import CliRunner

from plopp.cli import app

runner = CliRunner()


def _write_temp_config(tmp_path: Path) -> Path:
    data_dir = tmp_path / "data"
    raw_dir = data_dir / "raw"
    raw_dir.mkdir(parents=True, exist_ok=True)
    db_path = data_dir / "metadata.sqlite"
    backup_dir = data_dir / "backups"
    cfg_path = tmp_path / "test_cfg.yaml"
    cfg_path.write_text(
        "\n".join(
            [
                "region: test-local",
                f"data_dir: '{data_dir.as_posix()}'",
                f"raw_data_dir: '{raw_dir.as_posix()}'",
                f"metadata_db_path: '{db_path.as_posix()}'",
                f"backup_dir: '{backup_dir.as_posix()}'",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    return cfg_path


def test_cli_help_and_subcommands() -> None:
    """Verify Typer root --help and all subcommand --help routes succeed."""
    res = runner.invoke(app, ["--help"])
    assert res.exit_code == 0
    for cmd in ("record", "quality-report", "dashboard", "replay", "backup", "compact", "restore-check", "shadow", "live"):
        assert cmd in res.stdout
        sub = runner.invoke(app, [cmd, "--help"])
        assert sub.exit_code == 0, f"{cmd} --help failed: {sub.output}"


def test_cli_quality_report_replay_and_backup_isolated(tmp_path: Path) -> None:
    """Verify quality-report, replay, and backup execute cleanly against temp config."""
    cfg_path = _write_temp_config(tmp_path)

    rep = runner.invoke(app, ["quality-report", "-c", str(cfg_path)])
    assert rep.exit_code == 0, rep.output

    rpl = runner.invoke(app, ["replay", "-c", str(cfg_path), "--speed", "0", "--limit", "5"])
    assert rpl.exit_code == 0, rpl.output
    assert "Replayed 0 events." in rpl.stdout

    # Create a closed UTC partition (yesterday) so backup creates a real .tar.gz archive
    yesterday = (dt.datetime.now(dt.UTC).date() - dt.timedelta(days=1)).isoformat()
    part_dir = tmp_path / "data" / "raw" / "source=polymarket" / "table=book_snapshots" / f"date={yesterday}"
    part_dir.mkdir(parents=True, exist_ok=True)
    (part_dir / "part-0.parquet").write_bytes(b"PAR1")

    bak = runner.invoke(app, ["backup", "-c", str(cfg_path), "--date", yesterday, "--keep-last", "2"])
    assert bak.exit_code == 0, bak.output
    assert "Backup written to" in bak.stdout
    archives = list((tmp_path / "data" / "backups").glob("*.tar.gz"))
    assert len(archives) == 1


def test_cli_shadow_dry_smoke_isolated(tmp_path: Path) -> None:
    """Verify `plopp shadow --dry-smoke` executes cleanly without touching data/."""
    db_out = tmp_path / "shadow_out" / "shadow_paper.sqlite"
    rpt_out = tmp_path / "shadow_out" / "shadow_report.json"
    res = runner.invoke(
        app,
        [
            "shadow",
            "--bankroll",
            "25",
            "--duration-hours",
            "18",
            "--dry-smoke",
            "--smoke-windows",
            "12",
            "--db-out",
            str(db_out),
            "--report-out",
            str(rpt_out),
        ],
    )
    assert res.exit_code == 0, res.output
    assert "SHADOW_PAPER_ONLY" in res.stdout
    assert db_out.exists()
    assert rpt_out.exists()


def test_cli_live_status_and_refuses_armed_without_ack(tmp_path: Path) -> None:
    """Verify `plopp live status` and `--armed` refusal without `--i-accept-loss-of-funds`."""
    db_out = tmp_path / "live_out" / "live_orders.sqlite"
    st = runner.invoke(app, ["live", "status", "--db-out", str(db_out)])
    assert st.exit_code == 0, st.output
    assert '"present": false' in st.stdout

    refused = runner.invoke(app, ["live", "run", "--armed", "--db-out", str(db_out)])
    assert refused.exit_code == 2
    assert "REFUSED" in refused.output

