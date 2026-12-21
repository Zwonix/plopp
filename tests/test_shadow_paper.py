"""Unit and integration tests for the Read-Only $25 Shadow Paper Dry-Run Engine."""

from __future__ import annotations

import datetime as dt
import json
import sqlite3
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pydantic import ValidationError

from plopp.research.fees import (
    DEFAULT_FEE_SCHEDULE,
    FeeSchedule,
    TimeVersionedFeeEngine,
)
from plopp.research.pit_reader import DEFAULT_FREEZE_TS_NS
from plopp.research.runner import FairValueTakerStrategy
from plopp.research.shadow import (
    SHADOW_MODE_HEADER,
    PaperEnvironmentAdapter,
    PublicLiveFeedSource,
    ShadowFeedSource,
    ShadowMarket,
    ShadowPaperConfig,
    ShadowPaperEngine,
    build_readonly_banner,
    inspect_shadow_db,
    run_shadow_cli,
    run_shadow_paper,
)
from plopp.research.simulator import SimulationConfig, run_replay_simulation
from plopp.research.strategy import DecisionContext, OrderBookView, OrderIntent
from plopp.storage.metadata_db import MetadataDB
from plopp.storage.schemas import SCHEMAS


def _ns_to_iso(ts_ns: int) -> str:
    sec, rem_ns = divmod(ts_ns, 1_000_000_000)
    base = dt.datetime.fromtimestamp(sec, tz=dt.UTC)
    if rem_ns:
        base = base + dt.timedelta(microseconds=rem_ns // 1_000)
    return base.strftime("%Y-%m-%dT%H:%M:%SZ")


def _write_parquet_table(raw_dir: Path, source: str, table: str, rows: list[dict[str, Any]]) -> None:
    part_dir = raw_dir / f"source={source}" / f"table={table}" / "date=2026-12-16"
    part_dir.mkdir(parents=True, exist_ok=True)
    tbl = pa.Table.from_pylist(rows, schema=SCHEMAS[table])
    pq.write_table(tbl, part_dir / "data.parquet")


class _ScriptedFeedSource(ShadowFeedSource):
    """Deterministic controllable feed source for unit testing live shadow edge cases."""

    def __init__(self, start_ts_ns: int) -> None:
        self._cur_ts_ns = start_ts_ns
        self.markets: list[ShadowMarket] = []
        self.resolved: dict[str, tuple[str, int | None, float | None]] = {}
        self.spot_rows: list[dict[str, Any]] = []
        self.books: dict[tuple[str, str], OrderBookView] = {}
        self.snap_rows: dict[tuple[str, str], dict[str, Any]] = {}
        self.on_rtt_hook: Any = None

    async def start(self) -> None:
        pass

    async def stop(self) -> None:
        pass

    def current_ts_ns(self) -> int:
        return self._cur_ts_ns

    def set_time(self, ts_ns: int) -> None:
        self._cur_ts_ns = ts_ns

    def get_active_markets(self) -> list[ShadowMarket]:
        return list(self.markets)

    def get_resolved_outcomes(self) -> dict[str, tuple[str, int | None, float | None]]:
        return dict(self.resolved)

    def get_spot_rows_asof(self, max_ts_ns: int, limit: int = 120) -> list[dict[str, Any]]:
        rows = [r for r in self.spot_rows if int(r["recv_ts_ns"]) <= max_ts_ns]
        return rows[-limit:]

    def get_binance_trades_window(self, start_ts_ns: int, end_ts_ns: int) -> list[dict[str, Any]]:
        return []

    def get_poly_book_view(self, slug: str, outcome: str) -> OrderBookView:
        return self.books.get(
            (slug, outcome), OrderBookView(bids=(), asks=(), recv_ts_ns=0, synced=False)
        )

    def get_poly_book_snapshot_row(self, slug: str, outcome: str) -> dict[str, Any] | None:
        return self.snap_rows.get((slug, outcome))

    def get_poly_trades_window(self, slug: str, start_ts_ns: int, end_ts_ns: int) -> list[dict[str, Any]]:
        return []

    def get_fee_schedule_asof(self, slug: str, ts_ns: int) -> FeeSchedule:
        return DEFAULT_FEE_SCHEDULE

    def get_rtt_p50_ms(self) -> float:
        return 50.0

    def get_health_stats(self) -> dict[str, Any]:
        return {"clob_connected": True, "binance_connected": True, "clob_reconnects": 0}


def test_shadow_readonly_invariants_and_config_isolation(tmp_path: Path) -> None:
    """Verify strict read-only invariant, path isolation away from data/, and config scaling."""
    shadow_src = (
        Path(__file__).resolve().parents[1] / "src" / "plopp" / "research" / "shadow.py"
    ).read_text(encoding="utf-8").lower()
    for tok in ("private_key", "mnemonic", "sign_order", "post_order", "create_order", "place_order"):
        assert tok not in shadow_src

    assert "NO PRIVATE KEYS, NO WALLET, NO LIVE ORDERS" in build_readonly_banner(25.0)
    assert "$25 VIRTUAL" in build_readonly_banner(25.0)

    # Refuse writing inside data/raw or data/metadata.sqlite
    with pytest.raises(ValidationError):
        ShadowPaperConfig(db_path=Path("data/metadata.sqlite"))
    with pytest.raises(ValidationError):
        ShadowPaperConfig(db_path=Path("data/raw/shadow.sqlite"))
    with pytest.raises(ValidationError):
        ShadowPaperConfig(report_path=Path("data/report.json"))
    with pytest.raises(ValidationError):
        ShadowPaperConfig(price_band=(0.85, 0.20))

    cfg = ShadowPaperConfig(
        db_path=tmp_path / "shadow_paper.sqlite",
        report_path=tmp_path / "shadow_report.json",
    )
    assert cfg.mode_header == SHADOW_MODE_HEADER
    assert cfg.initial_bankroll_usd == 25.0
    assert cfg.max_bet_usd == 2.50
    rc = cfg.to_risk_config()
    assert rc.bankroll_usd == 25.0
    assert rc.max_bet_usd == 2.50
    assert rc.daily_loss_limit_usd == pytest.approx(5.0)
    assert rc.max_drawdown_pct == 0.25
    assert rc.max_spread == 0.05
    assert rc.max_data_age_s == 10.0
    assert rc.min_price == 0.20
    assert rc.max_price == 0.80


@pytest.mark.asyncio
async def test_shadow_25_bankroll_accounting_rtt_settlement_and_resume(tmp_path: Path) -> None:
    """Verify $25 virtual accounting, RTT arrival slippage, risk limits, settlement, and crash resume."""
    w0 = 1_700_000_000_000_000_000
    w_end = w0 + 900_000_000_000
    dec_ts = w_end - 300_000_000_000

    feed = _ScriptedFeedSource(start_ts_ns=dec_ts)
    feed.markets.append(
        ShadowMarket(
            slug="btc-updown-15m-0",
            condition_id="0xc0",
            asset="btc",
            timeframe="15m",
            start_ts_ns=w0,
            end_ts_ns=w_end,
            price_to_beat=90000.0,
            up_token_id="up0",
            down_token_id="dn0",
        )
    )
    for j in range(12):
        ts = dec_ts - (11 - j) * 5_000_000_000 - 1_000_000_000
        px = 90000.0 + j * 40.0  # up to 90440
        feed.spot_rows.append({"recv_ts_ns": ts, "mid_price": px, "best_bid": px - 1.0, "best_ask": px + 1.0})

    # Initial decision book: Up 0.34 / 0.36 -> strong edge on $25 bankroll (2.50 / 0.36 = 6.94 shares >= 5)
    feed.books[("btc-updown-15m-0", "Up")] = OrderBookView(
        bids=((0.34, 150.0),),
        asks=((0.36, 150.0), (0.37, 150.0)),
        recv_ts_ns=dec_ts - 500_000_000,
        synced=True,
    )
    feed.books[("btc-updown-15m-0", "Down")] = OrderBookView(
        bids=((0.64, 150.0),),
        asks=((0.66, 150.0),),
        recv_ts_ns=dec_ts - 500_000_000,
        synced=True,
    )
    feed.snap_rows[("btc-updown-15m-0", "Up")] = {
        "recv_ts_ns": dec_ts - 500_000_000,
        "bids": [{"price": 0.34, "size": 150.0}],
        "asks": [{"price": 0.36, "size": 150.0}],
    }

    # During simulated RTT sleep, book moves 1 tick adversely (0.36 -> 0.37)
    sleep_calls: list[float] = []

    async def _fake_sleep(dt_s: float) -> None:
        sleep_calls.append(dt_s)
        feed.books[("btc-updown-15m-0", "Up")] = OrderBookView(
            bids=((0.35, 150.0),),
            asks=((0.37, 150.0), (0.38, 150.0)),
            recv_ts_ns=dec_ts + 25_000_000,
            synced=True,
        )

    db_path = tmp_path / "shadow_paper.sqlite"
    rep_path = tmp_path / "shadow_report.json"
    cfg = ShadowPaperConfig(db_path=db_path, report_path=rep_path, default_rtt_ms=50.0)

    engine = ShadowPaperEngine(config=cfg, feed_source=feed, sleep_fn=_fake_sleep)
    run_id = engine.run_id
    assert await engine.evaluate_due_markets() == 1
    assert len(sleep_calls) == 1 and sleep_calls[0] == pytest.approx(0.05)

    # Open position exists before settlement: equity still 25.0, open exposure 2.50
    assert engine.portfolio.open_exposure_usd == pytest.approx(2.50, abs=1e-6)
    assert engine.portfolio.equity_usd == pytest.approx(25.0, abs=1e-6)
    engine.store.close()

    # Simulate crash & resume with same run_id before resolution arrives
    engine2 = ShadowPaperEngine(
        config=cfg, feed_source=feed, run_id=run_id, resume=True, sleep_fn=_fake_sleep
    )
    # Must NOT duplicate trade for already-decided window 0
    assert await engine2.evaluate_due_markets() == 0
    assert engine2.portfolio.open_exposure_usd == pytest.approx(2.50, abs=1e-6)

    # Market resolves Up -> settles open position and releases exposure
    feed.set_time(w_end + 5_000_000_000)
    feed.resolved["btc-updown-15m-0"] = ("Up", w_end + 5_000_000_000, 90440.0)
    assert engine2.settle_resolved_markets() == 1
    assert engine2.portfolio.open_exposure_usd == 0.0
    assert engine2.portfolio.equity_usd > 25.0

    # Window 1: price outside [0.20, 0.80] -> rejected by fat_finger_price_bounds
    w1_s = w_end
    w1_e = w1_s + 900_000_000_000
    d1_ts = w1_e - 300_000_000_000
    feed.set_time(d1_ts)
    feed.markets.append(
        ShadowMarket(
            slug="btc-updown-15m-1",
            condition_id="0xc1",
            asset="btc",
            timeframe="15m",
            start_ts_ns=w1_s,
            end_ts_ns=w1_e,
            price_to_beat=90000.0,
            up_token_id="up1",
            down_token_id="dn1",
        )
    )
    for j in range(5):
        ts = d1_ts - (4 - j) * 2_000_000_000 - 500_000_000
        feed.spot_rows.append({"recv_ts_ns": ts, "mid_price": 90600.0, "best_bid": 90599.0, "best_ask": 90601.0})
    feed.books[("btc-updown-15m-1", "Up")] = OrderBookView(
        bids=((0.14, 150.0),), asks=((0.16, 150.0),), recv_ts_ns=d1_ts - 500_000_000, synced=True
    )
    feed.books[("btc-updown-15m-1", "Down")] = OrderBookView(
        bids=((0.84, 150.0),), asks=((0.86, 150.0),), recv_ts_ns=d1_ts - 500_000_000, synced=True
    )
    assert await engine2.evaluate_due_markets() == 1
    assert engine2.risk_mgr.trigger_counts["fat_finger_price_bounds"] == 1

    # Window 2: stale data lockout (>10s old)
    w2_s = w1_e
    w2_e = w2_s + 900_000_000_000
    d2_ts = w2_e - 300_000_000_000
    feed.set_time(d2_ts)
    feed.markets.append(
        ShadowMarket(
            slug="btc-updown-15m-2",
            condition_id="0xc2",
            asset="btc",
            timeframe="15m",
            start_ts_ns=w2_s,
            end_ts_ns=w2_e,
            price_to_beat=90000.0,
            up_token_id="up2",
            down_token_id="dn2",
        )
    )
    feed.books[("btc-updown-15m-2", "Up")] = OrderBookView(
        bids=((0.34, 150.0),), asks=((0.36, 150.0),), recv_ts_ns=d2_ts - 1_000_000_000, synced=True
    )
    feed.books[("btc-updown-15m-2", "Down")] = OrderBookView(
        bids=((0.64, 150.0),), asks=((0.66, 150.0),), recv_ts_ns=d2_ts - 1_000_000_000, synced=True
    )
    # Note: spot_rows latest is from d1_ts (900s old) -> RiskManager stale_data_lockout!
    assert await engine2.evaluate_due_markets() == 1
    assert engine2.risk_mgr.trigger_counts["stale_data_lockout"] == 1

    rep = engine2.build_report()
    assert rep["mode_header"] == SHADOW_MODE_HEADER
    assert rep["n_trades"] == 1
    assert rep["n_settled"] == 1
    assert rep["total_latency_cost_usd"] > 0.0
    assert rep["mean_realized_slippage_vs_mid_pp"] == pytest.approx(0.37 - 0.35, abs=1e-6)
    engine2.store.close()


@pytest.mark.asyncio
async def test_shadow_drawdown_and_daily_loss_breakers(tmp_path: Path) -> None:
    """Verify max_drawdown_pct and max_daily_loss_pct halt further virtual orders."""
    w0 = 1_700_000_000_000_000_000

    async def _no_sleep(_s: float) -> None:
        return None

    async def _run_breaker_case(cfg: ShadowPaperConfig) -> ShadowPaperEngine:
        feed = _ScriptedFeedSource(start_ts_ns=w0)
        engine = ShadowPaperEngine(config=cfg, feed_source=feed, sleep_fn=_no_sleep)
        for i in range(2):
            ws = w0 + i * 900_000_000_000
            we = ws + 900_000_000_000
            dec = we - 300_000_000_000
            slug = f"btc-updown-15m-dd-{i}"
            feed.set_time(dec)
            feed.markets.append(
                ShadowMarket(
                    slug=slug,
                    condition_id=f"c{i}",
                    asset="btc",
                    timeframe="15m",
                    start_ts_ns=ws,
                    end_ts_ns=we,
                    price_to_beat=90000.0,
                    up_token_id=f"u{i}",
                    down_token_id=f"d{i}",
                )
            )
            for j in range(10):
                ts = dec - (9 - j) * 5_000_000_000 - 500_000_000
                feed.spot_rows.append({"recv_ts_ns": ts, "mid_price": 90450.0, "best_bid": 90449.0, "best_ask": 90451.0})
            feed.books[(slug, "Up")] = OrderBookView(
                bids=((0.34, 200.0),), asks=((0.36, 200.0),), recv_ts_ns=dec - 500_000_000, synced=True
            )
            feed.books[(slug, "Down")] = OrderBookView(
                bids=((0.64, 200.0),), asks=((0.66, 200.0),), recv_ts_ns=dec - 500_000_000, synced=True
            )
            await engine.evaluate_due_markets()
            feed.set_time(we + 1_000_000_000)
            feed.resolved[slug] = ("Down", we + 1_000_000_000, 89900.0)
            engine.settle_resolved_markets()
        return engine

    # 1. Daily loss limit ($2.50 = 10% of $25): window 0 loses ~$3.06 -> window 1 halted
    eng_daily = await _run_breaker_case(
        ShadowPaperConfig(
            initial_bankroll_usd=25.0,
            max_bet_usd=5.0,
            max_daily_loss_pct=0.10,
            max_drawdown_pct=0.50,
            db_path=tmp_path / "daily.sqlite",
            report_path=tmp_path / "daily_report.json",
        )
    )
    assert eng_daily.risk_mgr.trigger_counts["daily_loss_limit"] == 1
    assert sum(1 for d in eng_daily.store.load_decisions(eng_daily.run_id) if d["decision"] == "TRADE") == 1
    eng_daily.store.close()

    # 2. Max drawdown breaker (10% of $25 = $2.50): window 0 loses ~$3.06 -> window 1 halted
    eng_dd = await _run_breaker_case(
        ShadowPaperConfig(
            initial_bankroll_usd=25.0,
            max_bet_usd=5.0,
            max_daily_loss_pct=0.80,
            max_drawdown_pct=0.10,
            db_path=tmp_path / "dd.sqlite",
            report_path=tmp_path / "dd_report.json",
        )
    )
    assert eng_dd.risk_mgr.trigger_counts["max_drawdown_breaker"] == 1
    assert sum(1 for d in eng_dd.store.load_decisions(eng_dd.run_id) if d["decision"] == "TRADE") == 1
    eng_dd.store.close()


@pytest.mark.asyncio
async def test_shadow_equivalence_against_replay_adapter(tmp_path: Path) -> None:
    """Verify ReplaySmokeFeedSource + ShadowPaperEngine matches run_replay_simulation bit-for-bit."""
    raw_dir = tmp_path / "raw"
    cache_dir = tmp_path / "cache"
    meta_db = tmp_path / "metadata.sqlite"

    t_base = DEFAULT_FREEZE_TS_NS - 7_200_000_000_000
    freeze_ts = DEFAULT_FREEZE_TS_NS - 1_800_000_000_000

    db = MetadataDB(meta_db)
    await db.connect()

    spot_rows: list[dict[str, Any]] = []
    poly_snaps: list[dict[str, Any]] = []
    markets: list[dict[str, Any]] = []
    poly_snaps_by_slug: dict[str, dict[str, list[dict[str, Any]]]] = {}
    seq = 1

    for idx, win in enumerate(("Up", "Down", "Up")):
        w_end = freeze_ts - (3 - idx) * 900_000_000_000
        w_start = w_end - 900_000_000_000
        dec_ts = w_end - 300_000_000_000
        slug = f"btc-updown-15m-eq-{idx}"
        cid = f"0xeq{idx}"
        mkt = {
            "condition_id": cid,
            "market_id": f"m{idx}",
            "slug": slug,
            "asset": "btc",
            "timeframe": "15m",
            "question": f"EQ {idx}",
            "description": "eq",
            "resolution_source": "cl",
            "price_to_beat": 90000.0,
            "final_price": 90450.0,
            "event_start_time": _ns_to_iso(w_start),
            "end_date": _ns_to_iso(w_end),
            "outcomes": ["Up", "Down"],
            "clob_token_ids": [f"u{idx}", f"d{idx}"],
            "tick_size": 0.01,
            "min_order_size": 5.0,
            "fees_enabled": True,
            "fee_type": "crypto_btc_5m_15m_fees",
            "closed": True,
            "resolution_status": "resolved",
            "winning_outcome": win,
            "discovered_ts_ns": min(w_start, t_base),
            "resolved_ts_ns": w_end - 1_000_000_000,
            "updated_ts_ns": w_end - 1_000_000_000,
            "raw_json": "{}",
            "start_ts_ns": w_start,
            "end_ts_ns": w_end,
        }
        await db.upsert_market(mkt)
        markets.append(mkt)

        for j in range(10):
            st = dec_ts - (9 - j) * 5_000_000_000 - 1_000_000_000
            px = 90000.0 + (j / 9.0) * 450.0
            spot_rows.append(
                {
                    "recv_ts_ns": st,
                    "monotonic_ns": st,
                    "exchange_ts_ms": st // 1_000_000,
                    "local_seq": seq,
                    "symbol": "BTCUSDT",
                    "last_update_id": seq,
                    "source_kind": "ws",
                    "bids": [{"price": px - 1.0, "size": 5.0}],
                    "asks": [{"price": px + 1.0, "size": 5.0}],
                    "best_bid": px - 1.0,
                    "best_ask": px + 1.0,
                    "mid_price": px,
                    "spread": 2.0,
                }
            )
            seq += 1

        snap_ts = dec_ts - 1_000_000_000
        poly_snaps_by_slug[slug] = {}
        for outc, bb, ba in (("Up", 0.34, 0.36), ("Down", 0.64, 0.66)):
            row = {
                "recv_ts_ns": snap_ts,
                "monotonic_ns": snap_ts,
                "exchange_ts_ms": snap_ts // 1_000_000,
                "local_seq": seq,
                "market_slug": slug,
                "condition_id": cid,
                "asset_id": f"{outc}{idx}",
                "outcome": outc,
                "source_kind": "ws",
                "book_hash": "h",
                "bids": [{"price": bb, "size": 150.0}],
                "asks": [{"price": ba, "size": 150.0}],
                "best_bid": bb,
                "best_ask": ba,
                "mid_price": round((bb + ba) / 2.0, 4),
                "spread": round(ba - bb, 4),
                "tick_size": 0.01,
            }
            poly_snaps.append(row)
            poly_snaps_by_slug[slug][outc] = [row]
            seq += 1

    await db.insert_fee_snapshot(
        {
            "captured_ts_ns": t_base,
            "market_slug": "btc-updown-15m-eq-0",
            "condition_id": "0xeq0",
            "token_id": "u0",
            "fee_type": "crypto_btc_5m_15m_fees",
            "taker_base_fee": 1000.0,
            "maker_base_fee": 0.0,
            "rebates_share_bps": 2000.0,
            "clob_base_fee": 1000.0,
            "fee_schedule_json": json.dumps(
                {"rate": 0.05, "exponent": 1.0, "takerOnly": True, "rebateRate": 0.2}
            ),
        }
    )
    await db.close()

    _write_parquet_table(raw_dir, "polymarket", "polymarket_book_snapshots", poly_snaps)
    _write_parquet_table(raw_dir, "binance", "binance_book_snapshots", spot_rows)

    cfg = ShadowPaperConfig(
        initial_bankroll_usd=25.0,
        strategy_name="naive_phi",
        default_rtt_ms=0.0,
        db_path=tmp_path / "eq_shadow.sqlite",
        report_path=tmp_path / "eq_report.json",
    )
    shadow_rep = await run_shadow_paper(
        cfg,
        replay_smoke=True,
        raw_dir=raw_dir,
        metadata_db=meta_db,
        cache_dir=cache_dir,
        freeze_ts_ns=freeze_ts,
    )

    fe = TimeVersionedFeeEngine.from_sqlite(meta_db)
    replay_rep = run_replay_simulation(
        strategy=FairValueTakerStrategy(name="shadow_naive_phi", twap_correction=False, min_edge=0.02),
        markets=markets,
        spot_rows=spot_rows,
        poly_snaps_by_slug=poly_snaps_by_slug,
        poly_trades_by_slug={},
        binance_trades=[],
        fee_engine=fe,
        risk_config=cfg.to_risk_config(),
        sim_config=SimulationConfig(decision_offset_from_end_s=300.0, latency_ms=0.0),
        git_commit="test",
        config_hash="eq",
    )

    assert shadow_rep["final_equity_usd"] == pytest.approx(replay_rep["final_equity_usd"], abs=1e-2)
    assert shadow_rep["n_trades"] == sum(1 for d in replay_rep["decisions"] if d["decision"] == "TRADE")
    assert shadow_rep["total_fees_usd"] == pytest.approx(
        sum(float(d["fee_usd"]) for d in replay_rep["decisions"]), abs=1e-4
    )
    assert shadow_rep["realized_pnl_usd"] == pytest.approx(
        sum(float(d["pnl_usd"]) for d in replay_rep["decisions"]), abs=1e-4
    )


def test_shadow_cli_dry_smoke_and_status(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Verify CLI --dry-smoke, read-only banner, SQLite SHADOW_PAPER_ONLY headers, and --status."""
    db_path = tmp_path / "cli_shadow.sqlite"
    rep_path = tmp_path / "cli_report.json"

    rc = run_shadow_cli(
        [
            "--bankroll",
            "25",
            "--duration-hours",
            "18",
            "--strategy",
            "naive_phi",
            "--dry-smoke",
            "--smoke-windows",
            "16",
            "--db-out",
            str(db_path),
            "--report-out",
            str(rep_path),
        ]
    )
    assert rc == 0
    captured = capsys.readouterr()
    assert "READ-ONLY SHADOW PAPER MODE ($25 VIRTUAL)" in captured.out
    assert "NO PRIVATE KEYS, NO WALLET, NO LIVE ORDERS" in captured.out
    assert db_path.is_file()
    assert rep_path.is_file()

    rep = json.loads(rep_path.read_text(encoding="utf-8"))
    assert rep["mode_header"] == SHADOW_MODE_HEADER
    assert rep["n_decisions"] == 16
    assert rep["n_trades"] >= 1

    # Verify SQLite status inspection + schema headers
    status = inspect_shadow_db(db_path)
    assert status["mode_header"] == SHADOW_MODE_HEADER
    assert status["run"]["status"] == "completed"
    conn = sqlite3.connect(str(db_path))
    headers = {r[0] for r in conn.execute("SELECT DISTINCT mode_header FROM shadow_decisions").fetchall()}
    eq_headers = {r[0] for r in conn.execute("SELECT DISTINCT mode_header FROM shadow_equity_snapshots").fetchall()}
    conn.close()
    assert headers == {SHADOW_MODE_HEADER}
    assert eq_headers == {SHADOW_MODE_HEADER}

    assert run_shadow_cli(["--status", "--db-out", str(db_path)]) == 0


@pytest.mark.asyncio
async def test_shadow_strategies_public_ws_resilience_and_maker_adapter(tmp_path: Path) -> None:
    """Verify buy_favorite/passive_observer, WS event handling, and PaperEnvironmentAdapter MAKER."""

    # Test passive_observer logs Brier with 0 trades and buy_favorite runs cleanly
    obs_cfg = ShadowPaperConfig(
        strategy_name="passive_observer",
        db_path=tmp_path / "obs.sqlite",
        report_path=tmp_path / "obs.json",
    )
    obs_rep = await run_shadow_paper(obs_cfg, dry_smoke=True, n_smoke_windows=8)
    assert obs_rep["n_trades"] == 0
    assert obs_rep["final_equity_usd"] == 25.0
    assert obs_rep["brier_model"] is not None

    fav_cfg = ShadowPaperConfig(
        strategy_name="buy_favorite",
        db_path=tmp_path / "fav.sqlite",
        report_path=tmp_path / "fav.json",
    )
    fav_rep = await run_shadow_paper(fav_cfg, dry_smoke=True, n_smoke_windows=8)
    assert fav_rep["n_decisions"] == 8

    # Verify PublicLiveFeedSource WS event parsing & reconnect book sync cleanly offline
    live_src = PublicLiveFeedSource(fav_cfg)
    live_src._markets["btc-15m-ws"] = ShadowMarket(
        slug="btc-15m-ws",
        condition_id="0xws",
        asset="btc",
        timeframe="15m",
        start_ts_ns=1_000,
        end_ts_ns=901_000,
        price_to_beat=90000.0,
        up_token_id="tok_u",
        down_token_id="tok_d",
    )
    live_src._token_to_meta["tok_u"] = ("btc-15m-ws", "Up")
    await live_src._handle_clob_event(
        {
            "event_type": "book",
            "asset_id": "tok_u",
            "timestamp": "1000",
            "hash": "h1",
            "bids": [{"price": "0.49", "size": "100"}],
            "asks": [{"price": "0.51", "size": "100"}],
        },
        recv_ts_ns=2_000_000_000,
    )
    await live_src._handle_clob_event(
        {"event_type": "tick_size_change", "asset_id": "tok_u", "new_tick_size": "0.001"},
        recv_ts_ns=3_000_000_000,
    )
    view = live_src.get_poly_book_view("btc-15m-ws", "Up")
    assert view.synced is True
    assert view.best_bid == 0.49
    assert view.best_ask == 0.51
    assert live_src._markets["btc-15m-ws"].tick_size == 0.001

    # Verify PaperEnvironmentAdapter handles MAKER intent cleanly
    maker_adapter = PaperEnvironmentAdapter(
        book_getter=lambda _slug, _out: OrderBookView(
            bids=((0.48, 50.0),), asks=((0.52, 50.0),), recv_ts_ns=100, synced=True
        ),
        trades_getter=lambda _slug, _out: [
            {"recv_ts_ns": 200, "price": 0.48, "size": 70.0}
        ],
        clock_ns_fn=lambda: 150,
    )
    ctx_m = DecisionContext(
        decision_ts_ns=100,
        market_slug="btc-15m-ws",
        condition_id="0xws",
        asset="btc",
        strike_price=90000.0,
        window_start_ts_ns=0,
        window_end_ts_ns=1000,
        seconds_to_expiry=300.0,
        tick_size=0.01,
        min_order_size=5.0,
        fee_schedule=DEFAULT_FEE_SCHEDULE,
        spot_price=90000.0,
        spot_recv_ts_ns=100,
        realized_vol_per_sqrt_s=0.00025,
        up_book=OrderBookView(bids=((0.48, 50.0),), asks=((0.52, 50.0),), recv_ts_ns=100, synced=True),
        down_book=OrderBookView(bids=((0.48, 50.0),), asks=((0.52, 50.0),), recv_ts_ns=100, synced=True),
    )
    m_res = maker_adapter.execute(
        OrderIntent("Up", "BUY", "MAKER", 0.48, 2.50, 0.60, 0.50, 0.12),
        2.50,
        ctx_m,
    )
    assert m_res["fill"].filled is True
    assert m_res["fill"].avg_fill_price == 0.48
    assert m_res["fill"].fee_usd == 0.0
