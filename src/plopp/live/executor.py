"""Gated live Polymarket CLOB execution engine with strict $25 cap, geoblock check, and dry-run default."""

from __future__ import annotations

import argparse
import asyncio
import datetime as dt
import json
import math
import os
import signal
import sqlite3
import sys
import time
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from pathlib import Path
from typing import Any, Literal

import aiohttp
import structlog
from dotenv import load_dotenv
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    SecretStr,
    field_validator,
    model_validator,
)

from plopp.config import timeframe_to_seconds
from plopp.feeds.polymarket_discovery import compute_window_slugs, parse_gamma_event
from plopp.live.clob_client import (
    BalanceStatus,
    ClobExecutionResult,
    ClobGatewayProtocol,
    ClobOrderRequest,
    DryRunClobGateway,
    LiveClobCredentials,
    PyClobGateway,
    quantize_limit_price,
    quantize_share_size,
)
from plopp.research.fees import TimeVersionedFeeEngine
from plopp.research.pit_reader import extract_pit_features_asof
from plopp.research.registry import get_git_commit, stable_hash
from plopp.research.risk import PortfolioState, RiskConfig, RiskManager
from plopp.research.shadow import (
    PublicLiveFeedSource,
    ShadowFeedSource,
    ShadowMarket,
    ShadowPaperConfig,
    build_shadow_strategy,
)
from plopp.research.simulator import settle_binary_position
from plopp.research.strategy import DecisionContext, OrderIntent, Strategy
from plopp.telemetry.clock import now_ns

log = structlog.get_logger(__name__)

_LIVE_DDL = """
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;
PRAGMA foreign_keys=ON;
PRAGMA busy_timeout=5000;

CREATE TABLE IF NOT EXISTS live_runs (
    run_id TEXT PRIMARY KEY,
    mode TEXT NOT NULL,
    dry_run INTEGER NOT NULL,
    started_utc TEXT NOT NULL,
    stopped_utc TEXT,
    initial_bankroll_usd REAL NOT NULL,
    hard_spend_ceiling_usd REAL NOT NULL,
    max_total_loss_usd REAL NOT NULL,
    sizing_mode TEXT NOT NULL,
    order_type TEXT NOT NULL,
    strategy_name TEXT NOT NULL,
    git_commit TEXT NOT NULL,
    config_hash TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS live_orders (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    market_slug TEXT NOT NULL,
    condition_id TEXT NOT NULL,
    token_id TEXT NOT NULL,
    asset TEXT NOT NULL,
    timeframe TEXT NOT NULL,
    outcome TEXT NOT NULL,
    side TEXT NOT NULL,
    order_type TEXT NOT NULL,
    dry_run INTEGER NOT NULL,
    decision TEXT NOT NULL,
    status TEXT NOT NULL,
    skip_reason TEXT,
    order_id TEXT,
    model_prob REAL NOT NULL,
    market_price REAL NOT NULL,
    raw_edge REAL NOT NULL,
    limit_price REAL NOT NULL,
    requested_shares REAL NOT NULL,
    requested_usd REAL NOT NULL,
    filled_shares REAL NOT NULL DEFAULT 0.0,
    filled_usd REAL NOT NULL DEFAULT 0.0,
    avg_fill_price REAL,
    fee_rate_bps INTEGER NOT NULL DEFAULT 0,
    est_fee_usd REAL NOT NULL DEFAULT 0.0,
    realized_outcome TEXT,
    pnl_usd REAL,
    decision_ts_ns INTEGER NOT NULL,
    window_end_ts_ns INTEGER NOT NULL,
    created_utc TEXT NOT NULL,
    settled_utc TEXT,
    FOREIGN KEY(run_id) REFERENCES live_runs(run_id)
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_live_orders_run_slug ON live_orders(run_id, market_slug);
CREATE INDEX IF NOT EXISTS idx_live_orders_status ON live_orders(run_id, status);
"""


class GeoblockBlockedError(RuntimeError):
    """Raised when Polymarket reports the active IP/jurisdiction is geoblocked."""


class LiveSafetyError(RuntimeError):
    """Raised when live safety interlocks, caps, balance, or kill switches halt execution."""


def _assert_not_data_dir(path: Path) -> None:
    """Strictly forbid writing any live execution ledger/lock inside raw recorder data/."""
    parts = [p.lower() for p in path.resolve().parts]
    if "metadata.sqlite" in parts or "data" in parts:
        raise ValueError(f"Live execution paths must NEVER point inside data/: {path}")


class LiveExecutionConfig(BaseModel):
    """Hard-gated live Polymarket CLOB configuration (defaults strictly dry-run & $25 cap)."""

    model_config = ConfigDict(frozen=True)

    dry_run: bool = True
    armed: bool = False
    accept_loss_of_funds: bool = False

    initial_bankroll_usd: float = Field(default=25.0, gt=0.0)
    hard_spend_ceiling_usd: float = Field(default=25.0, gt=0.0)
    max_total_loss_usd: float = Field(default=25.0, gt=0.0)
    max_bet_usd: float = Field(default=5.0, gt=0.0)
    max_daily_loss_usd: float = Field(default=10.0, gt=0.0)
    max_drawdown_pct: float = Field(default=0.40, gt=0.0, le=1.0)

    sizing_mode: Literal["strict_kelly", "fixed_min_test"] = "strict_kelly"
    fixed_stake_usd: float = Field(default=4.50, gt=0.0)
    strategy_name: Literal[
        "naive_phi",
        "naive_phi_twap",
        "buy_favorite",
        "passive_observer",
        "passive_maker",
    ] = "naive_phi"

    duration_hours: float = Field(default=18.0, gt=0.0)
    decision_offset_from_end_s: float = Field(default=300.0, gt=0.0)
    asset: str = "btc"
    timeframes: list[str] = Field(default_factory=lambda: ["15m"])
    price_band: tuple[float, float] = (0.20, 0.80)
    min_net_edge_pp: float = Field(default=0.02, ge=0.0)
    max_spread: float = Field(default=0.05, gt=0.0, le=1.0)
    min_top_depth_usd: float = Field(default=10.0, ge=0.0)
    stale_data_lockout_s: float = Field(default=10.0, gt=0.0)
    max_kelly_fraction: float = Field(default=0.25, gt=0.0, le=0.25)
    uncertainty_shrink: float = Field(default=0.5, gt=0.0, le=1.0)
    max_cross_source_diff_bps: float = Field(default=50.0, gt=0.0)

    order_type: Literal["FAK", "FOK", "GTC"] = "FAK"
    post_only: bool = False
    cancel_resting_before_expiry_s: float = Field(default=30.0, ge=0.0)
    poll_interval_seconds: float = Field(default=1.0, gt=0.0)

    gamma_base_url: str = "https://gamma-api.polymarket.com"
    clob_base_url: str = "https://clob.polymarket.com"
    clob_ws_url: str = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
    binance_rest_base_url: str = "https://api.binance.com"
    binance_ws_base_url: str = "wss://stream.binance.com:9443"
    binance_symbol: str = "BTCUSDT"
    geoblock_url: str = "https://polymarket.com/api/geoblock"

    kill_switch_path: Path = Path("research_out/LIVE_KILL_SWITCH")
    db_path: Path = Path("research_out/live_orders.sqlite")
    report_path: Path = Path("research_out/live_report.json")
    lock_path: Path = Path("research_out/live_executor.lock")
    verification_doc_path: Path = Path("docs/verification.md")

    @field_validator("price_band")
    @classmethod
    def _val_price_band(cls, val: tuple[float, float]) -> tuple[float, float]:
        lo, hi = float(val[0]), float(val[1])
        if not (0.0 < lo < hi < 1.0):
            raise ValueError(f"price_band must satisfy 0 < min < max < 1, got {val}")
        return (lo, hi)

    @field_validator("timeframes")
    @classmethod
    def _val_timeframes(cls, vals: list[str]) -> list[str]:
        if not vals:
            raise ValueError("timeframes must not be empty")
        out: list[str] = []
        for tf in vals:
            norm = tf.strip().lower()
            timeframe_to_seconds(norm)
            if norm not in out:
                out.append(norm)
        return out

    @field_validator("db_path", "report_path", "lock_path", "kill_switch_path")
    @classmethod
    def _val_non_recorder_paths(cls, path: Path) -> Path:
        _assert_not_data_dir(path)
        return path

    @model_validator(mode="after")
    def _validate_live_arming_and_caps(self) -> LiveExecutionConfig:
        if (not self.dry_run or self.armed) and not (
            not self.dry_run and self.armed and self.accept_loss_of_funds
        ):
            raise ValueError(
                "Armed live order submission requires dry_run=False, armed=True, AND accept_loss_of_funds=True."
            )
        if self.post_only and self.order_type != "GTC":
            raise ValueError("post_only=True is only allowed with order_type='GTC'.")
        if self.max_bet_usd > self.hard_spend_ceiling_usd:
            raise ValueError(
                f"max_bet_usd ({self.max_bet_usd}) cannot exceed hard_spend_ceiling_usd ({self.hard_spend_ceiling_usd})."
            )
        return self

    def to_shadow_config(self) -> ShadowPaperConfig:
        """Convert market/feed parameters cleanly into a read-only PublicLiveFeedSource config."""
        return ShadowPaperConfig(
            initial_bankroll_usd=self.initial_bankroll_usd,
            strategy_name=self.strategy_name,
            duration_hours=self.duration_hours,
            decision_offset_from_end_s=self.decision_offset_from_end_s,
            asset=self.asset,
            timeframes=list(self.timeframes),
            price_band=self.price_band,
            min_net_edge_pp=self.min_net_edge_pp,
            max_bet_usd=self.max_bet_usd,
            max_daily_loss_pct=min(1.0, self.max_daily_loss_usd / self.initial_bankroll_usd),
            max_drawdown_pct=self.max_drawdown_pct,
            max_spread=self.max_spread,
            min_top_depth_usd=self.min_top_depth_usd,
            stale_data_lockout_s=self.stale_data_lockout_s,
            max_kelly_fraction=self.max_kelly_fraction,
            uncertainty_shrink=self.uncertainty_shrink,
            max_cross_source_diff_bps=self.max_cross_source_diff_bps,
            gamma_base_url=self.gamma_base_url,
            clob_base_url=self.clob_base_url,
            clob_ws_url=self.clob_ws_url,
            binance_rest_base_url=self.binance_rest_base_url,
            binance_ws_base_url=self.binance_ws_base_url,
            binance_symbol=self.binance_symbol,
            db_path=self.db_path.parent / "shadow_paper.sqlite",
            report_path=self.report_path.parent / "shadow_report.json",
        )

    def to_risk_config(self) -> RiskConfig:
        return RiskConfig(
            bankroll_usd=self.initial_bankroll_usd,
            max_kelly_fraction=min(0.25, self.max_kelly_fraction),
            uncertainty_shrink=self.uncertainty_shrink,
            max_bet_usd=self.max_bet_usd,
            max_asset_usd=min(self.hard_spend_ceiling_usd, max(self.max_bet_usd * 2.0, 10.0)),
            max_window_usd=self.max_bet_usd,
            max_total_exposure_usd=self.hard_spend_ceiling_usd,
            btc_eth_corr_cap_usd=self.hard_spend_ceiling_usd,
            min_net_edge=self.min_net_edge_pp,
            min_top_depth_usd=self.min_top_depth_usd,
            max_spread=self.max_spread,
            daily_loss_limit_usd=self.max_daily_loss_usd,
            max_drawdown_pct=self.max_drawdown_pct,
            losing_streak_limit=5,
            cooldown_windows=1,
            max_data_age_s=self.stale_data_lockout_s,
            max_cross_source_diff_bps=self.max_cross_source_diff_bps,
            min_price=self.price_band[0],
            max_price=self.price_band[1],
        )


def load_credentials_from_env(
    environ: Mapping[str, str] | None = None,
    *,
    host: str = "https://clob.polymarket.com",
    load_dotenv_file: bool = True,
) -> LiveClobCredentials | None:
    """Read optional live credentials strictly from OS environment / local `.env`."""
    if environ is None and load_dotenv_file:
        load_dotenv(override=False)
    env = environ if environ is not None else os.environ

    raw_key = str(env.get("PLOPP_LIVE_PRIVATE_KEY") or "").strip()
    if not raw_key:
        return None
    sig_raw = str(env.get("PLOPP_LIVE_SIGNATURE_TYPE") or "0").strip()
    try:
        sig_type = int(sig_raw)
    except ValueError as exc:
        raise ValueError(f"Invalid PLOPP_LIVE_SIGNATURE_TYPE={sig_raw!r}") from exc

    funder = str(env.get("PLOPP_LIVE_FUNDER") or "").strip() or None
    api_key = str(env.get("PLOPP_LIVE_API_KEY") or "").strip() or None
    api_secret = str(env.get("PLOPP_LIVE_API_SECRET") or "").strip() or None
    api_pass = str(env.get("PLOPP_LIVE_API_PASSPHRASE") or "").strip() or None

    return LiveClobCredentials(
        host=host,
        private_key=SecretStr(raw_key),
        signature_type=sig_type,
        funder=funder,
        api_key=SecretStr(api_key) if api_key else None,
        api_secret=SecretStr(api_secret) if api_secret else None,
        api_passphrase=SecretStr(api_pass) if api_pass else None,
    )


def count_unchecked_verifications(doc_path: Path = Path("docs/verification.md")) -> int:
    """Return how many manual verification boxes remain unchecked in docs/verification.md."""
    if not doc_path.exists():
        return 0
    return sum(1 for line in doc_path.read_text(encoding="utf-8").splitlines() if "- [ ]" in line)


async def check_geoblock(
    geoblock_url: str = "https://polymarket.com/api/geoblock",
    *,
    session: aiohttp.ClientSession | None = None,
    timeout_s: float = 6.0,
) -> dict[str, Any]:
    """Verify Polymarket jurisdiction access cleanly without VPN/proxy circumvention."""
    owns = session is None
    sess = session or aiohttp.ClientSession(headers={"User-Agent": "plopp-live-preflight/0.1"})
    try:
        async with sess.get(geoblock_url, timeout=aiohttp.ClientTimeout(total=timeout_s)) as resp:
            if resp.status != 200:
                raise GeoblockBlockedError(f"Geoblock check failed with HTTP {resp.status}")
            payload = await resp.json()
            if not isinstance(payload, dict):
                raise GeoblockBlockedError("Unexpected geoblock response format")
            if bool(payload.get("blocked", True)):
                raise GeoblockBlockedError(
                    f"Polymarket geoblock active for country={payload.get('country')!r}; aborting."
                )
            return payload
    finally:
        if owns:
            await sess.close()


_WIN_LOCK_OFFSET = 4096


class LiveExecutorLock:
    """Single-instance OS file lock preventing concurrent live executors on the same wallet."""

    def __init__(self, lock_path: Path, run_id: str) -> None:
        _assert_not_data_dir(lock_path)
        self._path = lock_path
        self._run_id = run_id
        self._fd: int | None = None

    def acquire(self) -> None:
        if self._fd is not None:
            return
        self._path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(str(self._path), os.O_CREAT | os.O_RDWR, 0o600)
        locked = False
        try:
            if sys.platform == "win32":
                import msvcrt

                os.lseek(fd, _WIN_LOCK_OFFSET, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            locked = True

            os.lseek(fd, 0, os.SEEK_SET)
            os.ftruncate(fd, 0)
            payload = f"pid={os.getpid()} run_id={self._run_id}\n".encode("ascii")
            os.write(fd, payload)
            if hasattr(os, "fsync"):
                os.fsync(fd)
            self._fd = fd
        except OSError as exc:
            if locked:
                try:
                    if sys.platform == "win32":
                        import msvcrt

                        os.lseek(fd, _WIN_LOCK_OFFSET, os.SEEK_SET)
                        msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
                    else:
                        import fcntl

                        fcntl.flock(fd, fcntl.LOCK_UN)
                except OSError:
                    pass
            os.close(fd)
            raise LiveSafetyError(
                f"Another live executor instance already holds lock {self._path}"
            ) from exc

    def release(self) -> None:
        if self._fd is None:
            return
        try:
            if sys.platform == "win32":
                import msvcrt

                os.lseek(self._fd, _WIN_LOCK_OFFSET, os.SEEK_SET)
                msvcrt.locking(self._fd, msvcrt.LK_UNLCK, 1)
            else:
                import fcntl

                fcntl.flock(self._fd, fcntl.LOCK_UN)
        except OSError:
            pass
        finally:
            try:
                os.close(self._fd)
            finally:
                self._fd = None


class LiveOrderStore:
    """SQLite WAL store strictly isolated from data/ for live runs, orders, and cumulative spend."""

    def __init__(self, db_path: Path = Path("research_out/live_orders.sqlite")) -> None:
        _assert_not_data_dir(db_path)
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(str(self.db_path), timeout=30.0)
        self._conn.row_factory = sqlite3.Row
        self._conn.executescript(_LIVE_DDL)
        self._conn.commit()

    def close(self) -> None:
        self._conn.close()

    def start_run(
        self,
        *,
        run_id: str,
        config: LiveExecutionConfig,
        git_commit: str,
        config_hash: str,
    ) -> None:
        now_utc = dt.datetime.now(dt.UTC).isoformat()
        mode = "DRY_RUN" if config.dry_run else "ARMED_LIVE"
        self._conn.execute(
            """
            INSERT OR REPLACE INTO live_runs (
                run_id, mode, dry_run, started_utc, initial_bankroll_usd,
                hard_spend_ceiling_usd, max_total_loss_usd, sizing_mode,
                order_type, strategy_name, git_commit, config_hash
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                run_id,
                mode,
                1 if config.dry_run else 0,
                now_utc,
                config.initial_bankroll_usd,
                config.hard_spend_ceiling_usd,
                config.max_total_loss_usd,
                config.sizing_mode,
                config.order_type,
                config.strategy_name,
                git_commit,
                config_hash,
            ),
        )
        self._conn.commit()

    def finish_run(self, run_id: str) -> None:
        now_utc = dt.datetime.now(dt.UTC).isoformat()
        self._conn.execute(
            "UPDATE live_runs SET stopped_utc = ? WHERE run_id = ?",
            (now_utc, run_id),
        )
        self._conn.commit()

    def record_order(self, rec: dict[str, Any]) -> None:
        now_utc = dt.datetime.now(dt.UTC).isoformat()
        self._conn.execute(
            """
            INSERT OR REPLACE INTO live_orders (
                run_id, market_slug, condition_id, token_id, asset, timeframe,
                outcome, side, order_type, dry_run, decision, status, skip_reason,
                order_id, model_prob, market_price, raw_edge, limit_price,
                requested_shares, requested_usd, filled_shares, filled_usd,
                avg_fill_price, fee_rate_bps, est_fee_usd, realized_outcome,
                pnl_usd, decision_ts_ns, window_end_ts_ns, created_utc, settled_utc
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                rec["run_id"],
                rec["market_slug"],
                rec["condition_id"],
                rec["token_id"],
                rec["asset"],
                rec["timeframe"],
                rec["outcome"],
                rec["side"],
                rec["order_type"],
                1 if rec["dry_run"] else 0,
                rec["decision"],
                rec["status"],
                rec.get("skip_reason"),
                rec.get("order_id"),
                rec["model_prob"],
                rec["market_price"],
                rec["raw_edge"],
                rec["limit_price"],
                rec["requested_shares"],
                rec["requested_usd"],
                rec.get("filled_shares", 0.0),
                rec.get("filled_usd", 0.0),
                rec.get("avg_fill_price"),
                int(rec.get("fee_rate_bps", 0)),
                rec.get("est_fee_usd", 0.0),
                rec.get("realized_outcome"),
                rec.get("pnl_usd"),
                rec["decision_ts_ns"],
                rec["window_end_ts_ns"],
                rec.get("created_utc") or now_utc,
                rec.get("settled_utc"),
            ),
        )
        self._conn.commit()

    def update_order_fill_or_status(
        self,
        *,
        run_id: str,
        market_slug: str,
        status: str,
        filled_shares: float,
        filled_usd: float,
        avg_fill_price: float | None,
    ) -> None:
        self._conn.execute(
            """
            UPDATE live_orders
               SET status = ?, filled_shares = ?, filled_usd = ?, avg_fill_price = ?
             WHERE run_id = ? AND market_slug = ?
            """,
            (status, filled_shares, filled_usd, avg_fill_price, run_id, market_slug),
        )
        self._conn.commit()

    def settle_order(
        self,
        *,
        run_id: str,
        market_slug: str,
        realized_outcome: str,
        pnl_usd: float,
    ) -> None:
        now_utc = dt.datetime.now(dt.UTC).isoformat()
        self._conn.execute(
            """
            UPDATE live_orders
               SET status = 'SETTLED', realized_outcome = ?, pnl_usd = ?, settled_utc = ?
             WHERE run_id = ? AND market_slug = ?
            """,
            (realized_outcome, pnl_usd, now_utc, run_id, market_slug),
        )
        self._conn.commit()

    def get_cumulative_live_ledger(self, *, dry_run: bool) -> dict[str, float]:
        """Return total cumulative notional committed + net realized losses for safety ceiling checks."""
        dr_flag = 1 if dry_run else 0
        row = self._conn.execute(
            """
            SELECT
                COALESCE(SUM(CASE WHEN decision = 'TRADE' AND status IN ('OPEN','LIVE','LIVE_DRY_RUN','MATCHED','MATCHED_DRY_RUN','SETTLED')
                                  THEN filled_usd ELSE 0.0 END), 0.0) AS cumulative_filled_usd,
                COALESCE(SUM(CASE WHEN decision = 'TRADE' AND status IN ('OPEN','LIVE','LIVE_DRY_RUN')
                                  THEN requested_usd ELSE 0.0 END), 0.0) AS open_requested_usd,
                COALESCE(SUM(CASE WHEN status = 'SETTLED' THEN COALESCE(pnl_usd, 0.0) ELSE 0.0 END), 0.0) AS realized_pnl_usd,
                COUNT(CASE WHEN decision = 'TRADE' THEN 1 END) AS trade_count
            FROM live_orders
            WHERE dry_run = ?
            """,
            (dr_flag,),
        ).fetchone()
        filled = float(row["cumulative_filled_usd"]) if row else 0.0
        open_req = float(row["open_requested_usd"]) if row else 0.0
        realized = float(row["realized_pnl_usd"]) if row else 0.0
        return {
            "cumulative_filled_usd": round(filled, 6),
            "open_requested_usd": round(open_req, 6),
            "realized_pnl_usd": round(realized, 6),
            "realized_loss_usd": round(max(0.0, -realized), 6),
            "trade_count": float(row["trade_count"]) if row else 0.0,
        }


def inspect_live_db(db_path: Path, run_id: str | None = None) -> dict[str, Any]:
    """Read-only inspection summary of live_orders.sqlite."""
    if not db_path.exists():
        return {"present": False, "db_path": str(db_path)}
    store = LiveOrderStore(db_path)
    try:
        target_id = run_id
        if target_id is None:
            r = store._conn.execute(
                "SELECT run_id FROM live_runs ORDER BY rowid DESC LIMIT 1"
            ).fetchone()
            target_id = str(r["run_id"]) if r else None
        if target_id is None:
            return {"present": True, "db_path": str(db_path), "runs": 0}
        run_row = dict(
            store._conn.execute("SELECT * FROM live_runs WHERE run_id = ?", (target_id,)).fetchone()
            or {}
        )
        orders = [
            dict(x)
            for x in store._conn.execute(
                "SELECT market_slug, decision, status, skip_reason, order_type, limit_price, "
                "requested_shares, filled_shares, filled_usd, pnl_usd, order_id "
                "FROM live_orders WHERE run_id = ? ORDER BY id DESC LIMIT 25",
                (target_id,),
            ).fetchall()
        ]
        live_ledger = store.get_cumulative_live_ledger(dry_run=False)
        dry_ledger = store.get_cumulative_live_ledger(dry_run=True)
        return {
            "present": True,
            "db_path": str(db_path),
            "run": run_row,
            "live_ledger": live_ledger,
            "dry_ledger": dry_ledger,
            "recent_orders": orders,
        }
    finally:
        store.close()


class LiveTradingEngine:
    """Orchestrates live public feeds -> Strategy -> RiskManager -> gated CLOB execution."""

    def __init__(
        self,
        *,
        config: LiveExecutionConfig,
        feed_source: ShadowFeedSource,
        gateway: ClobGatewayProtocol,
        store: LiveOrderStore | None = None,
        strategy: Strategy | None = None,
        run_id: str | None = None,
        sleep_fn: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self.config = config
        self.feed = feed_source
        self.gateway = gateway
        self.store = store or LiveOrderStore(config.db_path)
        self._owns_store = store is None
        self.strategy = strategy or build_shadow_strategy(config.to_shadow_config())
        self.risk_config = config.to_risk_config()
        self.risk_mgr = RiskManager(self.risk_config)
        self._sleep_fn = sleep_fn
        self._stop_event = asyncio.Event()

        self.git_commit = get_git_commit()
        self.config_hash = stable_hash(config.model_dump(mode="json"))
        self.run_id = (
            run_id
            or f"live-{dt.datetime.now(dt.UTC).strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:6]}"
        )
        self.portfolio = PortfolioState(
            equity_usd=config.initial_bankroll_usd,
            peak_equity_usd=config.initial_bankroll_usd,
        )
        self._decided_slugs: set[str] = set()
        self._open_orders: dict[str, dict[str, Any]] = {}
        self._settled_slugs: set[str] = set()
        self._realized_pnl_total = 0.0
        self._cumulative_session_spent_usd = 0.0
        self._current_day: str | None = None

    def request_stop(self) -> None:
        self._stop_event.set()

    def _kill_switch_tripped(self) -> bool:
        return self.config.kill_switch_path.exists()

    def _compute_run_day_str(self, ts_ns: int) -> str:
        return dt.datetime.fromtimestamp(ts_ns // 1_000_000_000, tz=dt.UTC).strftime("%Y-%m-%d")

    async def _evaluate_and_execute_market(self, mkt: ShadowMarket, now_ts_ns: int) -> None:
        if mkt.slug in self._decided_slugs or mkt.winning_outcome is not None or mkt.closed:
            return
        if self._kill_switch_tripped():
            log.error("live_kill_switch_detected", path=str(self.config.kill_switch_path))
            self.request_stop()
            return
        if mkt.price_to_beat is None:
            return

        rem_s = (mkt.end_ts_ns - now_ts_ns) / 1e9
        if rem_s <= 0.0 or rem_s > self.config.decision_offset_from_end_s:
            return

        self._decided_slugs.add(mkt.slug)
        up_book = self.feed.get_poly_book_view(mkt.slug, "Up")
        dn_book = self.feed.get_poly_book_view(mkt.slug, "Down")
        spot_rows = self.feed.get_spot_rows_asof(now_ts_ns, limit=120)
        bt_rows = self.feed.get_binance_trades_window(now_ts_ns - 35_000_000_000, now_ts_ns)
        up_snap = self.feed.get_poly_book_snapshot_row(mkt.slug, "Up")
        poly_trades = self.feed.get_poly_trades_window(mkt.slug, mkt.start_ts_ns, now_ts_ns)

        feats = extract_pit_features_asof(
            decision_ts_ns=now_ts_ns,
            spot_rows=spot_rows,
            poly_up_books=[up_snap] if up_snap else [],
            poly_trades=poly_trades,
            binance_trades=bt_rows,
        )
        spot_px = feats.get("spot_price")
        if spot_px is None or up_book.mid_price is None:
            return

        sched = self.feed.get_fee_schedule_asof(mkt.slug, now_ts_ns)
        ts_sec = now_ts_ns // 1_000_000_000
        utc_hour = dt.datetime.fromtimestamp(ts_sec, tz=dt.UTC).hour
        feats["utc_hour"] = float(utc_hour)
        feats["hour_sin"] = math.sin(2.0 * math.pi * utc_hour / 24.0)
        feats["hour_cos"] = math.cos(2.0 * math.pi * utc_hour / 24.0)
        ctx = DecisionContext(
            decision_ts_ns=now_ts_ns,
            market_slug=mkt.slug,
            condition_id=mkt.condition_id,
            asset=mkt.asset,
            strike_price=float(mkt.price_to_beat),
            window_start_ts_ns=mkt.start_ts_ns,
            window_end_ts_ns=mkt.end_ts_ns,
            seconds_to_expiry=rem_s,
            tick_size=mkt.tick_size,
            min_order_size=mkt.min_order_size,
            fee_schedule=sched,
            spot_price=float(spot_px),
            spot_recv_ts_ns=int(feats.get("spot_recv_ts_ns") or 0),
            realized_vol_per_sqrt_s=float(feats.get("vol_per_sqrt_s") or 0.00015),
            up_book=up_book,
            down_book=dn_book,
            features=feats,
            cross_source_diff_bps=0.0,
        )

        intent: OrderIntent | None = self.strategy.on_decision(ctx)
        if intent is None:
            self._record_skip(
                ctx,
                token_id=mkt.up_token_id,
                timeframe=mkt.timeframe,
                reason="strategy_no_signal",
            )
            return

        token_id = mkt.up_token_id if intent.outcome == "Up" else mkt.down_token_id
        current_day = self._compute_run_day_str(now_ts_ns)
        if self._current_day is None:
            self._current_day = current_day
        elif current_day != self._current_day:
            self.portfolio.daily_pnl_usd = 0.0
            self._current_day = current_day

        rdec = self.risk_mgr.evaluate_and_size(intent, ctx, self.portfolio)

        chosen_usd = rdec.sized_usd if rdec.approved else 0.0
        if not rdec.approved:
            if (
                self.config.sizing_mode == "fixed_min_test"
                and rdec.reason == "exposure_or_min_size_cap"
            ):
                min_usd_needed = mkt.min_order_size * max(0.01, intent.limit_price)
                cand_usd = max(self.config.fixed_stake_usd, min_usd_needed)
                if cand_usd <= self.config.max_bet_usd + 1e-9:
                    chosen_usd = round(cand_usd, 2)
                else:
                    self._record_skip(
                        ctx,
                        token_id=token_id,
                        timeframe=mkt.timeframe,
                        intent=intent,
                        reason=f"fixed_min_test_exceeds_max_bet:{cand_usd:.2f}>{self.config.max_bet_usd:.2f}",
                    )
                    return
            else:
                self._record_skip(
                    ctx,
                    token_id=token_id,
                    timeframe=mkt.timeframe,
                    intent=intent,
                    reason=f"risk:{rdec.reason}",
                )
                return

        # Enforce hard cumulative $25 spend and loss ceilings across SQLite ledger
        ledger = self.store.get_cumulative_live_ledger(dry_run=self.config.dry_run)
        committed_usd = ledger["cumulative_filled_usd"] + ledger["open_requested_usd"]
        remaining_ceiling = self.config.hard_spend_ceiling_usd - committed_usd
        if ledger["realized_loss_usd"] + self.portfolio.open_exposure_usd >= self.config.max_total_loss_usd:
            self._record_skip(
                ctx,
                token_id=token_id,
                timeframe=mkt.timeframe,
                intent=intent,
                reason="hard_total_loss_ceiling",
            )
            self.request_stop()
            return
        if remaining_ceiling <= 0.0:
            self._record_skip(
                ctx,
                token_id=token_id,
                timeframe=mkt.timeframe,
                intent=intent,
                reason="hard_spend_ceiling_reached",
            )
            self.request_stop()
            return

        chosen_usd = min(chosen_usd, remaining_ceiling, self.config.max_bet_usd)

        # Fetch live CLOB execution rules & check balance/allowance before ordering
        m_params = await self.gateway.get_market_params(token_id, min_order_size=mkt.min_order_size)
        snapped_px = quantize_limit_price(intent.limit_price, m_params.tick_size, intent.side)
        raw_shares = chosen_usd / snapped_px
        try:
            snapped_shares = quantize_share_size(raw_shares, min_order_size=m_params.min_order_size)
        except ValueError:
            self._record_skip(
                ctx,
                token_id=token_id,
                timeframe=mkt.timeframe,
                intent=intent,
                reason="below_live_min_order_size",
            )
            return

        notional_usd = round(snapped_px * snapped_shares, 6)
        if notional_usd > remaining_ceiling + 1e-6 or notional_usd > self.config.max_bet_usd + 1e-6:
            self._record_skip(
                ctx,
                token_id=token_id,
                timeframe=mkt.timeframe,
                intent=intent,
                reason="hard_spend_ceiling_exceeded",
            )
            return

        bal: BalanceStatus = await self.gateway.get_balance_allowance()
        if bal.balance_usd < notional_usd - 1e-6:
            self._record_skip(
                ctx,
                token_id=token_id,
                timeframe=mkt.timeframe,
                intent=intent,
                reason=f"insufficient_usdc_balance:{bal.balance_usd:.2f}<{notional_usd:.2f}",
            )
            return
        if not self.gateway.is_dry_run and bal.max_allowance_usd < notional_usd - 1e-6:
            self._record_skip(
                ctx,
                token_id=token_id,
                timeframe=mkt.timeframe,
                intent=intent,
                reason=f"insufficient_clob_allowance:{bal.max_allowance_usd:.2f}<{notional_usd:.2f}",
            )
            return

        order_type: Literal["FAK", "FOK", "GTC"] = (
            "GTC" if intent.order_type == "MAKER" else self.config.order_type
        )
        post_only = bool(self.config.post_only and order_type == "GTC")
        req = ClobOrderRequest(
            token_id=token_id,
            market_slug=mkt.slug,
            outcome=intent.outcome,
            side=intent.side,  # type: ignore[arg-type]
            price=snapped_px,
            size_shares=snapped_shares,
            order_type=order_type,
            tick_size=m_params.tick_size,
            neg_risk=m_params.neg_risk,
            fee_rate_bps=m_params.fee_rate_bps,
            min_order_size=m_params.min_order_size,
            post_only=post_only,
        )
        res: ClobExecutionResult = await self.gateway.submit_limit_order(req)

        est_fee = TimeVersionedFeeEngine.compute_fee_usd(
            shares=res.filled_shares if res.filled_shares > 0 else snapped_shares,
            price=res.price,
            is_maker=(order_type == "GTC" and post_only),
            schedule=sched,
        )
        row = {
            "run_id": self.run_id,
            "market_slug": mkt.slug,
            "condition_id": mkt.condition_id,
            "token_id": token_id,
            "asset": mkt.asset,
            "timeframe": mkt.timeframe,
            "outcome": intent.outcome,
            "side": intent.side,
            "order_type": order_type,
            "dry_run": self.config.dry_run,
            "decision": "TRADE" if res.accepted else "REJECTED_BY_CLOB",
            "status": res.status if res.accepted else "REJECTED",
            "skip_reason": None if res.accepted else (res.error_message or res.status),
            "order_id": res.order_id,
            "model_prob": intent.model_prob,
            "market_price": intent.market_price,
            "raw_edge": intent.model_prob - intent.market_price,
            "limit_price": res.price,
            "requested_shares": res.requested_shares,
            "requested_usd": round(res.price * res.requested_shares, 6),
            "filled_shares": res.filled_shares,
            "filled_usd": res.filled_usd,
            "avg_fill_price": res.price if res.filled_shares > 0 else None,
            "fee_rate_bps": res.fee_rate_bps,
            "est_fee_usd": est_fee if res.filled_shares > 0 else 0.0,
            "decision_ts_ns": now_ts_ns,
            "window_end_ts_ns": mkt.end_ts_ns,
        }
        self.store.record_order(row)
        log.info(
            "live_order_submitted",
            run_id=self.run_id,
            slug=mkt.slug,
            dry_run=self.config.dry_run,
            accepted=res.accepted,
            status=res.status,
            order_id=res.order_id,
            price=res.price,
            shares=res.requested_shares,
            filled_shares=res.filled_shares,
        )

        if res.accepted:
            committed = res.filled_usd if res.filled_usd > 0 else round(res.price * res.requested_shares, 6)
            self._cumulative_session_spent_usd += committed
            self._open_orders[mkt.slug] = row
            self.portfolio.open_exposure_usd += committed
            self.portfolio.exposure_by_asset[mkt.asset] += committed
            self.portfolio.exposure_by_window[mkt.slug] += committed

    def _record_skip(
        self,
        ctx: DecisionContext,
        *,
        token_id: str,
        timeframe: str,
        reason: str,
        intent: OrderIntent | None = None,
    ) -> None:
        self.store.record_order(
            {
                "run_id": self.run_id,
                "market_slug": ctx.market_slug,
                "condition_id": ctx.condition_id,
                "token_id": token_id,
                "asset": ctx.asset,
                "timeframe": timeframe,
                "outcome": intent.outcome if intent else "Up",
                "side": intent.side if intent else "BUY",
                "order_type": self.config.order_type,
                "dry_run": self.config.dry_run,
                "decision": "SKIP",
                "status": "SKIPPED",
                "skip_reason": reason,
                "model_prob": intent.model_prob if intent else 0.5,
                "market_price": intent.market_price if intent else (ctx.up_book.mid_price or 0.5),
                "raw_edge": (intent.model_prob - intent.market_price) if intent else 0.0,
                "limit_price": intent.limit_price if intent else (ctx.up_book.best_ask or 0.5),
                "requested_shares": 0.0,
                "requested_usd": 0.0,
                "fee_rate_bps": 0,
                "decision_ts_ns": ctx.decision_ts_ns,
                "window_end_ts_ns": ctx.window_end_ts_ns,
            }
        )

    async def _poll_and_expire_open_orders(self, now_ts_ns: int) -> None:
        for slug, pos in list(self._open_orders.items()):
            oid = pos.get("order_id")
            if not oid:
                continue
            rem_s = (int(pos["window_end_ts_ns"]) - now_ts_ns) / 1e9
            if pos["status"] in ("LIVE", "LIVE_DRY_RUN", "OPEN", "ACCEPTED"):
                info = await self.gateway.get_order(str(oid))
                new_status = str(info.get("status") or pos["status"]).upper()
                filled_sh = float(info.get("size_matched") or pos.get("filled_shares") or 0.0)
                filled_usd = round(filled_sh * float(pos["limit_price"]), 6)
                if new_status != pos["status"] or filled_sh != float(pos["filled_shares"]):
                    pos["status"] = new_status
                    pos["filled_shares"] = filled_sh
                    pos["filled_usd"] = filled_usd
                    self.store.update_order_fill_or_status(
                        run_id=self.run_id,
                        market_slug=slug,
                        status=new_status,
                        filled_shares=filled_sh,
                        filled_usd=filled_usd,
                        avg_fill_price=float(pos["limit_price"]) if filled_sh > 0 else None,
                    )
                if rem_s <= self.config.cancel_resting_before_expiry_s and pos["status"] in (
                    "LIVE",
                    "LIVE_DRY_RUN",
                    "OPEN",
                    "ACCEPTED",
                ):
                    await self.gateway.cancel_order(str(oid))
                    if filled_sh <= 0.0:
                        pos["status"] = "CANCELED"
                        committed = float(pos.get("requested_usd") or 0.0)
                        asset = str(pos.get("asset") or self.config.asset)
                        self.portfolio.open_exposure_usd = max(0.0, self.portfolio.open_exposure_usd - committed)
                        self.portfolio.exposure_by_asset[asset] = max(
                            0.0, self.portfolio.exposure_by_asset[asset] - committed
                        )
                        self.portfolio.exposure_by_window.pop(slug, None)
                        self.store.update_order_fill_or_status(
                            run_id=self.run_id,
                            market_slug=slug,
                            status="CANCELED",
                            filled_shares=0.0,
                            filled_usd=0.0,
                            avg_fill_price=None,
                        )
                        self._open_orders.pop(slug, None)

    def _settle_resolved(self) -> None:
        resolved = self.feed.get_resolved_outcomes()
        for slug, (winner, _res_ts, _final_px) in resolved.items():
            if slug in self._settled_slugs:
                continue
            pos = self._open_orders.get(slug)
            if pos is None:
                self._settled_slugs.add(slug)
                continue

            filled_sh = float(pos.get("filled_shares") or 0.0)
            filled_usd = float(pos.get("filled_usd") or 0.0)
            committed = filled_usd if filled_usd > 0 else float(pos.get("requested_usd") or 0.0)
            asset = str(pos.get("asset") or self.config.asset)
            self.portfolio.open_exposure_usd = max(0.0, self.portfolio.open_exposure_usd - committed)
            self.portfolio.exposure_by_asset[asset] = max(
                0.0, self.portfolio.exposure_by_asset[asset] - committed
            )
            self.portfolio.exposure_by_window.pop(slug, None)

            if filled_sh <= 0.0:
                pnl = 0.0
            else:
                pnl = settle_binary_position(
                    side=str(pos["side"]),
                    outcome_bought=str(pos["outcome"]),
                    winning_outcome=winner,
                    filled_shares=filled_sh,
                    filled_usd=filled_usd,
                    fee_usd=float(pos.get("est_fee_usd") or 0.0),
                )

            self._realized_pnl_total += pnl
            self.portfolio.equity_usd += pnl
            self.portfolio.peak_equity_usd = max(self.portfolio.peak_equity_usd, self.portfolio.equity_usd)
            self.portfolio.daily_pnl_usd += pnl
            self.store.settle_order(
                run_id=self.run_id,
                market_slug=slug,
                realized_outcome=winner,
                pnl_usd=round(pnl, 6),
            )
            self._open_orders.pop(slug, None)
            self._settled_slugs.add(slug)

    async def run(self, *, max_cycles: int | None = None) -> dict[str, Any]:
        """Run preflight checks, start live feeds, evaluate markets, and enforce safety caps."""
        if self._kill_switch_tripped():
            raise LiveSafetyError(f"Kill switch exists at {self.config.kill_switch_path}; refusing start.")

        unchecked = count_unchecked_verifications(self.config.verification_doc_path)
        if unchecked > 0:
            log.warning(
                "live_unverified_docs_warning",
                unchecked_boxes=unchecked,
                doc=str(self.config.verification_doc_path),
                note="Phase 2 stats are UNDERPOWERED (PILOT); proceeding ONLY under explicit user override.",
            )

        await check_geoblock(self.config.geoblock_url)
        await self.gateway.initialize()
        bal = await self.gateway.get_balance_allowance()
        if not self.gateway.is_dry_run and bal.balance_usd <= 0.0:
            raise LiveSafetyError(f"Zero USDC balance ({bal.balance_usd}) on armed live wallet.")

        lock = LiveExecutorLock(self.config.lock_path, self.run_id)
        lock.acquire()
        self.store.start_run(
            run_id=self.run_id,
            config=self.config,
            git_commit=self.git_commit,
            config_hash=self.config_hash,
        )

        deadline = time.monotonic() + (self.config.duration_hours * 3600.0)
        cycles = 0
        try:
            await self.feed.start()
            while not self._stop_event.is_set() and time.monotonic() < deadline:
                if max_cycles is not None and cycles >= max_cycles:
                    break
                if self._kill_switch_tripped():
                    log.error("live_kill_switch_tripped_mid_run")
                    await self.gateway.cancel_all()
                    break

                now_ts_ns = self.feed.current_ts_ns()
                for mkt in self.feed.get_active_markets():
                    await self._evaluate_and_execute_market(mkt, now_ts_ns)
                await self._poll_and_expire_open_orders(now_ts_ns)
                self._settle_resolved()
                cycles += 1
                await self._sleep_fn(self.config.poll_interval_seconds)
        finally:
            try:
                await self.gateway.cancel_all()
            except Exception as exc:
                log.exception("live_shutdown_cancel_all_error", error=str(exc))
            try:
                self._settle_resolved()
            except (sqlite3.Error, ValueError, RuntimeError) as exc:
                log.warning("live_shutdown_settle_error", error=str(exc))
            await self.feed.stop()
            self.store.finish_run(self.run_id)
            report = self._build_report(bal)
            self.config.report_path.parent.mkdir(parents=True, exist_ok=True)
            self.config.report_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
            if self._owns_store:
                self.store.close()
            lock.release()
        return report

    def _build_report(self, initial_balance: BalanceStatus) -> dict[str, Any]:
        ledger = self.store.get_cumulative_live_ledger(dry_run=self.config.dry_run)
        return {
            "mode": "DRY_RUN" if self.config.dry_run else "ARMED_LIVE",
            "run_id": self.run_id,
            "git_commit": self.git_commit,
            "config_hash": self.config_hash,
            "initial_bankroll_usd": self.config.initial_bankroll_usd,
            "hard_spend_ceiling_usd": self.config.hard_spend_ceiling_usd,
            "sizing_mode": self.config.sizing_mode,
            "wallet_balance_at_start_usd": initial_balance.balance_usd,
            "final_virtual_equity_usd": round(self.portfolio.equity_usd, 4),
            "realized_pnl_usd": round(self._realized_pnl_total, 4),
            "cumulative_ledger": ledger,
            "open_orders_remaining": len(self._open_orders),
            "db_path": str(self.config.db_path),
        }


async def check_live_preflight(
    config: LiveExecutionConfig,
    *,
    credentials: LiveClobCredentials | None = None,
    gateway: ClobGatewayProtocol | None = None,
) -> dict[str, Any]:
    """Read-only preflight verifying geoblock, credentials, USDC balance/allowance, & live market params."""
    geoblock = await check_geoblock(config.geoblock_url)
    unchecked = count_unchecked_verifications(config.verification_doc_path)

    wallet_summary: dict[str, Any] = {"credentials_present": credentials is not None}
    gw = gateway
    if gw is None and credentials is not None:
        gw = PyClobGateway(credentials)
    if gw is not None:
        await gw.initialize()
        bal = await gw.get_balance_allowance()
        wallet_summary.update(
            {
                "dry_run_gateway": gw.is_dry_run,
                "usdc_balance_usd": round(bal.balance_usd, 4),
                "min_allowance_usd": round(bal.min_allowance_usd, 2),
                "max_allowance_usd": round(bal.max_allowance_usd, 2),
                "allowances_by_spender": bal.allowances_usd,
            }
        )

    market_preview: dict[str, Any] = {}
    async with aiohttp.ClientSession(headers={"User-Agent": "plopp-live-preflight/0.1"}) as session:
        now_s = int(time.time())
        interval = timeframe_to_seconds(config.timeframes[0])
        for _ts, slug in compute_window_slugs(
            now_s=now_s,
            asset=config.asset,
            timeframe=config.timeframes[0],
            interval_seconds=interval,
            include_next=True,
        )[1:]:
            async with session.get(
                f"{config.gamma_base_url.rstrip('/')}/events/slug/{slug}",
                timeout=aiohttp.ClientTimeout(total=6.0),
            ) as resp:
                if resp.status != 200:
                    continue
                ev = await resp.json()
                recv_ts_ns, _ = now_ns()
                parsed = parse_gamma_event(ev, config.asset, config.timeframes[0], recv_ts_ns)
                tids = parsed.get("clob_token_ids") or []
                if not tids:
                    continue
                tid = str(tids[0])
                async with session.get(
                    f"{config.clob_base_url.rstrip('/')}/book",
                    params={"token_id": tid},
                    timeout=aiohttp.ClientTimeout(total=6.0),
                ) as bresp:
                    book = await bresp.json() if bresp.status == 200 else {}
                async with session.get(
                    f"{config.clob_base_url.rstrip('/')}/fee-rate",
                    params={"token_id": tid},
                    timeout=aiohttp.ClientTimeout(total=6.0),
                ) as fresp:
                    fr = await fresp.json() if fresp.status == 200 else {}
                asks = book.get("asks") or []
                best_ask = float(asks[0]["price"]) if asks else None
                min_sh = float(parsed.get("min_order_size") or 5.0)
                market_preview = {
                    "slug": slug,
                    "token_id_up": tid,
                    "price_to_beat": parsed.get("price_to_beat"),
                    "tick_size": parsed.get("tick_size"),
                    "min_order_size": min_sh,
                    "clob_base_fee_bps": fr.get("base_fee"),
                    "best_ask_up": best_ask,
                    "min_order_usd_at_ask": round(best_ask * min_sh, 2) if best_ask else None,
                }
                break

    return {
        "geoblock": geoblock,
        "unchecked_verifications_count": unchecked,
        "verification_doc": str(config.verification_doc_path),
        "wallet": wallet_summary,
        "live_market_preview": market_preview,
        "caps": {
            "initial_bankroll_usd": config.initial_bankroll_usd,
            "hard_spend_ceiling_usd": config.hard_spend_ceiling_usd,
            "max_bet_usd": config.max_bet_usd,
            "sizing_mode": config.sizing_mode,
        },
    }


def _build_live_cli_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="plopp live",
        description="Gated optional Polymarket live CLOB executor (dry-run default, $25 ceiling).",
    )
    sub = parser.add_subparsers(dest="subcommand", required=True)

    p_check = sub.add_parser("check", help="Run read-only preflight: geoblock, balance, live market params.")
    p_check.add_argument("--bankroll", type=float, default=25.0)
    p_check.add_argument("--max-bet-usd", type=float, default=5.0)
    p_check.add_argument("--sizing-mode", choices=["strict_kelly", "fixed_min_test"], default="strict_kelly")

    p_run = sub.add_parser("run", help="Run gated live engine (DRY-RUN unless --armed --i-accept-loss-of-funds).")
    p_run.add_argument("--bankroll", type=float, default=25.0)
    p_run.add_argument("--hard-cap-usd", type=float, default=25.0)
    p_run.add_argument("--max-bet-usd", type=float, default=5.0)
    p_run.add_argument("--max-daily-loss-usd", type=float, default=10.0)
    p_run.add_argument("--duration-hours", type=float, default=18.0)
    p_run.add_argument(
        "--strategy",
        choices=["naive_phi", "naive_phi_twap", "buy_favorite", "passive_observer", "passive_maker"],
        default="naive_phi",
    )
    p_run.add_argument("--sizing-mode", choices=["strict_kelly", "fixed_min_test"], default="strict_kelly")
    p_run.add_argument("--fixed-stake-usd", type=float, default=4.50)
    p_run.add_argument("--order-type", choices=["FAK", "FOK", "GTC"], default="FAK")
    p_run.add_argument("--post-only", action="store_true")
    p_run.add_argument("--armed", action="store_true", help="Send REAL signed orders instead of dry-run.")
    p_run.add_argument(
        "--i-accept-loss-of-funds",
        action="store_true",
        help="Explicit acknowledgment required alongside --armed for real-money orders.",
    )
    p_run.add_argument("--db-out", type=Path, default=Path("research_out/live_orders.sqlite"))
    p_run.add_argument("--report-out", type=Path, default=Path("research_out/live_report.json"))

    p_status = sub.add_parser("status", help="Inspect live_orders.sqlite status and remaining $25 cap.")
    p_status.add_argument("--db-out", type=Path, default=Path("research_out/live_orders.sqlite"))
    p_status.add_argument("--run-id", type=str, default=None)

    sub.add_parser("cancel-all", help="Immediately cancel all open CLOB orders for configured wallet.")
    return parser


def run_live_cli(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for `plopp live` and `python -m plopp.live.executor`."""
    parser = _build_live_cli_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)

    if args.subcommand == "status":
        print(json.dumps(inspect_live_db(args.db_out, run_id=args.run_id), indent=2))
        return 0

    if args.subcommand == "check":
        creds = load_credentials_from_env()
        cfg = LiveExecutionConfig(
            initial_bankroll_usd=args.bankroll,
            hard_spend_ceiling_usd=args.bankroll,
            max_bet_usd=args.max_bet_usd,
            sizing_mode=args.sizing_mode,
        )
        out = asyncio.run(check_live_preflight(cfg, credentials=creds))
        print(json.dumps(out, indent=2))
        return 0

    if args.subcommand == "cancel-all":
        creds = load_credentials_from_env()
        if creds is None:
            print("No PLOPP_LIVE_PRIVATE_KEY configured; nothing to cancel.", file=sys.stderr)
            return 1
        gw = PyClobGateway(creds)
        res = asyncio.run(gw.cancel_all())
        print(json.dumps(res, indent=2))
        return 0

    if args.subcommand == "run":
        is_live = bool(args.armed)
        if is_live and not args.i_accept_loss_of_funds:
            print(
                "REFUSED: --armed requires --i-accept-loss-of-funds to place real-money orders.",
                file=sys.stderr,
            )
            return 2

        cfg = LiveExecutionConfig(
            dry_run=not is_live,
            armed=is_live,
            accept_loss_of_funds=bool(args.i_accept_loss_of_funds),
            initial_bankroll_usd=args.bankroll,
            hard_spend_ceiling_usd=args.hard_cap_usd,
            max_total_loss_usd=args.hard_cap_usd,
            max_bet_usd=args.max_bet_usd,
            max_daily_loss_usd=args.max_daily_loss_usd,
            duration_hours=args.duration_hours,
            strategy_name=args.strategy,
            sizing_mode=args.sizing_mode,
            fixed_stake_usd=args.fixed_stake_usd,
            order_type=args.order_type,
            post_only=bool(args.post_only),
            db_path=args.db_out,
            report_path=args.report_out,
        )
        gateway: ClobGatewayProtocol
        if cfg.dry_run:
            gateway = DryRunClobGateway(virtual_balance_usd=cfg.initial_bankroll_usd)
        else:
            creds = load_credentials_from_env()
            if creds is None:
                print(
                    "REFUSED: PLOPP_LIVE_PRIVATE_KEY env var is required when --armed is set.",
                    file=sys.stderr,
                )
                return 2
            gateway = PyClobGateway(creds)

        feed = PublicLiveFeedSource(cfg.to_shadow_config())
        engine = LiveTradingEngine(config=cfg, feed_source=feed, gateway=gateway)

        loop_holder: list[asyncio.AbstractEventLoop] = []

        async def _runner() -> dict[str, Any]:
            loop = asyncio.get_running_loop()
            loop_holder.append(loop)
            for sig in (signal.SIGINT, signal.SIGTERM):
                try:
                    loop.add_signal_handler(sig, engine.request_stop)
                except NotImplementedError:
                    pass
            return await engine.run()

        report = asyncio.run(_runner())
        print(json.dumps(report, indent=2))
        return 0

    return 1


if __name__ == "__main__":
    raise SystemExit(run_live_cli())
