"""Read-Only $25 Virtual Shadow / Paper Dry-Run Engine using public market feeds only.

Strictly READ-ONLY: zero real orders, zero signing, zero wallet libraries,
zero authenticated endpoints, and zero writes to `data/raw` or `data/metadata.sqlite`.
"""

from __future__ import annotations

import argparse
import asyncio
import bisect
import datetime as dt
import json
import math
import signal
import sqlite3
import time
import uuid
from abc import ABC, abstractmethod
from collections import Counter, deque
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

import aiohttp
import structlog
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from plopp.config import timeframe_to_seconds
from plopp.feeds.base import ExponentialBackoff, FeedStats
from plopp.feeds.binance_spot import parse_binance_agg_trade
from plopp.feeds.polymarket_clob import normalize_ws_payload
from plopp.feeds.polymarket_discovery import compute_window_slugs, parse_gamma_event
from plopp.orderbook import BinanceOrderBook, PolymarketBook
from plopp.research.fees import (
    DEFAULT_FEE_SCHEDULE,
    FeeSchedule,
    TimeVersionedFeeEngine,
)
from plopp.research.pit_reader import (
    DEFAULT_FREEZE_TS_NS,
    PointInTimeReader,
    extract_pit_features_asof,
    find_asof_row,
    load_study_bundle,
)
from plopp.research.registry import get_git_commit, stable_hash
from plopp.research.risk import PortfolioState, RiskConfig, RiskManager
from plopp.research.run_r4 import PassiveMakerStrategy
from plopp.research.runner import (
    BuyFavoriteStrategy,
    FairValueTakerStrategy,
    naive_phi_prob,
)
from plopp.research.simulator import (
    FillResult,
    reconstruct_book_asof,
    settle_binary_position,
    simulate_maker_fill,
    walk_book_taker,
)
from plopp.research.stats import brier_score
from plopp.research.strategy import (
    DecisionContext,
    EnvironmentAdapter,
    OrderBookView,
    OrderIntent,
    Strategy,
)

log = structlog.get_logger(__name__)

SHADOW_MODE_HEADER = "SHADOW_PAPER_ONLY"
READONLY_BANNER_TEMPLATE = (
    "READ-ONLY SHADOW PAPER MODE (${bankroll} VIRTUAL) — "
    "NO PRIVATE KEYS, NO WALLET, NO LIVE ORDERS (Phase 3 not approved)"
)

_SHADOW_DDL = """
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;
PRAGMA foreign_keys=ON;

CREATE TABLE IF NOT EXISTS runs (
    run_id TEXT PRIMARY KEY,
    mode_header TEXT NOT NULL,
    git_commit TEXT NOT NULL,
    config_hash TEXT NOT NULL,
    strategy_name TEXT NOT NULL,
    initial_bankroll_usd REAL NOT NULL,
    config_json TEXT NOT NULL,
    started_utc TEXT NOT NULL,
    stopped_utc TEXT,
    status TEXT NOT NULL,
    final_equity_usd REAL,
    summary_json TEXT
);

CREATE TABLE IF NOT EXISTS shadow_decisions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    mode_header TEXT NOT NULL,
    market_slug TEXT NOT NULL,
    condition_id TEXT NOT NULL,
    asset TEXT NOT NULL,
    timeframe TEXT NOT NULL,
    decision_ts_ns INTEGER NOT NULL,
    window_end_ts_ns INTEGER NOT NULL,
    decision TEXT NOT NULL,
    status TEXT NOT NULL,
    skip_reason TEXT,
    side TEXT,
    outcome TEXT,
    order_type TEXT,
    model_prob REAL,
    market_price REAL,
    theoretical_mid REAL,
    decision_limit_price REAL,
    arrival_best_bid REAL,
    arrival_best_ask REAL,
    raw_edge REAL,
    shrunk_prob REAL,
    sized_usd REAL,
    filled_shares REAL,
    filled_usd REAL,
    avg_fill_price REAL,
    realized_slippage_vs_mid REAL,
    fee_usd REAL,
    latency_cost_usd REAL,
    realized_outcome TEXT,
    pnl_usd REAL,
    settled_ts_ns INTEGER,
    git_commit TEXT NOT NULL,
    config_hash TEXT NOT NULL,
    features_json TEXT NOT NULL,
    created_utc TEXT NOT NULL,
    UNIQUE(run_id, market_slug),
    FOREIGN KEY(run_id) REFERENCES runs(run_id)
);

CREATE INDEX IF NOT EXISTS idx_shadow_decisions_run ON shadow_decisions(run_id, status);

CREATE TABLE IF NOT EXISTS shadow_equity_snapshots (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    mode_header TEXT NOT NULL,
    ts_ns INTEGER NOT NULL,
    ts_utc TEXT NOT NULL,
    equity_usd REAL NOT NULL,
    peak_equity_usd REAL NOT NULL,
    daily_pnl_usd REAL NOT NULL,
    current_day TEXT NOT NULL,
    open_exposure_usd REAL NOT NULL,
    drawdown_pct REAL NOT NULL,
    losing_streak INTEGER NOT NULL,
    cooldown_remaining INTEGER NOT NULL,
    total_trades INTEGER NOT NULL,
    settled_trades INTEGER NOT NULL,
    realized_pnl_usd REAL NOT NULL,
    total_fees_usd REAL NOT NULL,
    lockout_count INTEGER NOT NULL,
    git_commit TEXT NOT NULL,
    config_hash TEXT NOT NULL,
    FOREIGN KEY(run_id) REFERENCES runs(run_id)
);

CREATE INDEX IF NOT EXISTS idx_shadow_equity_run_ts ON shadow_equity_snapshots(run_id, ts_ns);
"""


def build_readonly_banner(bankroll_usd: float = 25.0) -> str:
    """Return the mandatory read-only shadow paper banner string."""
    return READONLY_BANNER_TEMPLATE.format(bankroll=f"{float(bankroll_usd):g}")


def _assert_not_live_recorder_path(path: Path) -> None:
    """Refuse writing shadow outputs into data/raw or data/metadata.sqlite."""
    norm_parts = [p.lower() for p in path.parts]
    if "metadata.sqlite" in norm_parts:
        raise ValueError(f"Refusing to write shadow data to recorder DB: {path}")
    for i in range(len(norm_parts) - 1):
        if norm_parts[i] == "data" and norm_parts[i + 1] == "raw":
            raise ValueError(f"Refusing to write shadow data under data/raw: {path}")
    if norm_parts == ["data"] or (len(norm_parts) >= 2 and norm_parts[-2] == "data"):
        raise ValueError(f"Refusing to write shadow data inside data/: {path}")


def _parse_iso_ns(val: str | None) -> int | None:
    if not val:
        return None
    s = val.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        d = dt.datetime.fromisoformat(s)
    except ValueError:
        return None
    d_utc = d.astimezone(dt.UTC) if d.tzinfo else d.replace(tzinfo=dt.UTC)
    epoch = dt.datetime(1970, 1, 1, tzinfo=dt.UTC)
    delta = d_utc - epoch
    return (
        delta.days * 86_400_000_000_000
        + delta.seconds * 1_000_000_000
        + delta.microseconds * 1_000
    )


def _ns_to_iso(ts_ns: int) -> str:
    sec, rem_ns = divmod(int(ts_ns), 1_000_000_000)
    base = dt.datetime.fromtimestamp(sec, tz=dt.UTC)
    if rem_ns:
        base = base + dt.timedelta(microseconds=rem_ns // 1_000)
    return base.strftime("%Y-%m-%dT%H:%M:%SZ")


class ShadowPaperConfig(BaseModel):
    """Immutable configuration for the read-only virtual-bankroll shadow paper dry-run."""

    model_config = ConfigDict(frozen=True)

    mode_header: Literal["SHADOW_PAPER_ONLY"] = "SHADOW_PAPER_ONLY"
    initial_bankroll_usd: float = Field(default=25.0, gt=0.0)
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
    max_bet_usd: float = Field(default=2.50, gt=0.0)
    max_window_usd: float | None = None
    max_asset_usd: float | None = None
    max_total_exposure_usd: float | None = None
    btc_eth_corr_cap_usd: float | None = None
    max_daily_loss_pct: float = Field(default=0.20, gt=0.0, le=1.0)
    max_drawdown_pct: float = Field(default=0.25, gt=0.0, le=1.0)
    max_spread: float = Field(default=0.05, gt=0.0, le=1.0)
    min_top_depth_usd: float = Field(default=10.0, ge=0.0)
    stale_data_lockout_s: float = Field(default=10.0, gt=0.0)
    max_kelly_fraction: float = Field(default=0.25, gt=0.0, le=0.25)
    uncertainty_shrink: float = Field(default=0.5, gt=0.0, le=1.0)
    losing_streak_limit: int = Field(default=5, ge=1)
    cooldown_windows: int = Field(default=2, ge=0)
    max_cross_source_diff_bps: float = Field(default=50.0, gt=0.0)
    fee_multiplier: float = Field(default=1.0, ge=0.0)
    slippage_multiplier: float = Field(default=1.0, ge=0.0)
    default_rtt_ms: float = Field(default=70.0, ge=0.0)
    gamma_base_url: str = "https://gamma-api.polymarket.com"
    clob_base_url: str = "https://clob.polymarket.com"
    clob_ws_url: str = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
    binance_rest_base_url: str = "https://api.binance.com"
    binance_ws_base_url: str = "wss://stream.binance.com:9443"
    binance_symbol: str = "BTCUSDT"
    discovery_poll_seconds: float = Field(default=15.0, gt=0.0)
    resolution_poll_seconds: float = Field(default=20.0, gt=0.0)
    fee_refresh_seconds: float = Field(default=300.0, gt=0.0)
    rtt_probe_interval_seconds: float = Field(default=60.0, gt=0.0)
    snapshot_emit_interval_seconds: float = Field(default=2.0, gt=0.0)
    ws_heartbeat_timeout_seconds: float = Field(default=20.0, gt=0.0)
    book_resync_interval_seconds: float = Field(default=120.0, gt=0.0)
    rest_timeout_seconds: float = Field(default=10.0, gt=0.0)
    engine_tick_seconds: float = Field(default=0.5, gt=0.0)
    db_path: Path = Path("research_out/shadow_paper.sqlite")
    report_path: Path = Path("research_out/shadow_report.json")

    @field_validator("price_band")
    @classmethod
    def _validate_price_band(cls, val: tuple[float, float]) -> tuple[float, float]:
        lo, hi = float(val[0]), float(val[1])
        if not (0.0 < lo < hi < 1.0):
            raise ValueError(f"price_band must satisfy 0 < min < max < 1, got {val}")
        return (lo, hi)

    @field_validator("timeframes")
    @classmethod
    def _validate_timeframes(cls, vals: list[str]) -> list[str]:
        if not vals:
            raise ValueError("timeframes must not be empty")
        cleaned: list[str] = []
        for tf in vals:
            norm = tf.strip().lower()
            timeframe_to_seconds(norm)
            if norm not in cleaned:
                cleaned.append(norm)
        return cleaned

    @field_validator("db_path", "report_path")
    @classmethod
    def _validate_safe_output_path(cls, path: Path) -> Path:
        _assert_not_live_recorder_path(path)
        return path

    @model_validator(mode="after")
    def _validate_public_endpoints(self) -> ShadowPaperConfig:
        for url in (
            self.gamma_base_url,
            self.clob_base_url,
            self.clob_ws_url,
            self.binance_rest_base_url,
            self.binance_ws_base_url,
        ):
            lower = url.lower()
            if not lower.startswith(("https://", "http://", "wss://", "ws://")):
                raise ValueError(f"Invalid public feed URL: {url}")
        return self

    def to_risk_config(self) -> RiskConfig:
        """Build a RiskConfig scaled strictly to this virtual bankroll & limits."""
        win_cap = self.max_window_usd if self.max_window_usd is not None else self.max_bet_usd
        asset_cap = (
            self.max_asset_usd
            if self.max_asset_usd is not None
            else max(self.max_bet_usd * 2.0, round(self.initial_bankroll_usd * 0.40, 2))
        )
        total_cap = (
            self.max_total_exposure_usd
            if self.max_total_exposure_usd is not None
            else max(self.max_bet_usd * 2.0, round(self.initial_bankroll_usd * 0.50, 2))
        )
        corr_cap = (
            self.btc_eth_corr_cap_usd
            if self.btc_eth_corr_cap_usd is not None
            else total_cap
        )
        return RiskConfig(
            bankroll_usd=self.initial_bankroll_usd,
            max_kelly_fraction=min(0.25, self.max_kelly_fraction),
            uncertainty_shrink=self.uncertainty_shrink,
            max_bet_usd=self.max_bet_usd,
            max_asset_usd=asset_cap,
            max_window_usd=win_cap,
            max_total_exposure_usd=total_cap,
            btc_eth_corr_cap_usd=corr_cap,
            min_net_edge=self.min_net_edge_pp,
            min_top_depth_usd=self.min_top_depth_usd,
            max_spread=self.max_spread,
            daily_loss_limit_usd=round(self.initial_bankroll_usd * self.max_daily_loss_pct, 4),
            max_drawdown_pct=self.max_drawdown_pct,
            losing_streak_limit=self.losing_streak_limit,
            cooldown_windows=self.cooldown_windows,
            max_data_age_s=self.stale_data_lockout_s,
            max_cross_source_diff_bps=self.max_cross_source_diff_bps,
            min_price=self.price_band[0],
            max_price=self.price_band[1],
        )


@dataclass(slots=True)
class ShadowMarket:
    """In-memory metadata for an active or recently expired Polymarket window."""

    slug: str
    condition_id: str
    asset: str
    timeframe: str
    start_ts_ns: int
    end_ts_ns: int
    price_to_beat: float | None
    up_token_id: str
    down_token_id: str
    tick_size: float = 0.01
    min_order_size: float = 5.0
    fees_enabled: bool = True
    fee_type: str = "crypto_btc_5m_15m_fees"
    fee_schedule: FeeSchedule = field(default_factory=lambda: DEFAULT_FEE_SCHEDULE)
    closed: bool = False
    winning_outcome: str | None = None
    resolved_ts_ns: int | None = None
    final_price: float | None = None


class PassiveObserverStrategy(Strategy):
    """Read-only observer strategy logging live context without taking virtual risk."""

    name = "passive_observer"
    version = "1.0"

    def on_decision(self, ctx: DecisionContext) -> OrderIntent | None:
        return None


def build_shadow_strategy(cfg: ShadowPaperConfig) -> Strategy:
    """Instantiate the shared Strategy implementation selected by config."""
    if cfg.strategy_name == "naive_phi":
        return FairValueTakerStrategy(
            name="shadow_naive_phi",
            twap_correction=False,
            min_edge=cfg.min_net_edge_pp,
        )
    if cfg.strategy_name == "naive_phi_twap":
        return FairValueTakerStrategy(
            name="shadow_naive_phi_twap",
            twap_correction=True,
            min_edge=cfg.min_net_edge_pp,
        )
    if cfg.strategy_name == "buy_favorite":
        return BuyFavoriteStrategy()
    if cfg.strategy_name == "passive_observer":
        return PassiveObserverStrategy()
    if cfg.strategy_name == "passive_maker":
        return PassiveMakerStrategy(
            name="shadow_passive_maker",
            quote_offset_ticks=0,
            min_edge=cfg.min_net_edge_pp,
            requested_usd=cfg.max_bet_usd,
        )
    raise ValueError(f"Unsupported strategy_name: {cfg.strategy_name}")


class PaperEnvironmentAdapter(EnvironmentAdapter):
    """Read-only simulated execution adapter using live/streamed OrderBookView + RTT delay."""

    mode = "shadow_paper"

    def __init__(
        self,
        *,
        book_getter: Callable[[str, str], OrderBookView | None],
        trades_getter: Callable[[str, str], list[dict[str, Any]]] | None = None,
        fee_multiplier: float = 1.0,
        slippage_multiplier: float = 1.0,
        queue_mode: str = "base",
        include_rebate: bool = False,
        rtt_ms_getter: Callable[[], float] | None = None,
        clock_ns_fn: Callable[[], int] = time.time_ns,
    ) -> None:
        self._book_getter = book_getter
        self._trades_getter = trades_getter
        self._fee_mult = float(fee_multiplier)
        self._slip_mult = float(slippage_multiplier)
        self._queue_mode = queue_mode
        self._include_rebate = include_rebate
        self._rtt_ms_getter = rtt_ms_getter
        self._clock_ns_fn = clock_ns_fn

    def execute(self, intent: OrderIntent, sized_usd: float, ctx: DecisionContext) -> dict[str, Any]:
        """Simulate fill strictly against live/arrival book without sending any real order."""
        exec_ts_ns = int(self._clock_ns_fn())
        arrival_book = self._book_getter(ctx.market_slug, intent.outcome)
        if arrival_book is None:
            arrival_book = ctx.up_book if intent.outcome == "Up" else ctx.down_book

        if not arrival_book.synced:
            return {
                "fill": FillResult(False, False, 0.0, 0.0, 0.0, 0.0, 0.0, "unsynced_at_arrival"),
                "exec_ts_ns": exec_ts_ns,
                "arrival_best_bid": arrival_book.best_bid,
                "arrival_best_ask": arrival_book.best_ask,
                "arrival_mid": arrival_book.mid_price,
                "realized_slippage_vs_mid": 0.0,
                "latency_cost_usd": 0.0,
                "mode": self.mode,
                "mode_header": SHADOW_MODE_HEADER,
            }

        if intent.order_type.upper() == "MAKER":
            if (
                intent.side.upper() == "BUY"
                and arrival_book.best_ask is not None
                and intent.limit_price >= arrival_book.best_ask - 1e-12
            ) or (
                intent.side.upper() == "SELL"
                and arrival_book.best_bid is not None
                and intent.limit_price <= arrival_book.best_bid + 1e-12
            ):
                return {
                    "fill": FillResult(
                        False, False, 0.0, 0.0, 0.0, 0.0, 0.0, "maker_would_cross_spread"
                    ),
                    "exec_ts_ns": exec_ts_ns,
                    "arrival_best_bid": arrival_book.best_bid,
                    "arrival_best_ask": arrival_book.best_ask,
                    "arrival_mid": arrival_book.mid_price,
                    "realized_slippage_vs_mid": 0.0,
                    "latency_cost_usd": 0.0,
                    "mode": self.mode,
                    "mode_header": SHADOW_MODE_HEADER,
                }
            same_side = arrival_book.bids if intent.side.upper() == "BUY" else arrival_book.asks
            depth_ahead = sum(sz for px, sz in same_side if abs(px - intent.limit_price) <= 1e-9)
            size_shares = sized_usd / max(0.001, intent.limit_price)
            future_trades = (
                self._trades_getter(ctx.market_slug, intent.outcome)
                if self._trades_getter is not None
                else []
            )
            fill = simulate_maker_fill(
                side=intent.side,
                limit_price=intent.limit_price,
                size_shares=size_shares,
                resting_depth_ahead=depth_ahead,
                future_trades=future_trades,
                entry_ts_ns=exec_ts_ns,
                expiry_ts_ns=ctx.window_end_ts_ns,
                fee_schedule=ctx.fee_schedule,
                queue_mode=self._queue_mode,
                include_rebate=self._include_rebate,
            )
            lat_cost = 0.0
        else:
            fill = walk_book_taker(
                book=arrival_book,
                side=intent.side,
                size_usd=sized_usd,
                tick_size=ctx.tick_size,
                min_order_size=ctx.min_order_size,
                fee_schedule=ctx.fee_schedule,
                fee_multiplier=self._fee_mult,
                slippage_multiplier=self._slip_mult,
            )
            if not fill.filled:
                lat_cost = 0.0
            elif intent.side.upper() == "BUY":
                ba = arrival_book.best_ask
                lat_cost = (
                    max(0.0, (float(ba) - intent.limit_price) * fill.filled_shares)
                    if ba is not None
                    else 0.0
                )
            else:
                bb = arrival_book.best_bid
                lat_cost = (
                    max(0.0, (intent.limit_price - float(bb)) * fill.filled_shares)
                    if bb is not None
                    else 0.0
                )

        slip_vs_mid = 0.0
        if fill.filled:
            if intent.side.upper() == "BUY":
                slip_vs_mid = fill.avg_fill_price - intent.market_price
            else:
                slip_vs_mid = intent.market_price - fill.avg_fill_price

        return {
            "fill": fill,
            "exec_ts_ns": exec_ts_ns,
            "arrival_best_bid": arrival_book.best_bid,
            "arrival_best_ask": arrival_book.best_ask,
            "arrival_mid": arrival_book.mid_price,
            "realized_slippage_vs_mid": slip_vs_mid,
            "latency_cost_usd": lat_cost,
            "mode": self.mode,
            "mode_header": SHADOW_MODE_HEADER,
        }

    async def execute_with_rtt(
        self,
        intent: OrderIntent,
        sized_usd: float,
        ctx: DecisionContext,
        *,
        rtt_ms: float | None = None,
        sleep_fn: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> dict[str, Any]:
        """Inject simulated network RTT before sampling the arrival order book."""
        eff_rtt = (
            float(rtt_ms)
            if rtt_ms is not None
            else (self._rtt_ms_getter() if self._rtt_ms_getter is not None else 0.0)
        )
        if eff_rtt > 0.0:
            await sleep_fn(eff_rtt / 1000.0)
        return self.execute(intent, sized_usd, ctx)


class ShadowPaperStore:
    """Crash-safe SQLite WAL store exclusively for shadow paper state & metrics."""

    def __init__(self, db_path: Path = Path("research_out/shadow_paper.sqlite")) -> None:
        _assert_not_live_recorder_path(db_path)
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(str(self.db_path))
        self._conn.row_factory = sqlite3.Row
        self._conn.executescript(_SHADOW_DDL)
        self._conn.commit()

    def close(self) -> None:
        self._conn.close()

    def start_run(
        self,
        *,
        run_id: str,
        git_commit: str,
        config_hash: str,
        config: ShadowPaperConfig,
    ) -> None:
        now_utc = dt.datetime.now(dt.UTC).isoformat()
        self._conn.execute(
            """
            INSERT OR IGNORE INTO runs (
                run_id, mode_header, git_commit, config_hash, strategy_name,
                initial_bankroll_usd, config_json, started_utc, stopped_utc, status,
                final_equity_usd, summary_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULL, 'running', ?, NULL)
            """,
            (
                run_id,
                SHADOW_MODE_HEADER,
                git_commit,
                config_hash,
                config.strategy_name,
                config.initial_bankroll_usd,
                config.model_dump_json(),
                now_utc,
                config.initial_bankroll_usd,
            ),
        )
        self._conn.commit()

    def finish_run(
        self,
        *,
        run_id: str,
        status: str,
        final_equity_usd: float,
        summary: dict[str, Any],
    ) -> None:
        now_utc = dt.datetime.now(dt.UTC).isoformat()
        self._conn.execute(
            """
            UPDATE runs
            SET stopped_utc = ?, status = ?, final_equity_usd = ?, summary_json = ?
            WHERE run_id = ?
            """,
            (now_utc, status, final_equity_usd, json.dumps(summary, default=str), run_id),
        )
        self._conn.commit()

    def record_decision(self, row: dict[str, Any]) -> None:
        now_utc = dt.datetime.now(dt.UTC).isoformat()
        self._conn.execute(
            """
            INSERT OR IGNORE INTO shadow_decisions (
                run_id, mode_header, market_slug, condition_id, asset, timeframe,
                decision_ts_ns, window_end_ts_ns, decision, status, skip_reason,
                side, outcome, order_type, model_prob, market_price, theoretical_mid,
                decision_limit_price, arrival_best_bid, arrival_best_ask, raw_edge,
                shrunk_prob, sized_usd, filled_shares, filled_usd, avg_fill_price,
                realized_slippage_vs_mid, fee_usd, latency_cost_usd, realized_outcome,
                pnl_usd, settled_ts_ns, git_commit, config_hash, features_json, created_utc
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                row["run_id"],
                SHADOW_MODE_HEADER,
                row["market_slug"],
                row["condition_id"],
                row["asset"],
                row["timeframe"],
                int(row["decision_ts_ns"]),
                int(row["window_end_ts_ns"]),
                row["decision"],
                row["status"],
                row.get("skip_reason"),
                row.get("side"),
                row.get("outcome"),
                row.get("order_type"),
                row.get("model_prob"),
                row.get("market_price"),
                row.get("theoretical_mid"),
                row.get("decision_limit_price"),
                row.get("arrival_best_bid"),
                row.get("arrival_best_ask"),
                row.get("raw_edge"),
                row.get("shrunk_prob"),
                row.get("sized_usd"),
                row.get("filled_shares"),
                row.get("filled_usd"),
                row.get("avg_fill_price"),
                row.get("realized_slippage_vs_mid"),
                row.get("fee_usd"),
                row.get("latency_cost_usd"),
                row.get("realized_outcome"),
                row.get("pnl_usd"),
                row.get("settled_ts_ns"),
                row["git_commit"],
                row["config_hash"],
                json.dumps(row.get("features", {}), default=str),
                now_utc,
            ),
        )
        self._conn.commit()

    def settle_decision(
        self,
        *,
        run_id: str,
        market_slug: str,
        winning_outcome: str,
        pnl_usd: float | None,
        settled_ts_ns: int,
        new_status: str = "SETTLED",
    ) -> None:
        self._conn.execute(
            """
            UPDATE shadow_decisions
            SET realized_outcome = ?, pnl_usd = COALESCE(?, pnl_usd),
                settled_ts_ns = ?, status = ?
            WHERE run_id = ? AND market_slug = ?
            """,
            (winning_outcome, pnl_usd, settled_ts_ns, new_status, run_id, market_slug),
        )
        self._conn.commit()

    def record_equity_snapshot(self, snap: dict[str, Any]) -> None:
        self._conn.execute(
            """
            INSERT INTO shadow_equity_snapshots (
                run_id, mode_header, ts_ns, ts_utc, equity_usd, peak_equity_usd,
                daily_pnl_usd, current_day, open_exposure_usd, drawdown_pct,
                losing_streak, cooldown_remaining, total_trades, settled_trades,
                realized_pnl_usd, total_fees_usd, lockout_count, git_commit, config_hash
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                snap["run_id"],
                SHADOW_MODE_HEADER,
                int(snap["ts_ns"]),
                snap["ts_utc"],
                float(snap["equity_usd"]),
                float(snap["peak_equity_usd"]),
                float(snap["daily_pnl_usd"]),
                snap["current_day"],
                float(snap["open_exposure_usd"]),
                float(snap["drawdown_pct"]),
                int(snap["losing_streak"]),
                int(snap["cooldown_remaining"]),
                int(snap["total_trades"]),
                int(snap["settled_trades"]),
                float(snap["realized_pnl_usd"]),
                float(snap["total_fees_usd"]),
                int(snap["lockout_count"]),
                snap["git_commit"],
                snap["config_hash"],
            ),
        )
        self._conn.commit()

    def load_run_row(self, run_id: str) -> dict[str, Any] | None:
        row = self._conn.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
        return dict(row) if row is not None else None

    def load_decisions(self, run_id: str) -> list[dict[str, Any]]:
        rows = self._conn.execute(
            "SELECT * FROM shadow_decisions WHERE run_id = ? ORDER BY decision_ts_ns ASC, id ASC",
            (run_id,),
        ).fetchall()
        return [dict(r) for r in rows]

    def load_latest_equity_snapshot(self, run_id: str) -> dict[str, Any] | None:
        row = self._conn.execute(
            "SELECT * FROM shadow_equity_snapshots WHERE run_id = ? ORDER BY id DESC LIMIT 1",
            (run_id,),
        ).fetchone()
        return dict(row) if row is not None else None

    def load_equity_snapshots(self, run_id: str) -> list[dict[str, Any]]:
        rows = self._conn.execute(
            "SELECT * FROM shadow_equity_snapshots WHERE run_id = ? ORDER BY id ASC",
            (run_id,),
        ).fetchall()
        return [dict(r) for r in rows]


def inspect_shadow_db(db_path: Path, run_id: str | None = None) -> dict[str, Any]:
    """Read-only status inspector for shadow_paper.sqlite."""
    if not db_path.exists():
        return {"exists": False, "db_path": str(db_path)}
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        if run_id is not None:
            run_row = conn.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
        else:
            run_row = conn.execute("SELECT * FROM runs ORDER BY started_utc DESC LIMIT 1").fetchone()
        if run_row is None:
            return {"exists": True, "db_path": str(db_path), "run": None}
        rid = str(run_row["run_id"])
        latest_eq = conn.execute(
            "SELECT * FROM shadow_equity_snapshots WHERE run_id = ? ORDER BY id DESC LIMIT 1",
            (rid,),
        ).fetchone()
        dec_counts = {
            r["status"]: int(r["cnt"])
            for r in conn.execute(
                "SELECT status, COUNT(*) AS cnt FROM shadow_decisions WHERE run_id = ? GROUP BY status",
                (rid,),
            ).fetchall()
        }
        return {
            "exists": True,
            "db_path": str(db_path),
            "mode_header": run_row["mode_header"],
            "run": dict(run_row),
            "latest_equity": dict(latest_eq) if latest_eq is not None else None,
            "decision_status_counts": dec_counts,
        }
    finally:
        conn.close()


class ShadowFeedSource(ABC):
    """Abstract market feed interface allowing live public streams, replay, or mock injection."""

    @abstractmethod
    async def start(self) -> None:
        """Start background feed tasks or preload synthetic/replay data."""

    @abstractmethod
    async def stop(self) -> None:
        """Gracefully stop background tasks."""

    @abstractmethod
    def current_ts_ns(self) -> int:
        """Current event or wall clock timestamp in nanoseconds."""

    @abstractmethod
    def get_active_markets(self) -> list[ShadowMarket]:
        """Return currently known active/upcoming markets."""

    @abstractmethod
    def get_resolved_outcomes(self) -> dict[str, tuple[str, int | None, float | None]]:
        """Return slug -> (winning_outcome, resolved_ts_ns, final_price)."""

    @abstractmethod
    def get_spot_rows_asof(self, max_ts_ns: int, limit: int = 120) -> list[dict[str, Any]]:
        """Return latest spot snapshot rows with recv_ts_ns <= max_ts_ns."""

    @abstractmethod
    def get_binance_trades_window(self, start_ts_ns: int, end_ts_ns: int) -> list[dict[str, Any]]:
        """Return Binance spot trades in [start_ts_ns, end_ts_ns]."""

    @abstractmethod
    def get_poly_book_view(self, slug: str, outcome: str) -> OrderBookView:
        """Return latest OrderBookView for (slug, outcome)."""

    @abstractmethod
    def get_poly_book_snapshot_row(self, slug: str, outcome: str) -> dict[str, Any] | None:
        """Return snapshot-shaped dict for extract_pit_features_asof ob_imbalance."""

    @abstractmethod
    def get_poly_trades_window(self, slug: str, start_ts_ns: int, end_ts_ns: int) -> list[dict[str, Any]]:
        """Return Polymarket trades for `slug` in [start_ts_ns, end_ts_ns]."""

    @abstractmethod
    def get_fee_schedule_asof(self, slug: str, ts_ns: int) -> FeeSchedule:
        """Return live or as-of FeeSchedule for `slug`."""

    @abstractmethod
    def get_rtt_p50_ms(self) -> float:
        """Return measured or configured Polymarket CLOB RTT p50 in ms."""

    @abstractmethod
    def get_health_stats(self) -> dict[str, Any]:
        """Return feed connection, reconnect, and probe telemetry."""


def _build_live_fee_schedule(
    parsed_market: dict[str, Any],
    clob_base_fee: float | None,
    captured_ts_ns: int,
) -> FeeSchedule:
    fees_enabled = bool(parsed_market.get("fees_enabled", True))
    raw_fs = parsed_market.get("fee_schedule_json")
    fs_dict: dict[str, Any] = {}
    if isinstance(raw_fs, str) and raw_fs.strip():
        try:
            loaded = json.loads(raw_fs)
            if isinstance(loaded, dict):
                fs_dict = loaded
        except (json.JSONDecodeError, TypeError, ValueError):
            fs_dict = {}

    if not fees_enabled:
        return FeeSchedule(
            captured_ts_ns=captured_ts_ns,
            fee_type=str(parsed_market.get("fee_type") or "fees_disabled"),
            rate=0.0,
            exponent=1.0,
            taker_only=True,
            rebate_rate=0.0,
            clob_base_fee=clob_base_fee,
            fees_enabled=False,
        )

    rate = float(fs_dict.get("rate", DEFAULT_FEE_SCHEDULE.rate))
    exponent = float(fs_dict.get("exponent", DEFAULT_FEE_SCHEDULE.exponent))
    taker_only = bool(fs_dict.get("takerOnly", DEFAULT_FEE_SCHEDULE.taker_only))
    rebate_rate = float(fs_dict.get("rebateRate", DEFAULT_FEE_SCHEDULE.rebate_rate))
    return FeeSchedule(
        captured_ts_ns=captured_ts_ns,
        fee_type=str(parsed_market.get("fee_type") or DEFAULT_FEE_SCHEDULE.fee_type),
        rate=rate,
        exponent=exponent,
        taker_only=taker_only,
        rebate_rate=rebate_rate,
        clob_base_fee=clob_base_fee,
        fees_enabled=True,
    )


class PublicLiveFeedSource(ShadowFeedSource):
    """Read-only live public feed source (Gamma + CLOB public REST/WS + Binance public spot)."""

    def __init__(self, config: ShadowPaperConfig) -> None:
        self._cfg = config
        self._stop_event = asyncio.Event()
        self._tokens_changed_event = asyncio.Event()
        self._session: aiohttp.ClientSession | None = None
        self._tasks: list[asyncio.Task[None]] = []

        self._markets: dict[str, ShadowMarket] = {}
        self._token_to_meta: dict[str, tuple[str, str]] = {}  # asset_id -> (slug, outcome)
        self._poly_books: dict[str, PolymarketBook] = {}
        self._poly_book_recv_ns: dict[str, int] = {}
        self._poly_trades: dict[str, deque[dict[str, Any]]] = {}

        self._binance_book = BinanceOrderBook(config.binance_symbol)
        self._spot_rows: deque[dict[str, Any]] = deque(maxlen=600)
        self._binance_trades: deque[dict[str, Any]] = deque(maxlen=6000)
        self._rtts_ms: deque[float] = deque(maxlen=120)

        self.clob_stats = FeedStats(feed="polymarket_clob")
        self.binance_stats = FeedStats(feed="binance_spot")
        self.clob_reconnects = 0
        self.binance_reconnects = 0
        self._last_fee_refresh: dict[str, float] = {}
        self._last_res_poll: dict[str, float] = {}
        self._binance_resync_running = False
        self._ws_clob: aiohttp.ClientWebSocketResponse | None = None
        self._ws_subscribed_ids: set[str] = set()

    def current_ts_ns(self) -> int:
        return time.time_ns()

    def get_active_markets(self) -> list[ShadowMarket]:
        return list(self._markets.values())

    def get_resolved_outcomes(self) -> dict[str, tuple[str, int | None, float | None]]:
        return {
            slug: (m.winning_outcome, m.resolved_ts_ns, m.final_price)
            for slug, m in self._markets.items()
            if m.winning_outcome is not None
        }

    def get_spot_rows_asof(self, max_ts_ns: int, limit: int = 120) -> list[dict[str, Any]]:
        rows = [r for r in self._spot_rows if int(r["recv_ts_ns"]) <= max_ts_ns]
        return rows[-limit:] if limit > 0 else rows

    def get_binance_trades_window(self, start_ts_ns: int, end_ts_ns: int) -> list[dict[str, Any]]:
        return [
            r
            for r in self._binance_trades
            if start_ts_ns <= int(r["recv_ts_ns"]) <= end_ts_ns
        ]

    def get_poly_book_view(self, slug: str, outcome: str) -> OrderBookView:
        mkt = self._markets.get(slug)
        if mkt is None:
            return OrderBookView(bids=(), asks=(), recv_ts_ns=0, synced=False)
        aid = mkt.up_token_id if outcome == "Up" else mkt.down_token_id
        pb = self._poly_books.get(aid)
        if pb is None or not pb.synced:
            return OrderBookView(bids=(), asks=(), recv_ts_ns=0, synced=False)
        top_bids, top_asks = pb.book.top_n(None)
        bids_t = tuple((float(x["price"]), float(x["size"])) for x in top_bids)
        asks_t = tuple((float(x["price"]), float(x["size"])) for x in top_asks)
        recv_ns = self._poly_book_recv_ns.get(aid, 0)
        synced = bool(bids_t and asks_t and bids_t[0][0] < asks_t[0][0])
        return OrderBookView(bids=bids_t, asks=asks_t, recv_ts_ns=recv_ns, synced=synced)

    def get_poly_book_snapshot_row(self, slug: str, outcome: str) -> dict[str, Any] | None:
        mkt = self._markets.get(slug)
        if mkt is None:
            return None
        aid = mkt.up_token_id if outcome == "Up" else mkt.down_token_id
        pb = self._poly_books.get(aid)
        if pb is None or not pb.synced:
            return None
        bids, asks = pb.book.top_n(10)
        return {
            "recv_ts_ns": self._poly_book_recv_ns.get(aid, 0),
            "bids": bids,
            "asks": asks,
            "best_bid": pb.book.best_bid(),
            "best_ask": pb.book.best_ask(),
        }

    def get_poly_trades_window(self, slug: str, start_ts_ns: int, end_ts_ns: int) -> list[dict[str, Any]]:
        buf = self._poly_trades.get(slug)
        if not buf:
            return []
        return [r for r in buf if start_ts_ns <= int(r["recv_ts_ns"]) <= end_ts_ns]

    def get_fee_schedule_asof(self, slug: str, ts_ns: int) -> FeeSchedule:
        mkt = self._markets.get(slug)
        if mkt is not None:
            return mkt.fee_schedule
        return DEFAULT_FEE_SCHEDULE

    def get_rtt_p50_ms(self) -> float:
        if not self._rtts_ms:
            return float(self._cfg.default_rtt_ms)
        ordered = sorted(self._rtts_ms)
        return float(ordered[len(ordered) // 2])

    def get_health_stats(self) -> dict[str, Any]:
        return {
            "clob_connected": self.clob_stats.connected,
            "clob_reconnects": self.clob_reconnects,
            "clob_messages": self.clob_stats.total_messages,
            "clob_gaps": self.clob_stats.gap_count,
            "binance_connected": self.binance_stats.connected,
            "binance_reconnects": self.binance_reconnects,
            "binance_messages": self.binance_stats.total_messages,
            "binance_gaps": self.binance_stats.gap_count,
            "rtt_p50_ms": round(self.get_rtt_p50_ms(), 2),
            "n_rtt_probes": len(self._rtts_ms),
        }

    async def start(self) -> None:
        connector = aiohttp.TCPConnector(limit=16)
        headers = {"User-Agent": "plopp-readonly-shadow-paper/0.1"}
        self._session = aiohttp.ClientSession(connector=connector, headers=headers)
        await self._discover_once()
        await self._probe_rtt_once()
        self._tasks = [
            asyncio.create_task(self._discovery_loop(), name="shadow-discovery"),
            asyncio.create_task(self._clob_ws_loop(), name="shadow-clob-ws"),
            asyncio.create_task(self._clob_resync_loop(), name="shadow-clob-resync"),
            asyncio.create_task(self._binance_ws_loop(), name="shadow-binance-ws"),
            asyncio.create_task(self._binance_snapshot_loop(), name="shadow-binance-snap"),
            asyncio.create_task(self._rtt_probe_loop(), name="shadow-rtt-probe"),
        ]

    async def stop(self) -> None:
        self._stop_event.set()
        self._tokens_changed_event.set()
        for t in self._tasks:
            t.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        if self._session is not None:
            await self._session.close()
            self._session = None

    async def _get_json(self, url: str, params: dict[str, Any] | None = None) -> Any | None:
        if self._session is None:
            return None
        try:
            async with self._session.get(
                url,
                params=params,
                timeout=aiohttp.ClientTimeout(total=self._cfg.rest_timeout_seconds),
            ) as resp:
                if resp.status != 200:
                    return None
                return await resp.json()
        except (aiohttp.ClientError, OSError, TimeoutError, ValueError, TypeError):
            return None

    async def _fetch_clob_fee_and_tick(self, token_id: str) -> tuple[float | None, float | None]:
        clob = self._cfg.clob_base_url.rstrip("/")
        fee_data = await self._get_json(f"{clob}/fee-rate", params={"token_id": token_id})
        base_fee = (
            float(fee_data["base_fee"])
            if isinstance(fee_data, dict) and fee_data.get("base_fee") is not None
            else None
        )
        tick_data = await self._get_json(f"{clob}/tick-size", params={"token_id": token_id})
        tick_sz = (
            float(tick_data["minimum_tick_size"])
            if isinstance(tick_data, dict) and tick_data.get("minimum_tick_size") is not None
            else None
        )
        return base_fee, tick_sz

    async def _resync_poly_book_rest(self, asset_id: str) -> None:
        clob = self._cfg.clob_base_url.rstrip("/")
        payload = await self._get_json(f"{clob}/book", params={"token_id": asset_id})
        if not isinstance(payload, dict):
            return
        bids = [(float(x["price"]), float(x["size"])) for x in payload.get("bids", [])]
        asks = [(float(x["price"]), float(x["size"])) for x in payload.get("asks", [])]
        ex_ts = int(payload["timestamp"]) if payload.get("timestamp") not in (None, "") else None
        pbook = self._poly_books.setdefault(asset_id, PolymarketBook(asset_id))
        pbook.apply_book_snapshot(
            bids=bids,
            asks=asks,
            book_hash=payload.get("hash"),
            exchange_ts_ms=ex_ts,
        )
        self._poly_book_recv_ns[asset_id] = time.time_ns()

    async def _discover_once(self) -> None:
        now_wall = time.time()
        now_s = int(now_wall)
        now_mono = time.monotonic()

        slug_targets: dict[str, str] = {}
        for tf in self._cfg.timeframes:
            interval = timeframe_to_seconds(tf)
            for _ts, slug in compute_window_slugs(
                now_s=now_s,
                asset=self._cfg.asset,
                timeframe=tf,
                interval_seconds=interval,
                include_next=True,
            ):
                slug_targets.setdefault(slug, tf)

        for slug, mkt in list(self._markets.items()):
            if mkt.winning_outcome is not None or slug in slug_targets:
                if mkt.winning_outcome is not None and (now_wall - (mkt.end_ts_ns / 1e9)) > 600.0:
                    self._poly_trades.pop(slug, None)
                    self._last_fee_refresh.pop(slug, None)
                    self._last_res_poll.pop(slug, None)
                continue
            if (now_wall - (mkt.end_ts_ns / 1e9)) > 7200.0:
                self._poly_trades.pop(slug, None)
                self._last_fee_refresh.pop(slug, None)
                self._last_res_poll.pop(slug, None)
                continue
            last_p = self._last_res_poll.get(slug)
            if last_p is not None and (now_mono - last_p) < self._cfg.resolution_poll_seconds:
                continue
            self._last_res_poll[slug] = now_mono
            slug_targets[slug] = mkt.timeframe

        gamma = self._cfg.gamma_base_url.rstrip("/")
        tokens_changed = False
        for slug, tf in slug_targets.items():
            ev_list = await self._get_json(f"{gamma}/events", params={"slug": slug})
            if not isinstance(ev_list, list) or not ev_list:
                continue
            recv_ts_ns = time.time_ns()
            try:
                parsed = parse_gamma_event(ev_list[0], self._cfg.asset, tf, recv_ts_ns)
            except (KeyError, TypeError, ValueError, json.JSONDecodeError):
                continue

            outcomes = parsed.get("outcomes") or []
            token_ids = parsed.get("clob_token_ids") or []
            if len(outcomes) < 2 or len(token_ids) < 2:
                continue
            out_map = dict(zip(outcomes, token_ids))
            up_tid = out_map.get("Up") or token_ids[0]
            dn_tid = out_map.get("Down") or token_ids[1]

            end_ns = _parse_iso_ns(parsed.get("end_date"))
            if end_ns is None:
                continue
            start_ns = _parse_iso_ns(parsed.get("event_start_time")) or (
                end_ns - timeframe_to_seconds(tf) * 1_000_000_000
            )

            prev = self._markets.get(slug)
            last_fee_m = self._last_fee_refresh.get(slug)
            need_fee_refresh = (
                prev is None
                or last_fee_m is None
                or (now_mono - last_fee_m) >= self._cfg.fee_refresh_seconds
            )
            clob_base_fee: float | None = prev.fee_schedule.clob_base_fee if prev else None
            live_tick: float | None = None
            if need_fee_refresh and not parsed["closed"]:
                clob_base_fee, live_tick = await self._fetch_clob_fee_and_tick(up_tid)
                self._last_fee_refresh[slug] = now_mono

            tick_sz = float(
                live_tick
                or parsed.get("tick_size")
                or (prev.tick_size if prev else 0.01)
            )
            min_ord = float(
                parsed.get("min_order_size")
                or (prev.min_order_size if prev else 5.0)
            )
            fee_sched = (
                _build_live_fee_schedule(parsed, clob_base_fee, recv_ts_ns)
                if (prev is None or need_fee_refresh)
                else prev.fee_schedule
            )

            mkt = ShadowMarket(
                slug=slug,
                condition_id=str(parsed["condition_id"]),
                asset=str(parsed["asset"]),
                timeframe=tf,
                start_ts_ns=start_ns,
                end_ts_ns=end_ns,
                price_to_beat=(
                    float(parsed["price_to_beat"])
                    if parsed.get("price_to_beat") is not None
                    else (prev.price_to_beat if prev else None)
                ),
                up_token_id=str(up_tid),
                down_token_id=str(dn_tid),
                tick_size=tick_sz,
                min_order_size=min_ord,
                fees_enabled=bool(parsed.get("fees_enabled", True)),
                fee_type=str(parsed.get("fee_type") or "crypto_btc_5m_15m_fees"),
                fee_schedule=fee_sched,
                closed=bool(parsed.get("closed")),
                winning_outcome=parsed.get("winning_outcome"),
                resolved_ts_ns=parsed.get("resolved_ts_ns"),
                final_price=(
                    float(parsed["final_price"])
                    if parsed.get("final_price") is not None
                    else None
                ),
            )
            self._markets[slug] = mkt

            if not mkt.closed and now_wall <= (end_ns / 1e9) + 90.0:
                for outc, tid in (("Up", mkt.up_token_id), ("Down", mkt.down_token_id)):
                    if tid not in self._token_to_meta:
                        self._token_to_meta[tid] = (slug, outc)
                        self._poly_books.setdefault(tid, PolymarketBook(tid, tick_size=tick_sz))
                        tokens_changed = True
            else:
                for tid in (mkt.up_token_id, mkt.down_token_id):
                    if tid in self._token_to_meta:
                        self._token_to_meta.pop(tid, None)
                        self._poly_books.pop(tid, None)
                        self._poly_book_recv_ns.pop(tid, None)
                        tokens_changed = True

        if tokens_changed:
            await self._sync_clob_ws_subscriptions()
            self._tokens_changed_event.set()

    async def _sync_clob_ws_subscriptions(self) -> None:
        ws = self._ws_clob
        if ws is None or ws.closed:
            return
        cur_ids = set(self._token_to_meta.keys())
        to_add = sorted(cur_ids - self._ws_subscribed_ids)
        to_rem = sorted(self._ws_subscribed_ids - cur_ids)
        if to_rem:
            try:
                await ws.send_json({"assets_ids": to_rem, "operation": "unsubscribe"})
                self._ws_subscribed_ids -= set(to_rem)
            except (aiohttp.ClientError, ConnectionError, RuntimeError):
                pass
        if to_add:
            try:
                await ws.send_json({"assets_ids": to_add, "operation": "subscribe"})
                self._ws_subscribed_ids |= set(to_add)
                for tid in to_add:
                    await self._resync_poly_book_rest(tid)
            except (aiohttp.ClientError, ConnectionError, RuntimeError):
                pass

    async def _discovery_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                await self._discover_once()
            except asyncio.CancelledError:
                raise
            except (aiohttp.ClientError, OSError, TimeoutError, ValueError, RuntimeError) as exc:
                log.warning("shadow_discovery_error", error=str(exc))
            try:
                await asyncio.wait_for(
                    self._stop_event.wait(), timeout=self._cfg.discovery_poll_seconds
                )
            except TimeoutError:
                pass

    async def _clob_resync_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                await asyncio.wait_for(
                    self._stop_event.wait(), timeout=self._cfg.book_resync_interval_seconds
                )
                break
            except TimeoutError:
                pass
            for tid in list(self._token_to_meta.keys()):
                if self._stop_event.is_set():
                    break
                await self._resync_poly_book_rest(tid)

    async def _handle_clob_event(self, ev: dict[str, Any], recv_ts_ns: int) -> None:
        etype = ev.get("event_type")
        ex_ts = int(ev["timestamp"]) if ev.get("timestamp") not in (None, "") else None
        if etype == "book":
            aid = str(ev.get("asset_id", ""))
            if aid not in self._token_to_meta:
                return
            bids = [(float(x["price"]), float(x["size"])) for x in ev.get("bids", [])]
            asks = [(float(x["price"]), float(x["size"])) for x in ev.get("asks", [])]
            pb = self._poly_books.setdefault(aid, PolymarketBook(aid))
            pb.apply_book_snapshot(
                bids=bids, asks=asks, book_hash=ev.get("hash"), exchange_ts_ms=ex_ts
            )
            self._poly_book_recv_ns[aid] = recv_ts_ns
        elif etype == "price_change":
            touched: dict[str, tuple[float | None, float | None]] = {}
            for item in ev.get("price_changes", []):
                aid = str(item.get("asset_id", ""))
                if aid not in self._token_to_meta:
                    continue
                pb = self._poly_books.setdefault(aid, PolymarketBook(aid))
                r_bb = float(item["best_bid"]) if item.get("best_bid") not in (None, "") else None
                r_ba = float(item["best_ask"]) if item.get("best_ask") not in (None, "") else None
                c_bb = r_bb if (r_bb is not None and 0.0 < r_bb < 1.0) else None
                c_ba = r_ba if (r_ba is not None and 0.0 < r_ba < 1.0) else None
                err = pb.apply_price_change(
                    side=str(item.get("side", "")),
                    price=float(item["price"]),
                    size=float(item["size"]),
                    reported_best_bid=c_bb,
                    reported_best_ask=c_ba,
                    book_hash=item.get("hash"),
                    exchange_ts_ms=ex_ts,
                    validate_top=False,
                )
                if err == "unsynced_book":
                    await self._resync_poly_book_rest(aid)
                else:
                    self._poly_book_recv_ns[aid] = recv_ts_ns
                    prev_bb, prev_ba = touched.get(aid, (None, None))
                    touched[aid] = (
                        c_bb if c_bb is not None else prev_bb,
                        c_ba if c_ba is not None else prev_ba,
                    )
            for aid, (c_bb, c_ba) in touched.items():
                pb = self._poly_books[aid]
                if pb.validate_top_of_book(reported_best_bid=c_bb, reported_best_ask=c_ba) is not None:
                    await self._resync_poly_book_rest(aid)
        elif etype == "last_trade_price":
            aid = str(ev.get("asset_id", ""))
            meta = self._token_to_meta.get(aid)
            if meta is None:
                return
            slug, outc = meta
            buf = self._poly_trades.setdefault(slug, deque(maxlen=2000))
            buf.append(
                {
                    "recv_ts_ns": recv_ts_ns,
                    "outcome": outc,
                    "side": str(ev.get("side", "")),
                    "price": float(ev["price"]),
                    "size": float(ev["size"]),
                }
            )
        elif etype == "tick_size_change":
            aid = str(ev.get("asset_id", ""))
            meta = self._token_to_meta.get(aid)
            if meta is None:
                return
            new_tick = float(ev["new_tick_size"])
            if aid in self._poly_books:
                self._poly_books[aid].tick_size = new_tick
            mkt = self._markets.get(meta[0])
            if mkt is not None:
                mkt.tick_size = new_tick

    async def _clob_ws_loop(self) -> None:
        backoff = ExponentialBackoff(min_delay=1.0, max_delay=30.0)
        while not self._stop_event.is_set():
            if not self._token_to_meta:
                self._tokens_changed_event.clear()
                try:
                    await asyncio.wait_for(self._tokens_changed_event.wait(), timeout=2.0)
                except TimeoutError:
                    pass
                continue
            if self._session is None:
                break
            ping_task: asyncio.Task[None] | None = None
            try:
                async with self._session.ws_connect(
                    self._cfg.clob_ws_url, heartbeat=None, max_msg_size=8 * 1024 * 1024
                ) as ws:
                    self._ws_clob = ws
                    sub_ids = sorted(self._token_to_meta.keys())
                    await ws.send_json(
                        {
                            "assets_ids": sub_ids,
                            "type": "market",
                            "custom_feature_enabled": True,
                        }
                    )
                    self._ws_subscribed_ids = set(sub_ids)
                    if self.clob_stats.mark_connected() is not None:
                        self.clob_reconnects += 1
                    for tid in sub_ids:
                        await self._resync_poly_book_rest(tid)

                    async def _ping() -> None:
                        while not self._stop_event.is_set() and not ws.closed:
                            await asyncio.sleep(10.0)
                            if not ws.closed:
                                await ws.send_str("PING")

                    ping_task = asyncio.create_task(_ping(), name="shadow-clob-ping")
                    connected_at = time.monotonic()
                    while not self._stop_event.is_set():
                        try:
                            msg = await ws.receive(timeout=self._cfg.ws_heartbeat_timeout_seconds)
                        except TimeoutError:
                            self.clob_stats.gap_count += 1
                            break
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            recv_ns = time.time_ns()
                            if msg.data in ("PONG", "PING", ""):
                                self.clob_stats.last_keepalive_ts_ns = recv_ns
                                continue
                            self.clob_stats.last_msg_ts_ns = recv_ns
                            self.clob_stats.total_messages += 1
                            if (time.monotonic() - connected_at) > 30.0:
                                backoff.reset()
                            try:
                                events = normalize_ws_payload(msg.data)
                            except (json.JSONDecodeError, TypeError, ValueError):
                                continue
                            for ev in events:
                                try:
                                    await self._handle_clob_event(ev, recv_ns)
                                except (KeyError, TypeError, ValueError) as exc:
                                    log.warning("shadow_clob_malformed_event", error=str(exc))
                        elif msg.type in (
                            aiohttp.WSMsgType.CLOSE,
                            aiohttp.WSMsgType.CLOSED,
                            aiohttp.WSMsgType.ERROR,
                        ):
                            self.clob_stats.gap_count += 1
                            break
            except asyncio.CancelledError:
                raise
            except (aiohttp.ClientError, OSError, TimeoutError, ValueError, KeyError, RuntimeError) as exc:
                self.clob_stats.gap_count += 1
                log.warning("shadow_clob_ws_reconnect", error=str(exc))
            finally:
                if ping_task is not None:
                    ping_task.cancel()
                    try:
                        await ping_task
                    except asyncio.CancelledError:
                        pass
                self._ws_clob = None
                self._ws_subscribed_ids.clear()
                self.clob_stats.mark_disconnected()
            if not self._stop_event.is_set():
                try:
                    await asyncio.wait_for(self._stop_event.wait(), timeout=backoff.next_delay())
                except TimeoutError:
                    pass

    async def _sync_binance_rest(self) -> None:
        if self._binance_resync_running or self._session is None:
            return
        self._binance_resync_running = True
        try:
            url = f"{self._cfg.binance_rest_base_url.rstrip('/')}/api/v3/depth"
            for attempt in range(1, 5):
                if self._stop_event.is_set():
                    return
                payload = await self._get_json(
                    url, params={"symbol": self._cfg.binance_symbol.upper(), "limit": 500}
                )
                if isinstance(payload, dict) and "lastUpdateId" in payload:
                    status = self._binance_book.apply_rest_snapshot(
                        last_update_id=int(payload["lastUpdateId"]),
                        bids=[(float(p), float(s)) for p, s in payload.get("bids", [])],
                        asks=[(float(p), float(s)) for p, s in payload.get("asks", [])],
                    )
                    if status == "synced":
                        self._record_binance_spot_snapshot()
                        return
                    if status == "buffer_gap":
                        self._binance_book.reset()
                await asyncio.sleep(0.25 * attempt)
        finally:
            self._binance_resync_running = False

    def _record_binance_spot_snapshot(self) -> None:
        if not self._binance_book.synced:
            return
        mid = self._binance_book.book.mid_price()
        bb = self._binance_book.book.best_bid()
        ba = self._binance_book.book.best_ask()
        if mid is None:
            return
        self._spot_rows.append(
            {
                "recv_ts_ns": time.time_ns(),
                "best_bid": bb,
                "best_ask": ba,
                "mid_price": float(mid),
            }
        )

    async def _binance_snapshot_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                await asyncio.wait_for(
                    self._stop_event.wait(), timeout=self._cfg.snapshot_emit_interval_seconds
                )
                break
            except TimeoutError:
                pass
            self._record_binance_spot_snapshot()

    async def _binance_ws_loop(self) -> None:
        backoff = ExponentialBackoff(min_delay=1.0, max_delay=30.0)
        sym = self._cfg.binance_symbol.lower()
        ws_url = f"{self._cfg.binance_ws_base_url.rstrip('/')}/stream?streams={sym}@depth@100ms/{sym}@aggTrade"
        while not self._stop_event.is_set():
            if self._session is None:
                break
            sync_task: asyncio.Task[None] | None = None
            try:
                self._binance_book.reset()
                async with self._session.ws_connect(
                    ws_url, heartbeat=20.0, max_msg_size=8 * 1024 * 1024
                ) as ws:
                    if self.binance_stats.mark_connected() is not None:
                        self.binance_reconnects += 1

                    async def _delayed() -> None:
                        await asyncio.sleep(0.15)
                        await self._sync_binance_rest()

                    sync_task = asyncio.create_task(_delayed(), name="shadow-binance-init-sync")
                    connected_at = time.monotonic()
                    while not self._stop_event.is_set():
                        try:
                            msg = await ws.receive(timeout=self._cfg.ws_heartbeat_timeout_seconds)
                        except TimeoutError:
                            self.binance_stats.gap_count += 1
                            break
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            recv_ns = time.time_ns()
                            self.binance_stats.last_msg_ts_ns = recv_ns
                            self.binance_stats.total_messages += 1
                            if (time.monotonic() - connected_at) > 30.0:
                                backoff.reset()
                            try:
                                wrapper = json.loads(msg.data)
                                stream = wrapper.get("stream", "")
                                data = wrapper.get("data") or wrapper
                                if "@depth" in stream or data.get("e") == "depthUpdate":
                                    gap = self._binance_book.apply_depth_update(data)
                                    if gap is not None:
                                        self.binance_stats.gap_count += 1
                                        asyncio.create_task(self._sync_binance_rest())
                                elif "@aggTrade" in stream or data.get("e") == "aggTrade":
                                    tr = parse_binance_agg_trade(data)
                                    tr["recv_ts_ns"] = recv_ns
                                    self._binance_trades.append(tr)
                            except (json.JSONDecodeError, KeyError, TypeError, ValueError) as exc:
                                log.warning("shadow_binance_malformed_event", error=str(exc))
                        elif msg.type in (
                            aiohttp.WSMsgType.CLOSE,
                            aiohttp.WSMsgType.CLOSED,
                            aiohttp.WSMsgType.ERROR,
                        ):
                            self.binance_stats.gap_count += 1
                            break
            except asyncio.CancelledError:
                raise
            except (aiohttp.ClientError, OSError, TimeoutError, ValueError, KeyError, RuntimeError) as exc:
                self.binance_stats.gap_count += 1
                log.warning("shadow_binance_ws_reconnect", error=str(exc))
            finally:
                if sync_task is not None and not sync_task.done():
                    sync_task.cancel()
                    try:
                        await sync_task
                    except asyncio.CancelledError:
                        pass
                self.binance_stats.mark_disconnected()
            if not self._stop_event.is_set():
                try:
                    await asyncio.wait_for(self._stop_event.wait(), timeout=backoff.next_delay())
                except TimeoutError:
                    pass

    async def _probe_rtt_once(self) -> None:
        if self._session is None:
            return
        url = f"{self._cfg.clob_base_url.rstrip('/')}/time"
        t0 = time.monotonic_ns()
        try:
            async with self._session.get(
                url, timeout=aiohttp.ClientTimeout(total=self._cfg.rest_timeout_seconds)
            ) as resp:
                await resp.read()
                if resp.status == 200:
                    rtt_ms = (time.monotonic_ns() - t0) / 1_000_000.0
                    self._rtts_ms.append(rtt_ms)
        except (aiohttp.ClientError, OSError, TimeoutError):
            pass

    async def _rtt_probe_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                await asyncio.wait_for(
                    self._stop_event.wait(), timeout=self._cfg.rtt_probe_interval_seconds
                )
                break
            except TimeoutError:
                pass
            await self._probe_rtt_once()


class SyntheticSmokeFeedSource(ShadowFeedSource):
    """Offline synthetic stream simulating an 18h (72-window) run in milliseconds."""

    def __init__(
        self,
        *,
        n_windows: int = 72,
        decision_offset_s: float = 300.0,
        start_ts_ns: int = DEFAULT_FREEZE_TS_NS - 72 * 900_000_000_000,
        stale_window_indices: set[int] | None = None,
        wide_spread_indices: set[int] | None = None,
        rtt_ms: float = 0.0,
    ) -> None:
        self._n_windows = n_windows
        self._offset_ns = int(decision_offset_s * 1_000_000_000)
        self._start_ts_ns = start_ts_ns
        self._stale_idx = stale_window_indices or {7}
        self._wide_idx = wide_spread_indices or {11}
        self._rtt_ms = rtt_ms
        self._cur_ts_ns = start_ts_ns
        self._markets: list[ShadowMarket] = []
        self._spot_rows: list[dict[str, Any]] = []
        self._spot_ts: list[int] = []
        self._poly_snaps: dict[str, dict[str, dict[str, Any]]] = {}
        self._poly_views: dict[str, dict[str, OrderBookView]] = {}
        self._resolved: dict[str, tuple[str, int | None, float | None]] = {}
        self._step_idx = 0

    def _build(self) -> None:
        self._markets.clear()
        self._spot_rows.clear()
        self._spot_ts.clear()
        self._poly_snaps.clear()
        self._poly_views.clear()
        self._resolved.clear()

        for i in range(self._n_windows):
            w_start = self._start_ts_ns + i * 900_000_000_000
            w_end = w_start + 900_000_000_000
            dec_ts = w_end - self._offset_ns
            slug = f"btc-updown-15m-smoke-{i}"
            strike = 90000.0
            win_up = (i % 3) != 2  # ~66.7% Up wins when spot > strike
            is_mild = (i % 5) == 4
            spot_delta = 120.0 if is_mild else 420.0
            spot_dec = strike + (spot_delta if (i % 2 == 0) else -spot_delta)
            win_out = "Up" if (spot_dec >= strike and win_up) or (spot_dec < strike and not win_up) else "Down"

            # Spot history ending at dec_ts - 1s (or dec_ts - 25s for stale test window)
            spot_age_ns = 25_000_000_000 if i in self._stale_idx else 1_000_000_000
            for j in range(15):
                t_s = dec_ts - spot_age_ns - (14 - j) * 5_000_000_000
                px = strike + (spot_dec - strike) * (j / 14.0)
                self._spot_rows.append({"recv_ts_ns": t_s, "mid_price": px, "best_bid": px - 1.0, "best_ask": px + 1.0})
                self._spot_ts.append(t_s)

            # Construct books inside [0.20, 0.80] with realistic strong/mild mispricings and wide-spread gate
            if i in self._wide_idx:
                up_bb, up_ba = 0.40, 0.50  # 10c spread > max_spread 0.05
                dn_bb, dn_ba = 0.50, 0.60
            elif spot_dec > strike:
                up_bb, up_ba = (0.48, 0.50) if is_mild else (0.34, 0.36)
                dn_bb, dn_ba = (0.50, 0.52) if is_mild else (0.64, 0.66)
            else:
                up_bb, up_ba = (0.50, 0.52) if is_mild else (0.64, 0.66)
                dn_bb, dn_ba = (0.48, 0.50) if is_mild else (0.34, 0.36)

            snap_ts = dec_ts - (25_000_000_000 if i in self._stale_idx else 1_000_000_000)
            up_bids = ((up_bb, 150.0), (round(up_bb - 0.01, 2), 200.0))
            up_asks = ((up_ba, 150.0), (round(up_ba + 0.01, 2), 200.0))
            dn_bids = ((dn_bb, 150.0), (round(dn_bb - 0.01, 2), 200.0))
            dn_asks = ((dn_ba, 150.0), (round(dn_ba + 0.01, 2), 200.0))
            self._poly_views[slug] = {
                "Up": OrderBookView(bids=up_bids, asks=up_asks, recv_ts_ns=snap_ts, synced=True),
                "Down": OrderBookView(bids=dn_bids, asks=dn_asks, recv_ts_ns=snap_ts, synced=True),
            }
            self._poly_snaps[slug] = {
                "Up": {
                    "recv_ts_ns": snap_ts,
                    "bids": [{"price": p, "size": s} for p, s in up_bids],
                    "asks": [{"price": p, "size": s} for p, s in up_asks],
                    "best_bid": up_bb,
                    "best_ask": up_ba,
                },
                "Down": {
                    "recv_ts_ns": snap_ts,
                    "bids": [{"price": p, "size": s} for p, s in dn_bids],
                    "asks": [{"price": p, "size": s} for p, s in dn_asks],
                    "best_bid": dn_bb,
                    "best_ask": dn_ba,
                },
            }
            self._markets.append(
                ShadowMarket(
                    slug=slug,
                    condition_id=f"0xsmoke{i}",
                    asset="btc",
                    timeframe="15m",
                    start_ts_ns=w_start,
                    end_ts_ns=w_end,
                    price_to_beat=strike,
                    up_token_id=f"tok_up_{i}",
                    down_token_id=f"tok_dn_{i}",
                    tick_size=0.01,
                    min_order_size=5.0,
                    fees_enabled=True,
                    fee_schedule=DEFAULT_FEE_SCHEDULE,
                    closed=False,
                    winning_outcome=win_out,
                    resolved_ts_ns=w_end + 5_000_000_000,
                    final_price=spot_dec,
                )
            )
            self._resolved[slug] = (win_out, w_end + 5_000_000_000, spot_dec)

    async def start(self) -> None:
        self._build()
        self._step_idx = 0

    async def stop(self) -> None:
        pass

    def advance_next_window(self) -> bool:
        """Advance simulated clock to next decision or settlement timestamp; returns False when done."""
        if self._step_idx >= self._n_windows * 2:
            return False
        win_i = self._step_idx // 2
        is_settle = (self._step_idx % 2) == 1
        m = self._markets[win_i]
        self._cur_ts_ns = (m.end_ts_ns + 10_000_000_000) if is_settle else (m.end_ts_ns - self._offset_ns)
        self._step_idx += 1
        return True

    def current_ts_ns(self) -> int:
        return self._cur_ts_ns

    def get_active_markets(self) -> list[ShadowMarket]:
        return [m for m in self._markets if m.start_ts_ns <= self._cur_ts_ns]

    def get_resolved_outcomes(self) -> dict[str, tuple[str, int | None, float | None]]:
        return {
            slug: val
            for slug, val in self._resolved.items()
            if val[1] is not None and val[1] <= self._cur_ts_ns
        }

    def get_spot_rows_asof(self, max_ts_ns: int, limit: int = 120) -> list[dict[str, Any]]:
        end_idx = bisect.bisect_right(self._spot_ts, max_ts_ns)
        return self._spot_rows[max(0, end_idx - limit) : end_idx]

    def get_binance_trades_window(self, start_ts_ns: int, end_ts_ns: int) -> list[dict[str, Any]]:
        return []

    def get_poly_book_view(self, slug: str, outcome: str) -> OrderBookView:
        return self._poly_views.get(slug, {}).get(
            outcome, OrderBookView(bids=(), asks=(), recv_ts_ns=0, synced=False)
        )

    def get_poly_book_snapshot_row(self, slug: str, outcome: str) -> dict[str, Any] | None:
        return self._poly_snaps.get(slug, {}).get(outcome)

    def get_poly_trades_window(self, slug: str, start_ts_ns: int, end_ts_ns: int) -> list[dict[str, Any]]:
        return []

    def get_fee_schedule_asof(self, slug: str, ts_ns: int) -> FeeSchedule:
        return DEFAULT_FEE_SCHEDULE

    def get_rtt_p50_ms(self) -> float:
        return self._rtt_ms

    def get_health_stats(self) -> dict[str, Any]:
        return {
            "clob_connected": True,
            "clob_reconnects": 0,
            "binance_connected": True,
            "binance_reconnects": 0,
            "rtt_p50_ms": self._rtt_ms,
        }


class ReplaySmokeFeedSource(ShadowFeedSource):
    """Read-only Parquet/SQLite replay feed source verifying ShadowPaperEngine parity vs ReplayAdapter."""

    def __init__(
        self,
        *,
        markets: list[dict[str, Any]],
        spot_rows: list[dict[str, Any]],
        poly_snaps_by_slug: dict[str, dict[str, list[dict[str, Any]]]],
        poly_deltas_by_slug: dict[str, dict[str, list[dict[str, Any]]]] | None,
        poly_trades_by_slug: dict[str, list[dict[str, Any]]],
        binance_trades: list[dict[str, Any]],
        fee_engine: TimeVersionedFeeEngine,
        decision_offset_s: float = 300.0,
        latency_ns: int = 0,
    ) -> None:
        self._raw_markets = sorted(markets, key=lambda m: int(m["end_ts_ns"]))
        self._spot_rows = spot_rows
        self._spot_ts = [int(r["recv_ts_ns"]) for r in spot_rows]
        self._poly_snaps = poly_snaps_by_slug
        self._poly_deltas = poly_deltas_by_slug or {}
        self._poly_trades = poly_trades_by_slug
        self._bt_rows = binance_trades
        self._bt_ts = [int(r["recv_ts_ns"]) for r in binance_trades]
        self._fee_engine = fee_engine
        self._offset_ns = int(decision_offset_s * 1_000_000_000)
        self._latency_ns = int(latency_ns)

        self._cur_ts_ns = 0
        self._step_idx = 0
        self._markets: list[ShadowMarket] = []
        self._resolved: dict[str, tuple[str, int | None, float | None]] = {}
        self._book_ts_index: dict[str, dict[str, tuple[list[dict[str, Any]], list[int], list[dict[str, Any]], list[int]]]] = {}

    @classmethod
    def from_recorded_data(
        cls,
        *,
        raw_dir: Path,
        metadata_db: Path,
        cache_dir: Path = Path("research_out/cache"),
        freeze_ts_ns: int = DEFAULT_FREEZE_TS_NS,
        decision_offset_s: float = 300.0,
        latency_ns: int = 0,
    ) -> ReplaySmokeFeedSource:
        reader = PointInTimeReader(
            raw_dir=raw_dir,
            metadata_db_path=metadata_db,
            cache_dir=cache_dir,
            registry=None,
            freeze_ts_ns=freeze_ts_ns,
        )
        fee_engine = TimeVersionedFeeEngine.from_sqlite(metadata_db)
        bundle = load_study_bundle(
            reader,
            end_ts_ns=freeze_ts_ns,
            caller="shadow_replay_smoke",
            trade_intervals_offsets_s=((decision_offset_s + 35.0, max(0.0, decision_offset_s - 5.0)),),
        )
        excl = reader.evaluate_exclusions(
            markets=bundle["meta"]["markets"],
            gaps=bundle["meta"]["gaps"],
            clock_drifts=bundle["meta"]["clock_drift"],
            books_by_slug=bundle["up_books_by_slug"],
            down_books_by_slug=bundle["down_books_by_slug"],
            decision_offset_from_end_s=decision_offset_s,
        )
        return cls(
            markets=excl.included_markets,
            spot_rows=bundle["spot_rows"],
            poly_snaps_by_slug=bundle["poly_snaps_by_slug"],
            poly_deltas_by_slug=bundle["poly_deltas_by_slug"],
            poly_trades_by_slug=bundle["poly_trades_by_slug"],
            binance_trades=bundle["bt_rows"],
            fee_engine=fee_engine,
            decision_offset_s=decision_offset_s,
            latency_ns=latency_ns,
        )

    async def start(self) -> None:
        self._markets.clear()
        self._resolved.clear()
        self._book_ts_index.clear()
        for m in self._raw_markets:
            slug = m["slug"]
            w_start = int(m["start_ts_ns"])
            w_end = int(m["end_ts_ns"])
            dec_ts = w_end - self._offset_ns
            sched = self._fee_engine.get_schedule_asof(dec_ts)
            self._markets.append(
                ShadowMarket(
                    slug=slug,
                    condition_id=str(m["condition_id"]),
                    asset=str(m.get("asset", "btc")),
                    timeframe=str(m.get("timeframe", "15m")),
                    start_ts_ns=w_start,
                    end_ts_ns=w_end,
                    price_to_beat=float(m["price_to_beat"]) if m.get("price_to_beat") is not None else None,
                    up_token_id=f"{slug}_Up",
                    down_token_id=f"{slug}_Down",
                    tick_size=float(m.get("tick_size") or 0.01),
                    min_order_size=float(m.get("min_order_size") or 5.0),
                    fees_enabled=sched.fees_enabled,
                    fee_type=sched.fee_type,
                    fee_schedule=sched,
                    closed=True,
                    winning_outcome=m.get("winning_outcome"),
                    resolved_ts_ns=w_end,
                    final_price=float(m["final_price"]) if m.get("final_price") is not None else None,
                )
            )
            if m.get("winning_outcome"):
                self._resolved[slug] = (
                    str(m["winning_outcome"]),
                    w_end,
                    float(m["final_price"]) if m.get("final_price") is not None else None,
                )
            s_snaps = self._poly_snaps.get(slug, {})
            s_deltas = self._poly_deltas.get(slug, {})
            out_map: dict[str, tuple[list[dict[str, Any]], list[int], list[dict[str, Any]], list[int]]] = {}
            for outc in ("Up", "Down"):
                sn = s_snaps.get(outc, [])
                dl = s_deltas.get(outc, [])
                out_map[outc] = (sn, [int(r["recv_ts_ns"]) for r in sn], dl, [int(r["recv_ts_ns"]) for r in dl])
            self._book_ts_index[slug] = out_map
        self._step_idx = 0
        if self._markets:
            self._cur_ts_ns = self._markets[0].start_ts_ns

    async def stop(self) -> None:
        pass

    def advance_next_window(self) -> bool:
        if self._step_idx >= len(self._markets) * 2:
            return False
        win_i = self._step_idx // 2
        is_settle = (self._step_idx % 2) == 1
        m = self._markets[win_i]
        self._cur_ts_ns = (m.end_ts_ns + 1_000_000) if is_settle else (m.end_ts_ns - self._offset_ns)
        self._step_idx += 1
        return True

    def current_ts_ns(self) -> int:
        return self._cur_ts_ns

    def set_arrival_clock(self) -> None:
        """Advance clock by latency_ns during simulated RTT without wall sleep."""
        self._cur_ts_ns += self._latency_ns

    def get_active_markets(self) -> list[ShadowMarket]:
        return [m for m in self._markets if m.start_ts_ns <= self._cur_ts_ns]

    def get_resolved_outcomes(self) -> dict[str, tuple[str, int | None, float | None]]:
        return {
            slug: val
            for slug, val in self._resolved.items()
            if val[1] is not None and val[1] <= self._cur_ts_ns
        }

    def get_spot_rows_asof(self, max_ts_ns: int, limit: int = 120) -> list[dict[str, Any]]:
        end_idx = bisect.bisect_right(self._spot_ts, max_ts_ns)
        return self._spot_rows[max(0, end_idx - limit) : end_idx]

    def get_binance_trades_window(self, start_ts_ns: int, end_ts_ns: int) -> list[dict[str, Any]]:
        i0 = bisect.bisect_left(self._bt_ts, start_ts_ns)
        i1 = bisect.bisect_right(self._bt_ts, end_ts_ns)
        return self._bt_rows[i0:i1]

    def get_poly_book_view(self, slug: str, outcome: str) -> OrderBookView:
        slug_idx = self._book_ts_index.get(slug)
        if slug_idx is None:
            return OrderBookView(bids=(), asks=(), recv_ts_ns=0, synced=False)
        snaps, snap_ts, deltas, delta_ts = slug_idx[outcome]
        return reconstruct_book_asof(
            snaps=snaps,
            snap_ts=snap_ts,
            deltas=deltas,
            delta_ts=delta_ts,
            target_ts_ns=self._cur_ts_ns,
        )

    def get_poly_book_snapshot_row(self, slug: str, outcome: str) -> dict[str, Any] | None:
        slug_idx = self._book_ts_index.get(slug)
        if slug_idx is None:
            return None
        snaps, snap_ts, _deltas, _delta_ts = slug_idx[outcome]
        return find_asof_row(snaps, snap_ts, self._cur_ts_ns)

    def get_poly_trades_window(self, slug: str, start_ts_ns: int, end_ts_ns: int) -> list[dict[str, Any]]:
        return [
            r
            for r in self._poly_trades.get(slug, [])
            if start_ts_ns <= int(r["recv_ts_ns"]) <= end_ts_ns
        ]

    def get_fee_schedule_asof(self, slug: str, ts_ns: int) -> FeeSchedule:
        return self._fee_engine.get_schedule_asof(ts_ns)

    def get_rtt_p50_ms(self) -> float:
        return self._latency_ns / 1_000_000.0

    def get_health_stats(self) -> dict[str, Any]:
        return {"mode": "replay_smoke", "latency_ms": self._latency_ns / 1_000_000.0}


class ShadowPaperEngine:
    """Orchestrates live/streamed shadow paper evaluation, risk sizing, RTT execution, and settlement."""

    def __init__(
        self,
        *,
        config: ShadowPaperConfig,
        feed_source: ShadowFeedSource,
        store: ShadowPaperStore | None = None,
        strategy: Strategy | None = None,
        run_id: str | None = None,
        resume: bool = False,
        sleep_fn: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self.config = config
        self.feed = feed_source
        self.store = store or ShadowPaperStore(config.db_path)
        self._owns_store = store is None
        self.strategy = strategy or build_shadow_strategy(config)
        self.risk_config = config.to_risk_config()
        self.risk_mgr = RiskManager(self.risk_config)
        self._sleep_fn = sleep_fn
        self._stop_event = asyncio.Event()

        self.git_commit = get_git_commit()
        self.config_hash = stable_hash(config.model_dump())
        self.run_id = run_id or f"shadow-{dt.datetime.now(dt.UTC).strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:6]}"

        self.portfolio = PortfolioState(
            equity_usd=config.initial_bankroll_usd,
            peak_equity_usd=config.initial_bankroll_usd,
        )
        self._decided_slugs: set[str] = set()
        self._open_positions: dict[str, dict[str, Any]] = {}
        self._settled_slugs: set[str] = set()
        self._realized_pnl_total = 0.0
        self._total_fees_usd = 0.0
        self._total_latency_cost_usd = 0.0
        self._lockout_count = 0

        self.adapter = PaperEnvironmentAdapter(
            book_getter=self.feed.get_poly_book_view,
            trades_getter=lambda slug, outc: [
                tr
                for tr in self.feed.get_poly_trades_window(slug, 0, self.feed.current_ts_ns() + 3_600_000_000_000)
                if tr.get("outcome") in (outc, None)
            ],
            fee_multiplier=config.fee_multiplier,
            slippage_multiplier=config.slippage_multiplier,
            rtt_ms_getter=self.feed.get_rtt_p50_ms,
            clock_ns_fn=self.feed.current_ts_ns,
        )

        if resume and run_id is not None:
            self._restore_from_store(run_id)
        else:
            self.store.start_run(
                run_id=self.run_id,
                git_commit=self.git_commit,
                config_hash=self.config_hash,
                config=self.config,
            )

    def _restore_from_store(self, run_id: str) -> None:
        existing_run = self.store.load_run_row(run_id)
        if existing_run is None:
            self.store.start_run(
                run_id=self.run_id,
                git_commit=self.git_commit,
                config_hash=self.config_hash,
                config=self.config,
            )
            return

        decisions = self.store.load_decisions(run_id)
        for d in decisions:
            slug = str(d["market_slug"])
            self._decided_slugs.add(slug)
            if d["decision"] == "TRADE":
                self._total_fees_usd += float(d.get("fee_usd") or 0.0)
                self._total_latency_cost_usd += float(d.get("latency_cost_usd") or 0.0)
                if d["status"] == "OPEN":
                    self._open_positions[slug] = d
                    filled_usd = float(d.get("filled_usd") or 0.0)
                    asset = str(d.get("asset") or self.config.asset)
                    self.portfolio.open_exposure_usd += filled_usd
                    self.portfolio.exposure_by_asset[asset] += filled_usd
                    self.portfolio.exposure_by_window[slug] += filled_usd
                elif d["status"] == "SETTLED":
                    self._settled_slugs.add(slug)
                    self._realized_pnl_total += float(d.get("pnl_usd") or 0.0)
            elif d.get("realized_outcome") is not None:
                self._settled_slugs.add(slug)

        snap = self.store.load_latest_equity_snapshot(run_id)
        if snap is not None:
            self.portfolio.equity_usd = float(snap["equity_usd"])
            self.portfolio.peak_equity_usd = float(snap["peak_equity_usd"])
            self.portfolio.daily_pnl_usd = float(snap["daily_pnl_usd"])
            self.portfolio.current_day = str(snap["current_day"])
            self.portfolio.losing_streak = int(snap["losing_streak"])
            self.portfolio.cooldown_remaining = int(snap["cooldown_remaining"])
            self._lockout_count = int(snap["lockout_count"])

    def request_stop(self) -> None:
        self._stop_event.set()

    def _snapshot_equity(self, ts_ns: int) -> None:
        peak = max(1.0, self.portfolio.peak_equity_usd)
        dd_pct = max(0.0, ((self.portfolio.peak_equity_usd - self.portfolio.equity_usd) / peak) * 100.0)
        decisions = self.store.load_decisions(self.run_id)
        n_trades = sum(1 for d in decisions if d["decision"] == "TRADE")
        n_settled = sum(1 for d in decisions if d["decision"] == "TRADE" and d["status"] == "SETTLED")
        self.store.record_equity_snapshot(
            {
                "run_id": self.run_id,
                "ts_ns": ts_ns,
                "ts_utc": _ns_to_iso(ts_ns),
                "equity_usd": round(self.portfolio.equity_usd, 4),
                "peak_equity_usd": round(self.portfolio.peak_equity_usd, 4),
                "daily_pnl_usd": round(self.portfolio.daily_pnl_usd, 4),
                "current_day": self.portfolio.current_day,
                "open_exposure_usd": round(self.portfolio.open_exposure_usd, 4),
                "drawdown_pct": round(dd_pct, 3),
                "losing_streak": self.portfolio.losing_streak,
                "cooldown_remaining": self.portfolio.cooldown_remaining,
                "total_trades": n_trades,
                "settled_trades": n_settled,
                "realized_pnl_usd": round(self._realized_pnl_total, 4),
                "total_fees_usd": round(self._total_fees_usd, 4),
                "lockout_count": self._lockout_count,
                "git_commit": self.git_commit,
                "config_hash": self.config_hash,
            }
        )

    def _record_skip(
        self,
        *,
        mkt: ShadowMarket,
        dec_ts: int,
        skip_reason: str,
        model_prob: float | None = None,
        market_price: float | None = None,
        raw_edge: float | None = None,
        shrunk_prob: float | None = None,
        side: str | None = None,
        outcome: str | None = None,
        order_type: str | None = None,
        limit_price: float | None = None,
        features: dict[str, Any] | None = None,
    ) -> None:
        if "lockout" in skip_reason or "breaker" in skip_reason or "loss_limit" in skip_reason:
            self._lockout_count += 1
        self.store.record_decision(
            {
                "run_id": self.run_id,
                "market_slug": mkt.slug,
                "condition_id": mkt.condition_id,
                "asset": mkt.asset,
                "timeframe": mkt.timeframe,
                "decision_ts_ns": dec_ts,
                "window_end_ts_ns": mkt.end_ts_ns,
                "decision": "SKIP",
                "status": "SKIPPED",
                "skip_reason": skip_reason,
                "side": side,
                "outcome": outcome,
                "order_type": order_type,
                "model_prob": model_prob,
                "market_price": market_price,
                "theoretical_mid": market_price,
                "decision_limit_price": limit_price,
                "arrival_best_bid": None,
                "arrival_best_ask": None,
                "raw_edge": raw_edge,
                "shrunk_prob": shrunk_prob,
                "sized_usd": 0.0,
                "filled_shares": 0.0,
                "filled_usd": 0.0,
                "avg_fill_price": None,
                "realized_slippage_vs_mid": 0.0,
                "fee_usd": 0.0,
                "latency_cost_usd": 0.0,
                "realized_outcome": mkt.winning_outcome,
                "pnl_usd": 0.0,
                "settled_ts_ns": None,
                "git_commit": self.git_commit,
                "config_hash": self.config_hash,
                "features": features or {},
            }
        )

    async def evaluate_due_markets(self) -> int:
        """Evaluate any active market whose decision timestamp has arrived and not yet decided."""
        now_ts_ns = self.feed.current_ts_ns()
        offset_ns = int(self.config.decision_offset_from_end_s * 1_000_000_000)
        processed = 0

        markets = sorted(self.feed.get_active_markets(), key=lambda m: m.end_ts_ns)
        for mkt in markets:
            if mkt.slug in self._decided_slugs:
                continue
            dec_ts = mkt.end_ts_ns - offset_ns
            if now_ts_ns < dec_ts:
                continue
            # Do not enter expired windows (decision arrived after end_ts_ns during outage)
            if now_ts_ns >= mkt.end_ts_ns:
                self._decided_slugs.add(mkt.slug)
                self._record_skip(
                    mkt=mkt,
                    dec_ts=dec_ts,
                    skip_reason="window_already_expired",
                )
                processed += 1
                continue

            self._decided_slugs.add(mkt.slug)
            processed += 1
            day_utc = dt.datetime.fromtimestamp(now_ts_ns // 1_000_000_000, tz=dt.UTC).strftime("%Y-%m-%d")
            self.portfolio.reset_day_if_needed(day_utc)

            if mkt.price_to_beat is None or mkt.price_to_beat <= 0.0:
                self._record_skip(mkt=mkt, dec_ts=dec_ts, skip_reason="missing_strike_price")
                continue

            up_view = self.feed.get_poly_book_view(mkt.slug, "Up")
            dn_view = self.feed.get_poly_book_view(mkt.slug, "Down")
            if not up_view.synced or not dn_view.synced or up_view.mid_price is None:
                self._record_skip(mkt=mkt, dec_ts=dec_ts, skip_reason="unsynced_book")
                continue

            pit_spots = self.feed.get_spot_rows_asof(now_ts_ns, limit=120)
            if not pit_spots:
                self._record_skip(
                    mkt=mkt,
                    dec_ts=dec_ts,
                    skip_reason="stale_data_lockout:no_spot",
                    market_price=up_view.mid_price,
                )
                continue

            up_snap_row = self.feed.get_poly_book_snapshot_row(mkt.slug, "Up")
            pit_pt = self.feed.get_poly_trades_window(mkt.slug, now_ts_ns - 35_000_000_000, now_ts_ns)
            pit_bt = self.feed.get_binance_trades_window(now_ts_ns - 35_000_000_000, now_ts_ns)

            feats = extract_pit_features_asof(
                decision_ts_ns=now_ts_ns,
                spot_rows=pit_spots,
                poly_up_books=[up_snap_row] if up_snap_row is not None else [],
                poly_trades=pit_pt,
                binance_trades=pit_bt,
            )
            if feats["spot_price"] is None:
                self._record_skip(
                    mkt=mkt,
                    dec_ts=dec_ts,
                    skip_reason="stale_data_lockout:no_spot",
                    market_price=up_view.mid_price,
                )
                continue

            utc_hour = dt.datetime.fromtimestamp(now_ts_ns // 1_000_000_000, tz=dt.UTC).hour
            feats["utc_hour"] = float(utc_hour)
            feats["hour_sin"] = math.sin(2.0 * math.pi * utc_hour / 24.0)
            feats["hour_cos"] = math.cos(2.0 * math.pi * utc_hour / 24.0)

            secs_to_exp = max(1.0, (mkt.end_ts_ns - now_ts_ns) / 1_000_000_000.0)
            sched = self.feed.get_fee_schedule_asof(mkt.slug, now_ts_ns)
            ctx = DecisionContext(
                decision_ts_ns=now_ts_ns,
                market_slug=mkt.slug,
                condition_id=mkt.condition_id,
                asset=mkt.asset,
                strike_price=float(mkt.price_to_beat),
                window_start_ts_ns=mkt.start_ts_ns,
                window_end_ts_ns=mkt.end_ts_ns,
                seconds_to_expiry=secs_to_exp,
                tick_size=mkt.tick_size,
                min_order_size=mkt.min_order_size,
                fee_schedule=sched,
                spot_price=float(feats["spot_price"]),
                spot_recv_ts_ns=int(feats["spot_recv_ts_ns"]),
                realized_vol_per_sqrt_s=float(feats["vol_per_sqrt_s"]),
                up_book=up_view,
                down_book=dn_view,
                features=feats,
            )

            phi_p_up = naive_phi_prob(ctx, twap_correction=(self.config.strategy_name == "naive_phi_twap"))
            intent = self.strategy.on_decision(ctx)
            if intent is None:
                self._record_skip(
                    mkt=mkt,
                    dec_ts=now_ts_ns,
                    skip_reason="strategy_no_signal",
                    model_prob=phi_p_up,
                    market_price=up_view.mid_price,
                    features=feats,
                )
                continue

            risk_dec = self.risk_mgr.evaluate_and_size(
                intent, ctx, self.portfolio, fee_multiplier=self.config.fee_multiplier
            )
            if not risk_dec.approved:
                self._record_skip(
                    mkt=mkt,
                    dec_ts=now_ts_ns,
                    skip_reason=f"risk:{risk_dec.reason}",
                    model_prob=intent.model_prob,
                    market_price=intent.market_price,
                    raw_edge=intent.raw_edge,
                    shrunk_prob=risk_dec.shrunk_prob,
                    side=intent.side,
                    outcome=intent.outcome,
                    order_type=intent.order_type,
                    limit_price=intent.limit_price,
                    features=intent.features,
                )
                continue

            # Simulate RTT flight before arrival fill against live order book
            if isinstance(self.feed, ReplaySmokeFeedSource):
                self.feed.set_arrival_clock()
                exec_res = self.adapter.execute(intent, risk_dec.sized_usd, ctx)
            else:
                exec_res = await self.adapter.execute_with_rtt(
                    intent,
                    risk_dec.sized_usd,
                    ctx,
                    sleep_fn=self._sleep_fn,
                )

            fill: FillResult = exec_res["fill"]
            if not fill.filled:
                self._record_skip(
                    mkt=mkt,
                    dec_ts=now_ts_ns,
                    skip_reason=f"fill:{fill.reason}",
                    model_prob=intent.model_prob,
                    market_price=intent.market_price,
                    raw_edge=intent.raw_edge,
                    shrunk_prob=risk_dec.shrunk_prob,
                    side=intent.side,
                    outcome=intent.outcome,
                    order_type=intent.order_type,
                    limit_price=intent.limit_price,
                    features=intent.features,
                )
                continue

            self.portfolio.open_exposure_usd += fill.filled_usd
            self.portfolio.exposure_by_asset[mkt.asset] += fill.filled_usd
            self.portfolio.exposure_by_window[mkt.slug] += fill.filled_usd
            self._total_fees_usd += fill.fee_usd
            self._total_latency_cost_usd += float(exec_res.get("latency_cost_usd") or 0.0)

            trade_row = {
                "run_id": self.run_id,
                "market_slug": mkt.slug,
                "condition_id": mkt.condition_id,
                "asset": mkt.asset,
                "timeframe": mkt.timeframe,
                "decision_ts_ns": now_ts_ns,
                "window_end_ts_ns": mkt.end_ts_ns,
                "decision": "TRADE",
                "status": "OPEN",
                "skip_reason": None,
                "side": intent.side,
                "outcome": intent.outcome,
                "order_type": intent.order_type,
                "model_prob": intent.model_prob,
                "market_price": intent.market_price,
                "theoretical_mid": intent.market_price,
                "decision_limit_price": intent.limit_price,
                "arrival_best_bid": exec_res.get("arrival_best_bid"),
                "arrival_best_ask": exec_res.get("arrival_best_ask"),
                "raw_edge": intent.raw_edge,
                "shrunk_prob": risk_dec.shrunk_prob,
                "sized_usd": risk_dec.sized_usd,
                "filled_shares": fill.filled_shares,
                "filled_usd": fill.filled_usd,
                "avg_fill_price": fill.avg_fill_price,
                "realized_slippage_vs_mid": exec_res.get("realized_slippage_vs_mid"),
                "fee_usd": fill.fee_usd,
                "latency_cost_usd": exec_res.get("latency_cost_usd"),
                "realized_outcome": None,
                "pnl_usd": None,
                "settled_ts_ns": None,
                "git_commit": self.git_commit,
                "config_hash": self.config_hash,
                "features": intent.features,
            }
            self.store.record_decision(trade_row)
            self._open_positions[mkt.slug] = trade_row
            self._snapshot_equity(now_ts_ns)
            log.info(
                "shadow_paper_trade_opened",
                slug=mkt.slug,
                outcome=intent.outcome,
                side=intent.side,
                sized_usd=round(fill.filled_usd, 2),
                avg_price=round(fill.avg_fill_price, 4),
                fee_usd=round(fill.fee_usd, 4),
                equity_usd=round(self.portfolio.equity_usd, 2),
            )
        return processed

    def settle_resolved_markets(self) -> int:
        """Settle all open virtual positions and skipped forecast records once Gamma resolves them."""
        resolved = self.feed.get_resolved_outcomes()
        now_ts_ns = self.feed.current_ts_ns()
        settled_count = 0

        # 1. Settle open positions first
        for slug, pos in list(self._open_positions.items()):
            if slug not in resolved:
                continue
            win_out, res_ts_ns, _final_px = resolved[slug]
            pnl_usd = settle_binary_position(
                outcome_bought=str(pos["outcome"]),
                side=str(pos["side"]),
                filled_shares=float(pos["filled_shares"]),
                filled_usd=float(pos["filled_usd"]),
                fee_usd=float(pos["fee_usd"]),
                winning_outcome=win_out,
            )
            self.portfolio.record_settlement(
                pnl_usd,
                str(pos["asset"]),
                slug,
                float(pos["filled_usd"]),
                self.risk_config.losing_streak_limit,
                self.risk_config.cooldown_windows,
            )
            self._realized_pnl_total += pnl_usd
            self.store.settle_decision(
                run_id=self.run_id,
                market_slug=slug,
                winning_outcome=win_out,
                pnl_usd=pnl_usd,
                settled_ts_ns=res_ts_ns or now_ts_ns,
                new_status="SETTLED",
            )
            self._open_positions.pop(slug, None)
            self._settled_slugs.add(slug)
            settled_count += 1
            self._snapshot_equity(res_ts_ns or now_ts_ns)
            log.info(
                "shadow_paper_position_settled",
                slug=slug,
                winning_outcome=win_out,
                pnl_usd=round(pnl_usd, 4),
                equity_usd=round(self.portfolio.equity_usd, 2),
            )

        # 2. Populate realized_outcome on skipped markets for full Brier tracking
        for row in self.store.load_decisions(self.run_id):
            slug = str(row["market_slug"])
            if row["decision"] == "SKIP" and row["realized_outcome"] is None and slug in resolved:
                win_out, res_ts_ns, _ = resolved[slug]
                self.store.settle_decision(
                    run_id=self.run_id,
                    market_slug=slug,
                    winning_outcome=win_out,
                    pnl_usd=None,
                    settled_ts_ns=res_ts_ns or now_ts_ns,
                    new_status="SKIPPED",
                )
        return settled_count

    def build_report(self) -> dict[str, Any]:
        """Compute full shadow session report from SQLite state."""
        decisions = self.store.load_decisions(self.run_id)
        eq_snaps = self.store.load_equity_snapshots(self.run_id)
        run_row = self.store.load_run_row(self.run_id) or {}

        trades = [d for d in decisions if d["decision"] == "TRADE"]
        settled = [d for d in trades if d["status"] == "SETTLED"]
        open_trades = [d for d in trades if d["status"] == "OPEN"]
        skips = [d for d in decisions if d["decision"] == "SKIP"]

        turnover = sum(float(d.get("filled_usd") or 0.0) for d in settled)
        realized_pnl = sum(float(d.get("pnl_usd") or 0.0) for d in settled)
        fees_all = sum(float(d.get("fee_usd") or 0.0) for d in trades)
        lat_all = sum(float(d.get("latency_cost_usd") or 0.0) for d in trades)
        slips = [
            float(d["realized_slippage_vs_mid"])
            for d in trades
            if d.get("realized_slippage_vs_mid") is not None
        ]
        max_dd_pct = max((float(s["drawdown_pct"]) for s in eq_snaps), default=0.0)

        skip_counts = Counter(str(d.get("skip_reason") or "unknown") for d in skips)

        # Brier tracking across all resolved decisions where Up-aligned probability is recorded
        import numpy as np

        f_probs: list[float] = []
        m_probs: list[float] = []
        y_vals: list[int] = []
        for d in decisions:
            ro = d.get("realized_outcome")
            mp = d.get("model_prob")
            mkt_p = d.get("market_price")
            if ro not in ("Up", "Down") or mp is None or mkt_p is None:
                continue
            y = 1 if ro == "Up" else 0
            if d["decision"] == "TRADE" and d.get("outcome") == "Down":
                f_probs.append(1.0 - float(mp))
                m_probs.append(1.0 - float(mkt_p))
            else:
                f_probs.append(float(mp))
                m_probs.append(float(mkt_p))
            y_vals.append(y)

        b_model = round(brier_score(np.array(f_probs), np.array(y_vals)), 5) if y_vals else None
        b_mkt = round(brier_score(np.array(m_probs), np.array(y_vals)), 5) if y_vals else None

        return {
            "mode_header": SHADOW_MODE_HEADER,
            "banner": build_readonly_banner(self.config.initial_bankroll_usd),
            "run_id": self.run_id,
            "git_commit": self.git_commit,
            "config_hash": self.config_hash,
            "started_utc": run_row.get("started_utc"),
            "generated_utc": dt.datetime.now(dt.UTC).isoformat(),
            "strategy_name": self.config.strategy_name,
            "initial_bankroll_usd": self.config.initial_bankroll_usd,
            "final_equity_usd": round(self.portfolio.equity_usd, 4),
            "peak_equity_usd": round(self.portfolio.peak_equity_usd, 4),
            "realized_pnl_usd": round(realized_pnl, 4),
            "net_roi_pct": round((realized_pnl / turnover) * 100.0, 3) if turnover > 0.0 else 0.0,
            "turnover_usd": round(turnover, 4),
            "max_drawdown_pct": round(max_dd_pct, 3),
            "total_fees_usd": round(fees_all, 4),
            "total_latency_cost_usd": round(lat_all, 4),
            "mean_realized_slippage_vs_mid_pp": round(sum(slips) / len(slips), 5) if slips else 0.0,
            "n_decisions": len(decisions),
            "n_trades": len(trades),
            "n_settled": len(settled),
            "n_open_pending": len(open_trades),
            "n_skipped": len(skips),
            "lockout_count": self._lockout_count,
            "skip_reason_counts": dict(skip_counts),
            "risk_trigger_counts": dict(self.risk_mgr.trigger_counts),
            "brier_model": b_model,
            "brier_market": b_mkt,
            "feed_health": self.feed.get_health_stats(),
            "db_path": str(self.config.db_path),
        }

    async def run(self) -> dict[str, Any]:
        """Run the shadow paper dry-run until duration elapses, smoke stream finishes, or stopped."""
        banner = build_readonly_banner(self.config.initial_bankroll_usd)
        print(banner, flush=True)
        log.info(
            "shadow_paper_started",
            banner=banner,
            mode_header=SHADOW_MODE_HEADER,
            run_id=self.run_id,
            bankroll_usd=self.config.initial_bankroll_usd,
            duration_hours=self.config.duration_hours,
            strategy=self.config.strategy_name,
            db_path=str(self.config.db_path),
        )

        status = "completed"
        await self.feed.start()
        self._snapshot_equity(self.feed.current_ts_ns())

        try:
            if isinstance(self.feed, (SyntheticSmokeFeedSource, ReplaySmokeFeedSource)):
                while not self._stop_event.is_set() and self.feed.advance_next_window():
                    await self.evaluate_due_markets()
                    self.settle_resolved_markets()
            else:
                deadline = time.monotonic() + (self.config.duration_hours * 3600.0)
                while not self._stop_event.is_set():
                    await self.evaluate_due_markets()
                    self.settle_resolved_markets()
                    rem = deadline - time.monotonic()
                    if rem <= 0.0:
                        break
                    try:
                        await asyncio.wait_for(
                            self._stop_event.wait(),
                            timeout=min(self.config.engine_tick_seconds, rem),
                        )
                    except TimeoutError:
                        pass
        except asyncio.CancelledError:
            status = "interrupted"
            raise
        except KeyboardInterrupt:
            status = "interrupted"
        finally:
            self.settle_resolved_markets()
            self._snapshot_equity(self.feed.current_ts_ns())
            await self.feed.stop()
            report = self.build_report()
            self.store.finish_run(
                run_id=self.run_id,
                status="interrupted" if self._stop_event.is_set() and status == "completed" else status,
                final_equity_usd=self.portfolio.equity_usd,
                summary=report,
            )
            self.config.report_path.parent.mkdir(parents=True, exist_ok=True)
            self.config.report_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
            if self._owns_store:
                self.store.close()
        return report


async def run_shadow_paper(
    config: ShadowPaperConfig,
    *,
    feed_source: ShadowFeedSource | None = None,
    n_smoke_windows: int = 72,
    dry_smoke: bool = False,
    replay_smoke: bool = False,
    raw_dir: Path = Path("data/raw"),
    metadata_db: Path = Path("data/metadata.sqlite"),
    cache_dir: Path = Path("research_out/cache"),
    freeze_ts_ns: int = DEFAULT_FREEZE_TS_NS,
    run_id: str | None = None,
    resume: bool = False,
) -> dict[str, Any]:
    """Async entrypoint executing live shadow paper, dry-smoke, or replay-smoke mode."""
    if feed_source is None:
        if dry_smoke:
            feed_source = SyntheticSmokeFeedSource(
                n_windows=n_smoke_windows,
                decision_offset_s=config.decision_offset_from_end_s,
                rtt_ms=0.0,
            )
        elif replay_smoke:
            feed_source = ReplaySmokeFeedSource.from_recorded_data(
                raw_dir=raw_dir,
                metadata_db=metadata_db,
                cache_dir=cache_dir,
                freeze_ts_ns=freeze_ts_ns,
                decision_offset_s=config.decision_offset_from_end_s,
                latency_ns=int(config.default_rtt_ms * 1_000_000),
            )
        else:
            feed_source = PublicLiveFeedSource(config)

    engine = ShadowPaperEngine(
        config=config,
        feed_source=feed_source,
        run_id=run_id,
        resume=resume,
    )

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, engine.request_stop)
        except NotImplementedError:
            pass

    return await engine.run()


def _build_cli_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Read-Only $25 Shadow Paper Dry-Run Engine (public streams only; zero live orders)."
    )
    parser.add_argument("--bankroll", type=float, default=25.0, help="Virtual bankroll in USD (default: 25.0).")
    parser.add_argument("--duration-hours", type=float, default=18.0, help="Duration in hours (default: 18.0).")
    parser.add_argument(
        "--strategy",
        choices=["naive_phi", "naive_phi_twap", "buy_favorite", "passive_observer", "passive_maker"],
        default="naive_phi",
    )
    parser.add_argument("--decision-offset-s", "--offset-s", dest="decision_offset_s", type=float, default=300.0)
    parser.add_argument("--timeframes", type=str, default="15m", help="Comma-separated timeframes (default: 15m).")
    parser.add_argument("--max-bet-usd", type=float, default=None, help="Max virtual bet USD (default: 10%% of bankroll).")
    parser.add_argument("--min-net-edge-pp", type=float, default=0.02)
    parser.add_argument("--max-spread", type=float, default=0.05)
    parser.add_argument("--stale-lockout-s", type=float, default=10.0)
    parser.add_argument("--db-out", type=Path, default=Path("research_out/shadow_paper.sqlite"))
    parser.add_argument("--report-out", type=Path, default=Path("research_out/shadow_report.json"))
    parser.add_argument("--run-id", type=str, default=None)
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--dry-smoke", action="store_true", help="Run 18h-equivalent synthetic offline smoke test.")
    parser.add_argument("--replay-smoke", action="store_true", help="Run offline smoke test against recorded data.")
    parser.add_argument("--smoke-windows", type=int, default=72, help="Windows to simulate in --dry-smoke (72 = 18h).")
    parser.add_argument("--raw-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--metadata-db", type=Path, default=Path("data/metadata.sqlite"))
    parser.add_argument("--cache-dir", type=Path, default=Path("research_out/cache"))
    parser.add_argument("--freeze-ts-ns", type=int, default=DEFAULT_FREEZE_TS_NS)
    parser.add_argument("--status", action="store_true", help="Inspect current shadow_paper.sqlite status and exit.")
    return parser


def run_shadow_cli(argv: Sequence[str] | None = None) -> int:
    """CLI helper callable via `python -m plopp.research.shadow` or from `plopp.cli`."""
    parser = _build_cli_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)

    if args.status:
        status_info = inspect_shadow_db(args.db_out, run_id=args.run_id)
        print(json.dumps(status_info, indent=2))
        return 0

    max_bet = (
        float(args.max_bet_usd)
        if args.max_bet_usd is not None
        else round(float(args.bankroll) * 0.10, 4)
    )
    tfs = [t.strip().lower() for t in str(args.timeframes).split(",") if t.strip()]
    cfg = ShadowPaperConfig(
        initial_bankroll_usd=args.bankroll,
        strategy_name=args.strategy,
        duration_hours=args.duration_hours,
        decision_offset_from_end_s=args.decision_offset_s,
        timeframes=tfs,
        max_bet_usd=max_bet,
        min_net_edge_pp=args.min_net_edge_pp,
        max_spread=args.max_spread,
        stale_data_lockout_s=args.stale_lockout_s,
        db_path=args.db_out,
        report_path=args.report_out,
    )
    report = asyncio.run(
        run_shadow_paper(
            cfg,
            n_smoke_windows=args.smoke_windows,
            dry_smoke=bool(args.dry_smoke),
            replay_smoke=bool(args.replay_smoke),
            raw_dir=args.raw_dir,
            metadata_db=args.metadata_db,
            cache_dir=args.cache_dir,
            freeze_ts_ns=args.freeze_ts_ns,
            run_id=args.run_id,
            resume=bool(args.resume),
        )
    )
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(run_shadow_cli())
