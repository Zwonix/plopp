"""Async SQLite WAL metadata store for markets, fee schedules, telemetry, and crash resume."""

from __future__ import annotations

import asyncio
import json
import time
from pathlib import Path
from typing import Any, Self

import aiosqlite

_VALID_CHECKPOINT_MODES = frozenset({"PASSIVE", "FULL", "RESTART", "TRUNCATE"})

_DDL = """
PRAGMA busy_timeout=5000;
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;
PRAGMA foreign_keys=ON;
PRAGMA wal_autocheckpoint=1000;
PRAGMA temp_store=MEMORY;

CREATE TABLE IF NOT EXISTS markets (
    condition_id TEXT PRIMARY KEY,
    market_id TEXT,
    slug TEXT NOT NULL,
    asset TEXT NOT NULL,
    timeframe TEXT NOT NULL,
    question TEXT NOT NULL,
    description TEXT NOT NULL,
    resolution_source TEXT,
    price_to_beat REAL,
    final_price REAL,
    event_start_time TEXT,
    end_date TEXT,
    outcomes_json TEXT NOT NULL,
    clob_token_ids_json TEXT NOT NULL,
    tick_size REAL,
    min_order_size REAL,
    fees_enabled INTEGER,
    fee_type TEXT,
    closed INTEGER NOT NULL DEFAULT 0,
    resolution_status TEXT,
    winning_outcome TEXT,
    discovered_ts_ns INTEGER NOT NULL,
    resolved_ts_ns INTEGER,
    updated_ts_ns INTEGER NOT NULL,
    raw_json TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_markets_slug ON markets(slug);
CREATE INDEX IF NOT EXISTS idx_markets_closed ON markets(closed, resolution_status);
CREATE INDEX IF NOT EXISTS idx_markets_discovered_ts ON markets(discovered_ts_ns);
CREATE INDEX IF NOT EXISTS idx_markets_end_date ON markets(end_date, discovered_ts_ns);
CREATE INDEX IF NOT EXISTS idx_markets_unresolved ON markets(resolution_status, winning_outcome, event_start_time);

CREATE TABLE IF NOT EXISTS fee_snapshots (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    captured_ts_ns INTEGER NOT NULL,
    market_slug TEXT NOT NULL,
    condition_id TEXT NOT NULL,
    token_id TEXT NOT NULL,
    fee_type TEXT,
    taker_base_fee REAL,
    maker_base_fee REAL,
    rebates_share_bps REAL,
    clob_base_fee REAL,
    fee_schedule_json TEXT
);

CREATE INDEX IF NOT EXISTS idx_fee_snapshots_ts ON fee_snapshots(captured_ts_ns);
CREATE INDEX IF NOT EXISTS idx_fee_snapshots_slug_ts ON fee_snapshots(market_slug, captured_ts_ns);

CREATE TABLE IF NOT EXISTS gap_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    recv_ts_ns INTEGER NOT NULL,
    feed TEXT NOT NULL,
    stream TEXT NOT NULL,
    reason TEXT NOT NULL,
    expected_seq INTEGER,
    actual_seq INTEGER,
    gap_duration_ms REAL,
    details TEXT
);

CREATE INDEX IF NOT EXISTS idx_gap_events_feed_ts ON gap_events(feed, recv_ts_ns);
CREATE INDEX IF NOT EXISTS idx_gap_events_recv_ts ON gap_events(recv_ts_ns);
CREATE INDEX IF NOT EXISTS idx_gap_events_feed_reason ON gap_events(feed, reason);

CREATE TABLE IF NOT EXISTS latency_probes (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts_ns INTEGER NOT NULL,
    region TEXT NOT NULL,
    target TEXT NOT NULL,
    rtt_ms REAL,
    status_code INTEGER,
    error TEXT
);

CREATE INDEX IF NOT EXISTS idx_latency_probes_ts ON latency_probes(ts_ns, target);
CREATE INDEX IF NOT EXISTS idx_latency_probes_region_target ON latency_probes(region, target, rtt_ms);

CREATE TABLE IF NOT EXISTS clock_drift (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts_ns INTEGER NOT NULL,
    source TEXT NOT NULL,
    offset_ms REAL,
    error TEXT
);

CREATE INDEX IF NOT EXISTS idx_clock_drift_ts ON clock_drift(ts_ns);

CREATE TABLE IF NOT EXISTS feed_heartbeats (
    feed TEXT PRIMARY KEY,
    connected INTEGER NOT NULL,
    uptime_seconds REAL NOT NULL,
    total_messages INTEGER NOT NULL,
    gap_count INTEGER NOT NULL,
    last_msg_ts_ns INTEGER,
    last_exchange_ts_ms INTEGER,
    updated_ts_ns INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS recorder_runs (
    run_id TEXT PRIMARY KEY,
    region TEXT NOT NULL,
    started_ts_ns INTEGER NOT NULL,
    stopped_ts_ns INTEGER,
    clean_shutdown INTEGER NOT NULL DEFAULT 0,
    config_json TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_recorder_runs_started_ts ON recorder_runs(started_ts_ns DESC);
"""


class MetadataDB:
    """Async SQLite metadata and operational state database."""

    def __init__(
        self,
        db_path: Path,
        *,
        busy_timeout_ms: int = 5000,
        connect_timeout_seconds: float = 15.0,
    ) -> None:
        self._db_path = db_path
        self._busy_timeout_ms = max(0, int(busy_timeout_ms))
        self._connect_timeout_seconds = max(1.0, float(connect_timeout_seconds))
        self._conn: aiosqlite.Connection | None = None
        self._write_lock = asyncio.Lock()

    async def connect(self) -> None:
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = await aiosqlite.connect(
            str(self._db_path),
            timeout=self._connect_timeout_seconds,
        )
        try:
            conn.row_factory = aiosqlite.Row
            await conn.executescript(_DDL)
            await conn.execute(f"PRAGMA busy_timeout={self._busy_timeout_ms}")
            await conn.commit()
            self._conn = conn
        except Exception:
            await conn.close()
            self._conn = None
            raise

    async def checkpoint(self, mode: str = "PASSIVE") -> None:
        mode_norm = mode.strip().upper()
        if mode_norm not in _VALID_CHECKPOINT_MODES:
            raise ValueError(f"Unsupported SQLite WAL checkpoint mode: {mode!r}")
        async with self._write_lock:
            await self.conn.execute(f"PRAGMA wal_checkpoint({mode_norm})")

    async def close(self) -> None:
        conn = self._conn
        if conn is not None:
            try:
                async with self._write_lock:
                    try:
                        await conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                    except aiosqlite.Error:
                        pass
            finally:
                self._conn = None
                await conn.close()

    async def __aenter__(self) -> Self:
        await self.connect()
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    @property
    def conn(self) -> aiosqlite.Connection:
        if self._conn is None:
            raise RuntimeError("MetadataDB is not connected")
        return self._conn

    async def record_run_start(
        self, run_id: str, region: str, started_ts_ns: int, config_json: str
    ) -> None:
        async with self._write_lock:
            await self.conn.execute(
                """
                INSERT OR REPLACE INTO recorder_runs
                (run_id, region, started_ts_ns, stopped_ts_ns, clean_shutdown, config_json)
                VALUES (?, ?, ?, NULL, 0, ?)
                """,
                (run_id, region, started_ts_ns, config_json),
            )
            await self.conn.commit()

    async def record_run_stop(
        self, run_id: str, stopped_ts_ns: int, clean_shutdown: bool = True
    ) -> None:
        async with self._write_lock:
            await self.conn.execute(
                """
                UPDATE recorder_runs
                SET stopped_ts_ns = ?, clean_shutdown = ?
                WHERE run_id = ?
                """,
                (stopped_ts_ns, 1 if clean_shutdown else 0, run_id),
            )
            await self.conn.commit()

    async def upsert_market(self, market: dict[str, Any]) -> None:
        async with self._write_lock:
            await self.conn.execute(
                """
                INSERT INTO markets (
                    condition_id, market_id, slug, asset, timeframe, question, description,
                    resolution_source, price_to_beat, final_price, event_start_time, end_date,
                    outcomes_json, clob_token_ids_json, tick_size, min_order_size,
                    fees_enabled, fee_type, closed, resolution_status, winning_outcome,
                    discovered_ts_ns, resolved_ts_ns, updated_ts_ns, raw_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(condition_id) DO UPDATE SET
                    market_id = COALESCE(NULLIF(excluded.market_id, ''), markets.market_id),
                    resolution_source = COALESCE(
                        NULLIF(excluded.resolution_source, ''),
                        markets.resolution_source
                    ),
                    price_to_beat = COALESCE(excluded.price_to_beat, markets.price_to_beat),
                    final_price = COALESCE(excluded.final_price, markets.final_price),
                    event_start_time = COALESCE(excluded.event_start_time, markets.event_start_time),
                    end_date = COALESCE(excluded.end_date, markets.end_date),
                    tick_size = COALESCE(excluded.tick_size, markets.tick_size),
                    min_order_size = COALESCE(excluded.min_order_size, markets.min_order_size),
                    fees_enabled = MAX(COALESCE(markets.fees_enabled, 0), excluded.fees_enabled),
                    fee_type = COALESCE(excluded.fee_type, markets.fee_type),
                    closed = MAX(markets.closed, excluded.closed),
                    resolution_status = CASE
                        WHEN COALESCE(excluded.winning_outcome, markets.winning_outcome) IS NOT NULL
                            THEN 'resolved'
                        WHEN markets.resolution_status = 'resolved'
                            THEN 'resolved'
                        ELSE COALESCE(excluded.resolution_status, markets.resolution_status)
                    END,
                    winning_outcome = COALESCE(excluded.winning_outcome, markets.winning_outcome),
                    resolved_ts_ns = COALESCE(markets.resolved_ts_ns, excluded.resolved_ts_ns),
                    updated_ts_ns = MAX(markets.updated_ts_ns, excluded.updated_ts_ns),
                    raw_json = CASE
                        WHEN excluded.raw_json IS NOT NULL AND excluded.raw_json != '{}'
                            THEN excluded.raw_json
                        ELSE markets.raw_json
                    END
                """,
                (
                    market["condition_id"],
                    market.get("market_id"),
                    market["slug"],
                    market["asset"],
                    market["timeframe"],
                    market["question"],
                    market["description"],
                    market.get("resolution_source"),
                    market.get("price_to_beat"),
                    market.get("final_price"),
                    market.get("event_start_time"),
                    market.get("end_date"),
                    json.dumps(market["outcomes"]),
                    json.dumps(market["clob_token_ids"]),
                    market.get("tick_size"),
                    market.get("min_order_size"),
                    1 if market.get("fees_enabled") else 0,
                    market.get("fee_type"),
                    1 if market.get("closed") else 0,
                    market.get("resolution_status"),
                    market.get("winning_outcome"),
                    market["discovered_ts_ns"],
                    market.get("resolved_ts_ns"),
                    market["updated_ts_ns"],
                    market["raw_json"],
                ),
            )
            await self.conn.commit()

    async def mark_market_resolution_status(
        self, condition_id: str, resolution_status: str, updated_ts_ns: int
    ) -> None:
        async with self._write_lock:
            await self.conn.execute(
                """
                UPDATE markets
                SET resolution_status = ?, updated_ts_ns = MAX(updated_ts_ns, ?)
                WHERE condition_id = ?
                """,
                (resolution_status, updated_ts_ns, condition_id),
            )
            await self.conn.commit()

    async def get_unresolved_markets(self) -> list[dict[str, Any]]:
        """Used on startup/crash-resume to continue polling unresolved non-voided markets."""
        async with self.conn.execute(
            """
            SELECT * FROM markets
            WHERE (winning_outcome IS NULL OR COALESCE(resolution_status, '') != 'resolved')
              AND COALESCE(resolution_status, '') != 'voided_or_stale'
            ORDER BY event_start_time ASC
            """
        ) as cur:
            rows = await cur.fetchall()
            return [dict(r) for r in rows]

    async def insert_fee_snapshot(self, snap: dict[str, Any]) -> None:
        async with self._write_lock:
            await self.conn.execute(
                """
                INSERT INTO fee_snapshots (
                    captured_ts_ns, market_slug, condition_id, token_id, fee_type,
                    taker_base_fee, maker_base_fee, rebates_share_bps, clob_base_fee,
                    fee_schedule_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    snap["captured_ts_ns"],
                    snap["market_slug"],
                    snap["condition_id"],
                    snap["token_id"],
                    snap.get("fee_type"),
                    snap.get("taker_base_fee"),
                    snap.get("maker_base_fee"),
                    snap.get("rebates_share_bps"),
                    snap.get("clob_base_fee"),
                    snap.get("fee_schedule_json"),
                ),
            )
            await self.conn.commit()

    async def insert_gap_event(self, event: dict[str, Any]) -> None:
        async with self._write_lock:
            await self.conn.execute(
                """
                INSERT INTO gap_events (
                    recv_ts_ns, feed, stream, reason, expected_seq, actual_seq,
                    gap_duration_ms, details
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    event["recv_ts_ns"],
                    event["feed"],
                    event["stream"],
                    event["reason"],
                    event.get("expected_seq"),
                    event.get("actual_seq"),
                    event.get("gap_duration_ms"),
                    event.get("details", ""),
                ),
            )
            await self.conn.commit()

    async def insert_latency_probe(self, sample: dict[str, Any]) -> None:
        async with self._write_lock:
            await self.conn.execute(
                """
                INSERT INTO latency_probes (ts_ns, region, target, rtt_ms, status_code, error)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    sample["ts_ns"],
                    sample["region"],
                    sample["target"],
                    sample.get("rtt_ms"),
                    sample.get("status_code"),
                    sample.get("error", ""),
                ),
            )
            await self.conn.commit()

    async def insert_clock_drift(self, sample: dict[str, Any]) -> None:
        async with self._write_lock:
            await self.conn.execute(
                """
                INSERT INTO clock_drift (ts_ns, source, offset_ms, error)
                VALUES (?, ?, ?, ?)
                """,
                (
                    sample["ts_ns"],
                    sample["source"],
                    sample.get("offset_ms"),
                    sample.get("error", ""),
                ),
            )
            await self.conn.commit()

    async def upsert_feed_heartbeat(
        self,
        *,
        feed: str,
        connected: bool,
        uptime_seconds: float,
        total_messages: int,
        gap_count: int,
        last_msg_ts_ns: int | None,
        last_exchange_ts_ms: int | None,
        updated_ts_ns: int,
    ) -> None:
        async with self._write_lock:
            await self.conn.execute(
                """
                INSERT INTO feed_heartbeats (
                    feed, connected, uptime_seconds, total_messages, gap_count,
                    last_msg_ts_ns, last_exchange_ts_ms, updated_ts_ns
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(feed) DO UPDATE SET
                    connected = excluded.connected,
                    uptime_seconds = excluded.uptime_seconds,
                    total_messages = excluded.total_messages,
                    gap_count = excluded.gap_count,
                    last_msg_ts_ns = excluded.last_msg_ts_ns,
                    last_exchange_ts_ms = excluded.last_exchange_ts_ms,
                    updated_ts_ns = excluded.updated_ts_ns
                """,
                (
                    feed,
                    1 if connected else 0,
                    uptime_seconds,
                    total_messages,
                    gap_count,
                    last_msg_ts_ns,
                    last_exchange_ts_ms,
                    updated_ts_ns,
                ),
            )
            await self.conn.commit()

    async def get_daily_summary_snapshot(self, *, now_ns: int | None = None) -> dict[str, Any]:
        """Return a strictly read-only snapshot of markets, gaps, drifts, and heartbeats."""
        cutoff_now_ns = now_ns if now_ns is not None else time.time_ns()
        cutoff_24h_ns = cutoff_now_ns - 86_400 * 1_000_000_000

        async with self.conn.execute(
            """
            SELECT slug, event_start_time, end_date, price_to_beat, closed,
                   resolution_status, winning_outcome, discovered_ts_ns
            FROM markets
            WHERE discovered_ts_ns <= ?
            ORDER BY discovered_ts_ns ASC
            """,
            (cutoff_now_ns,),
        ) as cur:
            markets = [dict(r) for r in await cur.fetchall()]

        markets_today = sum(1 for m in markets if int(m["discovered_ts_ns"]) >= cutoff_24h_ns)

        async with self.conn.execute(
            """
            SELECT recv_ts_ns, feed, stream, reason, gap_duration_ms, details
            FROM gap_events
            WHERE recv_ts_ns <= ?
            ORDER BY recv_ts_ns ASC
            """,
            (cutoff_now_ns,),
        ) as cur:
            gaps = [dict(r) for r in await cur.fetchall()]

        async with self.conn.execute(
            """
            SELECT ts_ns, offset_ms
            FROM clock_drift
            WHERE ts_ns <= ? AND offset_ms IS NOT NULL AND ABS(offset_ms) > 100.0
            ORDER BY ts_ns ASC
            """,
            (cutoff_now_ns,),
        ) as cur:
            bad_clock_drifts = [dict(r) for r in await cur.fetchall()]

        async with self.conn.execute(
            """
            SELECT feed, connected, uptime_seconds, total_messages, gap_count,
                   last_msg_ts_ns, updated_ts_ns
            FROM feed_heartbeats
            ORDER BY feed ASC
            """
        ) as cur:
            feed_heartbeats = [dict(r) for r in await cur.fetchall()]

        async with self.conn.execute(
            """
            SELECT started_ts_ns, stopped_ts_ns
            FROM recorder_runs
            ORDER BY started_ts_ns DESC
            LIMIT 1
            """
        ) as cur:
            run_row = await cur.fetchone()

        run_elapsed_seconds: float | None = None
        if run_row is not None:
            end_ns = (
                int(run_row["stopped_ts_ns"])
                if run_row["stopped_ts_ns"] is not None
                else cutoff_now_ns
            )
            run_elapsed_seconds = max(1.0, (end_ns - int(run_row["started_ts_ns"])) / 1e9)

        return {
            "now_ns": cutoff_now_ns,
            "cutoff_24h_ns": cutoff_24h_ns,
            "markets_recorded_today": markets_today,
            "markets_recorded_total": len(markets),
            "markets": markets,
            "gaps": gaps,
            "bad_clock_drifts": bad_clock_drifts,
            "feed_heartbeats": feed_heartbeats,
            "run_elapsed_seconds": run_elapsed_seconds,
        }
