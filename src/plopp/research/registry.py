"""Hypothesis & experiment registry with global trial counter and holdout audit logging."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import sqlite3
import subprocess
from pathlib import Path
from typing import Any, Self


class UnregisteredHypothesisError(RuntimeError):
    """Raised when an experiment attempts to run without prior hypothesis registration."""


class ComputeBudgetExceededError(RuntimeError):
    """Raised when an experiment run exceeds its configured trial budget."""


_DDL = """
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;
PRAGMA foreign_keys=ON;
PRAGMA busy_timeout=30000;

CREATE TABLE IF NOT EXISTS hypotheses (
    hypothesis_id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    module TEXT NOT NULL,
    description TEXT NOT NULL,
    is_primary INTEGER NOT NULL DEFAULT 0,
    registered_utc TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS global_counters (
    name TEXT PRIMARY KEY,
    value INTEGER NOT NULL
);

INSERT OR IGNORE INTO global_counters (name, value) VALUES ('global_trials', 0);

CREATE TABLE IF NOT EXISTS holdout_state (
    dataset_key TEXT PRIMARY KEY,
    freeze_ts_ns INTEGER NOT NULL,
    consumed INTEGER NOT NULL DEFAULT 0,
    unlocked_utc TEXT,
    reason TEXT
);

CREATE TABLE IF NOT EXISTS data_access_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts_utc TEXT NOT NULL,
    caller TEXT NOT NULL,
    start_ts_ns INTEGER,
    end_ts_ns INTEGER,
    freeze_ts_ns INTEGER NOT NULL,
    holdout_requested INTEGER NOT NULL,
    allowed INTEGER NOT NULL,
    reason TEXT
);

CREATE TABLE IF NOT EXISTS experiments (
    experiment_id TEXT PRIMARY KEY,
    hypothesis_id TEXT NOT NULL,
    trial_number INTEGER NOT NULL,
    git_commit TEXT NOT NULL,
    config_hash TEXT NOT NULL,
    data_window_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    n_markets_total INTEGER,
    n_markets_excluded INTEGER,
    n_trades INTEGER,
    net_roi REAL,
    ci_low REAL,
    ci_high REAL,
    brier_model REAL,
    brier_market REAL,
    deflated_sharpe REAL,
    metrics_json TEXT NOT NULL,
    created_utc TEXT NOT NULL,
    FOREIGN KEY(hypothesis_id) REFERENCES hypotheses(hypothesis_id)
);

CREATE TABLE IF NOT EXISTS decisions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    experiment_id TEXT NOT NULL,
    market_slug TEXT NOT NULL,
    decision_ts_ns INTEGER NOT NULL,
    model_prob REAL,
    market_price REAL,
    edge REAL,
    decision TEXT NOT NULL,
    skip_reason TEXT,
    side TEXT,
    outcome TEXT,
    filled_usd REAL,
    avg_fill_price REAL,
    fee_usd REAL,
    slippage_pp REAL,
    realized_outcome TEXT,
    pnl_usd REAL,
    git_commit TEXT NOT NULL,
    config_hash TEXT NOT NULL,
    model_version TEXT NOT NULL,
    features_json TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_decisions_exp ON decisions(experiment_id);
"""


def get_git_commit() -> str:
    try:
        out = subprocess.check_output(
            ["git", "rev-parse", "--short", "HEAD"],
            stderr=subprocess.DEVNULL,
            text=True,
        ).strip()
        return out or "unknown"
    except (subprocess.SubprocessError, OSError):
        return "unknown"


def stable_hash(obj: Any) -> str:
    raw = json.dumps(obj, sort_keys=True, default=str).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:16]


class ExperimentRegistry:
    """SQLite-backed hypothesis registry, global trial counter, and experiment log."""

    def __init__(self, db_path: Path = Path("research_out/experiments.sqlite")) -> None:
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(str(self.db_path), timeout=30.0)
        self._conn.row_factory = sqlite3.Row
        self._conn.executescript(_DDL)
        self._conn.commit()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def close(self) -> None:
        self._conn.close()

    def register_hypothesis(
        self,
        *,
        hypothesis_id: str,
        title: str,
        module: str,
        description: str,
        is_primary: bool = False,
    ) -> None:
        if not hypothesis_id or not hypothesis_id.strip():
            raise ValueError("hypothesis_id must be a non-empty string")
        now_utc = dt.datetime.now(dt.UTC).isoformat()
        self._conn.execute(
            """
            INSERT OR IGNORE INTO hypotheses
            (hypothesis_id, title, module, description, is_primary, registered_utc)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (hypothesis_id, title, module, description, 1 if is_primary else 0, now_utc),
        )
        self._conn.commit()

    def is_registered(self, hypothesis_id: str) -> bool:
        row = self._conn.execute(
            "SELECT 1 FROM hypotheses WHERE hypothesis_id = ?", (hypothesis_id,)
        ).fetchone()
        return row is not None

    def require_registered(self, hypothesis_id: str) -> None:
        if not self.is_registered(hypothesis_id):
            raise UnregisteredHypothesisError(
                f"Hypothesis '{hypothesis_id}' must be registered BEFORE running an experiment."
            )

    def get_trial_count(self) -> int:
        row = self._conn.execute(
            "SELECT value FROM global_counters WHERE name = 'global_trials'"
        ).fetchone()
        return int(row["value"]) if row else 0

    def increment_trial_counter(self) -> int:
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            row = self._conn.execute(
                """
                INSERT INTO global_counters (name, value) VALUES ('global_trials', 1)
                ON CONFLICT(name) DO UPDATE SET value = value + 1
                RETURNING value
                """
            ).fetchone()
            self._conn.commit()
        except Exception:
            self._conn.rollback()
            raise
        return int(row["value"]) if row is not None else self.get_trial_count()

    def log_data_access(
        self,
        *,
        caller: str,
        start_ts_ns: int | None,
        end_ts_ns: int | None,
        freeze_ts_ns: int,
        holdout_requested: bool,
        allowed: bool,
        reason: str = "",
    ) -> None:
        now_utc = dt.datetime.now(dt.UTC).isoformat()
        self._conn.execute(
            """
            INSERT INTO data_access_log
            (ts_utc, caller, start_ts_ns, end_ts_ns, freeze_ts_ns, holdout_requested, allowed, reason)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                now_utc,
                caller,
                start_ts_ns,
                end_ts_ns,
                freeze_ts_ns,
                1 if holdout_requested else 0,
                1 if allowed else 0,
                reason,
            ),
        )
        self._conn.commit()

    def is_holdout_consumed(self, dataset_key: str) -> bool:
        row = self._conn.execute(
            "SELECT consumed FROM holdout_state WHERE dataset_key = ?", (dataset_key,)
        ).fetchone()
        return bool(row and row["consumed"])

    def mark_holdout_consumed(self, dataset_key: str, freeze_ts_ns: int, reason: str) -> None:
        now_utc = dt.datetime.now(dt.UTC).isoformat()
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            existing = self._conn.execute(
                "SELECT consumed FROM holdout_state WHERE dataset_key = ?", (dataset_key,)
            ).fetchone()
            if existing is not None and bool(existing["consumed"]):
                raise PermissionError(
                    f"Forward holdout '{dataset_key}' is already consumed and cannot be re-marked."
                )
            self._conn.execute(
                """
                INSERT INTO holdout_state (dataset_key, freeze_ts_ns, consumed, unlocked_utc, reason)
                VALUES (?, ?, 1, ?, ?)
                ON CONFLICT(dataset_key) DO UPDATE SET
                    consumed = 1,
                    unlocked_utc = excluded.unlocked_utc,
                    reason = excluded.reason
                WHERE holdout_state.consumed = 0
                """,
                (dataset_key, freeze_ts_ns, now_utc, reason),
            )
            self._conn.commit()
        except Exception:
            self._conn.rollback()
            raise

    def record_experiment(
        self,
        *,
        experiment_id: str,
        hypothesis_id: str,
        trial_number: int,
        git_commit: str,
        config_hash: str,
        data_window_hash: str,
        status: str,
        metrics: dict[str, Any],
    ) -> None:
        self.require_registered(hypothesis_id)
        now_utc = dt.datetime.now(dt.UTC).isoformat()
        self._conn.execute(
            """
            INSERT OR REPLACE INTO experiments (
                experiment_id, hypothesis_id, trial_number, git_commit, config_hash,
                data_window_hash, status, n_markets_total, n_markets_excluded, n_trades,
                net_roi, ci_low, ci_high, brier_model, brier_market, deflated_sharpe,
                metrics_json, created_utc
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                experiment_id,
                hypothesis_id,
                trial_number,
                git_commit,
                config_hash,
                data_window_hash,
                status,
                metrics.get("n_markets_total"),
                metrics.get("n_markets_excluded"),
                metrics.get("n_trades"),
                metrics.get("net_roi"),
                metrics.get("ci_low"),
                metrics.get("ci_high"),
                metrics.get("brier_model"),
                metrics.get("brier_market"),
                metrics.get("deflated_sharpe"),
                json.dumps(metrics, default=str),
                now_utc,
            ),
        )
        self._conn.commit()

    def record_decisions(self, experiment_id: str, rows: list[dict[str, Any]]) -> None:
        if not rows:
            return
        self._conn.executemany(
            """
            INSERT INTO decisions (
                experiment_id, market_slug, decision_ts_ns, model_prob, market_price,
                edge, decision, skip_reason, side, outcome, filled_usd, avg_fill_price,
                fee_usd, slippage_pp, realized_outcome, pnl_usd, git_commit,
                config_hash, model_version, features_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    experiment_id,
                    r["market_slug"],
                    r["decision_ts_ns"],
                    r.get("model_prob"),
                    r.get("market_price"),
                    r.get("edge"),
                    r["decision"],
                    r.get("skip_reason"),
                    r.get("side"),
                    r.get("outcome"),
                    r.get("filled_usd"),
                    r.get("avg_fill_price"),
                    r.get("fee_usd"),
                    r.get("slippage_pp"),
                    r.get("realized_outcome"),
                    r.get("pnl_usd"),
                    r["git_commit"],
                    r["config_hash"],
                    r["model_version"],
                    json.dumps(r.get("features", {}), default=str),
                )
                for r in rows
            ],
        )
        self._conn.commit()

    def summary(self) -> dict[str, Any]:
        """Read-only summary for the Dashboard 'Forskning' view."""
        trials = self.get_trial_count()
        n_exp = int(self._conn.execute("SELECT COUNT(*) FROM experiments").fetchone()[0])
        n_hyp = int(self._conn.execute("SELECT COUNT(*) FROM hypotheses").fetchone()[0])
        best_row = self._conn.execute(
            """
            SELECT experiment_id, hypothesis_id, trial_number, n_trades,
                   net_roi, ci_low, ci_high, brier_model, brier_market,
                   deflated_sharpe, created_utc
            FROM experiments
            WHERE status = 'completed' AND net_roi IS NOT NULL
            ORDER BY ci_low DESC, net_roi DESC
            LIMIT 1
            """
        ).fetchone()
        recent = [
            dict(r)
            for r in self._conn.execute(
                """
                SELECT experiment_id, hypothesis_id, trial_number, n_trades,
                       net_roi, ci_low, ci_high, brier_model, brier_market, created_utc
                FROM experiments
                ORDER BY trial_number DESC
                LIMIT 10
                """
            ).fetchall()
        ]
        return {
            "global_trials": trials,
            "experiments_count": n_exp,
            "hypotheses_count": n_hyp,
            "best": dict(best_row) if best_row else None,
            "recent": recent,
        }
