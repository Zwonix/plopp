"""Experiment runner with purged CV / walk-forward, 5 baselines, and R1 fair-value models."""

from __future__ import annotations

import math
import random
from typing import Any

import numpy as np

from plopp.research.fees import TimeVersionedFeeEngine
from plopp.research.registry import (
    ComputeBudgetExceededError,
    ExperimentRegistry,
    get_git_commit,
    stable_hash,
)
from plopp.research.risk import RiskConfig
from plopp.research.simulator import SimulationConfig, run_replay_simulation
from plopp.research.stats import norm_cdf, summarize_simulation
from plopp.research.strategy import DecisionContext, OrderIntent, Strategy


def logit(p: float, eps: float = 1e-4) -> float:
    pc = max(eps, min(1.0 - eps, p))
    return math.log(pc / (1.0 - pc))


def sigmoid(z: float) -> float:
    if z >= 0:
        ez = math.exp(-z)
        return 1.0 / (1.0 + ez)
    ez = math.exp(z)
    return ez / (1.0 + ez)


def fit_l2_logistic(X: np.ndarray, y: np.ndarray, l2: float = 1.0, max_iter: int = 40) -> np.ndarray:
    """Compact Newton-IRLS L2-regularized logistic regression (zero sklearn dependency)."""
    _n, d = X.shape
    w = np.zeros(d, dtype=float)
    reg = np.eye(d, dtype=float) * l2
    reg[0, 0] = 1e-4  # don't heavily shrink intercept
    for _ in range(max_iter):
        z = np.clip(X @ w, -20.0, 20.0)
        p = 1.0 / (1.0 + np.exp(-z))
        g = X.T @ (p - y) + reg @ w
        W = np.clip(p * (1.0 - p), 1e-6, 0.25)
        H = (X.T * W) @ X + reg
        try:
            step = np.linalg.solve(H, g)
        except np.linalg.LinAlgError:
            break
        w -= step
        if float(np.max(np.abs(step))) < 1e-6:
            break
    return w


def purged_kfold_splits(n: int, k: int = 5, embargo: int = 1) -> list[tuple[np.ndarray, np.ndarray]]:
    """Purged k-fold CV splits with embargo around test block boundaries."""
    if n < k:
        k = max(2, n)
    idx = np.arange(n)
    folds = np.array_split(idx, k)
    splits: list[tuple[np.ndarray, np.ndarray]] = []
    for test_idx in folds:
        if len(test_idx) == 0:
            continue
        t_lo = int(test_idx[0]) - embargo
        t_hi = int(test_idx[-1]) + embargo
        train_idx = idx[(idx < t_lo) | (idx > t_hi)]
        if len(train_idx) >= 3:
            splits.append((train_idx, test_idx))
    return splits


def naive_phi_prob(ctx: DecisionContext, twap_correction: bool = False) -> float:
    """Naive fair-value benchmark P(Up) = Phi(ln(S/K) / (sigma * sqrt(T_eff)))."""
    if ctx.spot_price <= 0 or ctx.strike_price <= 0 or ctx.seconds_to_expiry <= 0:
        return 0.5
    t_eff = ctx.seconds_to_expiry
    if twap_correction:
        # 60s TWAP averages the last 60s of spot, reducing effective residual variance near expiry
        twap_w = min(60.0, t_eff)
        t_eff = max(1.0, t_eff - (2.0 / 3.0) * twap_w)
    denom = max(1e-6, ctx.realized_vol_per_sqrt_s * math.sqrt(t_eff))
    z = math.log(ctx.spot_price / ctx.strike_price) / denom
    return max(0.01, min(0.99, norm_cdf(z)))


# --- Baseline & R1 Strategies (all use the exact same Strategy interface) ---

class Always50Strategy(Strategy):
    name = "baseline_always_50"
    version = "1.0"

    def on_decision(self, ctx: DecisionContext) -> OrderIntent | None:
        return None  # forecast-only baseline (0.50); never trades


class RandomBaselineStrategy(Strategy):
    name = "baseline_random"
    version = "1.0"

    def __init__(self, seed: int = 42) -> None:
        self._seed = seed
        self._rng = random.Random(seed)

    def params_dict(self) -> dict[str, Any]:
        return {"seed": self._seed}

    def on_decision(self, ctx: DecisionContext) -> OrderIntent | None:
        outcome = "Up" if self._rng.random() < 0.5 else "Down"
        book = ctx.up_book if outcome == "Up" else ctx.down_book
        if book.best_ask is None:
            return None
        return OrderIntent(
            outcome=outcome,
            side="BUY",
            order_type="TAKER",
            limit_price=book.best_ask,
            requested_usd=25.0,
            model_prob=0.55,
            market_price=book.mid_price or book.best_ask,
            raw_edge=0.05,
            reason="random_baseline",
        )


class BuyFavoriteStrategy(Strategy):
    name = "baseline_buy_favorite"
    version = "1.0"

    def on_decision(self, ctx: DecisionContext) -> OrderIntent | None:
        up_mid = ctx.up_book.mid_price
        dn_mid = ctx.down_book.mid_price
        if up_mid is None or dn_mid is None:
            return None
        outcome = "Up" if up_mid >= dn_mid else "Down"
        book = ctx.up_book if outcome == "Up" else ctx.down_book
        if book.best_ask is None:
            return None
        fav_p = max(up_mid, dn_mid)
        return OrderIntent(
            outcome=outcome,
            side="BUY",
            order_type="TAKER",
            limit_price=book.best_ask,
            requested_usd=25.0,
            model_prob=min(0.98, fav_p + 0.04),
            market_price=fav_p,
            raw_edge=0.04,
            reason="buy_favorite_baseline",
        )


class FairValueTakerStrategy(Strategy):
    """R1 Strategy: consumes pre-computed out-of-sample calibrated prob or online Phi formula."""

    def __init__(
        self,
        *,
        name: str,
        version: str = "1.0",
        oos_probs_by_slug: dict[str, float] | None = None,
        twap_correction: bool = False,
        min_edge: float = 0.015,
    ) -> None:
        self.name = name
        self.version = version
        self._oos_probs = oos_probs_by_slug
        self._twap = twap_correction
        self._min_edge = min_edge

    def params_dict(self) -> dict[str, Any]:
        return {"twap_correction": self._twap, "min_edge": self._min_edge}

    def predict_up_prob(self, ctx: DecisionContext) -> float:
        if self._oos_probs is not None and ctx.market_slug in self._oos_probs:
            return float(self._oos_probs[ctx.market_slug])
        return naive_phi_prob(ctx, twap_correction=self._twap)

    def on_decision(self, ctx: DecisionContext) -> OrderIntent | None:
        p_up = self.predict_up_prob(ctx)
        p_dn = 1.0 - p_up

        up_ask = ctx.up_book.best_ask
        dn_ask = ctx.down_book.best_ask
        up_mid = ctx.up_book.mid_price
        dn_mid = ctx.down_book.mid_price
        if up_ask is None or dn_ask is None or up_mid is None or dn_mid is None:
            return None

        edge_up = p_up - up_ask
        edge_dn = p_dn - dn_ask
        if edge_up >= edge_dn and edge_up >= self._min_edge:
            return OrderIntent(
                outcome="Up",
                side="BUY",
                order_type="TAKER",
                limit_price=up_ask,
                requested_usd=100.0,
                model_prob=p_up,
                market_price=up_mid,
                raw_edge=edge_up,
                reason=f"{self.name}:up_edge",
                features=dict(ctx.features),
            )
        if edge_dn > edge_up and edge_dn >= self._min_edge:
            return OrderIntent(
                outcome="Down",
                side="BUY",
                order_type="TAKER",
                limit_price=dn_ask,
                requested_usd=100.0,
                model_prob=p_dn,
                market_price=dn_mid,
                raw_edge=edge_dn,
                reason=f"{self.name}:down_edge",
                features=dict(ctx.features),
            )
        return None


def extract_glm_feature_value(ctx: DecisionContext, col: str) -> float:
    """Compute a single GLM feature identically in replay, paper, and live from DecisionContext."""
    up_mid = float(ctx.up_book.mid_price or 0.5)
    if col == "logit_mkt":
        return logit(up_mid)
    if col == "logit_phi":
        return logit(naive_phi_prob(ctx, twap_correction=False))
    if col == "logit_phi_twap":
        return logit(naive_phi_prob(ctx, twap_correction=True))
    if col == "ob_imbalance":
        return float(ctx.features.get("ob_imbalance", 0.0))
    if col == "trade_flow_imb":
        return float(ctx.features.get("trade_flow_imb", 0.0))
    if col == "ret_5s_bps":
        return float(ctx.features.get("ret_5s", 0.0)) * 10000.0
    if col == "vol_ratio":
        return float(ctx.features.get("vol_ratio", 1.0)) - 1.0
    if col == "hour_sin":
        return float(ctx.features.get("hour_sin", 0.0))
    if col == "hour_cos":
        return float(ctx.features.get("hour_cos", 1.0))
    return float(ctx.features.get(col, 0.0))


class GLMFairValueStrategy(FairValueTakerStrategy):
    """Parametric logistic GLM running strictly inside Strategy.on_decision(ctx) across all envs."""

    def __init__(
        self,
        *,
        name: str,
        feature_cols: list[str],
        mu: list[float],
        sd: list[float],
        weights: list[float],
        version: str = "1.0",
        min_edge: float = 0.015,
    ) -> None:
        super().__init__(name=name, version=version, twap_correction=False, min_edge=min_edge)
        self._cols = list(feature_cols)
        self._mu = [float(x) for x in mu]
        self._sd = [float(x) if abs(x) >= 1e-8 else 1.0 for x in sd]
        self._weights = [float(x) for x in weights]

    def params_dict(self) -> dict[str, Any]:
        return {
            "feature_cols": self._cols,
            "weights": [round(w, 6) for w in self._weights],
            "min_edge": self._min_edge,
        }

    def predict_up_prob(self, ctx: DecisionContext) -> float:
        z = self._weights[0]
        for idx, col in enumerate(self._cols):
            val = extract_glm_feature_value(ctx, col)
            std_val = (val - self._mu[idx]) / self._sd[idx]
            z += self._weights[idx + 1] * std_val
        p = sigmoid(max(-12.0, min(12.0, z)))
        return max(0.02, min(0.98, p))


class ExperimentRunner:
    """Config-driven experiment runner enforcing registration and compute-budget caps."""

    def __init__(
        self,
        *,
        registry: ExperimentRegistry,
        max_trials_per_run: int = 25,
    ) -> None:
        self.registry = registry
        self.max_trials_per_run = max_trials_per_run
        self._trials_this_run = 0

    def run_experiment(
        self,
        *,
        hypothesis_id: str,
        strategy: Strategy,
        markets: list[dict[str, Any]],
        n_markets_total: int,
        n_markets_excluded: int,
        spot_rows: list[dict[str, Any]],
        poly_snaps_by_slug: dict[str, dict[str, list[dict[str, Any]]]],
        poly_trades_by_slug: dict[str, list[dict[str, Any]]],
        binance_trades: list[dict[str, Any]],
        fee_engine: TimeVersionedFeeEngine,
        risk_config: RiskConfig,
        sim_config: SimulationConfig,
        forecast_probs_by_slug: dict[str, float],
        market_probs_by_slug: dict[str, float],
        data_window_hash: str,
        poly_deltas_by_slug: dict[str, dict[str, list[dict[str, Any]]]] | None = None,
    ) -> dict[str, Any]:
        # Hard enforcement: refuse unregistered hypotheses!
        self.registry.require_registered(hypothesis_id)

        if self._trials_this_run >= self.max_trials_per_run:
            raise ComputeBudgetExceededError(
                f"Compute budget cap ({self.max_trials_per_run} trials/run) exceeded."
            )
        self._trials_this_run += 1
        trial_num = self.registry.increment_trial_counter()

        git_commit = get_git_commit()
        cfg_hash = stable_hash(
            {
                "strategy": strategy.name,
                "version": strategy.version,
                "params": strategy.params_dict(),
                "risk": risk_config.model_dump(),
                "sim": {
                    "offset": sim_config.decision_offset_from_end_s,
                    "latency_ms": sim_config.latency_ms,
                    "fee_mult": sim_config.fee_multiplier,
                    "slip_mult": sim_config.slippage_multiplier,
                    "seed": sim_config.seed,
                },
            }
        )
        exp_id = f"{hypothesis_id}-t{trial_num:04d}-{cfg_hash[:6]}"

        sim_out = run_replay_simulation(
            strategy=strategy,
            markets=markets,
            spot_rows=spot_rows,
            poly_snaps_by_slug=poly_snaps_by_slug,
            poly_deltas_by_slug=poly_deltas_by_slug,
            poly_trades_by_slug=poly_trades_by_slug,
            binance_trades=binance_trades,
            fee_engine=fee_engine,
            risk_config=risk_config,
            sim_config=sim_config,
            git_commit=git_commit,
            config_hash=cfg_hash,
        )

        f_probs: list[float] = []
        m_probs: list[float] = []
        y_list: list[int] = []
        for m in markets:
            slug = m["slug"]
            if slug in forecast_probs_by_slug and slug in market_probs_by_slug:
                f_probs.append(float(forecast_probs_by_slug[slug]))
                m_probs.append(float(market_probs_by_slug[slug]))
                y_list.append(1 if m["winning_outcome"] == "Up" else 0)

        metrics = summarize_simulation(
            decisions=sim_out["decisions"],
            forecast_probs=f_probs,
            market_probs=m_probs,
            outcomes_y=y_list,
            n_markets_total=n_markets_total,
            n_markets_excluded=n_markets_excluded,
            global_trials=trial_num,
            bankroll_usd=risk_config.bankroll_usd,
        )
        metrics["risk_triggers"] = sim_out["risk_triggers"]
        metrics["oracle_disagreements"] = sim_out["oracle_disagreements"]
        metrics["final_equity_usd"] = sim_out["final_equity_usd"]

        self.registry.record_experiment(
            experiment_id=exp_id,
            hypothesis_id=hypothesis_id,
            trial_number=trial_num,
            git_commit=git_commit,
            config_hash=cfg_hash,
            data_window_hash=data_window_hash,
            status="completed",
            metrics=metrics,
        )
        self.registry.record_decisions(exp_id, sim_out["decisions"])
        return {
            "experiment_id": exp_id,
            "trial_number": trial_num,
            "is_underpowered": metrics["is_underpowered"],
            "power_label": metrics["power_label"],
            "promotion_eligible": metrics["promotion_eligible"],
            "metrics": metrics,
            "decisions": sim_out["decisions"],
        }
