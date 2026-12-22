"""Online drift detection and strictly causal Bayesian Thompson adaptivity evaluation."""

from __future__ import annotations

import math
from collections import deque
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Literal

import numpy as np

from plopp.research.stats import weighted_block_bootstrap_roi_ci


@dataclass(frozen=True, slots=True)
class ChannelDriftState:
    """Snapshot of a single two-sided Page-Hinkley / CUSUM monitoring stream."""

    n_samples: int
    rolling_mean: float
    baseline_mean: float
    pos_stat: float
    neg_stat: float
    drift_detected: bool
    direction: Literal["none", "up", "down"]
    n_alarms: int


class _TwoSidedPageHinkleyChannel:
    """Single-stream two-sided Page-Hinkley / CUSUM detector with causal baseline."""

    def __init__(
        self,
        *,
        threshold: float,
        delta: float,
        rolling_window: int = 1,
        min_samples: int = 10,
        target_mean: float | None = None,
        reset_on_drift: bool = False,
    ) -> None:
        if not math.isfinite(threshold) or threshold <= 0.0:
            raise ValueError(f"threshold must be finite and > 0, got {threshold}")
        if not math.isfinite(delta) or delta < 0.0:
            raise ValueError(f"delta must be finite and >= 0, got {delta}")
        if rolling_window < 1:
            raise ValueError(f"rolling_window must be >= 1, got {rolling_window}")
        if min_samples < 1:
            raise ValueError(f"min_samples must be >= 1, got {min_samples}")
        if target_mean is not None and not math.isfinite(target_mean):
            raise ValueError(f"target_mean must be finite when supplied, got {target_mean}")

        self.threshold = float(threshold)
        self.delta = float(delta)
        self.rolling_window = int(rolling_window)
        self.min_samples = int(min_samples)
        self.target_mean = float(target_mean) if target_mean is not None else None
        self.reset_on_drift = bool(reset_on_drift)

        self._window: deque[float] = deque(maxlen=self.rolling_window)
        self._n: int = 0
        self._mean: float = 0.0
        self._pos: float = 0.0
        self._neg: float = 0.0
        self._n_alarms: int = 0
        self._last_alarm_dir: Literal["none", "up", "down"] = "none"

    def reset(self) -> None:
        self._window.clear()
        self._n = 0
        self._mean = 0.0
        self._pos = 0.0
        self._neg = 0.0
        self._n_alarms = 0
        self._last_alarm_dir = "none"

    def state(self) -> ChannelDriftState:
        rolling_mean = float(sum(self._window) / len(self._window)) if self._window else 0.0
        baseline = self.target_mean if self.target_mean is not None else self._mean
        above_pos = self._pos >= self.threshold
        above_neg = self._neg >= self.threshold
        if above_pos or above_neg:
            direction: Literal["none", "up", "down"] = "up" if self._pos >= self._neg else "down"
            drifted = True
        else:
            direction = self._last_alarm_dir if self.reset_on_drift and self._n_alarms > 0 else "none"
            drifted = False
        return ChannelDriftState(
            n_samples=self._n,
            rolling_mean=rolling_mean,
            baseline_mean=baseline,
            pos_stat=self._pos,
            neg_stat=self._neg,
            drift_detected=drifted,
            direction=direction,
            n_alarms=self._n_alarms,
        )

    def update(self, value: float) -> ChannelDriftState:
        if not math.isfinite(value):
            return self.state()

        val = float(value)
        self._window.append(val)
        obs = float(sum(self._window) / len(self._window)) if self.rolling_window > 1 else val

        self._n += 1
        if self._n <= self.min_samples:
            self._mean += (obs - self._mean) / self._n
            self._last_alarm_dir = "none"
            return self.state()

        ref = self.target_mean if self.target_mean is not None else self._mean
        diff = obs - ref
        self._pos = max(0.0, self._pos + diff - self.delta)
        self._neg = max(0.0, self._neg - diff - self.delta)

        # Causal update of baseline mean after evaluating current observation
        self._mean += (obs - self._mean) / self._n

        above_pos = self._pos >= self.threshold
        above_neg = self._neg >= self.threshold
        if above_pos or above_neg:
            direction: Literal["none", "up", "down"] = "up" if self._pos >= self._neg else "down"
            self._n_alarms += 1
            if self.reset_on_drift:
                pos_snap, neg_snap = self._pos, self._neg
                self._pos = 0.0
                self._neg = 0.0
                self._last_alarm_dir = direction
                return ChannelDriftState(
                    n_samples=self._n,
                    rolling_mean=float(sum(self._window) / len(self._window)),
                    baseline_mean=ref,
                    pos_stat=pos_snap,
                    neg_stat=neg_snap,
                    drift_detected=True,
                    direction=direction,
                    n_alarms=self._n_alarms,
                )

        self._last_alarm_dir = "none"
        return self.state()


class CusumDriftDetector:
    """Two-sided Page-Hinkley / CUSUM detector on rolling `brier_diff` and ROI residuals."""

    def __init__(
        self,
        *,
        brier_threshold: float = 0.30,
        brier_delta: float = 0.015,
        roi_threshold: float = 4.5,
        roi_delta: float = 0.25,
        rolling_window: int = 1,
        min_samples: int = 10,
        brier_target: float | None = None,
        roi_target: float | None = None,
        reset_on_drift: bool = False,
    ) -> None:
        self._brier = _TwoSidedPageHinkleyChannel(
            threshold=brier_threshold,
            delta=brier_delta,
            rolling_window=rolling_window,
            min_samples=min_samples,
            target_mean=brier_target,
            reset_on_drift=reset_on_drift,
        )
        self._roi = _TwoSidedPageHinkleyChannel(
            threshold=roi_threshold,
            delta=roi_delta,
            rolling_window=rolling_window,
            min_samples=min_samples,
            target_mean=roi_target,
            reset_on_drift=reset_on_drift,
        )
        self._ever_drifted: bool = False
        self._alarm_history: list[dict[str, Any]] = []

    def reset(self) -> None:
        """Reset both channels and alarm history."""
        self._brier.reset()
        self._roi.reset()
        self._ever_drifted = False
        self._alarm_history.clear()

    def update(
        self,
        brier_diff: float | None = None,
        roi_residual: float | None = None,
        *,
        step_index: int | None = None,
    ) -> dict[str, Any]:
        """Update `brier_diff` and/or `roi_residual` channels and return current drift state."""
        b_state = self._brier.update(float(brier_diff)) if brier_diff is not None else self._brier.state()
        r_state = self._roi.update(float(roi_residual)) if roi_residual is not None else self._roi.state()

        drifted_channels: list[str] = []
        if b_state.drift_detected:
            drifted_channels.append("brier_diff")
        if r_state.drift_detected:
            drifted_channels.append("roi_residual")

        drift_now = bool(drifted_channels)
        if drift_now:
            self._ever_drifted = True
            self._alarm_history.append(
                {
                    "step_index": step_index,
                    "channels": list(drifted_channels),
                    "brier_direction": b_state.direction,
                    "roi_direction": r_state.direction,
                }
            )

        return {
            "drift_detected": drift_now,
            "any_drift_detected": self._ever_drifted,
            "drifted_channels": drifted_channels,
            "brier_diff": {
                "n_samples": b_state.n_samples,
                "rolling_mean": round(b_state.rolling_mean, 6),
                "baseline_mean": round(b_state.baseline_mean, 6),
                "pos_stat": round(b_state.pos_stat, 6),
                "neg_stat": round(b_state.neg_stat, 6),
                "drift_detected": b_state.drift_detected,
                "direction": b_state.direction,
                "n_alarms": b_state.n_alarms,
            },
            "roi_residual": {
                "n_samples": r_state.n_samples,
                "rolling_mean": round(r_state.rolling_mean, 6),
                "baseline_mean": round(r_state.baseline_mean, 6),
                "pos_stat": round(r_state.pos_stat, 6),
                "neg_stat": round(r_state.neg_stat, 6),
                "drift_detected": r_state.drift_detected,
                "direction": r_state.direction,
                "n_alarms": r_state.n_alarms,
            },
        }

    def summary(self) -> dict[str, Any]:
        """Return compact summary of current detector state and recorded drift alarms."""
        state = self.update(brier_diff=None, roi_residual=None)
        state["n_alarm_events"] = len(self._alarm_history)
        state["first_alarm"] = self._alarm_history[0] if self._alarm_history else None
        return state


class RollingLossMonitor:
    """Tracks rolling Brier score and Log Loss against an expected or market baseline."""

    def __init__(
        self,
        window: int = 50,
        *,
        expected_brier: float | None = None,
        expected_log_loss: float | None = None,
        alert_brier_excess: float = 0.03,
        alert_logloss_excess: float = 0.06,
        min_samples: int = 10,
    ) -> None:
        if window < 1:
            raise ValueError(f"window must be >= 1, got {window}")
        if min_samples < 1:
            raise ValueError(f"min_samples must be >= 1, got {min_samples}")
        self.window = int(window)
        self.expected_brier = float(expected_brier) if expected_brier is not None else None
        self.expected_log_loss = float(expected_log_loss) if expected_log_loss is not None else None
        self.alert_brier_excess = float(alert_brier_excess)
        self.alert_logloss_excess = float(alert_logloss_excess)
        self.min_samples = int(min_samples)

        self._brier_model_w: deque[float] = deque(maxlen=self.window)
        self._brier_base_w: deque[float] = deque(maxlen=self.window)
        self._ll_model_w: deque[float] = deque(maxlen=self.window)
        self._ll_base_w: deque[float] = deque(maxlen=self.window)
        self._n: int = 0
        self._sum_brier_model: float = 0.0
        self._sum_brier_base: float = 0.0
        self._sum_ll_model: float = 0.0
        self._sum_ll_base: float = 0.0

    def reset(self) -> None:
        self._brier_model_w.clear()
        self._brier_base_w.clear()
        self._ll_model_w.clear()
        self._ll_base_w.clear()
        self._n = 0
        self._sum_brier_model = 0.0
        self._sum_brier_base = 0.0
        self._sum_ll_model = 0.0
        self._sum_ll_base = 0.0

    def summary(self) -> dict[str, Any]:
        """Return current rolling and cumulative Brier & Log Loss diagnostics."""
        rn = len(self._brier_model_w)
        if rn == 0 or self._n == 0:
            return {
                "n_samples": 0,
                "rolling_n": 0,
                "rolling_brier_model": None,
                "rolling_brier_baseline": None,
                "rolling_brier_diff": None,
                "rolling_logloss_model": None,
                "rolling_logloss_baseline": None,
                "rolling_logloss_diff": None,
                "cumulative_brier_model": None,
                "cumulative_brier_baseline": None,
                "cumulative_logloss_model": None,
                "cumulative_logloss_baseline": None,
                "brier_degraded": False,
                "logloss_degraded": False,
                "alert": False,
            }

        rb_m = float(sum(self._brier_model_w) / rn)
        rb_b = float(sum(self._brier_base_w) / rn)
        rl_m = float(sum(self._ll_model_w) / rn)
        rl_b = float(sum(self._ll_base_w) / rn)
        b_diff = rb_m - rb_b
        l_diff = rl_m - rl_b
        b_deg = bool(rn >= self.min_samples and b_diff > self.alert_brier_excess)
        l_deg = bool(rn >= self.min_samples and l_diff > self.alert_logloss_excess)

        return {
            "n_samples": self._n,
            "rolling_n": rn,
            "rolling_brier_model": round(rb_m, 6),
            "rolling_brier_baseline": round(rb_b, 6),
            "rolling_brier_diff": round(b_diff, 6),
            "rolling_logloss_model": round(rl_m, 6),
            "rolling_logloss_baseline": round(rl_b, 6),
            "rolling_logloss_diff": round(l_diff, 6),
            "cumulative_brier_model": round(self._sum_brier_model / self._n, 6),
            "cumulative_brier_baseline": round(self._sum_brier_base / self._n, 6),
            "cumulative_logloss_model": round(self._sum_ll_model / self._n, 6),
            "cumulative_logloss_baseline": round(self._sum_ll_base / self._n, 6),
            "brier_degraded": b_deg,
            "logloss_degraded": l_deg,
            "alert": bool(b_deg or l_deg),
        }

    def update(
        self,
        model_prob: float,
        y: float,
        baseline_prob: float | None = None,
        *,
        eps: float = 1e-6,
    ) -> dict[str, Any]:
        """Record one binary forecast outcome and return updated rolling loss metrics."""
        pm = float(model_prob)
        yv = float(y)
        if not (math.isfinite(pm) and math.isfinite(yv)):
            return self.summary()

        y_bin = 1.0 if yv >= 0.5 else 0.0
        pm_c = min(1.0 - eps, max(eps, pm))
        b_m = (pm - y_bin) ** 2
        ll_m = -(y_bin * math.log(pm_c) + (1.0 - y_bin) * math.log(1.0 - pm_c))

        if baseline_prob is not None and math.isfinite(float(baseline_prob)):
            pb = float(baseline_prob)
            pb_c = min(1.0 - eps, max(eps, pb))
            b_b = (pb - y_bin) ** 2
            ll_b = -(y_bin * math.log(pb_c) + (1.0 - y_bin) * math.log(1.0 - pb_c))
        else:
            b_b = (
                self.expected_brier
                if self.expected_brier is not None
                else pm_c * (1.0 - pm_c)
            )
            ll_b = (
                self.expected_log_loss
                if self.expected_log_loss is not None
                else -(pm_c * math.log(pm_c) + (1.0 - pm_c) * math.log(1.0 - pm_c))
            )

        self._brier_model_w.append(b_m)
        self._brier_base_w.append(b_b)
        self._ll_model_w.append(ll_m)
        self._ll_base_w.append(ll_b)

        self._n += 1
        self._sum_brier_model += b_m
        self._sum_brier_base += b_b
        self._sum_ll_model += ll_m
        self._sum_ll_base += ll_b
        return self.summary()


def _project_capped_simplex(raw_weights: np.ndarray, max_weight: float) -> np.ndarray:
    """Normalize non-negative weights to sum to 1.0 while respecting per-arm `max_weight`."""
    k = len(raw_weights)
    if k == 0:
        return raw_weights
    cap = max(1.0 / k, min(1.0, float(max_weight)))
    w = np.maximum(0.0, raw_weights.astype(float))
    total = float(np.sum(w))
    if total <= 0.0:
        return np.full(k, 1.0 / k, dtype=float)
    w = w / total
    if cap >= 1.0 - 1e-12:
        return w

    fixed = np.zeros(k, dtype=bool)
    out = w.copy()
    for _ in range(k + 1):
        over = (~fixed) & (out > cap)
        if not np.any(over):
            break
        out[over] = cap
        fixed[over] = True
        rem_mass = max(0.0, 1.0 - float(np.sum(out[fixed])))
        free = ~fixed
        free_sum = float(np.sum(out[free]))
        if not np.any(free):
            break
        if free_sum > 0.0:
            out[free] = out[free] * (rem_mass / free_sum)
        else:
            out[free] = rem_mass / float(np.sum(free))
    return out / float(np.sum(out))


class BayesianThompsonAllocator:
    """Normal-Normal Bayesian shrinkage + Thompson sampling allocator across candidate arms."""

    def __init__(
        self,
        arms: Sequence[str],
        *,
        min_samples_per_arm: int = 20,
        prior_mean: float = 0.0,
        prior_strength: float = 20.0,
        prior_std: float = 0.5,
        prior_weights: Mapping[str, float] | None = None,
        thompson_draws: int = 256,
        max_weight: float = 1.0,
        seed: int = 42,
    ) -> None:
        arm_list = [str(a) for a in arms]
        if not arm_list:
            raise ValueError("arms must be non-empty")
        if len(set(arm_list)) != len(arm_list):
            raise ValueError("arms must contain unique names")
        if min_samples_per_arm < 0:
            raise ValueError(f"min_samples_per_arm must be >= 0, got {min_samples_per_arm}")
        if not math.isfinite(prior_mean):
            raise ValueError("prior_mean must be finite")
        if not math.isfinite(prior_strength) or prior_strength <= 0.0:
            raise ValueError("prior_strength must be > 0")
        if not math.isfinite(prior_std) or prior_std <= 0.0:
            raise ValueError("prior_std must be > 0")
        if thompson_draws < 1:
            raise ValueError("thompson_draws must be >= 1")

        self.arms: tuple[str, ...] = tuple(arm_list)
        self.min_samples_per_arm = int(min_samples_per_arm)
        self.prior_mean = float(prior_mean)
        self.prior_strength = float(prior_strength)
        self.prior_std = float(prior_std)
        self.thompson_draws = int(thompson_draws)
        self.max_weight = float(max_weight)
        self._rng = np.random.default_rng(seed)

        if prior_weights is not None:
            raw_pw = np.array([max(0.0, float(prior_weights.get(a, 0.0))) for a in self.arms], dtype=float)
            s_pw = float(np.sum(raw_pw))
            if s_pw <= 0.0:
                raw_pw = np.full(len(self.arms), 1.0 / len(self.arms), dtype=float)
            else:
                raw_pw = raw_pw / s_pw
        else:
            raw_pw = np.full(len(self.arms), 1.0 / len(self.arms), dtype=float)
        self._prior_weights: dict[str, float] = {
            a: float(w) for a, w in zip(self.arms, raw_pw)
        }

        self._counts: dict[str, int] = {a: 0 for a in self.arms}
        self._means: dict[str, float] = {a: 0.0 for a in self.arms}
        self._m2: dict[str, float] = {a: 0.0 for a in self.arms}

    @property
    def is_warmed_up(self) -> bool:
        """True only once every arm has accumulated at least `min_samples_per_arm` observations."""
        return all(self._counts[a] >= self.min_samples_per_arm for a in self.arms)

    def reset(self) -> None:
        for a in self.arms:
            self._counts[a] = 0
            self._means[a] = 0.0
            self._m2[a] = 0.0

    def update(self, arm: str, reward: float) -> None:
        """Update online Normal-Normal sufficient statistics for `arm` with realized `reward`."""
        if arm not in self._counts:
            raise KeyError(f"Unknown arm '{arm}'; expected one of {self.arms}")
        val = float(reward)
        if not math.isfinite(val):
            return
        n = self._counts[arm] + 1
        delta = val - self._means[arm]
        mean = self._means[arm] + delta / n
        delta2 = val - mean
        self._counts[arm] = n
        self._means[arm] = mean
        self._m2[arm] += delta * delta2

    def posterior_params(self) -> dict[str, tuple[float, float]]:
        """Return Bayesian shrunk `(posterior_mean, posterior_std)` for every arm."""
        n0 = self.prior_strength
        prior_var = self.prior_std ** 2
        params: dict[str, tuple[float, float]] = {}
        for arm in self.arms:
            n = self._counts[arm]
            post_mean = (n0 * self.prior_mean + n * self._means[arm]) / (n0 + n)
            eff_var = (n0 * prior_var + self._m2[arm]) / (n0 + max(0, n - 1))
            post_std = math.sqrt(max(1e-12, eff_var / (n0 + n)))
            params[arm] = (post_mean, post_std)
        return params

    def weights(self) -> dict[str, float]:
        """Return current allocation weights, strictly equal/prior until `min_samples_per_arm`."""
        if not self.is_warmed_up:
            return dict(self._prior_weights)

        post = self.posterior_params()
        means = np.array([post[a][0] for a in self.arms], dtype=float)
        stds = np.array([post[a][1] for a in self.arms], dtype=float)
        draws = self._rng.normal(
            loc=means[None, :],
            scale=stds[None, :],
            size=(self.thompson_draws, len(self.arms)),
        )
        winners = np.argmax(draws, axis=1)
        counts = np.bincount(winners, minlength=len(self.arms)).astype(float)
        raw_w = counts / float(self.thompson_draws)
        proj = _project_capped_simplex(raw_w, self.max_weight)
        return {a: float(w) for a, w in zip(self.arms, proj)}

    def select_arm(self) -> str:
        """Select a single arm: least-sampled during warmup, then Thompson draw argmax."""
        if not self.is_warmed_up:
            min_n = min(self._counts.values())
            candidates = [a for a in self.arms if self._counts[a] == min_n]
            idx = int(self._rng.integers(0, len(candidates)))
            return candidates[idx]
        post = self.posterior_params()
        best_arm = self.arms[0]
        best_draw = -float("inf")
        for arm in self.arms:
            mu, sd = post[arm]
            draw = float(self._rng.normal(mu, sd))
            if draw > best_draw:
                best_draw = draw
                best_arm = arm
        return best_arm

    def state(self) -> dict[str, Any]:
        post = self.posterior_params()
        return {
            "is_warmed_up": self.is_warmed_up,
            "min_samples_per_arm": self.min_samples_per_arm,
            "counts": dict(self._counts),
            "sample_means": {a: round(self._means[a], 6) for a in self.arms},
            "posterior_means": {a: round(post[a][0], 6) for a in self.arms},
            "posterior_stds": {a: round(post[a][1], 6) for a in self.arms},
        }


def _summarize_allocation_series(pnls: Sequence[float], stakes: Sequence[float]) -> dict[str, Any]:
    p_arr = np.asarray(pnls, dtype=float)
    s_arr = np.asarray(stakes, dtype=float)
    total_pnl = float(np.sum(p_arr)) if len(p_arr) else 0.0
    turnover = float(np.sum(s_arr)) if len(s_arr) else 0.0
    net_roi = float(total_pnl / turnover) if turnover > 0.0 else 0.0

    nz = s_arr > 0.0
    if int(np.sum(nz)) > 0:
        ci_low, ci_high = weighted_block_bootstrap_roi_ci(p_arr[nz], s_arr[nz], n_boot=2000, block_size=2)
    else:
        ci_low, ci_high = (0.0, 0.0)

    sd = float(np.std(p_arr, ddof=1)) if len(p_arr) >= 2 else 0.0
    sharpe = (float(np.mean(p_arr)) / sd) * math.sqrt(len(p_arr)) if sd > 1e-12 else 0.0

    return {
        "total_pnl_usd": round(total_pnl, 4),
        "turnover_usd": round(turnover, 4),
        "net_roi": round(net_roi, 6),
        "ci_low": round(ci_low, 6),
        "ci_high": round(ci_high, 6),
        "sharpe_step": round(sharpe, 4),
    }


def simulate_adaptivity_vs_equal(
    decisions_by_strategy: Mapping[str, Sequence[Mapping[str, Any]] | Sequence[float]],
    *,
    min_samples_per_arm: int = 20,
    prior_mean: float = 0.0,
    prior_strength: float = 20.0,
    prior_std: float = 0.5,
    thompson_draws: int = 256,
    max_weight: float = 1.0,
    seed: int = 42,
    include_history: bool = True,
) -> dict[str, Any]:
    """Simulate causal step-by-step Bayesian Thompson allocation vs equal-weight baseline.

    Supports either:
    - `Mapping[str, Sequence[dict]]` of replay decision logs (aligned chronologically by `decision_ts_ns`, `market_slug`), or
    - `Mapping[str, Sequence[float]]` of aligned per-step unit returns.
    """
    arms = list(decisions_by_strategy.keys())
    if not arms:
        return {
            "helps_out_of_sample": False,
            "n_steps": 0,
            "n_warmup_steps": 0,
            "n_post_warmup_steps": 0,
            "min_samples_per_arm": min_samples_per_arm,
            "arms": [],
            "adaptive": _summarize_allocation_series([], []),
            "equal_weight": _summarize_allocation_series([], []),
            "delta_pnl_usd": 0.0,
            "delta_net_roi": 0.0,
            "final_weights": {},
            "arm_counts": {},
            "arm_posterior_means": {},
        }

    # Detect numeric return series vs decision logs
    first_nonempty = next((v for v in decisions_by_strategy.values() if len(v) > 0), None)
    is_decision_logs = first_nonempty is not None and isinstance(first_nonempty[0], Mapping)

    timeline_steps: list[dict[str, tuple[float, float]]] = []
    if is_decision_logs:
        slug_ts: dict[str, int] = {}
        by_arm_slug: dict[str, dict[str, tuple[float, float]]] = {a: {} for a in arms}
        for arm in arms:
            rows = decisions_by_strategy[arm]
            for idx, raw in enumerate(rows):
                if not isinstance(raw, Mapping):
                    continue
                slug = str(raw.get("market_slug") or f"step-{idx}")
                ts_ns = int(raw.get("decision_ts_ns") or idx)
                if slug not in slug_ts or ts_ns < slug_ts[slug]:
                    slug_ts[slug] = ts_ns
                is_trade = str(raw.get("decision", "")).upper() == "TRADE"
                filled = float(raw.get("filled_usd") or 0.0) if is_trade else 0.0
                pnl = float(raw.get("pnl_usd") or 0.0) if (is_trade and filled > 0.0) else 0.0
                prev_p, prev_s = by_arm_slug[arm].get(slug, (0.0, 0.0))
                by_arm_slug[arm][slug] = (prev_p + pnl, prev_s + filled)

        ordered_slugs = sorted(slug_ts.keys(), key=lambda s: (slug_ts[s], s))
        for slug in ordered_slugs:
            timeline_steps.append({arm: by_arm_slug[arm].get(slug, (0.0, 0.0)) for arm in arms})
    else:
        n_steps = min(len(decisions_by_strategy[a]) for a in arms)
        for idx in range(n_steps):
            step_map: dict[str, tuple[float, float]] = {}
            for arm in arms:
                val = float(decisions_by_strategy[arm][idx])  # type: ignore[arg-type]
                step_map[arm] = (val if math.isfinite(val) else 0.0, 1.0)
            timeline_steps.append(step_map)

    n_total = len(timeline_steps)
    all_stakes = [s for step in timeline_steps for _, s in step.values() if s > 0.0]
    ref_stake = float(np.median(all_stakes)) if all_stakes else 1.0

    allocator = BayesianThompsonAllocator(
        arms=arms,
        min_samples_per_arm=min_samples_per_arm,
        prior_mean=prior_mean,
        prior_strength=prior_strength,
        prior_std=prior_std,
        thompson_draws=thompson_draws,
        max_weight=max_weight,
        seed=seed,
    )

    k = len(arms)
    eq_w = 1.0 / k
    adap_pnls: list[float] = []
    adap_stakes: list[float] = []
    eq_pnls: list[float] = []
    eq_stakes: list[float] = []
    weight_history: list[dict[str, float]] = []
    n_warmup = 0
    n_post = 0

    for step_data in timeline_steps:
        # 1. Strictly causal: query weights BEFORE seeing step outcome
        if allocator.is_warmed_up:
            n_post += 1
        else:
            n_warmup += 1
        w = allocator.weights()
        if include_history:
            weight_history.append({a: round(w[a], 6) for a in arms})

        # 2. Evaluate adaptive vs static equal-weight on step outcome
        a_pnl = 0.0
        a_stake = 0.0
        e_pnl = 0.0
        e_stake = 0.0
        for arm in arms:
            p_k, s_k = step_data[arm]
            a_pnl += w[arm] * p_k
            a_stake += w[arm] * s_k
            e_pnl += eq_w * p_k
            e_stake += eq_w * s_k
        adap_pnls.append(a_pnl)
        adap_stakes.append(a_stake)
        eq_pnls.append(e_pnl)
        eq_stakes.append(e_stake)

        # 3. Reveal step outcome to allocator AFTER scoring step
        for arm in arms:
            p_k, s_k = step_data[arm]
            reward_k = (p_k / ref_stake) if is_decision_logs else p_k
            allocator.update(arm, reward_k)

    adap_stats = _summarize_allocation_series(adap_pnls, adap_stakes)
    eq_stats = _summarize_allocation_series(eq_pnls, eq_stakes)
    post_adap_pnl = sum(adap_pnls[n_warmup:])
    post_eq_pnl = sum(eq_pnls[n_warmup:])
    post_adap_stake = sum(adap_stakes[n_warmup:])
    post_eq_stake = sum(eq_stakes[n_warmup:])
    post_adap_roi = (post_adap_pnl / post_adap_stake) if post_adap_stake > 0.0 else 0.0
    post_eq_roi = (post_eq_pnl / post_eq_stake) if post_eq_stake > 0.0 else 0.0

    helps_oos = bool(
        k >= 2
        and n_total > 0
        and n_post > 0
        and adap_stats["total_pnl_usd"] > eq_stats["total_pnl_usd"]
        and adap_stats["net_roi"] > eq_stats["net_roi"]
    )
    final_w = allocator.weights()
    alloc_state = allocator.state()

    out: dict[str, Any] = {
        "helps_out_of_sample": helps_oos,
        "n_steps": n_total,
        "n_warmup_steps": n_warmup,
        "n_post_warmup_steps": n_post,
        "min_samples_per_arm": min_samples_per_arm,
        "arms": arms,
        "adaptive": adap_stats,
        "equal_weight": eq_stats,
        "post_warmup": {
            "adaptive_pnl_usd": round(post_adap_pnl, 4),
            "equal_weight_pnl_usd": round(post_eq_pnl, 4),
            "adaptive_net_roi": round(post_adap_roi, 6),
            "equal_weight_net_roi": round(post_eq_roi, 6),
        },
        "delta_pnl_usd": round(adap_stats["total_pnl_usd"] - eq_stats["total_pnl_usd"], 4),
        "delta_net_roi": round(adap_stats["net_roi"] - eq_stats["net_roi"], 6),
        "final_weights": {a: round(final_w[a], 6) for a in arms},
        "arm_counts": alloc_state["counts"],
        "arm_posterior_means": alloc_state["posterior_means"],
    }
    if include_history:
        out["weight_history"] = weight_history
    return out
