"""Hard-coded Risk & Sizing Library (fractional Kelly max 0.25 + non-overridable limits)."""

from __future__ import annotations

import math
from collections import defaultdict
from dataclasses import dataclass, field

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from plopp.research.fees import TimeVersionedFeeEngine
from plopp.research.strategy import DecisionContext, OrderIntent


class RiskConfig(BaseModel):
    """Immutable risk limits that strategies cannot override."""

    model_config = ConfigDict(frozen=True, validate_assignment=True)

    bankroll_usd: float = Field(default=1000.0, gt=0.0)
    max_kelly_fraction: float = Field(default=0.25, gt=0.0, le=0.25)
    uncertainty_shrink: float = Field(default=0.5, gt=0.0, le=1.0)
    max_bet_usd: float = Field(default=100.0, gt=0.0)
    max_asset_usd: float = Field(default=200.0, gt=0.0)
    max_window_usd: float = Field(default=100.0, gt=0.0)
    max_total_exposure_usd: float = Field(default=400.0, gt=0.0)
    btc_eth_corr_cap_usd: float = Field(default=250.0, gt=0.0)
    min_net_edge: float = Field(default=0.005, ge=0.0)
    min_top_depth_usd: float = Field(default=10.0, ge=0.0)
    max_spread: float = Field(default=0.08, gt=0.0)
    daily_loss_limit_usd: float = Field(default=150.0, gt=0.0)
    max_drawdown_pct: float = Field(default=0.15, gt=0.0, le=1.0)
    losing_streak_limit: int = Field(default=5, ge=1)
    cooldown_windows: int = Field(default=2, ge=0)
    max_data_age_s: float = Field(default=12.0, gt=0.0)
    max_cross_source_diff_bps: float = Field(default=50.0, ge=0.0)
    min_price: float = Field(default=0.02, gt=0.0, lt=1.0)
    max_price: float = Field(default=0.98, gt=0.0, lt=1.0)

    @field_validator("max_kelly_fraction")
    @classmethod
    def _cap_kelly(cls, v: float) -> float:
        if not math.isfinite(v) or v <= 0.0 or v > 0.25:
            raise ValueError("max_kelly_fraction cannot exceed hard cap of 0.25")
        return v

    @model_validator(mode="after")
    def _check_price_bounds(self) -> RiskConfig:
        if self.min_price >= self.max_price:
            raise ValueError("min_price must be strictly less than max_price")
        return self


@dataclass
class PortfolioState:
    equity_usd: float
    peak_equity_usd: float
    daily_pnl_usd: float = 0.0
    current_day: str = ""
    open_exposure_usd: float = 0.0
    exposure_by_asset: dict[str, float] = field(default_factory=lambda: defaultdict(float))
    exposure_by_window: dict[str, float] = field(default_factory=lambda: defaultdict(float))
    losing_streak: int = 0
    cooldown_remaining: int = 0

    def reset_day_if_needed(self, day_utc: str) -> None:
        if self.current_day != day_utc:
            self.current_day = day_utc
            self.daily_pnl_usd = 0.0

    def record_settlement(self, pnl_usd: float, asset: str, slug: str, filled_usd: float, streak_limit: int, cooldown_w: int) -> None:
        self.equity_usd += pnl_usd
        self.peak_equity_usd = max(self.peak_equity_usd, self.equity_usd)
        self.daily_pnl_usd += pnl_usd
        self.open_exposure_usd = max(0.0, self.open_exposure_usd - filled_usd)
        self.exposure_by_asset[asset] = max(0.0, self.exposure_by_asset[asset] - filled_usd)
        self.exposure_by_window[slug] = max(0.0, self.exposure_by_window[slug] - filled_usd)
        if pnl_usd < 0:
            self.losing_streak += 1
            if self.losing_streak >= streak_limit:
                self.cooldown_remaining = cooldown_w
                self.losing_streak = 0
        elif pnl_usd > 0:
            self.losing_streak = 0


@dataclass(frozen=True, slots=True)
class RiskDecision:
    approved: bool
    sized_usd: float
    reason: str
    kelly_fraction_used: float = 0.0
    shrunk_prob: float = 0.5


def binary_kelly_fraction(prob_win: float, price: float) -> float:
    """Exact Kelly fraction for a binary contract bought at `price` paying $1 on win."""
    if (
        not math.isfinite(prob_win)
        or not math.isfinite(price)
        or price <= 0.0
        or price >= 1.0
        or prob_win <= price
    ):
        return 0.0
    # f* = (p - c) / (1 - c)
    return min(1.0, max(0.0, (prob_win - price) / (1.0 - price)))


class RiskManager:
    """Enforces hard-coded sizing, lockouts, and exposure caps."""

    def __init__(self, config: RiskConfig) -> None:
        self.config = config
        self.trigger_counts: dict[str, int] = defaultdict(int)

    def _reject(self, reason: str, shrunk_prob: float = 0.5) -> RiskDecision:
        self.trigger_counts[reason] += 1
        return RiskDecision(approved=False, sized_usd=0.0, reason=reason, shrunk_prob=shrunk_prob)

    def evaluate_and_size(
        self,
        intent: OrderIntent,
        ctx: DecisionContext,
        portfolio: PortfolioState,
        *,
        fee_multiplier: float = 1.0,
    ) -> RiskDecision:
        cfg = self.config

        # 1. Cooldown lockout
        if portfolio.cooldown_remaining > 0:
            portfolio.cooldown_remaining -= 1
            return self._reject("losing_streak_cooldown")

        # 2. Daily loss limit & drawdown breaker
        if portfolio.daily_pnl_usd <= -cfg.daily_loss_limit_usd:
            return self._reject("daily_loss_limit")
        dd = (portfolio.peak_equity_usd - portfolio.equity_usd) / max(1.0, portfolio.peak_equity_usd)
        if dd >= cfg.max_drawdown_pct:
            return self._reject("max_drawdown_breaker")

        # 3. Validate intent structure & finite numeric inputs before book/edge evaluation
        outcome = str(intent.outcome)
        side_u = str(intent.side).upper()
        order_type_u = str(intent.order_type).upper()
        if outcome not in ("Up", "Down") or side_u not in ("BUY", "SELL") or order_type_u not in ("TAKER", "MAKER"):
            return self._reject("invalid_order_intent")

        price = intent.limit_price
        if (
            not math.isfinite(price)
            or not math.isfinite(intent.model_prob)
            or not math.isfinite(intent.market_price)
            or not math.isfinite(intent.requested_usd)
            or not math.isfinite(ctx.spot_price)
            or not math.isfinite(ctx.cross_source_diff_bps)
            or not math.isfinite(fee_multiplier)
            or intent.model_prob < 0.0
            or intent.model_prob > 1.0
            or intent.market_price < 0.0
            or intent.market_price > 1.0
        ):
            return self._reject("invalid_numeric_input")

        # 4. Stale data, future-timestamp leak & cross-source disagreement lockouts
        book = ctx.up_book if outcome == "Up" else ctx.down_book
        if not book.synced:
            return self._reject("unsynced_book")
        spot_age_s = (ctx.decision_ts_ns - ctx.spot_recv_ts_ns) / 1e9
        book_age_s = (ctx.decision_ts_ns - book.recv_ts_ns) / 1e9
        if (
            spot_age_s < 0.0
            or book_age_s < 0.0
            or spot_age_s > cfg.max_data_age_s
            or book_age_s > cfg.max_data_age_s
        ):
            return self._reject("stale_data_lockout")
        if abs(ctx.cross_source_diff_bps) > cfg.max_cross_source_diff_bps:
            return self._reject("cross_source_disagreement")

        # 5. Anti-fat-finger price bounds & spread/depth checks
        if price < cfg.min_price or price > cfg.max_price:
            return self._reject("fat_finger_price_bounds")
        spread = book.spread
        if spread is None or not math.isfinite(spread) or spread <= 0.0 or spread > cfg.max_spread:
            return self._reject("max_spread_exceeded")
        top_levels = book.asks[:3] if side_u == "BUY" else book.bids[:3]
        top_depth_usd = sum(p * s for p, s in top_levels if p > 0.0 and s > 0.0)
        if top_depth_usd < cfg.min_top_depth_usd:
            return self._reject("min_depth_not_met")

        # 6. Uncertainty-shrunk probability & net-of-fee edge check (side-aware for BUY vs SELL)
        p_shrunk = intent.market_price + cfg.uncertainty_shrink * (intent.model_prob - intent.market_price)
        est_fee_per_share = TimeVersionedFeeEngine.compute_fee_usd(
            shares=1.0,
            price=price,
            is_maker=(order_type_u == "MAKER"),
            schedule=ctx.fee_schedule,
            fee_multiplier=fee_multiplier,
        )
        if side_u == "SELL":
            eff_win_prob = 1.0 - p_shrunk
            eff_cost = (1.0 - price) + est_fee_per_share
        else:
            eff_win_prob = p_shrunk
            eff_cost = price + est_fee_per_share

        net_edge = eff_win_prob - eff_cost
        if net_edge < cfg.min_net_edge:
            return self._reject("min_net_edge_not_met", shrunk_prob=p_shrunk)

        # 7. Fractional Kelly sizing (double defense-in-depth hard cap <= 0.25)
        hard_kelly_cap = min(0.25, cfg.max_kelly_fraction)
        full_k = binary_kelly_fraction(eff_win_prob, eff_cost)
        frac_k = min(hard_kelly_cap, full_k * hard_kelly_cap)
        if frac_k <= 0.0 or portfolio.equity_usd <= 0.0:
            return self._reject("zero_kelly_size", shrunk_prob=p_shrunk)

        # For BUY, risk/cost ~ filled_usd (= shares * price).
        # For SELL, short collateral at risk is shares * (1 - price + fee) = filled_usd * eff_cost / price.
        if side_u == "SELL":
            kelly_usd = (portfolio.equity_usd * frac_k) * (price / max(1e-6, eff_cost))
        else:
            kelly_usd = portfolio.equity_usd * frac_k
        desired_usd = min(intent.requested_usd, kelly_usd) if intent.requested_usd > 0 else kelly_usd

        asset_key = ctx.asset.lower()
        asset_exp = sum(v for k, v in portfolio.exposure_by_asset.items() if k.lower() == asset_key)
        max_bet_proceeds = (
            cfg.max_bet_usd * (price / max(1e-6, 1.0 - price))
            if side_u == "SELL" and price < 0.5
            else cfg.max_bet_usd
        )
        sized = min(
            desired_usd,
            cfg.max_bet_usd,
            max_bet_proceeds,
            max(0.0, cfg.max_window_usd - portfolio.exposure_by_window[ctx.market_slug]),
            max(0.0, cfg.max_asset_usd - asset_exp),
            max(0.0, cfg.max_total_exposure_usd - portfolio.open_exposure_usd),
        )

        # BTC/ETH correlated exposure cap (case-insensitive)
        if asset_key in ("btc", "eth"):
            corr_exp = sum(
                v for k, v in portfolio.exposure_by_asset.items() if k.lower() in ("btc", "eth")
            )
            sized = min(sized, max(0.0, cfg.btc_eth_corr_cap_usd - corr_exp))

        # Check min order size in shares
        if sized <= 0.0 or (sized / price) < ctx.min_order_size:
            return self._reject("exposure_or_min_size_cap", shrunk_prob=p_shrunk)

        if desired_usd > min(cfg.max_bet_usd, max_bet_proceeds) or intent.requested_usd > cfg.max_bet_usd:
            self.trigger_counts["max_bet_clamped"] += 1

        return RiskDecision(
            approved=True,
            sized_usd=round(sized, 2),
            reason="approved",
            kelly_fraction_used=frac_k,
            shrunk_prob=p_shrunk,
        )
