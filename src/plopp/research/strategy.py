"""Unified Strategy & EnvironmentAdapter interfaces shared across replay, paper, and live."""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any

from plopp.research.fees import FeeSchedule


@dataclass(frozen=True, slots=True)
class OrderBookView:
    """Immutable point-in-time L2 book view."""

    bids: tuple[tuple[float, float], ...]
    asks: tuple[tuple[float, float], ...]
    recv_ts_ns: int
    synced: bool = True

    @property
    def best_bid(self) -> float | None:
        return self.bids[0][0] if self.bids else None

    @property
    def best_ask(self) -> float | None:
        return self.asks[0][0] if self.asks else None

    @property
    def mid_price(self) -> float | None:
        bb, ba = self.best_bid, self.best_ask
        return (bb + ba) / 2.0 if (bb is not None and ba is not None) else None

    @property
    def spread(self) -> float | None:
        bb, ba = self.best_bid, self.best_ask
        return (ba - bb) if (bb is not None and ba is not None) else None


@dataclass(frozen=True, slots=True)
class DecisionContext:
    """Strictly point-in-time information available to a strategy at decision_ts_ns."""

    decision_ts_ns: int
    market_slug: str
    condition_id: str
    asset: str
    strike_price: float
    window_start_ts_ns: int
    window_end_ts_ns: int
    seconds_to_expiry: float
    tick_size: float
    min_order_size: float
    fee_schedule: FeeSchedule

    spot_price: float
    spot_recv_ts_ns: int
    realized_vol_per_sqrt_s: float

    up_book: OrderBookView
    down_book: OrderBookView

    features: dict[str, float] = field(default_factory=dict)
    cross_source_diff_bps: float = 0.0


@dataclass(frozen=True, slots=True)
class OrderIntent:
    """Strategy output intent; risk layer sizes and approves/rejects before execution."""

    outcome: str  # "Up" or "Down"
    side: str  # "BUY" (or "SELL")
    order_type: str  # "TAKER" or "MAKER"
    limit_price: float
    requested_usd: float
    model_prob: float
    market_price: float
    raw_edge: float
    reason: str = ""
    features: dict[str, float] = field(default_factory=dict)


class Strategy(ABC):
    """Same strategy interface runs in replay, paper, and (future) live environments."""

    name: str = "base"
    version: str = "0.1"

    def params_dict(self) -> dict[str, Any]:
        """Return hyper-parameters/weights for reproducibility hashing in ExperimentRunner."""
        return {}

    @abstractmethod
    def on_decision(self, ctx: DecisionContext) -> OrderIntent | None:
        """Return an OrderIntent or None (skip) given strictly point-in-time DecisionContext."""


class EnvironmentAdapter(ABC):
    """Environment boundary: ReplayAdapter (Phase 2), PaperAdapter (Phase 3), LiveAdapter."""

    mode: str = "replay"

    @abstractmethod
    def execute(self, intent: OrderIntent, sized_usd: float, ctx: DecisionContext) -> dict[str, Any]:
        """Simulate or route an approved order intent."""
