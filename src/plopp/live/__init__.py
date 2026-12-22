"""Isolated optional authenticated Polymarket CLOB live-test package.

This package is gated behind explicit opt-in flags (`--armed --i-accept-loss-of-funds`),
defaults strictly to `dry_run=True`, enforces hard `$25` capital/spend ceilings, and is
completely segregated from the read-only data recorder (`data/`) and research modules.
"""

from plopp.live.clob_client import (
    BalanceStatus,
    ClobExecutionResult,
    ClobGatewayProtocol,
    ClobOrderRequest,
    DryRunClobGateway,
    LiveClobCredentials,
    MarketExecutionParams,
    PyClobGateway,
    format_tick_size_str,
    parse_collateral_balance_response,
    quantize_limit_price,
    quantize_share_size,
)

__all__ = [
    "BalanceStatus",
    "ClobExecutionResult",
    "ClobGatewayProtocol",
    "ClobOrderRequest",
    "DryRunClobGateway",
    "LiveClobCredentials",
    "MarketExecutionParams",
    "PyClobGateway",
    "format_tick_size_str",
    "parse_collateral_balance_response",
    "quantize_limit_price",
    "quantize_share_size",
]
