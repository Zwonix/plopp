"""Typed Polymarket CLOB order-signing & submission wrapper (`py-clob-client` 0.34+)."""

from __future__ import annotations

import asyncio
import math
import uuid
from dataclasses import dataclass, field
from decimal import ROUND_CEILING, ROUND_DOWN, ROUND_FLOOR, Decimal, InvalidOperation
from typing import Any, Literal, Protocol

from pydantic import BaseModel, ConfigDict, Field, SecretStr, field_validator

VALID_TICK_SIZE_STRS = frozenset({"0.1", "0.01", "0.001", "0.0001"})
_SHARE_STEP = Decimal("0.01")
_USDC_DECIMALS = 6
_USDC_SCALE = Decimal(10**_USDC_DECIMALS)


def format_tick_size_str(tick_size: float | str | Decimal) -> str:
    """Normalize a market tick size onto Polymarket's literal set ('0.1', '0.01', '0.001', '0.0001')."""
    try:
        dec = Decimal(str(tick_size)).normalize()
    except (InvalidOperation, ValueError) as exc:
        raise ValueError(f"Invalid tick size: {tick_size!r}") from exc
    s = format(dec, "f")
    if "." in s:
        s = s.rstrip("0").rstrip(".")
    if s not in VALID_TICK_SIZE_STRS:
        raise ValueError(
            f"Unsupported Polymarket tick_size {tick_size!r}; expected one of {sorted(VALID_TICK_SIZE_STRS)}"
        )
    return s


def quantize_limit_price(price: float, tick_size: float | str | Decimal, side: str) -> float:
    """Snap limit price onto valid Polymarket tick grid using exact Decimal arithmetic."""
    if not math.isfinite(price):
        raise ValueError(f"Non-finite price: {price!r}")
    side_u = side.strip().upper()
    if side_u not in ("BUY", "SELL"):
        raise ValueError(f"Invalid order side: {side!r}")

    tick_str = format_tick_size_str(tick_size)
    tick_dec = Decimal(tick_str)
    lo = tick_dec
    hi = Decimal(1) - tick_dec

    price_dec = Decimal(str(price))
    steps = price_dec / tick_dec
    # Round conservatively toward better limit price: BUY floors, SELL ceils
    rounding = ROUND_FLOOR if side_u == "BUY" else ROUND_CEILING
    snapped_steps = steps.to_integral_value(rounding=rounding)
    snapped = snapped_steps * tick_dec
    clamped = min(hi, max(lo, snapped))
    return float(clamped)


def quantize_share_size(
    shares: float,
    *,
    min_order_size: float = 5.0,
    step: str = "0.01",
) -> float:
    """Floor share size to Polymarket 2-decimal precision and enforce >= min_order_size."""
    if not math.isfinite(shares) or shares <= 0.0:
        raise ValueError(f"Order shares must be finite and > 0, got {shares!r}")
    if not math.isfinite(min_order_size) or min_order_size <= 0.0:
        raise ValueError(f"min_order_size must be finite and > 0, got {min_order_size!r}")

    step_dec = Decimal(step)
    q = Decimal(str(shares)).quantize(step_dec, rounding=ROUND_DOWN)
    out = float(q)
    if out < float(min_order_size) - 1e-9:
        raise ValueError(
            f"Quantized share size {out:.4f} is below Polymarket minimum order size {min_order_size:.4f}"
        )
    return out


def _parse_usdc_raw_or_decimal(raw_val: Any, *, raw_decimals: int = _USDC_DECIMALS) -> float:
    """Convert Polymarket CLOB micro-USDC integer strings (or fractional decimals) to USD float."""
    if raw_val is None:
        return 0.0
    s = str(raw_val).strip()
    if not s:
        return 0.0
    try:
        dec = Decimal(s)
    except InvalidOperation as exc:
        raise ValueError(f"Invalid USDC amount string: {raw_val!r}") from exc
    if "." in s:
        return float(max(Decimal(0), dec))
    scale = Decimal(10**raw_decimals) if raw_decimals == _USDC_DECIMALS else _USDC_SCALE
    return float(max(Decimal(0), dec / scale))


def parse_collateral_balance_response(
    raw: dict[str, Any],
    *,
    raw_decimals: int = _USDC_DECIMALS,
) -> BalanceStatus:
    """Parse `GET /balance-allowance` COLLATERAL JSON payload into USD amounts."""
    if not isinstance(raw, dict):
        raise TypeError(f"Expected dict from get_balance_allowance, got {type(raw).__name__}")
    balance_usd = _parse_usdc_raw_or_decimal(raw.get("balance"), raw_decimals=raw_decimals)

    raw_allowances = raw.get("allowances")
    allowances_usd: dict[str, float] = {}
    if isinstance(raw_allowances, dict):
        for spender, val in raw_allowances.items():
            allowances_usd[str(spender)] = _parse_usdc_raw_or_decimal(val, raw_decimals=raw_decimals)
    elif raw.get("allowance") is not None:
        allowances_usd["default"] = _parse_usdc_raw_or_decimal(
            raw.get("allowance"), raw_decimals=raw_decimals
        )

    positive_vals = list(allowances_usd.values())
    min_allow = min(positive_vals) if positive_vals else 0.0
    max_allow = max(positive_vals) if positive_vals else 0.0
    return BalanceStatus(
        balance_usd=balance_usd,
        allowances_usd=allowances_usd,
        min_allowance_usd=min_allow,
        max_allowance_usd=max_allow,
    )


class LiveClobCredentials(BaseModel):
    """Runtime CLOB signer & optional API credentials (never persisted to YAML/git)."""

    model_config = ConfigDict(frozen=True)

    host: str = "https://clob.polymarket.com"
    chain_id: int = 137
    private_key: SecretStr
    signature_type: int = Field(default=0, ge=0, le=3)
    funder: str | None = None
    api_key: SecretStr | None = None
    api_secret: SecretStr | None = None
    api_passphrase: SecretStr | None = None

    @field_validator("host")
    @classmethod
    def _validate_host(cls, v: str) -> str:
        cleaned = v.strip().rstrip("/")
        if not cleaned.lower().startswith(("https://", "http://")):
            raise ValueError(f"Invalid CLOB host URL: {v!r}")
        return cleaned

    @field_validator("private_key")
    @classmethod
    def _validate_key_non_empty(cls, v: SecretStr) -> SecretStr:
        raw = v.get_secret_value().strip()
        if not raw:
            raise ValueError("PLOPP_LIVE_PRIVATE_KEY must not be empty")
        return SecretStr(raw)

    @field_validator("funder")
    @classmethod
    def _validate_funder(cls, v: str | None) -> str | None:
        if v is None:
            return None
        cleaned = v.strip()
        return cleaned or None

    @property
    def has_l2_creds(self) -> bool:
        return (
            self.api_key is not None
            and self.api_secret is not None
            and self.api_passphrase is not None
            and bool(self.api_key.get_secret_value().strip())
            and bool(self.api_secret.get_secret_value().strip())
            and bool(self.api_passphrase.get_secret_value().strip())
        )


@dataclass(frozen=True, slots=True)
class BalanceStatus:
    """Collateral balance and spender allowances in USD."""

    balance_usd: float
    allowances_usd: dict[str, float] = field(default_factory=dict)
    min_allowance_usd: float = 0.0
    max_allowance_usd: float = 0.0


@dataclass(frozen=True, slots=True)
class MarketExecutionParams:
    """Live CLOB execution rules for a specific outcome token_id."""

    token_id: str
    tick_size: str
    neg_risk: bool
    fee_rate_bps: int
    min_order_size: float = 5.0


@dataclass(frozen=True, slots=True)
class ClobOrderRequest:
    """Validated order intent ready for signing & submission."""

    token_id: str
    market_slug: str
    outcome: str
    side: Literal["BUY", "SELL"]
    price: float
    size_shares: float
    order_type: Literal["FAK", "FOK", "GTC"]
    tick_size: str
    neg_risk: bool
    fee_rate_bps: int
    min_order_size: float = 5.0
    post_only: bool = False

    @property
    def notional_usd(self) -> float:
        return round(self.price * self.size_shares, 6)


@dataclass(frozen=True, slots=True)
class ClobExecutionResult:
    """Result returned by either DryRunClobGateway or PyClobGateway."""

    accepted: bool
    dry_run: bool
    order_id: str | None
    status: str
    price: float
    requested_shares: float
    filled_shares: float
    filled_usd: float
    fee_rate_bps: int
    error_message: str = ""
    raw_response: dict[str, Any] = field(default_factory=dict)


class ClobGatewayProtocol(Protocol):
    """Abstract execution interface allowing safe dry-run & mocked tests."""

    @property
    def is_dry_run(self) -> bool: ...

    async def initialize(self) -> None: ...

    async def get_balance_allowance(self) -> BalanceStatus: ...

    async def get_market_params(self, token_id: str, min_order_size: float = 5.0) -> MarketExecutionParams: ...

    async def submit_limit_order(self, req: ClobOrderRequest) -> ClobExecutionResult: ...

    async def get_order(self, order_id: str) -> dict[str, Any]: ...

    async def cancel_order(self, order_id: str) -> dict[str, Any]: ...

    async def cancel_all(self) -> dict[str, Any]: ...


class DryRunClobGateway:
    """Zero-network/zero-key order validator & simulated CLOB gateway."""

    def __init__(
        self,
        *,
        virtual_balance_usd: float = 25.0,
        market_params_by_token: dict[str, MarketExecutionParams] | None = None,
    ) -> None:
        self._balance_usd = float(virtual_balance_usd)
        self._market_params = dict(market_params_by_token or {})
        self._orders: dict[str, dict[str, Any]] = {}
        self.cancel_all_calls = 0

    @property
    def is_dry_run(self) -> bool:
        return True

    async def initialize(self) -> None:
        return None

    async def get_balance_allowance(self) -> BalanceStatus:
        return BalanceStatus(
            balance_usd=self._balance_usd,
            allowances_usd={"dry_run_exchange": 1_000_000.0},
            min_allowance_usd=1_000_000.0,
            max_allowance_usd=1_000_000.0,
        )

    async def get_market_params(self, token_id: str, min_order_size: float = 5.0) -> MarketExecutionParams:
        if token_id in self._market_params:
            return self._market_params[token_id]
        return MarketExecutionParams(
            token_id=token_id,
            tick_size="0.01",
            neg_risk=False,
            fee_rate_bps=1000,
            min_order_size=min_order_size,
        )

    async def submit_limit_order(self, req: ClobOrderRequest) -> ClobExecutionResult:
        if req.post_only and req.order_type != "GTC":
            return ClobExecutionResult(
                accepted=False,
                dry_run=True,
                order_id=None,
                status="REJECTED",
                price=req.price,
                requested_shares=req.size_shares,
                filled_shares=0.0,
                filled_usd=0.0,
                fee_rate_bps=req.fee_rate_bps,
                error_message="post_only is only valid for GTC orders",
            )
        snapped_px = quantize_limit_price(req.price, req.tick_size, req.side)
        snapped_sh = quantize_share_size(req.size_shares, min_order_size=req.min_order_size)
        notional = round(snapped_px * snapped_sh, 6)
        if notional > self._balance_usd + 1e-9:
            return ClobExecutionResult(
                accepted=False,
                dry_run=True,
                order_id=None,
                status="REJECTED_INSUFFICIENT_BALANCE",
                price=snapped_px,
                requested_shares=snapped_sh,
                filled_shares=0.0,
                filled_usd=0.0,
                fee_rate_bps=req.fee_rate_bps,
                error_message=f"DryRun notional ${notional:.2f} > balance ${self._balance_usd:.2f}",
            )
        oid = f"dry-{uuid.uuid4().hex[:12]}"
        status = "MATCHED_DRY_RUN" if req.order_type in ("FAK", "FOK") else "LIVE_DRY_RUN"
        filled_sh = snapped_sh if req.order_type in ("FAK", "FOK") else 0.0
        filled_usd = round(filled_sh * snapped_px, 6)
        self._orders[oid] = {
            "id": oid,
            "status": status,
            "size_matched": str(filled_sh),
            "original_size": str(snapped_sh),
            "price": str(snapped_px),
        }
        return ClobExecutionResult(
            accepted=True,
            dry_run=True,
            order_id=oid,
            status=status,
            price=snapped_px,
            requested_shares=snapped_sh,
            filled_shares=filled_sh,
            filled_usd=filled_usd,
            fee_rate_bps=req.fee_rate_bps,
            raw_response=dict(self._orders[oid]),
        )

    async def get_order(self, order_id: str) -> dict[str, Any]:
        return dict(self._orders.get(order_id, {"id": order_id, "status": "UNKNOWN"}))

    async def cancel_order(self, order_id: str) -> dict[str, Any]:
        rec = self._orders.get(order_id)
        if rec is not None and rec["status"] == "LIVE_DRY_RUN":
            rec["status"] = "CANCELED_DRY_RUN"
        return {"canceled": [order_id]}

    async def cancel_all(self) -> dict[str, Any]:
        self.cancel_all_calls += 1
        canceled: list[str] = []
        for oid, rec in self._orders.items():
            if rec["status"] == "LIVE_DRY_RUN":
                rec["status"] = "CANCELED_DRY_RUN"
                canceled.append(oid)
        return {"canceled": canceled}


def _extract_order_fill_fields(
    resp: dict[str, Any],
    fallback_price: float,
    requested_shares: float = 0.0,
) -> tuple[float, float]:
    """Parse taking/making or size_matched fields safely from CLOB responses."""
    for key in ("size_matched", "filledSize"):
        if resp.get(key) is not None:
            try:
                sh = max(0.0, float(resp[key]))
                if requested_shares > 0.0 and sh > max(1000.0, requested_shares * 100.0):
                    sh /= float(_USDC_SCALE)
                return sh, round(sh * fallback_price, 6)
            except (TypeError, ValueError):
                pass
    # Immediate FAK/FOK match response often carries makingAmount/takingAmount
    taking = resp.get("takingAmount")
    making = resp.get("makingAmount")
    if taking is not None and making is not None:
        try:
            t_val = float(taking)
            m_val = float(making)
            if t_val > 0 and m_val > 0:
                scale_thresh = max(1000.0, requested_shares * 100.0) if requested_shares > 0.0 else 10_000.0
                if max(t_val, m_val) > scale_thresh:
                    t_val /= float(_USDC_SCALE)
                    m_val /= float(_USDC_SCALE)
                if abs(m_val / max(1e-9, t_val) - fallback_price) < 0.05:
                    return t_val, m_val
                if abs(t_val / max(1e-9, m_val) - fallback_price) < 0.05:
                    return m_val, t_val
        except (TypeError, ValueError):
            pass
    return 0.0, 0.0


class PyClobGateway:
    """Async-safe wrapper around official `py-clob-client` SDK (lazy-imported only when used)."""

    def __init__(
        self,
        credentials: LiveClobCredentials,
        *,
        client_factory: Any | None = None,
    ) -> None:
        self._creds = credentials
        self._client_factory = client_factory
        self._client: Any = None
        self._init_lock = asyncio.Lock()

    @property
    def is_dry_run(self) -> bool:
        return False

    def _build_sync_client(self) -> Any:
        if self._client_factory is not None:
            client = self._client_factory(self._creds)
            if self._creds.has_l2_creds:
                from py_clob_client.clob_types import ApiCreds

                assert self._creds.api_key is not None
                assert self._creds.api_secret is not None
                assert self._creds.api_passphrase is not None
                client.set_api_creds(
                    ApiCreds(
                        api_key=self._creds.api_key.get_secret_value(),
                        api_secret=self._creds.api_secret.get_secret_value(),
                        api_passphrase=self._creds.api_passphrase.get_secret_value(),
                    )
                )
            else:
                creds = client.create_or_derive_api_creds()
                client.set_api_creds(creds)
            return client

        from py_clob_client.client import ClobClient
        from py_clob_client.clob_types import ApiCreds

        kwargs: dict[str, Any] = {
            "host": self._creds.host,
            "chain_id": self._creds.chain_id,
            "key": self._creds.private_key.get_secret_value(),
            "signature_type": self._creds.signature_type,
        }
        if self._creds.funder:
            kwargs["funder"] = self._creds.funder
        if self._creds.has_l2_creds:
            assert self._creds.api_key is not None
            assert self._creds.api_secret is not None
            assert self._creds.api_passphrase is not None
            kwargs["creds"] = ApiCreds(
                api_key=self._creds.api_key.get_secret_value(),
                api_secret=self._creds.api_secret.get_secret_value(),
                api_passphrase=self._creds.api_passphrase.get_secret_value(),
            )
            client = ClobClient(**kwargs)
        else:
            client = ClobClient(**kwargs)
            api_creds = client.create_or_derive_api_creds()
            client.set_api_creds(api_creds)
        return client

    async def initialize(self) -> None:
        async with self._init_lock:
            if self._client is None:
                self._client = await asyncio.to_thread(self._build_sync_client)

    async def _ensure_client(self) -> Any:
        if self._client is None:
            await self.initialize()
        return self._client

    async def get_balance_allowance(self) -> BalanceStatus:
        client = await self._ensure_client()

        def _fetch() -> dict[str, Any]:
            from py_clob_client.clob_types import AssetType, BalanceAllowanceParams

            params = BalanceAllowanceParams(asset_type=AssetType.COLLATERAL)
            res = client.get_balance_allowance(params=params)
            if not isinstance(res, dict):
                raise TypeError(f"Unexpected get_balance_allowance payload: {type(res).__name__}")
            return res

        raw = await asyncio.to_thread(_fetch)
        return parse_collateral_balance_response(raw)

    async def get_market_params(self, token_id: str, min_order_size: float = 5.0) -> MarketExecutionParams:
        client = await self._ensure_client()

        def _fetch() -> MarketExecutionParams:
            raw_tick = client.get_tick_size(token_id)
            tick_str = format_tick_size_str(raw_tick)
            neg_risk = bool(client.get_neg_risk(token_id))
            fee_bps = int(client.get_fee_rate_bps(token_id) or 0)
            return MarketExecutionParams(
                token_id=token_id,
                tick_size=tick_str,
                neg_risk=neg_risk,
                fee_rate_bps=fee_bps,
                min_order_size=min_order_size,
            )

        return await asyncio.to_thread(_fetch)

    async def submit_limit_order(self, req: ClobOrderRequest) -> ClobExecutionResult:
        if req.post_only and req.order_type != "GTC":
            return ClobExecutionResult(
                accepted=False,
                dry_run=False,
                order_id=None,
                status="REJECTED",
                price=req.price,
                requested_shares=req.size_shares,
                filled_shares=0.0,
                filled_usd=0.0,
                fee_rate_bps=req.fee_rate_bps,
                error_message="post_only is only valid for GTC orders",
            )

        snapped_px = quantize_limit_price(req.price, req.tick_size, req.side)
        snapped_sh = quantize_share_size(req.size_shares, min_order_size=req.min_order_size)
        tick_str = format_tick_size_str(req.tick_size)
        client = await self._ensure_client()

        def _sign_and_post() -> ClobExecutionResult:
            from py_clob_client.clob_types import (
                OrderArgs,
                OrderType,
                PartialCreateOrderOptions,
            )

            ot_map = {
                "FAK": OrderType.FAK,
                "FOK": OrderType.FOK,
                "GTC": OrderType.GTC,
            }
            order_type_enum = ot_map[req.order_type]
            order_args = OrderArgs(
                token_id=req.token_id,
                price=snapped_px,
                size=snapped_sh,
                side=req.side,
                fee_rate_bps=req.fee_rate_bps,
            )
            options = PartialCreateOrderOptions(
                tick_size=tick_str,  # type: ignore[arg-type]
                neg_risk=bool(req.neg_risk),
            )
            signed = client.create_order(order_args, options)
            if req.post_only:
                resp = client.post_order(signed, order_type_enum, post_only=True)
            else:
                resp = client.post_order(signed, order_type_enum)
            if not isinstance(resp, dict):
                resp = {"raw": str(resp)}
            err = str(resp.get("errorMsg") or "")
            success = bool(resp.get("success", False)) or (
                bool(resp.get("orderID") or resp.get("id")) and not err
            )
            order_id = str(resp.get("orderID") or resp.get("id") or "") or None
            status = str(resp.get("status") or ("ACCEPTED" if success else "REJECTED")).upper()
            filled_sh, filled_usd = _extract_order_fill_fields(resp, snapped_px, snapped_sh)
            if success and status == "MATCHED" and filled_sh <= 0.0:
                filled_sh = snapped_sh
                filled_usd = round(snapped_sh * snapped_px, 6)
            return ClobExecutionResult(
                accepted=success,
                dry_run=False,
                order_id=order_id,
                status=status,
                price=snapped_px,
                requested_shares=snapped_sh,
                filled_shares=filled_sh,
                filled_usd=filled_usd,
                fee_rate_bps=req.fee_rate_bps,
                error_message=err,
                raw_response=resp,
            )

        return await asyncio.to_thread(_sign_and_post)

    async def get_order(self, order_id: str) -> dict[str, Any]:
        client = await self._ensure_client()
        res = await asyncio.to_thread(client.get_order, order_id)
        return dict(res) if isinstance(res, dict) else {"raw": res}

    async def cancel_order(self, order_id: str) -> dict[str, Any]:
        client = await self._ensure_client()
        res = await asyncio.to_thread(client.cancel, order_id)
        return dict(res) if isinstance(res, dict) else {"raw": res}

    async def cancel_all(self) -> dict[str, Any]:
        client = await self._ensure_client()
        res = await asyncio.to_thread(client.cancel_all)
        return dict(res) if isinstance(res, dict) else {"raw": res}
