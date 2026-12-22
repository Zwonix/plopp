"""Polymarket Gamma API auto-discovery, fee schedule snapshotter, and resolution poller."""

from __future__ import annotations

import asyncio
import datetime as dt
import json
import re
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import aiohttp
import structlog

from plopp.config import PolymarketConfig, effective_assets, effective_timeframes
from plopp.feeds.base import (
    is_transient_http_status,
    parse_finite_float,
    parse_optional_finite_float,
    parse_retry_after,
)
from plopp.storage.metadata_db import MetadataDB
from plopp.storage.parquet_writer import ParquetBatchWriter
from plopp.telemetry.clock import now_ns

if TYPE_CHECKING:
    from plopp.dashboard.live_state import LiveStateHub

log = structlog.get_logger(__name__)

_TERMINAL_STATUSES = frozenset(("resolved", "voided_or_stale", "resolved_tie"))
_ASSET_ALIASES: dict[str, tuple[str, ...]] = {
    "btc": ("btc", "bitcoin"),
    "eth": ("eth", "ethereum"),
    "sol": ("sol", "solana"),
    "xrp": ("xrp", "ripple"),
}
_ASSET_PATTERNS: dict[str, re.Pattern[str]] = {
    asset: re.compile(
        r"(?:^|[^a-z0-9])(?:" + "|".join(re.escape(a) for a in aliases) + r")(?:[^a-z0-9]|$)",
        re.IGNORECASE,
    )
    for asset, aliases in _ASSET_ALIASES.items()
}
_SHORT_UPDOWN_SLUG_RE = re.compile(r"-updown-(?:5m|15m)-\d+$", re.IGNORECASE)
_LONGER_HORIZON_HINT_RE = re.compile(
    r"(?:^|[^a-z0-9])(above|below|between|range|hit|reach|dip|hourly|daily|weekly|"
    r"up[- ]or[- ]down|updown|price[- ]on|price[- ]of|close[- ]above|1h|4h|1d)(?:[^a-z0-9]|$)"
    r"|\b\d{1,2}(?::\d{2})?\s*(?:am|pm)\s*et\b",
    re.IGNORECASE,
)


@dataclass(slots=True)
class ActiveTokenMeta:
    asset_id: str
    outcome: str
    market_slug: str
    condition_id: str
    tick_size: float | None
    end_ts: float


def compute_window_slugs(
    *,
    now_s: int,
    asset: str = "btc",
    timeframe: str = "15m",
    interval_seconds: int = 900,
    include_next: bool = True,
) -> list[tuple[int, str]]:
    """Return deterministic (start_ts, slug) candidates around the current window."""
    asset_norm = asset.strip().lower()
    tf_norm = timeframe.strip().lower()
    current_start = (now_s // interval_seconds) * interval_seconds
    starts = [current_start - interval_seconds, current_start]
    if include_next:
        starts.append(current_start + interval_seconds)
    return [(ts, f"{asset_norm}-updown-{tf_norm}-{ts}") for ts in starts]


def _parse_json_list(val: Any) -> list[Any]:
    if isinstance(val, list):
        return val
    if isinstance(val, str) and val.strip():
        parsed = json.loads(val)
        return parsed if isinstance(parsed, list) else []
    return []


def _parse_iso_ts(val: str | None) -> float | None:
    if not val:
        return None
    s = val.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        parsed = dt.datetime.fromisoformat(s)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=dt.UTC)
        return parsed.timestamp()
    except ValueError:
        return None


def _select_market(markets: list[Any], event_slug: Any) -> dict[str, Any]:
    if event_slug:
        for item in markets:
            if isinstance(item, dict) and item.get("slug") == event_slug:
                return item
    first = markets[0]
    if not isinstance(first, dict):
        raise TypeError(f"Expected market dict, got {type(first).__name__}")
    return first


def _match_event_asset(text: str, allowed_assets: set[str]) -> str | None:
    matched: list[str] = []
    for asset in sorted(allowed_assets):
        pat = _ASSET_PATTERNS.get(asset)
        if pat is None:
            pat = re.compile(
                rf"(?:^|[^a-z0-9]){re.escape(asset)}(?:[^a-z0-9]|$)",
                re.IGNORECASE,
            )
        if pat.search(text):
            matched.append(asset)
    return matched[0] if len(matched) == 1 else None


def classify_longer_horizon_event(
    event: dict[str, Any],
    *,
    allowed_assets: set[str],
) -> tuple[str, str] | None:
    """Classify a Gamma event as a longer-horizon crypto market (hourly/daily/above-X/range)."""
    if not isinstance(event, dict) or not allowed_assets:
        return None
    markets = event.get("markets") or []
    first_mkt = markets[0] if isinstance(markets, list) and markets and isinstance(markets[0], dict) else {}
    slug = str(first_mkt.get("slug") or event.get("slug") or "").strip()
    if _SHORT_UPDOWN_SLUG_RE.search(slug):
        return None

    text = " ".join(
        str(x)
        for x in (
            slug,
            event.get("slug"),
            event.get("title"),
            event.get("ticker"),
            first_mkt.get("question"),
        )
        if x
    )
    asset = _match_event_asset(text, allowed_assets)
    if asset is None or not _LONGER_HORIZON_HINT_RE.search(text):
        return None

    lower = text.lower()
    recurrence = str(event.get("recurrence") or "").strip().lower()
    if "-updown-1h-" in lower or "hourly" in lower or recurrence == "hourly" or re.search(
        r"\b\d{1,2}(?::\d{2})?\s*(?:am|pm)\s*et\b", lower
    ):
        return (asset, "1h")
    if "-updown-4h-" in lower or re.search(r"(?:^|[^a-z0-9])4h(?:[^a-z0-9]|$)", lower):
        return (asset, "4h")

    start_ts = _parse_iso_ts(first_mkt.get("eventStartTime") or event.get("startTime"))
    end_ts = _parse_iso_ts(first_mkt.get("endDate") or event.get("endDate"))
    if start_ts is not None and end_ts is not None and end_ts > start_ts:
        dur = end_ts - start_ts
        if dur <= 5400.0:
            return (asset, "1h")
        if dur <= 21600.0:
            return (asset, "4h")
        if dur >= 5 * 86400.0:
            return (asset, "7d")
    if "weekly" in lower or recurrence == "weekly":
        return (asset, "7d")
    return (asset, "1d")


def _expand_gamma_event_markets(event: dict[str, Any]) -> list[dict[str, Any]]:
    """Expand a multi-market Gamma event (e.g. strike ladder / range) into single-market items."""
    markets = event.get("markets")
    if not isinstance(markets, list) or len(markets) <= 1:
        return [event]
    expanded: list[dict[str, Any]] = []
    for item in markets:
        if not isinstance(item, dict):
            continue
        sub_slug = str(item.get("slug") or event.get("slug") or "").strip()
        if not sub_slug:
            continue
        sub_event = dict(event)
        sub_event["slug"] = sub_slug
        sub_event["markets"] = [item]
        expanded.append(sub_event)
    return expanded or [event]


def parse_gamma_event(event: dict[str, Any], asset: str, timeframe: str, recv_ts_ns: int) -> dict[str, Any]:
    """Parse a Gamma /events response item into normalized market metadata dict."""
    if not isinstance(event, dict):
        raise TypeError(f"Expected Gamma event dict, got {type(event).__name__}")
    markets = event.get("markets") or []
    if not isinstance(markets, list) or not markets:
        raise ValueError(f"Gamma event {event.get('slug')} has no markets array")
    m = _select_market(markets, event.get("slug"))

    condition_id = str(m.get("conditionId") or "").strip()
    if not condition_id:
        raise ValueError(f"Gamma event {event.get('slug')} missing conditionId")

    outcomes = [str(x) for x in _parse_json_list(m.get("outcomes"))]
    clob_token_ids = [str(x) for x in _parse_json_list(m.get("clobTokenIds"))]
    outcome_prices_raw = _parse_json_list(m.get("outcomePrices"))

    event_meta = event.get("eventMetadata") or {}
    if isinstance(event_meta, str):
        event_meta = json.loads(event_meta) if event_meta.strip() else {}
    if not isinstance(event_meta, dict):
        event_meta = {}

    price_to_beat = parse_optional_finite_float(event_meta.get("priceToBeat"), field_name="priceToBeat")
    final_price = parse_optional_finite_float(event_meta.get("finalPrice"), field_name="finalPrice")

    closed = bool(m.get("closed"))
    explicit_res = m.get("resolutionStatus") or m.get("umaResolutionStatus")
    explicit_norm = str(explicit_res).strip().lower() if explicit_res else ""

    winners: list[str] = []
    parsed_prices: list[float] = []
    if (explicit_norm == "resolved" or closed) and len(outcomes) == len(outcome_prices_raw) and outcomes:
        for outcome_name, p_val in zip(outcomes, outcome_prices_raw):
            try:
                pf = parse_finite_float(p_val, field_name="outcomePrice")
            except (TypeError, ValueError):
                continue
            parsed_prices.append(pf)
            if pf >= 0.999:
                winners.append(outcome_name)

    winning_outcome: str | None = winners[0] if len(winners) == 1 else None

    if winning_outcome is not None:
        res_status = "resolved"
    elif explicit_norm in ("void", "voided", "canceled", "cancelled", "invalid"):
        res_status = "voided_or_stale"
    elif explicit_norm == "resolved":
        if len(parsed_prices) == len(outcomes) and len(outcomes) >= 2:
            expected_tie = 1.0 / len(outcomes)
            if all(abs(p - expected_tie) <= 0.02 for p in parsed_prices):
                res_status = "resolved_tie"
            else:
                res_status = "pending_resolution"
        else:
            res_status = "pending_resolution"
    elif explicit_norm:
        res_status = explicit_norm
    elif closed:
        res_status = "pending_resolution"
    else:
        res_status = "active"

    fee_schedule = m.get("feeSchedule")
    return {
        "condition_id": condition_id,
        "market_id": str(m.get("id", "")),
        "slug": str(m.get("slug") or event.get("slug")),
        "asset": asset,
        "timeframe": timeframe,
        "question": str(m.get("question") or event.get("title") or ""),
        "description": str(m.get("description") or event.get("description") or ""),
        "resolution_source": str(m.get("resolutionSource") or event.get("resolutionSource") or ""),
        "price_to_beat": price_to_beat,
        "final_price": final_price,
        "event_start_time": m.get("eventStartTime") or event.get("startTime"),
        "end_date": m.get("endDate") or event.get("endDate"),
        "outcomes": outcomes,
        "clob_token_ids": clob_token_ids,
        "tick_size": parse_optional_finite_float(
            m.get("orderPriceMinTickSize"), field_name="orderPriceMinTickSize"
        ),
        "min_order_size": parse_optional_finite_float(
            m.get("orderMinSize"), field_name="orderMinSize"
        ),
        "fees_enabled": bool(m.get("feesEnabled")),
        "fee_type": m.get("feeType"),
        "taker_base_fee": parse_optional_finite_float(
            m.get("takerBaseFee"), field_name="takerBaseFee"
        ),
        "maker_base_fee": parse_optional_finite_float(
            m.get("makerBaseFee"), field_name="makerBaseFee"
        ),
        "rebates_share_bps": parse_optional_finite_float(
            m.get("makerRebatesFeeShareBps"), field_name="makerRebatesFeeShareBps"
        ),
        "fee_schedule_json": (
            json.dumps(fee_schedule, separators=(",", ":")) if fee_schedule is not None else None
        ),
        "closed": closed,
        "resolution_status": res_status,
        "winning_outcome": winning_outcome,
        "discovered_ts_ns": recv_ts_ns,
        "resolved_ts_ns": recv_ts_ns if winning_outcome is not None else None,
        "updated_ts_ns": recv_ts_ns,
        "raw_json": json.dumps(event, separators=(",", ":")),
    }


def _merge_market_preserving_prior(prev: dict[str, Any] | None, parsed: dict[str, Any]) -> dict[str, Any]:
    """Preserve earlier non-None metadata fields when Gamma omits them on partial updates."""
    if prev is None:
        return parsed
    merged = dict(parsed)
    if prev.get("discovered_ts_ns"):
        merged["discovered_ts_ns"] = prev["discovered_ts_ns"]
    if prev.get("resolved_ts_ns") is not None:
        merged["resolved_ts_ns"] = prev["resolved_ts_ns"]
    for key in (
        "price_to_beat",
        "final_price",
        "tick_size",
        "min_order_size",
        "fee_type",
        "taker_base_fee",
        "maker_base_fee",
        "rebates_share_bps",
        "fee_schedule_json",
        "event_start_time",
        "end_date",
        "winning_outcome",
    ):
        if merged.get(key) is None and prev.get(key) is not None:
            merged[key] = prev[key]
    if not merged.get("outcomes") and prev.get("outcomes"):
        merged["outcomes"] = list(prev["outcomes"])
    if not merged.get("clob_token_ids") and prev.get("clob_token_ids"):
        merged["clob_token_ids"] = list(prev["clob_token_ids"])
    if prev.get("closed") and not merged.get("closed"):
        merged["closed"] = True
    if merged.get("winning_outcome") is not None and merged.get("resolution_status") != "resolved":
        merged["resolution_status"] = "resolved"
    return merged


class PolymarketDiscovery:
    """Auto-discovers active/upcoming Polymarket Up/Down markets, snapshots fees, and tracks resolutions."""

    _MAX_CACHED_TERMINAL_MARKETS = 256

    def __init__(
        self,
        *,
        config: PolymarketConfig,
        session: aiohttp.ClientSession,
        db: MetadataDB,
        writer: ParquetBatchWriter,
        on_tokens_changed: Callable[[dict[str, ActiveTokenMeta]], Awaitable[None]],
        live_state: LiveStateHub | None = None,
    ) -> None:
        self._cfg = config
        self._session = session
        self._db = db
        self._writer = writer
        self._on_tokens_changed = on_tokens_changed
        self._live_state = live_state
        self._stop_event = asyncio.Event()
        self._known_markets: dict[str, dict[str, Any]] = {}
        self._last_fee_snapshot: dict[str, float] = {}
        self._fee_snapshot_inserted: set[str] = set()
        self._last_resolution_poll: dict[str, float] = {}
        self._active_tokens: dict[str, ActiveTokenMeta] = {}
        self._seq = 0
        self._gamma_cooldown_until_mono: float = 0.0
        self._clob_fee_cooldown_until_mono: float = 0.0

    @property
    def active_tokens(self) -> dict[str, ActiveTokenMeta]:
        return dict(self._active_tokens)

    @property
    def known_markets(self) -> dict[str, dict[str, Any]]:
        return self._known_markets

    def stop(self) -> None:
        self._stop_event.set()

    async def _sleep_interruptible(self, seconds: float) -> bool:
        if seconds <= 0.0:
            return self._stop_event.is_set()
        try:
            await asyncio.wait_for(self._stop_event.wait(), timeout=seconds)
            return True
        except TimeoutError:
            return self._stop_event.is_set()

    async def _fetch_gamma_json(self, *, params: dict[str, str], label: str) -> Any:
        url = f"{self._cfg.gamma_base_url.rstrip('/')}/events"
        max_attempts = 3
        for attempt in range(1, max_attempts + 1):
            if self._stop_event.is_set():
                return None
            cooldown_rem = self._gamma_cooldown_until_mono - time.monotonic()
            if cooldown_rem > 0.0:
                if cooldown_rem > self._cfg.rest_timeout_seconds:
                    return None
                if await self._sleep_interruptible(cooldown_rem):
                    return None
            try:
                async with self._session.get(
                    url,
                    params=params,
                    timeout=aiohttp.ClientTimeout(total=self._cfg.rest_timeout_seconds),
                ) as resp:
                    if resp.status != 200:
                        if is_transient_http_status(resp.status):
                            delay = parse_retry_after(
                                resp.headers.get("Retry-After"),
                                default_seconds=0.5 * (2 ** (attempt - 1)),
                                max_seconds=30.0,
                            )
                            if resp.status == 429:
                                self._gamma_cooldown_until_mono = max(
                                    self._gamma_cooldown_until_mono,
                                    time.monotonic() + delay,
                                )
                            log.warning(
                                "gamma_fetch_retry",
                                label=label,
                                status=resp.status,
                                attempt=attempt,
                                delay_s=round(delay, 2),
                            )
                            if attempt < max_attempts and delay <= 10.0:
                                if await self._sleep_interruptible(delay):
                                    return None
                                continue
                            return None
                        log.warning("gamma_fetch_non_200", label=label, status=resp.status)
                        return None
                    return await resp.json()
            except (aiohttp.ClientError, OSError, TimeoutError, json.JSONDecodeError, ValueError, TypeError) as exc:
                if attempt < max_attempts:
                    delay = 0.5 * (2 ** (attempt - 1))
                    log.warning("gamma_fetch_error_retry", label=label, attempt=attempt, error=str(exc))
                    if await self._sleep_interruptible(delay):
                        return None
                    continue
                log.warning("gamma_fetch_error", label=label, error=str(exc))
        return None

    async def _fetch_event_by_slug(self, slug: str) -> dict[str, Any] | None:
        data = await self._fetch_gamma_json(params={"slug": slug}, label=slug)
        if isinstance(data, list) and data and isinstance(data[0], dict):
            return data[0]
        return None

    async def _fetch_longer_horizon_events(self) -> list[dict[str, Any]]:
        data = await self._fetch_gamma_json(
            params={"active": "true", "closed": "false", "tag_slug": "crypto", "limit": "100"},
            label="longer_horizon",
        )
        if isinstance(data, list):
            return [item for item in data if isinstance(item, dict)]
        return []

    async def _fetch_clob_fee_rate(self, token_id: str) -> float | None:
        url = f"{self._cfg.clob_base_url.rstrip('/')}/fee-rate"
        max_attempts = 3
        for attempt in range(1, max_attempts + 1):
            if self._stop_event.is_set():
                return None
            cooldown_rem = self._clob_fee_cooldown_until_mono - time.monotonic()
            if cooldown_rem > 0.0:
                if cooldown_rem > self._cfg.rest_timeout_seconds:
                    return None
                if await self._sleep_interruptible(cooldown_rem):
                    return None
            try:
                async with self._session.get(
                    url,
                    params={"token_id": token_id},
                    timeout=aiohttp.ClientTimeout(total=self._cfg.rest_timeout_seconds),
                ) as resp:
                    if resp.status == 200:
                        payload = await resp.json()
                        if isinstance(payload, dict) and payload.get("base_fee") is not None:
                            return parse_finite_float(payload["base_fee"], field_name="base_fee")
                        return None
                    if is_transient_http_status(resp.status):
                        delay = parse_retry_after(
                            resp.headers.get("Retry-After"),
                            default_seconds=0.5 * (2 ** (attempt - 1)),
                            max_seconds=30.0,
                        )
                        if resp.status == 429:
                            self._clob_fee_cooldown_until_mono = max(
                                self._clob_fee_cooldown_until_mono,
                                time.monotonic() + delay,
                            )
                        log.warning(
                            "clob_fee_rate_retry",
                            token_id=token_id,
                            status=resp.status,
                            attempt=attempt,
                            delay_s=round(delay, 2),
                        )
                        if attempt < max_attempts and delay <= 10.0:
                            if await self._sleep_interruptible(delay):
                                return None
                            continue
                        return None
                    log.warning("clob_fee_rate_non_200", token_id=token_id, status=resp.status)
                    return None
            except (aiohttp.ClientError, OSError, TimeoutError, json.JSONDecodeError, ValueError, TypeError) as exc:
                if attempt < max_attempts:
                    delay = 0.5 * (2 ** (attempt - 1))
                    log.warning("clob_fee_rate_error_retry", token_id=token_id, attempt=attempt, error=str(exc))
                    if await self._sleep_interruptible(delay):
                        return None
                    continue
                log.warning("clob_fee_rate_error", token_id=token_id, error=str(exc))
        return None

    async def _maybe_snapshot_fees(self, market: dict[str, Any]) -> None:
        now_m = time.monotonic()
        slug = market["slug"]
        last = self._last_fee_snapshot.get(slug)
        if last is not None and (now_m - last) < self._cfg.fee_snapshot_interval_seconds:
            return

        token_ids: list[str] = market["clob_token_ids"]
        if not token_ids:
            return
        clob_base_fee = await self._fetch_clob_fee_rate(token_ids[0])
        if clob_base_fee is None and slug in self._fee_snapshot_inserted:
            # Avoid duplicate clob_base_fee=None rows while retrying after a short cooldown.
            retry_back = max(0.0, self._cfg.fee_snapshot_interval_seconds - 60.0)
            self._last_fee_snapshot[slug] = now_m - retry_back
            return

        ts_ns, _ = now_ns()
        await self._db.insert_fee_snapshot(
            {
                "captured_ts_ns": ts_ns,
                "market_slug": slug,
                "condition_id": market["condition_id"],
                "token_id": token_ids[0],
                "fee_type": market.get("fee_type"),
                "taker_base_fee": market.get("taker_base_fee"),
                "maker_base_fee": market.get("maker_base_fee"),
                "rebates_share_bps": market.get("rebates_share_bps"),
                "clob_base_fee": clob_base_fee,
                "fee_schedule_json": market.get("fee_schedule_json"),
            }
        )
        self._fee_snapshot_inserted.add(slug)
        if clob_base_fee is not None:
            self._last_fee_snapshot[slug] = now_m
        else:
            # Initial row written with clob_base_fee=None; retry fee-rate after 60s.
            retry_back = max(0.0, self._cfg.fee_snapshot_interval_seconds - 60.0)
            self._last_fee_snapshot[slug] = now_m - retry_back
        log.info(
            "fee_schedule_snapshotted",
            slug=slug,
            fee_type=market.get("fee_type"),
            fees_enabled=bool(market.get("fees_enabled")),
            clob_base_fee=clob_base_fee,
        )

    def _prune_old_terminal_markets(self, active_slugs: set[str]) -> None:
        terminal = [
            (float(m.get("updated_ts_ns") or 0), slug)
            for slug, m in self._known_markets.items()
            if slug not in active_slugs
            and m.get("resolution_status") in _TERMINAL_STATUSES
            and (m.get("winning_outcome") is not None or m.get("resolution_status") != "resolved")
        ]
        if len(terminal) <= self._MAX_CACHED_TERMINAL_MARKETS:
            return
        terminal.sort()
        evict_count = len(terminal) - self._MAX_CACHED_TERMINAL_MARKETS
        for _, slug in terminal[:evict_count]:
            self._known_markets.pop(slug, None)
            self._last_fee_snapshot.pop(slug, None)
            self._last_resolution_poll.pop(slug, None)
            self._fee_snapshot_inserted.discard(slug)

    async def bootstrap_unresolved_from_db(self) -> None:
        """Resume tracking any unresolved markets left from an earlier crash/run."""
        rows = await self._db.get_unresolved_markets()
        for row in rows:
            slug = row["slug"]
            try:
                outcomes = _parse_json_list(row.get("outcomes_json"))
                clob_token_ids = _parse_json_list(row.get("clob_token_ids_json"))
            except (json.JSONDecodeError, TypeError, ValueError):
                outcomes = []
                clob_token_ids = []
            self._known_markets[slug] = {
                "condition_id": row["condition_id"],
                "market_id": row.get("market_id"),
                "slug": slug,
                "asset": row["asset"],
                "timeframe": row["timeframe"],
                "question": row["question"],
                "description": row.get("description") or "",
                "price_to_beat": row["price_to_beat"],
                "final_price": row.get("final_price"),
                "event_start_time": row["event_start_time"],
                "end_date": row["end_date"],
                "resolution_source": row["resolution_source"],
                "fee_type": row["fee_type"],
                "fees_enabled": bool(row.get("fees_enabled")),
                "outcomes": outcomes,
                "clob_token_ids": clob_token_ids,
                "tick_size": row["tick_size"],
                "min_order_size": row.get("min_order_size"),
                "closed": bool(row.get("closed")),
                "winning_outcome": row["winning_outcome"],
                "resolution_status": row["resolution_status"],
                "discovered_ts_ns": row.get("discovered_ts_ns") or 0,
                "raw_json": row.get("raw_json") or "{}",
            }
        if rows:
            log.info("resumed_unresolved_markets", count=len(rows))

    @staticmethod
    def _is_fully_settled(market: dict[str, Any]) -> bool:
        status = market.get("resolution_status")
        if status == "voided_or_stale":
            return True
        if status == "resolved_tie":
            return True
        return (
            status == "resolved"
            and bool(market.get("closed"))
            and market.get("winning_outcome") is not None
            and market.get("price_to_beat") is not None
            and market.get("final_price") is not None
        )

    async def discover_once(self) -> None:
        now_wall = time.time()
        now_s = int(now_wall)
        assets = effective_assets(self._cfg)
        timeframes = effective_timeframes(self._cfg)
        default_asset = assets[0]
        default_tf = timeframes[0][0]

        # Track slug -> (asset, timeframe) so simultaneous assets x timeframes (e.g. btc+eth x 15m+5m)
        # do not overwrite each other's asset/timeframe during discovery or resolution re-polling.
        slug_targets: dict[str, tuple[str, str]] = {}
        for asset in assets:
            for tf, interval in timeframes:
                current_start = (now_s // interval) * interval
                seconds_to_next = (current_start + interval) - now_s
                include_next = seconds_to_next <= self._cfg.pre_subscribe_lead_seconds

                candidates = compute_window_slugs(
                    now_s=now_s,
                    asset=asset,
                    timeframe=tf,
                    interval_seconds=interval,
                    include_next=include_next,
                )
                for _, slug in candidates:
                    known = self._known_markets.get(slug)
                    if known is not None and self._is_fully_settled(known):
                        continue
                    slug_targets.setdefault(slug, (asset, tf))

        # Re-poll known unresolved markets respecting resolution_poll_seconds and expiry age limit
        now_mono = time.monotonic()
        max_poll_age_s = max(0.0, self._cfg.max_unresolved_poll_hours * 3600.0)
        for slug, m in list(self._known_markets.items()):
            if m.get("winning_outcome") is not None or slug in slug_targets:
                continue
            if m.get("resolution_status") in ("voided_or_stale", "resolved_tie"):
                continue
            end_ts = _parse_iso_ts(m.get("end_date"))
            if end_ts is not None and (now_wall - end_ts) > max_poll_age_s:
                m["resolution_status"] = "voided_or_stale"
                upd_ts, _ = now_ns()
                cid = str(m.get("condition_id") or "")
                if cid:
                    await self._db.mark_market_resolution_status(cid, "voided_or_stale", upd_ts)
                log.warning("market_marked_voided_or_stale", slug=slug, condition_id=cid)
                continue
            last_p = self._last_resolution_poll.get(slug)
            if last_p is not None and (now_mono - last_p) < self._cfg.resolution_poll_seconds:
                continue
            self._last_resolution_poll[slug] = now_mono
            slug_targets[slug] = (
                str(m.get("asset") or default_asset),
                str(m.get("timeframe") or default_tf),
            )

        events_to_process: list[tuple[str, str, str, dict[str, Any]]] = []
        for slug, (asset, tf) in slug_targets.items():
            ev = await self._fetch_event_by_slug(slug)
            if ev is not None:
                events_to_process.append((slug, asset, tf, ev))

        if self._cfg.enable_longer_horizon_discovery:
            allowed_assets = set(assets)
            seen_lh_slugs = set(slug_targets.keys())
            for raw_ev in await self._fetch_longer_horizon_events():
                for sub_ev in _expand_gamma_event_markets(raw_ev):
                    classified = classify_longer_horizon_event(
                        sub_ev, allowed_assets=allowed_assets
                    )
                    if classified is None:
                        continue
                    lh_asset, lh_tf = classified
                    sub_markets = sub_ev.get("markets") or []
                    sub_slug = str(
                        (sub_markets[0].get("slug") if sub_markets and isinstance(sub_markets[0], dict) else None)
                        or sub_ev.get("slug")
                        or ""
                    ).strip()
                    if not sub_slug or sub_slug in seen_lh_slugs:
                        continue
                    known = self._known_markets.get(sub_slug)
                    if known is not None and self._is_fully_settled(known):
                        continue
                    seen_lh_slugs.add(sub_slug)
                    events_to_process.append((sub_slug, lh_asset, lh_tf, sub_ev))

        new_active: dict[str, ActiveTokenMeta] = {}
        active_slugs: set[str] = set()

        for slug, asset, tf, ev in events_to_process:
            recv_ts_ns, mono_ns = now_ns()
            try:
                parsed = parse_gamma_event(ev, asset, tf, recv_ts_ns)
            except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
                log.warning("gamma_parse_error", slug=slug, error=str(exc))
                continue

            prev = self._known_markets.get(slug)
            is_new = prev is None
            merged = _merge_market_preserving_prior(prev, parsed)
            newly_resolved = (
                merged["winning_outcome"] is not None
                and (prev is None or prev.get("winning_outcome") is None)
            )
            price_to_beat_arrived = (
                prev is not None
                and prev.get("price_to_beat") is None
                and merged.get("price_to_beat") is not None
            )
            self._known_markets[slug] = merged
            await self._db.upsert_market(merged)
            await self._maybe_snapshot_fees(merged)

            if is_new:
                self._seq += 1
                self._writer.enqueue_nowait(
                    "polymarket",
                    "polymarket_lifecycle",
                    {
                        "recv_ts_ns": recv_ts_ns,
                        "monotonic_ns": mono_ns,
                        "exchange_ts_ms": None,
                        "local_seq": self._seq,
                        "event_type": "discovered",
                        "market_slug": slug,
                        "condition_id": merged["condition_id"],
                        "payload_json": json.dumps(
                            {
                                "price_to_beat": merged["price_to_beat"],
                                "end_date": merged["end_date"],
                                "resolution_source": merged["resolution_source"],
                            },
                            separators=(",", ":"),
                        ),
                    },
                )
                log.info(
                    "market_discovered",
                    slug=slug,
                    price_to_beat=merged["price_to_beat"],
                    end_date=merged["end_date"],
                )
                if self._live_state is not None:
                    self._live_state.push_event(
                        ts_ms=int(recv_ts_ns // 1_000_000),
                        source="polymarket_discovery",
                        kind="market_discovered",
                        summary=f"{slug} (K={merged['price_to_beat']})",
                        severity="INFO",
                    )
            elif price_to_beat_arrived:
                self._seq += 1
                self._writer.enqueue_nowait(
                    "polymarket",
                    "polymarket_lifecycle",
                    {
                        "recv_ts_ns": recv_ts_ns,
                        "monotonic_ns": mono_ns,
                        "exchange_ts_ms": None,
                        "local_seq": self._seq,
                        "event_type": "metadata_updated",
                        "market_slug": slug,
                        "condition_id": merged["condition_id"],
                        "payload_json": json.dumps(
                            {
                                "price_to_beat": merged["price_to_beat"],
                                "tick_size": merged.get("tick_size"),
                            },
                            separators=(",", ":"),
                        ),
                    },
                )

            if newly_resolved:
                self._seq += 1
                self._writer.enqueue_nowait(
                    "polymarket",
                    "polymarket_lifecycle",
                    {
                        "recv_ts_ns": recv_ts_ns,
                        "monotonic_ns": mono_ns,
                        "exchange_ts_ms": None,
                        "local_seq": self._seq,
                        "event_type": "resolved",
                        "market_slug": slug,
                        "condition_id": merged["condition_id"],
                        "payload_json": json.dumps(
                            {
                                "winning_outcome": merged["winning_outcome"],
                                "price_to_beat": merged["price_to_beat"],
                                "final_price": merged["final_price"],
                            },
                            separators=(",", ":"),
                        ),
                    },
                )
                log.info(
                    "market_resolved",
                    slug=slug,
                    winning_outcome=merged["winning_outcome"],
                    price_to_beat=merged["price_to_beat"],
                    final_price=merged["final_price"],
                )
                if self._live_state is not None:
                    self._live_state.push_event(
                        ts_ms=int(recv_ts_ns // 1_000_000),
                        source="polymarket_discovery",
                        kind="market_resolved",
                        summary=f"{slug} -> {merged['winning_outcome']} (final={merged['final_price']})",
                        severity="INFO",
                    )

            end_ts = _parse_iso_ts(merged.get("end_date"))
            if end_ts is None:
                continue
            # Keep subscribed while active/upcoming and for post_expiry_grace_seconds after end
            now_check = time.time()
            if not merged["closed"] and now_check <= (end_ts + self._cfg.post_expiry_grace_seconds):
                outcomes = merged["outcomes"]
                token_ids = merged["clob_token_ids"]
                if len(outcomes) != len(token_ids):
                    log.warning(
                        "gamma_outcome_token_mismatch",
                        slug=slug,
                        outcomes=len(outcomes),
                        tokens=len(token_ids),
                    )
                for outcome, tid in zip(outcomes, token_ids):
                    if not tid:
                        continue
                    active_slugs.add(slug)
                    new_active[tid] = ActiveTokenMeta(
                        asset_id=tid,
                        outcome=outcome,
                        market_slug=slug,
                        condition_id=merged["condition_id"],
                        tick_size=merged.get("tick_size"),
                        end_ts=end_ts,
                    )

        self._prune_old_terminal_markets(active_slugs)

        if new_active != self._active_tokens:
            self._active_tokens = new_active
            await self._on_tokens_changed(dict(new_active))
        else:
            self._active_tokens = new_active

    async def run(self) -> None:
        await self.bootstrap_unresolved_from_db()
        while not self._stop_event.is_set():
            try:
                await self.discover_once()
            except (aiohttp.ClientError, OSError, TimeoutError, json.JSONDecodeError, ValueError, KeyError, RuntimeError) as exc:
                log.error("polymarket_discovery_loop_error", error=str(exc))

            await self._sleep_interruptible(self._cfg.discovery_poll_seconds)
