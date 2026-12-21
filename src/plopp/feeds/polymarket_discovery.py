"""Polymarket Gamma API auto-discovery, fee schedule snapshotter, and resolution poller."""

from __future__ import annotations

import asyncio
import datetime as dt
import json
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import aiohttp
import structlog

from plopp.config import PolymarketConfig, effective_timeframes
from plopp.storage.metadata_db import MetadataDB
from plopp.storage.parquet_writer import ParquetBatchWriter
from plopp.telemetry.clock import now_ns

if TYPE_CHECKING:
    from plopp.dashboard.live_state import LiveStateHub

log = structlog.get_logger(__name__)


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
    current_start = (now_s // interval_seconds) * interval_seconds
    starts = [current_start - interval_seconds, current_start]
    if include_next:
        starts.append(current_start + interval_seconds)
    return [(ts, f"{asset}-updown-{timeframe}-{ts}") for ts in starts]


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
        return dt.datetime.fromisoformat(s).timestamp()
    except ValueError:
        return None


def parse_gamma_event(event: dict[str, Any], asset: str, timeframe: str, recv_ts_ns: int) -> dict[str, Any]:
    """Parse a Gamma /events response item into normalized market metadata dict."""
    markets = event.get("markets") or []
    if not markets:
        raise ValueError(f"Gamma event {event.get('slug')} has no markets array")
    m = markets[0]

    outcomes = [str(x) for x in _parse_json_list(m.get("outcomes"))]
    clob_token_ids = [str(x) for x in _parse_json_list(m.get("clobTokenIds"))]
    outcome_prices_raw = _parse_json_list(m.get("outcomePrices"))

    event_meta = event.get("eventMetadata") or {}
    if isinstance(event_meta, str):
        event_meta = json.loads(event_meta)

    price_to_beat = event_meta.get("priceToBeat")
    final_price = event_meta.get("finalPrice")

    closed = bool(m.get("closed"))
    explicit_res = m.get("resolutionStatus") or m.get("umaResolutionStatus")
    explicit_norm = str(explicit_res).strip().lower() if explicit_res else ""

    winning_outcome: str | None = None
    if (explicit_norm == "resolved" or closed) and len(outcomes) == len(outcome_prices_raw):
        for outcome_name, p_val in zip(outcomes, outcome_prices_raw):
            try:
                if float(p_val) >= 0.999:
                    winning_outcome = outcome_name
                    break
            except (TypeError, ValueError):
                continue

    if winning_outcome is not None:
        res_status = "resolved"
    elif explicit_norm and explicit_norm != "resolved":
        res_status = explicit_norm
    elif closed:
        res_status = "pending_resolution"
    else:
        res_status = "active"

    fee_schedule = m.get("feeSchedule")
    return {
        "condition_id": str(m["conditionId"]),
        "market_id": str(m.get("id", "")),
        "slug": str(m.get("slug") or event.get("slug")),
        "asset": asset,
        "timeframe": timeframe,
        "question": str(m.get("question") or event.get("title") or ""),
        "description": str(m.get("description") or event.get("description") or ""),
        "resolution_source": str(m.get("resolutionSource") or event.get("resolutionSource") or ""),
        "price_to_beat": float(price_to_beat) if price_to_beat is not None else None,
        "final_price": float(final_price) if final_price is not None else None,
        "event_start_time": m.get("eventStartTime") or event.get("startTime"),
        "end_date": m.get("endDate") or event.get("endDate"),
        "outcomes": outcomes,
        "clob_token_ids": clob_token_ids,
        "tick_size": (
            float(m["orderPriceMinTickSize"])
            if m.get("orderPriceMinTickSize") is not None
            else None
        ),
        "min_order_size": (
            float(m["orderMinSize"]) if m.get("orderMinSize") is not None else None
        ),
        "fees_enabled": bool(m.get("feesEnabled")),
        "fee_type": m.get("feeType"),
        "taker_base_fee": (
            float(m["takerBaseFee"]) if m.get("takerBaseFee") is not None else None
        ),
        "maker_base_fee": (
            float(m["makerBaseFee"]) if m.get("makerBaseFee") is not None else None
        ),
        "rebates_share_bps": (
            float(m["makerRebatesFeeShareBps"])
            if m.get("makerRebatesFeeShareBps") is not None
            else None
        ),
        "fee_schedule_json": json.dumps(fee_schedule) if fee_schedule is not None else None,
        "closed": closed,
        "resolution_status": res_status,
        "winning_outcome": winning_outcome,
        "discovered_ts_ns": recv_ts_ns,
        "resolved_ts_ns": recv_ts_ns if winning_outcome is not None else None,
        "updated_ts_ns": recv_ts_ns,
        "raw_json": json.dumps(event),
    }


class PolymarketDiscovery:
    """Auto-discovers active/upcoming Polymarket Up/Down markets, snapshots fees, and tracks resolutions."""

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
        self._last_resolution_poll: dict[str, float] = {}
        self._active_tokens: dict[str, ActiveTokenMeta] = {}
        self._seq = 0

    @property
    def active_tokens(self) -> dict[str, ActiveTokenMeta]:
        return dict(self._active_tokens)

    @property
    def known_markets(self) -> dict[str, dict[str, Any]]:
        return self._known_markets

    def stop(self) -> None:
        self._stop_event.set()

    async def _fetch_event_by_slug(self, slug: str) -> dict[str, Any] | None:
        url = f"{self._cfg.gamma_base_url.rstrip('/')}/events"
        try:
            async with self._session.get(
                url,
                params={"slug": slug},
                timeout=aiohttp.ClientTimeout(total=self._cfg.rest_timeout_seconds),
            ) as resp:
                if resp.status != 200:
                    log.warning("gamma_fetch_non_200", slug=slug, status=resp.status)
                    return None
                data = await resp.json()
                if isinstance(data, list) and data:
                    return data[0]
        except (aiohttp.ClientError, OSError, TimeoutError, json.JSONDecodeError, ValueError, TypeError) as exc:
            log.warning("gamma_fetch_error", slug=slug, error=str(exc))
        return None

    async def _fetch_clob_fee_rate(self, token_id: str) -> float | None:
        url = f"{self._cfg.clob_base_url.rstrip('/')}/fee-rate"
        try:
            async with self._session.get(
                url,
                params={"token_id": token_id},
                timeout=aiohttp.ClientTimeout(total=self._cfg.rest_timeout_seconds),
            ) as resp:
                if resp.status == 200:
                    payload = await resp.json()
                    if isinstance(payload, dict) and payload.get("base_fee") is not None:
                        return float(payload["base_fee"])
        except (aiohttp.ClientError, OSError, TimeoutError, json.JSONDecodeError, ValueError, TypeError) as exc:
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
        self._last_fee_snapshot[slug] = now_m
        log.info(
            "fee_schedule_snapshotted",
            slug=slug,
            fee_type=market.get("fee_type"),
            fees_enabled=bool(market.get("fees_enabled")),
            clob_base_fee=clob_base_fee,
        )

    async def bootstrap_unresolved_from_db(self) -> None:
        """Resume tracking any unresolved markets left from an earlier crash/run."""
        rows = await self._db.get_unresolved_markets()
        for row in rows:
            slug = row["slug"]
            self._known_markets[slug] = {
                "condition_id": row["condition_id"],
                "market_id": row.get("market_id"),
                "slug": slug,
                "asset": row["asset"],
                "timeframe": row["timeframe"],
                "question": row["question"],
                "description": row.get("description") or "",
                "price_to_beat": row["price_to_beat"],
                "event_start_time": row["event_start_time"],
                "resolution_source": row["resolution_source"],
                "fee_type": row["fee_type"],
                "fees_enabled": bool(row.get("fees_enabled")),
                "outcomes": json.loads(row["outcomes_json"]),
                "clob_token_ids": json.loads(row["clob_token_ids_json"]),
                "end_date": row["end_date"],
                "closed": bool(row.get("closed")),
                "winning_outcome": row["winning_outcome"],
                "resolution_status": row["resolution_status"],
                "tick_size": row["tick_size"],
                "discovered_ts_ns": row.get("discovered_ts_ns") or 0,
                "raw_json": row.get("raw_json") or "{}",
            }
        if rows:
            log.info("resumed_unresolved_markets", count=len(rows))

    async def discover_once(self) -> None:
        now_wall = time.time()
        now_s = int(now_wall)
        timeframes = effective_timeframes(self._cfg)

        # Track slug -> (asset, timeframe) so simultaneous timeframes (e.g. 15m + 5m)
        # do not overwrite each other's timeframe during discovery or resolution re-polling.
        slug_targets: dict[str, tuple[str, str]] = {}
        for tf, interval in timeframes:
            current_start = (now_s // interval) * interval
            seconds_to_next = (current_start + interval) - now_s
            include_next = seconds_to_next <= self._cfg.pre_subscribe_lead_seconds

            candidates = compute_window_slugs(
                now_s=now_s,
                asset=self._cfg.asset,
                timeframe=tf,
                interval_seconds=interval,
                include_next=include_next,
            )
            for _, slug in candidates:
                slug_targets.setdefault(slug, (self._cfg.asset, tf))

        # Re-poll known unresolved markets respecting resolution_poll_seconds and expiry age limit
        now_mono = time.monotonic()
        max_poll_age_s = max(0.0, self._cfg.max_unresolved_poll_hours * 3600.0)
        default_tf = timeframes[0][0]
        for slug, m in list(self._known_markets.items()):
            if m.get("winning_outcome") is not None or slug in slug_targets:
                continue
            if m.get("resolution_status") == "voided_or_stale":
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
                str(m.get("asset") or self._cfg.asset),
                str(m.get("timeframe") or default_tf),
            )

        new_active: dict[str, ActiveTokenMeta] = {}

        for slug, (asset, tf) in slug_targets.items():
            ev = await self._fetch_event_by_slug(slug)
            if ev is None:
                continue
            recv_ts_ns, mono_ns = now_ns()
            try:
                parsed = parse_gamma_event(ev, asset, tf, recv_ts_ns)
            except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
                log.warning("gamma_parse_error", slug=slug, error=str(exc))
                continue

            prev = self._known_markets.get(slug)
            is_new = prev is None
            newly_resolved = (
                parsed["winning_outcome"] is not None
                and (prev is None or prev.get("winning_outcome") is None)
            )
            self._known_markets[slug] = parsed
            await self._db.upsert_market(parsed)
            await self._maybe_snapshot_fees(parsed)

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
                        "condition_id": parsed["condition_id"],
                        "payload_json": json.dumps(
                            {
                                "price_to_beat": parsed["price_to_beat"],
                                "end_date": parsed["end_date"],
                                "resolution_source": parsed["resolution_source"],
                            }
                        ),
                    },
                )
                log.info(
                    "market_discovered",
                    slug=slug,
                    price_to_beat=parsed["price_to_beat"],
                    end_date=parsed["end_date"],
                )
                if self._live_state is not None:
                    self._live_state.push_event(
                        ts_ms=int(recv_ts_ns // 1_000_000),
                        source="polymarket_discovery",
                        kind="market_discovered",
                        summary=f"{slug} (K={parsed['price_to_beat']})",
                        severity="INFO",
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
                        "condition_id": parsed["condition_id"],
                        "payload_json": json.dumps(
                            {
                                "winning_outcome": parsed["winning_outcome"],
                                "price_to_beat": parsed["price_to_beat"],
                                "final_price": parsed["final_price"],
                            }
                        ),
                    },
                )
                log.info(
                    "market_resolved",
                    slug=slug,
                    winning_outcome=parsed["winning_outcome"],
                    price_to_beat=parsed["price_to_beat"],
                    final_price=parsed["final_price"],
                )
                if self._live_state is not None:
                    self._live_state.push_event(
                        ts_ms=int(recv_ts_ns // 1_000_000),
                        source="polymarket_discovery",
                        kind="market_resolved",
                        summary=f"{slug} -> {parsed['winning_outcome']} (final={parsed['final_price']})",
                        severity="INFO",
                    )

            end_ts = _parse_iso_ts(parsed.get("end_date"))
            if end_ts is None:
                continue
            # Keep subscribed while active/upcoming and for post_expiry_grace_seconds after end
            if not parsed["closed"] and now_wall <= (end_ts + self._cfg.post_expiry_grace_seconds):
                for outcome, tid in zip(parsed["outcomes"], parsed["clob_token_ids"]):
                    new_active[tid] = ActiveTokenMeta(
                        asset_id=tid,
                        outcome=outcome,
                        market_slug=slug,
                        condition_id=parsed["condition_id"],
                        tick_size=parsed.get("tick_size"),
                        end_ts=end_ts,
                    )

        if set(new_active.keys()) != set(self._active_tokens.keys()):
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

            try:
                await asyncio.wait_for(
                    self._stop_event.wait(),
                    timeout=self._cfg.discovery_poll_seconds,
                )
            except TimeoutError:
                pass
