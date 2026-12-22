"""Read-only public Deribit API v2 options chain, perpetual context & DVOL collector."""

from __future__ import annotations

import asyncio
import datetime as dt
import json
import math
import os
import re
import threading
import time
import uuid
from collections import defaultdict
from pathlib import Path
from typing import Any

import aiohttp
import pyarrow as pa
import pyarrow.parquet as pq
import structlog
from pydantic import BaseModel, Field, field_validator

from plopp.feeds.base import (
    ExponentialBackoff,
    FeedStats,
    is_transient_http_status,
    parse_finite_float,
    parse_optional_finite_float,
    parse_retry_after,
    record_gap_event,
)
from plopp.storage.metadata_db import MetadataDB
from plopp.storage.parquet_writer import ParquetBatchWriter
from plopp.storage.schemas import SCHEMAS
from plopp.telemetry.clock import now_ns

log = structlog.get_logger(__name__)

_UNIX_EPOCH_DATE = dt.date(1970, 1, 1)
_NS_PER_DAY = 86_400_000_000_000

_MONTH_MAP: dict[str, int] = {
    "JAN": 1,
    "FEB": 2,
    "MAR": 3,
    "APR": 4,
    "MAY": 5,
    "JUN": 6,
    "JUL": 7,
    "AUG": 8,
    "SEP": 9,
    "OCT": 10,
    "NOV": 11,
    "DEC": 12,
}
_OPTION_NAME_RE = re.compile(
    r"^([A-Z0-9]+)-(\d{1,2})([A-Z]{3})(\d{2,4})-([0-9]+(?:[Dd.][0-9]+)?)-([CP])$"
)

DERIBIT_SCHEMAS: dict[str, pa.Schema] = {
    "deribit_options_chain": pa.schema(
        [
            pa.field("recv_ts_ns", pa.int64(), nullable=False),
            pa.field("monotonic_ns", pa.int64(), nullable=False),
            pa.field("exchange_ts_ms", pa.int64(), nullable=True),
            pa.field("local_seq", pa.int64(), nullable=False),
            pa.field("currency", pa.string(), nullable=False),
            pa.field("instrument_name", pa.string(), nullable=False),
            pa.field("expiry_ts_ms", pa.int64(), nullable=False),
            pa.field("expiry_str", pa.string(), nullable=False),
            pa.field("strike", pa.float64(), nullable=False),
            pa.field("option_type", pa.string(), nullable=False),
            pa.field("underlying_index", pa.string(), nullable=True),
            pa.field("underlying_price", pa.float64(), nullable=True),
            pa.field("mark_price", pa.float64(), nullable=True),
            pa.field("mark_iv", pa.float64(), nullable=True),
            pa.field("bid_price", pa.float64(), nullable=True),
            pa.field("ask_price", pa.float64(), nullable=True),
            pa.field("mid_price", pa.float64(), nullable=True),
            pa.field("open_interest", pa.float64(), nullable=True),
            pa.field("volume_usd", pa.float64(), nullable=True),
            pa.field("interest_rate", pa.float64(), nullable=True),
        ]
    ),
    "deribit_perp_context": pa.schema(
        [
            pa.field("recv_ts_ns", pa.int64(), nullable=False),
            pa.field("monotonic_ns", pa.int64(), nullable=False),
            pa.field("exchange_ts_ms", pa.int64(), nullable=True),
            pa.field("local_seq", pa.int64(), nullable=False),
            pa.field("currency", pa.string(), nullable=False),
            pa.field("instrument_name", pa.string(), nullable=False),
            pa.field("mark_price", pa.float64(), nullable=True),
            pa.field("index_price", pa.float64(), nullable=True),
            pa.field("best_bid_price", pa.float64(), nullable=True),
            pa.field("best_ask_price", pa.float64(), nullable=True),
            pa.field("open_interest", pa.float64(), nullable=True),
            pa.field("funding_8h", pa.float64(), nullable=True),
            pa.field("current_funding", pa.float64(), nullable=True),
            pa.field("dvol", pa.float64(), nullable=True),
            pa.field("dvol_ts_ms", pa.int64(), nullable=True),
        ]
    ),
}


def _validate_http_url(value: str, field_name: str) -> str:
    cleaned = value.strip()
    if not cleaned:
        raise ValueError(f"{field_name} must not be empty")
    lower = cleaned.lower()
    if not lower.startswith(("http://", "https://")):
        raise ValueError(f"{field_name} must start with http:// or https://, got {value!r}")
    return cleaned


class DeribitContextConfig(BaseModel):
    """Configuration for unauthenticated public Deribit API v2 polling."""

    base_url: str = "https://www.deribit.com/api/v2"
    currencies: list[str] = Field(default_factory=lambda: ["BTC", "ETH"], min_length=1)
    perp_instruments: list[str] = Field(
        default_factory=lambda: ["BTC-PERPETUAL", "ETH-PERPETUAL"],
        min_length=1,
    )
    poll_interval_seconds: float = Field(default=120.0, gt=0.0)
    rest_timeout_seconds: float = Field(default=10.0, gt=0.0)
    max_retries: int = Field(default=4, ge=0)
    min_backoff_seconds: float = Field(default=1.0, gt=0.0)
    max_backoff_seconds: float = Field(default=60.0, gt=0.0)
    enable_dvol: bool = True
    dvol_resolution: str = "3600"
    dvol_lookback_seconds: int = Field(default=7200, gt=0)
    fallback_batch_size: int = Field(default=500, ge=1)
    fallback_compression: str = "zstd"

    @field_validator("base_url")
    @classmethod
    def _val_base_url(cls, v: str) -> str:
        return _validate_http_url(v, "base_url")

    @field_validator(
        "poll_interval_seconds",
        "rest_timeout_seconds",
        "min_backoff_seconds",
        "max_backoff_seconds",
    )
    @classmethod
    def _val_pos(cls, v: float, info: Any) -> float:
        if not math.isfinite(v) or v <= 0.0:
            raise ValueError(f"{info.field_name} must be finite and > 0, got {v!r}")
        return float(v)

    @field_validator("currencies", "perp_instruments")
    @classmethod
    def _val_upper_list(cls, v: list[str], info: Any) -> list[str]:
        cleaned = [s.strip().upper() for s in v if s and s.strip()]
        if not cleaned:
            raise ValueError(f"{info.field_name} must contain at least one entry")
        return cleaned


def parse_deribit_instrument_name(instrument_name: str) -> dict[str, Any]:
    """Parse Deribit option name like 'BTC-25DEC26-100000-C' into currency/expiry/strike/type."""
    if not isinstance(instrument_name, str):
        raise TypeError(f"Expected string instrument_name, got {type(instrument_name).__name__}")
    raw = instrument_name.strip().upper()
    m = _OPTION_NAME_RE.fullmatch(raw)
    if m is None:
        raise ValueError(f"Invalid Deribit option instrument name: {instrument_name!r}")

    currency, day_str, mon_str, yr_str, strike_raw, opt_type = m.groups()
    month = _MONTH_MAP.get(mon_str)
    if month is None:
        raise ValueError(f"Unknown Deribit expiry month '{mon_str}' in {instrument_name!r}")
    day = int(day_str)
    year = int(yr_str) if len(yr_str) == 4 else (2000 + int(yr_str))
    # Deribit options settle at 08:00:00 UTC on the expiry date
    expiry_dt = dt.datetime(year, month, day, 8, 0, 0, tzinfo=dt.UTC)
    expiry_ts_ms = round(expiry_dt.timestamp() * 1000.0)

    strike_clean = strike_raw.replace("D", ".").replace("d", ".")
    strike = parse_finite_float(strike_clean, field_name="strike")
    if strike <= 0.0:
        raise ValueError(f"Non-positive strike in {instrument_name!r}: {strike!r}")

    return {
        "currency": currency,
        "expiry_str": f"{day_str}{mon_str}{yr_str}",
        "expiry_ts_ms": expiry_ts_ms,
        "strike": strike,
        "option_type": opt_type,
    }


def _parse_int_opt(val: Any) -> int | None:
    if val is None or val == "":
        return None
    if isinstance(val, bool):
        raise TypeError(f"Invalid boolean integer field: {val!r}")
    return int(val)


def parse_book_summary_item(
    item: dict[str, Any],
    *,
    currency: str,
    recv_ts_ns: int,
    mono_ns: int,
    local_seq: int,
) -> dict[str, Any]:
    """Parse one element of Deribit `get_book_summary_by_currency` into `deribit_options_chain` row."""
    if not isinstance(item, dict):
        raise TypeError(f"Expected dict item, got {type(item).__name__}")
    inst_name = str(item.get("instrument_name") or "").strip()
    meta = parse_deribit_instrument_name(inst_name)

    bid = parse_optional_finite_float(item.get("bid_price"), field_name="bid_price")
    ask = parse_optional_finite_float(item.get("ask_price"), field_name="ask_price")
    mid = parse_optional_finite_float(item.get("mid_price"), field_name="mid_price")
    if mid is None and bid is not None and ask is not None:
        mid = 0.5 * (bid + ask)

    return {
        "recv_ts_ns": recv_ts_ns,
        "monotonic_ns": mono_ns,
        "exchange_ts_ms": _parse_int_opt(item.get("creation_timestamp")),
        "local_seq": local_seq,
        "currency": currency.upper() or meta["currency"],
        "instrument_name": inst_name,
        "expiry_ts_ms": meta["expiry_ts_ms"],
        "expiry_str": meta["expiry_str"],
        "strike": meta["strike"],
        "option_type": meta["option_type"],
        "underlying_index": (
            str(item["underlying_index"]) if item.get("underlying_index") is not None else None
        ),
        "underlying_price": parse_optional_finite_float(
            item.get("underlying_price"), field_name="underlying_price"
        ),
        "mark_price": parse_optional_finite_float(item.get("mark_price"), field_name="mark_price"),
        "mark_iv": parse_optional_finite_float(item.get("mark_iv"), field_name="mark_iv"),
        "bid_price": bid,
        "ask_price": ask,
        "mid_price": mid,
        "open_interest": parse_optional_finite_float(
            item.get("open_interest"), field_name="open_interest"
        ),
        "volume_usd": parse_optional_finite_float(
            item.get("volume_usd"), field_name="volume_usd"
        ),
        "interest_rate": parse_optional_finite_float(
            item.get("interest_rate"), field_name="interest_rate"
        ),
    }


def parse_perp_ticker(
    result: dict[str, Any],
    *,
    instrument_name: str,
    dvol_sample: tuple[int | None, float | None] = (None, None),
    recv_ts_ns: int,
    mono_ns: int,
    local_seq: int,
) -> dict[str, Any]:
    """Parse Deribit `get_ticker` response into `deribit_perp_context` row."""
    if not isinstance(result, dict):
        raise TypeError(f"Expected dict ticker result, got {type(result).__name__}")
    inst = str(result.get("instrument_name") or instrument_name).strip().upper()
    currency = inst.split("-", 1)[0] if "-" in inst else inst
    dvol_ts_ms, dvol_val = dvol_sample

    return {
        "recv_ts_ns": recv_ts_ns,
        "monotonic_ns": mono_ns,
        "exchange_ts_ms": _parse_int_opt(result.get("timestamp")),
        "local_seq": local_seq,
        "currency": currency,
        "instrument_name": inst,
        "mark_price": parse_optional_finite_float(result.get("mark_price"), field_name="mark_price"),
        "index_price": parse_optional_finite_float(
            result.get("index_price"), field_name="index_price"
        ),
        "best_bid_price": parse_optional_finite_float(
            result.get("best_bid_price"), field_name="best_bid_price"
        ),
        "best_ask_price": parse_optional_finite_float(
            result.get("best_ask_price"), field_name="best_ask_price"
        ),
        "open_interest": parse_optional_finite_float(
            result.get("open_interest"), field_name="open_interest"
        ),
        "funding_8h": parse_optional_finite_float(result.get("funding_8h"), field_name="funding_8h"),
        "current_funding": parse_optional_finite_float(
            result.get("current_funding"), field_name="current_funding"
        ),
        "dvol": dvol_val,
        "dvol_ts_ms": dvol_ts_ms,
    }


def parse_dvol_response(result: Any) -> tuple[int | None, float | None]:
    """Extract latest (timestamp_ms, close_dvol) from Deribit `get_volatility_index_data` result."""
    if not isinstance(result, dict):
        return (None, None)
    data = result.get("data")
    if not isinstance(data, list) or not data:
        return (None, None)
    last = data[-1]
    if not isinstance(last, (list, tuple)) or len(last) < 5:
        return (None, None)
    try:
        ts_ms = _parse_int_opt(last[0])
        close_val = parse_optional_finite_float(last[4], field_name="dvol_close")
    except (TypeError, ValueError):
        return (None, None)
    if close_val is None or close_val <= 0.0:
        return (None, None)
    return (ts_ms, close_val)


class _LocalDeribitParquetSink:
    """Self-contained atomic Parquet writer fallback when Deribit tables are not in SCHEMAS."""

    def __init__(
        self,
        raw_dir: Path,
        *,
        compression: str = "zstd",
        batch_size: int = 500,
    ) -> None:
        self._raw_dir = raw_dir
        self._compression = compression
        self._batch_size = max(1, int(batch_size))
        self._run_id = uuid.uuid4().hex[:8]
        self._part_counter = 0
        self._counter_lock = threading.Lock()
        self._buffers: dict[tuple[str, str, str], list[dict[str, Any]]] = defaultdict(list)
        self.total_written = 0

    @staticmethod
    def _date_from_ns(recv_ts_ns: int) -> str:
        day_idx = recv_ts_ns // _NS_PER_DAY
        return (_UNIX_EPOCH_DATE + dt.timedelta(days=day_idx)).isoformat()

    def enqueue_row(self, source: str, table: str, row: dict[str, Any]) -> bool:
        date_str = self._date_from_ns(int(row["recv_ts_ns"]))
        key = (source, table, date_str)
        buf = self._buffers[key]
        buf.append(row)
        return len(buf) >= self._batch_size

    def _write_batch(self, key: tuple[str, str, str], rows: list[dict[str, Any]]) -> None:
        if not rows:
            return
        source, table, date_str = key
        schema = DERIBIT_SCHEMAS[table]
        part_dir = self._raw_dir / f"source={source}" / f"table={table}" / f"date={date_str}"
        part_dir.mkdir(parents=True, exist_ok=True)
        with self._counter_lock:
            self._part_counter += 1
            part_num = self._part_counter
        utc_compact = dt.datetime.now(dt.UTC).strftime("%Y%m%dT%H%M%SZ")
        filename = f"part-{utc_compact}-{self._run_id}-{part_num:06d}.parquet"
        final_path = part_dir / filename
        tmp_path = part_dir / f".{filename}.tmp"
        pa_table = pa.Table.from_pylist(rows, schema=schema)
        comp_level = 3 if self._compression.lower() == "zstd" else None
        try:
            pq.write_table(
                pa_table,
                tmp_path,
                compression=self._compression,
                compression_level=comp_level,
                row_group_size=min(len(rows), 100_000),
                data_page_size=65_536,
                write_statistics=True,
                write_page_checksum=True,
            )
            os.replace(tmp_path, final_path)
        except Exception:
            tmp_path.unlink(missing_ok=True)
            raise
        with self._counter_lock:
            self.total_written += len(rows)

    async def flush_all(self) -> None:
        for key in list(self._buffers.keys()):
            rows = self._buffers.pop(key, [])
            if rows:
                await asyncio.to_thread(self._write_batch, key, rows)


class DeribitContextFeed:
    """Polls unauthenticated public Deribit API v2 for options chain, perp context, and DVOL."""

    def __init__(
        self,
        *,
        config: DeribitContextConfig,
        session: aiohttp.ClientSession,
        db: MetadataDB,
        writer: ParquetBatchWriter | Any | None = None,
        raw_dir: Path | None = None,
    ) -> None:
        self._cfg = config
        self._session = session
        self._db = db
        self._writer = writer
        self.stats = FeedStats(feed="deribit_context")

        inferred_raw = raw_dir or getattr(writer, "_raw_dir", None)
        inferred_comp = getattr(getattr(writer, "_cfg", None), "compression", config.fallback_compression)
        self._local_sink: _LocalDeribitParquetSink | None = (
            _LocalDeribitParquetSink(
                inferred_raw,
                compression=str(inferred_comp),
                batch_size=config.fallback_batch_size,
            )
            if inferred_raw is not None
            else None
        )

        self._stop_event = asyncio.Event()
        self._seq_chain = 0
        self._seq_perp = 0
        self.parse_errors = 0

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

    async def _record_gap(
        self,
        *,
        stream: str,
        reason: str,
        gap_duration_ms: float | None = None,
        details: str = "",
    ) -> None:
        self.stats.gap_count += 1
        if self._writer is not None:
            await record_gap_event(
                self._writer,
                self._db,
                feed="deribit",
                stream=stream,
                reason=reason,
                gap_duration_ms=gap_duration_ms,
                details=details,
            )
        else:
            ts_ns, _ = now_ns()
            await self._db.insert_gap_event(
                {
                    "recv_ts_ns": ts_ns,
                    "feed": "deribit",
                    "stream": stream,
                    "reason": reason,
                    "expected_seq": None,
                    "actual_seq": None,
                    "gap_duration_ms": gap_duration_ms,
                    "details": details,
                }
            )

    async def _emit_row(self, table: str, row: dict[str, Any]) -> None:
        if self._writer is not None and (
            not isinstance(self._writer, ParquetBatchWriter) or table in SCHEMAS
        ):
            self._writer.enqueue_nowait("deribit", table, row)
            return
        if self._local_sink is not None and self._local_sink.enqueue_row("deribit", table, row):
            await self._local_sink.flush_all()

    async def flush(self) -> None:
        """Flush buffered Deribit Parquet rows to disk."""
        if self._local_sink is not None:
            await self._local_sink.flush_all()

    async def _public_get(
        self,
        endpoint: str,
        params: dict[str, Any],
        *,
        stream: str,
        record_gap_on_fail: bool = True,
    ) -> Any | None:
        url = f"{self._cfg.base_url.rstrip('/')}/public/{endpoint.lstrip('/')}"
        backoff = ExponentialBackoff(
            min_delay=self._cfg.min_backoff_seconds,
            max_delay=self._cfg.max_backoff_seconds,
        )
        max_attempts = 1 + self._cfg.max_retries
        last_err = ""

        for attempt in range(1, max_attempts + 1):
            if self._stop_event.is_set():
                return None
            try:
                async with self._session.get(
                    url,
                    params=params,
                    timeout=aiohttp.ClientTimeout(total=self._cfg.rest_timeout_seconds),
                ) as resp:
                    if resp.status != 200:
                        last_err = f"http_status={resp.status}"
                        if is_transient_http_status(resp.status) and attempt < max_attempts:
                            retry_s = parse_retry_after(
                                resp.headers.get("Retry-After"),
                                default_seconds=0.0,
                                max_seconds=self._cfg.max_backoff_seconds,
                            )
                            delay = max(retry_s, backoff.next_delay())
                            log.warning(
                                "deribit_public_get_retry",
                                endpoint=endpoint,
                                status=resp.status,
                                attempt=attempt,
                                delay_s=round(delay, 3),
                            )
                            if await self._sleep_interruptible(delay):
                                return None
                            continue
                        break

                    payload = await resp.json()
                    if not isinstance(payload, dict):
                        last_err = f"unexpected_json_type={type(payload).__name__}"
                        break
                    if "error" in payload and payload["error"] is not None:
                        last_err = f"rpc_error={payload['error']}"
                        break
                    return payload.get("result")
            except (
                aiohttp.ClientError,
                OSError,
                TimeoutError,
                json.JSONDecodeError,
                ValueError,
                TypeError,
            ) as exc:
                last_err = str(exc)
                if attempt < max_attempts:
                    delay = backoff.next_delay()
                    log.warning(
                        "deribit_public_get_error_retry",
                        endpoint=endpoint,
                        attempt=attempt,
                        error=last_err,
                    )
                    if await self._sleep_interruptible(delay):
                        return None
                    continue
                break

        if record_gap_on_fail and not self._stop_event.is_set():
            await self._record_gap(
                stream=stream,
                reason="rest_poll_failed",
                details=f"endpoint={endpoint} error={last_err}",
            )
            log.warning("deribit_public_get_failed", endpoint=endpoint, stream=stream, error=last_err)
        return None

    async def fetch_options_chain(self, currency: str) -> list[dict[str, Any]]:
        """Fetch and normalize `get_book_summary_by_currency` for options."""
        curr = currency.strip().upper()
        result = await self._public_get(
            "get_book_summary_by_currency",
            {"currency": curr, "kind": "option"},
            stream=f"options_chain:{curr}",
        )
        if not isinstance(result, list):
            return []

        recv_ts_ns, mono_ns = now_ns()
        rows: list[dict[str, Any]] = []
        for item in result:
            try:
                self._seq_chain += 1
                row = parse_book_summary_item(
                    item,
                    currency=curr,
                    recv_ts_ns=recv_ts_ns,
                    mono_ns=mono_ns,
                    local_seq=self._seq_chain,
                )
            except (KeyError, TypeError, ValueError) as exc:
                self.parse_errors += 1
                log.debug("deribit_option_parse_skip", currency=curr, error=str(exc))
                continue
            rows.append(row)
            if row["exchange_ts_ms"] is not None:
                self.stats.last_exchange_ts_ms = int(row["exchange_ts_ms"])
            await self._emit_row("deribit_options_chain", row)
        return rows

    async def fetch_dvol(self, currency: str) -> tuple[int | None, float | None]:
        """Optionally fetch latest DVOL close for `currency`."""
        curr = currency.strip().upper()
        end_ms = int(time.time() * 1000)
        start_ms = end_ms - self._cfg.dvol_lookback_seconds * 1000
        result = await self._public_get(
            "get_volatility_index_data",
            {
                "currency": curr,
                "start_timestamp": start_ms,
                "end_timestamp": end_ms,
                "resolution": self._cfg.dvol_resolution,
            },
            stream=f"dvol:{curr}",
            record_gap_on_fail=False,
        )
        return parse_dvol_response(result)

    async def fetch_perp_context(
        self,
        instrument_name: str,
        *,
        dvol_sample: tuple[int | None, float | None] = (None, None),
    ) -> dict[str, Any] | None:
        """Fetch and normalize `get_ticker` for a perpetual contract."""
        inst = instrument_name.strip().upper()
        result = await self._public_get(
            "get_ticker",
            {"instrument_name": inst},
            stream=f"ticker:{inst}",
        )
        if not isinstance(result, dict):
            return None

        recv_ts_ns, mono_ns = now_ns()
        try:
            self._seq_perp += 1
            row = parse_perp_ticker(
                result,
                instrument_name=inst,
                dvol_sample=dvol_sample,
                recv_ts_ns=recv_ts_ns,
                mono_ns=mono_ns,
                local_seq=self._seq_perp,
            )
        except (KeyError, TypeError, ValueError) as exc:
            self.parse_errors += 1
            log.warning("deribit_perp_parse_error", instrument=inst, error=str(exc))
            return None

        if row["exchange_ts_ms"] is not None:
            self.stats.last_exchange_ts_ms = int(row["exchange_ts_ms"])
        await self._emit_row("deribit_perp_context", row)
        return row

    async def poll_once(self) -> dict[str, Any]:
        """Execute one full poll cycle across options chains, optional DVOL, and perp tickers."""
        options_rows: list[dict[str, Any]] = []
        perp_rows: list[dict[str, Any]] = []
        dvol_by_currency: dict[str, tuple[int | None, float | None]] = {}

        for curr in self._cfg.currencies:
            if self._stop_event.is_set():
                break
            chain = await self.fetch_options_chain(curr)
            options_rows.extend(chain)
            if self._cfg.enable_dvol and not self._stop_event.is_set():
                dvol_by_currency[curr] = await self.fetch_dvol(curr)

        for inst in self._cfg.perp_instruments:
            if self._stop_event.is_set():
                break
            curr = inst.split("-", 1)[0]
            dvol_sample = dvol_by_currency.get(curr, (None, None))
            perp = await self.fetch_perp_context(inst, dvol_sample=dvol_sample)
            if perp is not None:
                perp_rows.append(perp)

        await self.flush()
        total_emitted = len(options_rows) + len(perp_rows)
        if total_emitted > 0:
            ts_ns, _ = now_ns()
            self.stats.last_msg_ts_ns = ts_ns
            self.stats.last_data_msg_ts_ns = ts_ns
            self.stats.total_messages += total_emitted

        return {
            "options_rows": len(options_rows),
            "perp_rows": len(perp_rows),
            "dvol_by_currency": {
                k: {"ts_ms": v[0], "dvol": v[1]} for k, v in dvol_by_currency.items()
            },
        }

    async def run(self) -> None:
        """Poll public Deribit API v2 continuously every `poll_interval_seconds`."""
        self.stats.mark_connected()
        try:
            while not self._stop_event.is_set():
                await self.poll_once()
                if await self._sleep_interruptible(self._cfg.poll_interval_seconds):
                    break
        finally:
            await self.flush()
            self.stats.mark_disconnected()


__all__ = [
    "DERIBIT_SCHEMAS",
    "DeribitContextConfig",
    "DeribitContextFeed",
    "parse_book_summary_item",
    "parse_deribit_instrument_name",
    "parse_dvol_response",
    "parse_perp_ticker",
]
