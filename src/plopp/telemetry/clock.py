"""Nanosecond timestamping, clock-drift probing (chrony/w32tm/SNTP), and endpoint RTT probes."""

from __future__ import annotations

import asyncio
import re
import shutil
import socket
import struct
import sys
import time
from dataclasses import dataclass

import aiohttp
import structlog

from plopp.config import AppConfig

log = structlog.get_logger(__name__)

_NTP_EPOCH_DELTA = 2208988800  # seconds between 1900-01-01 and 1970-01-01


@dataclass(slots=True)
class ClockDriftSample:
    ts_ns: int
    monotonic_ns: int
    source: str
    offset_ms: float | None
    error: str = ""


@dataclass(slots=True)
class LatencyProbeSample:
    ts_ns: int
    monotonic_ns: int
    region: str
    target: str
    rtt_ms: float | None
    status_code: int | None
    error: str = ""


def now_ns() -> tuple[int, int]:
    """Return (wall_clock_utc_ns, monotonic_ns)."""
    return time.time_ns(), time.monotonic_ns()


def parse_chronyc_tracking(output: str) -> float | None:
    """Parse `chronyc tracking` output and return system time offset in milliseconds."""
    # Example: "System time     : 0.000123456 seconds fast of NTP time"
    # or:      "System time     : 0.001234567 seconds slow of NTP time"
    m = re.search(
        r"System time\s*:\s*([+-]?\d+(?:\.\d+)?)\s+seconds\s+(fast|slow)",
        output,
        re.IGNORECASE,
    )
    if not m:
        return None
    val_sec = float(m.group(1))
    sign = 1.0 if m.group(2).lower() == "fast" else -1.0
    return sign * val_sec * 1000.0


def parse_w32tm_stripchart(output: str) -> float | None:
    """Parse `w32tm /stripchart /dataonly` output and return offset in milliseconds."""
    # Example line: "23:35:10, +00.0123456s" or "12:00:00, -0.0045123s"
    m = re.search(r",\s*([+-]?\d+(?:\.\d+)?)s\b", output)
    if not m:
        return None
    return float(m.group(1)) * 1000.0


def _validate_sntp_header(packet: bytes) -> None:
    """Reject NTP Kiss-o'-Death, unsynchronized (LI=3), or non-server packets."""
    if len(packet) < 48:
        raise ValueError(f"Expected >= 48-byte NTP packet, got {len(packet)}")
    first = packet[0]
    leap_indicator = (first >> 6) & 0x3
    mode = first & 0x7
    stratum = packet[1]
    if leap_indicator == 3:
        raise ValueError("NTP server clock is unsynchronized (LI=3)")
    if mode not in (4, 5):
        raise ValueError(f"Unexpected NTP mode {mode}; expected server (4) or broadcast (5)")
    if stratum == 0 or stratum >= 16:
        raise ValueError(f"Invalid or Kiss-o'-Death NTP stratum {stratum}")


def parse_sntp_response(packet: bytes, t1_ns: int, t4_ns: int) -> float:
    """Compute clock offset (local - server) in ms from a 48-byte NTP v3/v4 packet."""
    if len(packet) < 48:
        raise ValueError(f"Expected >= 48-byte NTP packet, got {len(packet)}")
    # Transmit and receive timestamps are bytes 32..40 (T2) and 40..48 (T3)
    rx_sec, rx_frac = struct.unpack("!II", packet[32:40])
    tx_sec, tx_frac = struct.unpack("!II", packet[40:48])
    if rx_sec == 0 or tx_sec == 0:
        raise ValueError("NTP packet contains uninitialized zero timestamp")

    t2_ns = (rx_sec - _NTP_EPOCH_DELTA) * 1_000_000_000 + ((rx_frac * 1_000_000_000) >> 32)
    t3_ns = (tx_sec - _NTP_EPOCH_DELTA) * 1_000_000_000 + ((tx_frac * 1_000_000_000) >> 32)

    # Standard NTP offset: theta = ((T2 - T1) + (T3 - T4)) / 2  (server - local)
    # Return (local - server) in ms so positive means local clock is ahead, matching chrony "fast".
    diff_ns = (t2_ns - t1_ns) + (t3_ns - t4_ns)
    return -diff_ns / 2_000_000.0


def _sntp_query_sync(ntp_server: str, timeout: float = 3.0, *, port: int = 123) -> float:
    """Perform a blocking SNTP UDP query (run in thread executor)."""
    addrinfos = socket.getaddrinfo(ntp_server, port, type=socket.SOCK_DGRAM)
    if not addrinfos:
        raise OSError(f"No UDP address resolved for NTP server {ntp_server!r}")

    req = bytearray(48)
    req[0] = 0x1B  # LI=0, VN=3, Mode=3 (client)
    last_exc: Exception | None = None

    for family, socktype, proto, _, sockaddr in addrinfos:
        sock = socket.socket(family, socktype, proto)
        sock.settimeout(timeout)
        try:
            sock.connect(sockaddr)
            t1_ns = time.time_ns()
            sock.send(req)
            data = sock.recv(1024)
            t4_ns = time.time_ns()
            _validate_sntp_header(data)
            return parse_sntp_response(data, t1_ns, t4_ns)
        except (OSError, TimeoutError, ValueError) as exc:
            last_exc = exc
        finally:
            sock.close()

    assert last_exc is not None
    raise last_exc


async def _run_cmd(args: list[str], timeout: float = 5.0) -> tuple[int, str]:
    proc = await asyncio.create_subprocess_exec(
        *args,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=timeout)
    except TimeoutError:
        if proc.returncode is None:
            try:
                proc.kill()
            except ProcessLookupError:
                pass
        await proc.communicate()
        return -1, "timeout"
    except asyncio.CancelledError:
        if proc.returncode is None:
            try:
                proc.kill()
            except ProcessLookupError:
                pass
            await proc.wait()
        raise
    text = (stdout or b"").decode(errors="replace") + "\n" + (stderr or b"").decode(errors="replace")
    rc = proc.returncode if proc.returncode is not None else -1
    return rc, text


async def probe_clock_drift(ntp_server: str = "pool.ntp.org") -> ClockDriftSample:
    """Measure local clock drift via chronyc, w32tm, or direct SNTP UDP query."""
    ts_ns, mono_ns = now_ns()

    if shutil.which("chronyc"):
        try:
            rc, out = await _run_cmd(["chronyc", "tracking"])
            if rc == 0:
                offset = parse_chronyc_tracking(out)
                if offset is not None:
                    return ClockDriftSample(ts_ns, mono_ns, "chronyc", offset)
        except (OSError, NotImplementedError) as exc:
            log.debug("chronyc_probe_unavailable", error=str(exc))

    if sys.platform.startswith("win") and shutil.which("w32tm"):
        try:
            rc, out = await _run_cmd(
                ["w32tm", "/stripchart", f"/computer:{ntp_server}", "/dataonly", "/samples:1"],
                timeout=6.0,
            )
            if rc == 0:
                offset = parse_w32tm_stripchart(out)
                if offset is not None:
                    return ClockDriftSample(ts_ns, mono_ns, "w32tm", offset)
        except (OSError, NotImplementedError) as exc:
            log.debug("w32tm_probe_unavailable", error=str(exc))

    try:
        offset = await asyncio.wait_for(
            asyncio.to_thread(_sntp_query_sync, ntp_server, 3.0),
            timeout=5.0,
        )
        return ClockDriftSample(ts_ns, mono_ns, f"sntp:{ntp_server}", offset)
    except (OSError, TimeoutError, ValueError, RuntimeError) as exc:
        log.warning("clock_drift_probe_failed", server=ntp_server, error=str(exc))
        return ClockDriftSample(ts_ns, mono_ns, f"sntp:{ntp_server}", None, str(exc))


async def probe_endpoint_latencies(
    session: aiohttp.ClientSession,
    config: AppConfig,
) -> list[LatencyProbeSample]:
    """Measure HTTP round-trip latency to configured public endpoints concurrently."""
    targets = [
        ("polymarket_gamma", f"{config.polymarket.gamma_base_url.rstrip('/')}/events?limit=1"),
        ("polymarket_clob", f"{config.polymarket.clob_base_url.rstrip('/')}/time"),
        ("binance_rest", f"{config.binance.rest_base_url.rstrip('/')}/api/v3/time"),
    ]

    async def _probe_one(name: str, url: str) -> LatencyProbeSample:
        ts_ns, t0 = now_ns()
        try:
            async with session.get(url, timeout=aiohttp.ClientTimeout(total=8.0)) as resp:
                await resp.read()
                t1 = time.monotonic_ns()
                rtt_ms = (t1 - t0) / 1_000_000.0
                return LatencyProbeSample(
                    ts_ns=ts_ns,
                    monotonic_ns=t1,
                    region=config.region,
                    target=name,
                    rtt_ms=rtt_ms,
                    status_code=resp.status,
                )
        except (aiohttp.ClientError, OSError, TimeoutError) as exc:
            t1 = time.monotonic_ns()
            return LatencyProbeSample(
                ts_ns=ts_ns,
                monotonic_ns=t1,
                region=config.region,
                target=name,
                rtt_ms=None,
                status_code=None,
                error=str(exc),
            )

    return list(await asyncio.gather(*(_probe_one(name, url) for name, url in targets)))
