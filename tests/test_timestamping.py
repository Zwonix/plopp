"""Unit tests for nanosecond timestamps and clock-drift parsers."""

import struct

from plopp.telemetry.clock import (
    _NTP_EPOCH_DELTA,
    now_ns,
    parse_chronyc_tracking,
    parse_sntp_response,
    parse_w32tm_stripchart,
)


def test_now_ns_resolution_and_monotonicity():
    wall1, mono1 = now_ns()
    wall2, mono2 = now_ns()
    assert wall1 > 1_700_000_000_000_000_000
    assert wall2 >= wall1
    assert mono2 >= mono1


def test_parse_chronyc_tracking():
    fast_out = "System time     : 0.002345000 seconds fast of NTP time\n"
    slow_out = "System time     : 0.015000000 seconds slow of NTP time\n"
    assert abs(parse_chronyc_tracking(fast_out) - 2.345) < 1e-6
    assert abs(parse_chronyc_tracking(slow_out) - (-15.0)) < 1e-6
    assert parse_chronyc_tracking("unrelated text") is None


def test_parse_w32tm_stripchart():
    out = "Tracking pool.ntp.org [1.2.3.4:123].\n23:35:10, -00.0142000s\n"
    assert abs(parse_w32tm_stripchart(out) - (-14.2)) < 1e-6


def test_parse_sntp_response():
    # Local t1=1000.000s, t4=1000.020s (20ms RTT)
    # Server t2=1000.005s, t3=1000.005s -> local clock is +5ms ahead of server
    t1_ns = 1_000_000_000_000
    t4_ns = 1_000_020_000_000
    srv_sec = 1000 + _NTP_EPOCH_DELTA
    srv_frac = int(0.005 * (2**32))

    pkt = bytearray(48)
    struct.pack_into("!II", pkt, 32, srv_sec, srv_frac)
    struct.pack_into("!II", pkt, 40, srv_sec, srv_frac)

    offset_ms = parse_sntp_response(bytes(pkt), t1_ns, t4_ns)
    assert abs(offset_ms - 5.0) < 0.01
