"""Offline unit & integration tests for the gated $25 Polymarket live CLOB executor."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from aiohttp import web
from pydantic import ValidationError

from plopp.live.clob_client import (
    ClobOrderRequest,
    DryRunClobGateway,
    LiveClobCredentials,
    PyClobGateway,
    format_tick_size_str,
    parse_collateral_balance_response,
    quantize_limit_price,
    quantize_share_size,
)
from plopp.live.executor import (
    GeoblockBlockedError,
    LiveExecutionConfig,
    LiveExecutorLock,
    LiveSafetyError,
    LiveTradingEngine,
    check_geoblock,
    check_live_preflight,
    inspect_live_db,
    load_credentials_from_env,
)
from plopp.research.fees import DEFAULT_FEE_SCHEDULE, FeeSchedule
from plopp.research.shadow import ShadowFeedSource, ShadowMarket
from plopp.research.strategy import (
    DecisionContext,
    OrderBookView,
    OrderIntent,
    Strategy,
)
from plopp.telemetry.logging import _redact_secrets_processor, redact_sensitive_text


class _DummyLiveFeed(ShadowFeedSource):
    """Deterministic offline ShadowFeedSource for live-executor safety & execution tests."""

    def __init__(self, start_ts_ns: int) -> None:
        self._cur_ts_ns = start_ts_ns
        self.markets: list[ShadowMarket] = []
        self.resolved: dict[str, tuple[str, int | None, float | None]] = {}
        self.spot_rows: list[dict[str, Any]] = []
        self.books: dict[tuple[str, str], OrderBookView] = {}
        self.snap_rows: dict[tuple[str, str], dict[str, Any]] = {}
        self.stopped = False

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        self.stopped = True

    def current_ts_ns(self) -> int:
        return self._cur_ts_ns

    def set_time(self, ts_ns: int) -> None:
        self._cur_ts_ns = ts_ns

    def get_active_markets(self) -> list[ShadowMarket]:
        return list(self.markets)

    def get_resolved_outcomes(self) -> dict[str, tuple[str, int | None, float | None]]:
        return dict(self.resolved)

    def get_spot_rows_asof(self, max_ts_ns: int, limit: int = 120) -> list[dict[str, Any]]:
        return [r for r in self.spot_rows if int(r["recv_ts_ns"]) <= max_ts_ns][-limit:]

    def get_binance_trades_window(self, start_ts_ns: int, end_ts_ns: int) -> list[dict[str, Any]]:
        return []

    def get_poly_book_view(self, slug: str, outcome: str) -> OrderBookView:
        return self.books.get(
            (slug, outcome), OrderBookView(bids=(), asks=(), recv_ts_ns=0, synced=False)
        )

    def get_poly_book_snapshot_row(self, slug: str, outcome: str) -> dict[str, Any] | None:
        return self.snap_rows.get((slug, outcome))

    def get_poly_trades_window(self, slug: str, start_ts_ns: int, end_ts_ns: int) -> list[dict[str, Any]]:
        return []

    def get_fee_schedule_asof(self, slug: str, ts_ns: int) -> FeeSchedule:
        return DEFAULT_FEE_SCHEDULE

    def get_rtt_p50_ms(self) -> float:
        return 45.0

    def get_health_stats(self) -> dict[str, Any]:
        return {"clob_connected": True, "binance_connected": True, "clob_reconnects": 0}


class _FixedSignalStrategy(Strategy):
    """Test strategy returning a deterministic BUY Up intent with configurable edge."""

    name = "fixed_test_signal"
    version = "1.0"

    def __init__(self, *, model_prob: float = 0.72, order_type: str = "TAKER") -> None:
        self._model_prob = model_prob
        self._order_type = order_type

    def on_decision(self, ctx: DecisionContext) -> OrderIntent | None:
        book = ctx.up_book
        if not book.synced or book.best_ask is None or book.mid_price is None:
            return None
        px = float(book.best_bid) if self._order_type == "MAKER" and book.best_bid else float(book.best_ask)
        return OrderIntent(
            outcome="Up",
            side="BUY",
            order_type=self._order_type,
            limit_price=px,
            requested_usd=4.50,
            model_prob=self._model_prob,
            market_price=float(book.mid_price),
            raw_edge=self._model_prob - px,
            reason="unit_test_signal",
        )


def _add_market_to_feed(
    feed: _DummyLiveFeed,
    *,
    slug: str,
    start_ts_ns: int,
    up_bid: float = 0.44,
    up_ask: float = 0.46,
) -> ShadowMarket:
    w_end = start_ts_ns + 900_000_000_000
    dec_ts = w_end - 250_000_000_000
    mkt = ShadowMarket(
        slug=slug,
        condition_id=f"0xcond_{slug}",
        asset="btc",
        timeframe="15m",
        start_ts_ns=start_ts_ns,
        end_ts_ns=w_end,
        price_to_beat=90000.0,
        up_token_id=f"tok_up_{slug}",
        down_token_id=f"tok_dn_{slug}",
        tick_size=0.01,
        min_order_size=5.0,
    )
    feed.markets.append(mkt)
    feed.books[(slug, "Up")] = OrderBookView(
        bids=((up_bid, 100.0),),
        asks=((up_ask, 100.0), (round(up_ask + 0.01, 2), 100.0)),
        recv_ts_ns=dec_ts - 500_000_000,
        synced=True,
    )
    feed.books[(slug, "Down")] = OrderBookView(
        bids=((round(1.0 - up_ask, 2), 100.0),),
        asks=((round(1.0 - up_bid, 2), 100.0),),
        recv_ts_ns=dec_ts - 500_000_000,
        synced=True,
    )
    feed.snap_rows[(slug, "Up")] = {
        "recv_ts_ns": dec_ts - 500_000_000,
        "bids": [{"price": up_bid, "size": 100.0}],
        "asks": [{"price": up_ask, "size": 100.0}],
    }
    for j in range(10):
        ts = dec_ts - (9 - j) * 5_000_000_000 - 1_000_000_000
        px = 90000.0 + j * 25.0
        feed.spot_rows.append(
            {"recv_ts_ns": ts, "mid_price": px, "best_bid": px - 1.0, "best_ask": px + 1.0}
        )
    return mkt


async def _start_mock_http(
    routes: dict[str, tuple[int, dict[str, Any]]],
) -> tuple[web.AppRunner, str]:
    app = web.Application()

    async def _make_handler(status: int, payload: dict[str, Any]):
        async def _handler(_req: web.Request) -> web.Response:
            return web.json_response(payload, status=status)

        return _handler

    for path, (status, payload) in routes.items():
        app.router.add_get(path, await _make_handler(status, payload))

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    sockets = site._server.sockets  # type: ignore[union-attr]
    port = sockets[0].getsockname()[1]
    return runner, f"http://127.0.0.1:{port}"


def test_config_arming_guard_and_data_dir_isolation(tmp_path: Path) -> None:
    """Verify dry-run defaults, explicit dual-flag arming, post-only rule, and data/ ban."""
    cfg = LiveExecutionConfig(
        db_path=tmp_path / "live_orders.sqlite",
        report_path=tmp_path / "live_report.json",
        lock_path=tmp_path / "live.lock",
        kill_switch_path=tmp_path / "KILL",
    )
    assert cfg.dry_run is True
    assert cfg.armed is False
    assert cfg.accept_loss_of_funds is False
    assert cfg.hard_spend_ceiling_usd == 25.0
    assert cfg.max_bet_usd == 5.0

    # Refuses arming or live mode unless ALL three explicit flags agree
    with pytest.raises(ValidationError):
        LiveExecutionConfig(dry_run=False, armed=False, accept_loss_of_funds=True)
    with pytest.raises(ValidationError):
        LiveExecutionConfig(dry_run=False, armed=True, accept_loss_of_funds=False)
    with pytest.raises(ValidationError):
        LiveExecutionConfig(dry_run=True, armed=True, accept_loss_of_funds=True)

    # post_only requires GTC
    with pytest.raises(ValidationError):
        LiveExecutionConfig(order_type="FAK", post_only=True)

    # max_bet_usd cannot exceed hard_spend_ceiling_usd
    with pytest.raises(ValidationError):
        LiveExecutionConfig(max_bet_usd=30.0, hard_spend_ceiling_usd=25.0)

    # Refuses paths inside raw data/ or metadata.sqlite
    with pytest.raises(ValidationError):
        LiveExecutionConfig(db_path=Path("data/live_orders.sqlite"))
    with pytest.raises(ValidationError):
        LiveExecutionConfig(lock_path=Path("data/metadata.sqlite"))


def test_quantization_tick_size_min_shares_and_collateral_parsing() -> None:
    """Verify exact Decimal tick rounding, 5-share floor, and 6-decimal micro-USDC parsing."""
    assert format_tick_size_str(0.01) == "0.01"
    assert format_tick_size_str("0.0010") == "0.001"
    with pytest.raises(ValueError):
        format_tick_size_str("0.05")

    # BUY floors, SELL ceils, clamped to [tick, 1 - tick]
    assert quantize_limit_price(0.556, "0.01", "BUY") == pytest.approx(0.55)
    assert quantize_limit_price(0.551, "0.01", "SELL") == pytest.approx(0.56)
    assert quantize_limit_price(0.001, "0.01", "BUY") == pytest.approx(0.01)
    assert quantize_limit_price(0.999, "0.01", "SELL") == pytest.approx(0.99)

    assert quantize_share_size(5.129, min_order_size=5.0) == pytest.approx(5.12)
    with pytest.raises(ValueError):
        quantize_share_size(4.99, min_order_size=5.0)

    bal = parse_collateral_balance_response(
        {
            "balance": "25000000",
            "allowances": {"0xExchangeA": "25000000", "0xExchangeB": "100000000"},
        }
    )
    assert bal.balance_usd == pytest.approx(25.0)
    assert bal.min_allowance_usd == pytest.approx(25.0)
    assert bal.max_allowance_usd == pytest.approx(100.0)


def test_secret_redaction_and_credentials_loading() -> None:
    """Verify env credential loading masks SecretStr values across JSON dumps and logs."""
    creds = load_credentials_from_env(
        {
            "PLOPP_LIVE_PRIVATE_KEY": "0xdeadbeefcafebabe12345678",
            "PLOPP_LIVE_SIGNATURE_TYPE": "1",
            "PLOPP_LIVE_FUNDER": "0xFunderAddress123",
            "PLOPP_LIVE_API_KEY": "polykey123",
            "PLOPP_LIVE_API_SECRET": "polysecret456",
            "PLOPP_LIVE_API_PASSPHRASE": "polypass789",
        },
        load_dotenv_file=False,
    )
    assert creds is not None
    assert creds.signature_type == 1
    assert creds.funder == "0xFunderAddress123"
    assert creds.has_l2_creds is True

    dumped = creds.model_dump_json()
    for secret in ("deadbeefcafebabe", "polykey123", "polysecret456", "polypass789"):
        assert secret not in dumped

    redacted_event = _redact_secrets_processor(
        None,
        "info",
        {
            "PLOPP_LIVE_PRIVATE_KEY": "0xdeadbeefcafebabe",
            "api_secret": "polysecret456",
            "api_passphrase": "polypass789",
            "msg": "Bearer secret_bearer_token_123",
        },
    )
    assert "deadbeefcafebabe" not in str(redacted_event)
    assert "polysecret456" not in str(redacted_event)
    assert "polypass789" not in str(redacted_event)
    assert "secret_bearer_token_123" not in str(redacted_event)
    assert "secret_url_tok" not in redact_sensitive_text("https://example.test/api?token=secret_url_tok")


@dataclass
class _FakeApiCreds:
    api_key: str
    api_secret: str
    api_passphrase: str


class _FakeClobClient:
    """In-memory mock of py_clob_client.client.ClobClient capturing exact SDK calls."""

    def __init__(self) -> None:
        self.api_creds_set: Any = None
        self.balance_params: list[Any] = []
        self.created_orders: list[tuple[Any, Any]] = []
        self.posted_orders: list[tuple[Any, Any, dict[str, Any]]] = []
        self.cancel_all_calls = 0

    def create_or_derive_api_creds(self) -> _FakeApiCreds:
        return _FakeApiCreds("k", "s", "p")

    def set_api_creds(self, creds: Any) -> None:
        self.api_creds_set = creds

    def get_balance_allowance(self, params: Any = None) -> dict[str, Any]:
        if params is None:
            raise AttributeError("params must not be None")
        self.balance_params.append(params)
        return {"balance": "25000000", "allowances": {"0xExchange": "50000000"}}

    def get_tick_size(self, _token_id: str) -> str:
        return "0.01"

    def get_neg_risk(self, _token_id: str) -> bool:
        return False

    def get_fee_rate_bps(self, _token_id: str) -> int:
        return 1000

    def create_order(self, order_args: Any, options: Any = None) -> dict[str, Any]:
        self.created_orders.append((order_args, options))
        return {"signed": True, "price": order_args.price, "size": order_args.size}

    def post_order(self, signed: Any, order_type: Any, **kwargs: Any) -> dict[str, Any]:
        self.posted_orders.append((signed, order_type, dict(kwargs)))
        return {
            "success": True,
            "orderID": "0xorder_mock_1",
            "status": "MATCHED",
            "takingAmount": "8.18",
            "makingAmount": "4.50",
        }

    def get_order(self, order_id: str) -> dict[str, Any]:
        return {"id": order_id, "status": "MATCHED", "size_matched": "8.18"}

    def cancel(self, order_id: str) -> dict[str, Any]:
        return {"canceled": [order_id]}

    def cancel_all(self) -> dict[str, Any]:
        self.cancel_all_calls += 1
        return {"canceled": []}


@pytest.mark.asyncio
async def test_py_clob_gateway_with_mocked_client() -> None:
    """Verify PyClobGateway passes exact AssetType.COLLATERAL, OrderArgs, tick_size, and fee_rate_bps."""
    fake_client = _FakeClobClient()
    creds = LiveClobCredentials(private_key="0x1111111111111111111111111111111111111111")
    gw = PyClobGateway(creds, client_factory=lambda _c: fake_client)

    await gw.initialize()
    assert fake_client.api_creds_set is not None

    bal = await gw.get_balance_allowance()
    assert bal.balance_usd == pytest.approx(25.0)
    assert len(fake_client.balance_params) == 1
    assert str(fake_client.balance_params[0].asset_type).endswith("COLLATERAL")

    mp = await gw.get_market_params("tok_btc_up", min_order_size=5.0)
    assert mp.tick_size == "0.01"
    assert mp.neg_risk is False
    assert mp.fee_rate_bps == 1000

    # post_only rejected safely on FAK without touching client
    bad_req = ClobOrderRequest(
        token_id="tok_btc_up",
        market_slug="btc-updown-15m-0",
        outcome="Up",
        side="BUY",
        price=0.55,
        size_shares=8.18,
        order_type="FAK",
        tick_size="0.01",
        neg_risk=False,
        fee_rate_bps=1000,
        post_only=True,
    )
    bad_res = await gw.submit_limit_order(bad_req)
    assert bad_res.accepted is False
    assert len(fake_client.posted_orders) == 0

    good_req = ClobOrderRequest(
        token_id="tok_btc_up",
        market_slug="btc-updown-15m-0",
        outcome="Up",
        side="BUY",
        price=0.554,
        size_shares=8.189,
        order_type="FAK",
        tick_size="0.01",
        neg_risk=False,
        fee_rate_bps=1000,
        post_only=False,
    )
    res = await gw.submit_limit_order(good_req)
    assert res.accepted is True
    assert res.dry_run is False
    assert res.order_id == "0xorder_mock_1"
    assert res.price == pytest.approx(0.55)
    assert res.requested_shares == pytest.approx(8.18)
    assert res.filled_shares == pytest.approx(8.18)
    assert res.filled_usd == pytest.approx(4.50)

    order_args, options = fake_client.created_orders[0]
    assert order_args.fee_rate_bps == 1000
    assert order_args.side == "BUY"
    assert options.tick_size == "0.01"
    assert options.neg_risk is False

    await gw.cancel_all()
    assert fake_client.cancel_all_calls == 1


@pytest.mark.asyncio
async def test_check_geoblock_blocks_and_allows() -> None:
    """Verify check_geoblock raises GeoblockBlockedError when blocked=True and returns payload otherwise."""
    runner, base_url = await _start_mock_http(
        {
            "/allowed": (200, {"blocked": False, "country": "SE", "region": "AB"}),
            "/blocked": (200, {"blocked": True, "country": "US", "region": "NY"}),
        }
    )
    try:
        ok = await check_geoblock(f"{base_url}/allowed")
        assert ok["blocked"] is False
        assert ok["country"] == "SE"

        with pytest.raises(GeoblockBlockedError):
            await check_geoblock(f"{base_url}/blocked")
    finally:
        await runner.cleanup()


@pytest.mark.asyncio
async def test_live_engine_kill_switch_strict_kelly_fixed_min_and_25_ceiling(tmp_path: Path) -> None:
    """Verify kill switch, strict_kelly vs fixed_min_test, cumulative spend ceiling, GTC expiry cancel, and lock."""
    runner, base_url = await _start_mock_http(
        {
            "/geoblock": (200, {"blocked": False, "country": "SE"}),
        }
    )
    try:
        async def _noop_sleep(_s: float) -> None:
            return None

        kill_file = tmp_path / "LIVE_KILL_SWITCH"
        kill_file.write_text("STOP", encoding="utf-8")

        cfg_kill = LiveExecutionConfig(
            geoblock_url=f"{base_url}/geoblock",
            kill_switch_path=kill_file,
            db_path=tmp_path / "live_orders.sqlite",
            report_path=tmp_path / "live_report.json",
            lock_path=tmp_path / "live.lock",
        )
        feed_kill = _DummyLiveFeed(start_ts_ns=1_700_000_000_000_000_000)
        engine_kill = LiveTradingEngine(
            config=cfg_kill,
            feed_source=feed_kill,
            gateway=DryRunClobGateway(virtual_balance_usd=25.0),
            strategy=_FixedSignalStrategy(),
            sleep_fn=_noop_sleep,
        )
        with pytest.raises(LiveSafetyError):
            await engine_kill.run(max_cycles=1)
        kill_file.unlink()

        # Lock exclusivity test
        lock1 = LiveExecutorLock(tmp_path / "exclusivity.lock", "run-1")
        lock2 = LiveExecutorLock(tmp_path / "exclusivity.lock", "run-2")
        lock1.acquire()
        with pytest.raises(LiveSafetyError):
            lock2.acquire()
        lock1.release()

        # Subcase A: strict_kelly with modest edge on $25 -> RiskManager shrinks below 5 shares -> skipped cleanly
        w0 = 1_700_000_000_000_000_000
        dec_ts = w0 + 650_000_000_000
        feed_strict = _DummyLiveFeed(start_ts_ns=dec_ts)
        _add_market_to_feed(feed_strict, slug="btc-updown-15m-strict", start_ts_ns=w0, up_bid=0.44, up_ask=0.46)
        cfg_strict = LiveExecutionConfig(
            geoblock_url=f"{base_url}/geoblock",
            sizing_mode="strict_kelly",
            kill_switch_path=tmp_path / "KILL_MISSING",
            db_path=tmp_path / "strict_orders.sqlite",
            report_path=tmp_path / "strict_report.json",
            lock_path=tmp_path / "strict.lock",
        )
        gw_strict = DryRunClobGateway(virtual_balance_usd=25.0)
        eng_strict = LiveTradingEngine(
            config=cfg_strict,
            feed_source=feed_strict,
            gateway=gw_strict,
            strategy=_FixedSignalStrategy(model_prob=0.58),
            sleep_fn=_noop_sleep,
        )
        await eng_strict.run(max_cycles=1)
        st_strict = inspect_live_db(cfg_strict.db_path)
        assert st_strict["recent_orders"][0]["decision"] == "SKIP"
        assert st_strict["recent_orders"][0]["skip_reason"] == "risk:exposure_or_min_size_cap"
        assert gw_strict.cancel_all_calls == 1

        # Subcase B: fixed_min_test executes 1st trade ($4.50), enforces hard_spend_ceiling_usd=6.0 on 2nd market, and settles cleanly
        w1 = w0 + 1_800_000_000_000
        dec_ts1 = w1 + 650_000_000_000
        feed_fixed = _DummyLiveFeed(start_ts_ns=dec_ts1)
        _add_market_to_feed(feed_fixed, slug="btc-updown-15m-f1", start_ts_ns=w1, up_bid=0.44, up_ask=0.46)
        _add_market_to_feed(feed_fixed, slug="btc-updown-15m-f2", start_ts_ns=w1, up_bid=0.44, up_ask=0.46)

        cfg_fixed = LiveExecutionConfig(
            geoblock_url=f"{base_url}/geoblock",
            sizing_mode="fixed_min_test",
            fixed_stake_usd=4.50,
            hard_spend_ceiling_usd=6.0,
            max_total_loss_usd=6.0,
            max_bet_usd=5.0,
            kill_switch_path=tmp_path / "KILL_MISSING",
            db_path=tmp_path / "fixed_orders.sqlite",
            report_path=tmp_path / "fixed_report.json",
            lock_path=tmp_path / "fixed.lock",
        )
        gw_fixed = DryRunClobGateway(virtual_balance_usd=25.0)
        fixed_cycle = 0

        async def _sleep_and_resolve(_s: float) -> None:
            nonlocal fixed_cycle
            fixed_cycle += 1
            if fixed_cycle == 1:
                feed_fixed.resolved["btc-updown-15m-f1"] = ("Up", w1 + 905_000_000_000, 90500.0)

        eng_fixed = LiveTradingEngine(
            config=cfg_fixed,
            feed_source=feed_fixed,
            gateway=gw_fixed,
            strategy=_FixedSignalStrategy(model_prob=0.58),
            sleep_fn=_sleep_and_resolve,
        )
        rpt_fixed = await eng_fixed.run(max_cycles=2)
        assert rpt_fixed["realized_pnl_usd"] > 0.0
        st_fixed = inspect_live_db(cfg_fixed.db_path)
        assert st_fixed["dry_ledger"]["trade_count"] == pytest.approx(1.0)
        assert st_fixed["dry_ledger"]["cumulative_filled_usd"] <= 6.0

        # Subcase C: GTC resting order canceled cleanly before expiry
        w2 = w0 + 3_600_000_000_000
        dec_ts2 = w2 + 650_000_000_000
        near_exp_ts = w2 + 885_000_000_000  # 15s remaining (< cancel_resting_before_expiry_s=30s)
        feed_gtc = _DummyLiveFeed(start_ts_ns=dec_ts2)
        _add_market_to_feed(feed_gtc, slug="btc-updown-15m-gtc", start_ts_ns=w2, up_bid=0.44, up_ask=0.46)
        cfg_gtc = LiveExecutionConfig(
            geoblock_url=f"{base_url}/geoblock",
            sizing_mode="fixed_min_test",
            fixed_stake_usd=4.50,
            order_type="GTC",
            post_only=True,
            cancel_resting_before_expiry_s=30.0,
            kill_switch_path=tmp_path / "KILL_MISSING",
            db_path=tmp_path / "gtc_orders.sqlite",
            report_path=tmp_path / "gtc_report.json",
            lock_path=tmp_path / "gtc.lock",
        )
        gw_gtc = DryRunClobGateway(virtual_balance_usd=25.0)
        gtc_cycle = 0

        async def _sleep_and_advance_gtc(_s: float) -> None:
            nonlocal gtc_cycle
            gtc_cycle += 1
            if gtc_cycle == 1:
                feed_gtc.set_time(near_exp_ts)

        eng_gtc = LiveTradingEngine(
            config=cfg_gtc,
            feed_source=feed_gtc,
            gateway=gw_gtc,
            strategy=_FixedSignalStrategy(model_prob=0.58, order_type="MAKER"),
            sleep_fn=_sleep_and_advance_gtc,
        )
        rpt_gtc = await eng_gtc.run(max_cycles=2)
        assert rpt_gtc["open_orders_remaining"] == 0
        assert eng_gtc.portfolio.open_exposure_usd == pytest.approx(0.0)
        st_gtc = inspect_live_db(cfg_gtc.db_path)
        assert st_gtc["recent_orders"][0]["status"] == "CANCELED"

        # Preflight check with dry-run gateway & unreachable gamma URL degrades gracefully without throwing
        pre = await check_live_preflight(
            LiveExecutionConfig(
                geoblock_url=f"{base_url}/geoblock",
                gamma_base_url=f"{base_url}/missing",
                db_path=tmp_path / "pre.sqlite",
                report_path=tmp_path / "pre.json",
                lock_path=tmp_path / "pre.lock",
                kill_switch_path=tmp_path / "KILL_MISSING",
            ),
            gateway=DryRunClobGateway(virtual_balance_usd=25.0),
        )
        assert pre["geoblock"]["blocked"] is False
        assert pre["wallet"]["usdc_balance_usd"] == pytest.approx(25.0)
    finally:
        await runner.cleanup()
