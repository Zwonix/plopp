"""Top-level async recorder orchestrator with telemetry, alerts, dashboard, and graceful shutdown."""

from __future__ import annotations

import asyncio
import datetime as dt
import os
import re
import signal
import sys
import time
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any, Self

import aiohttp
import structlog
from aiohttp import web

from plopp.config import AppConfig
from plopp.dashboard.live_state import LiveStateHub
from plopp.dashboard.quality import create_dashboard_app
from plopp.feeds.binance_spot import BinanceSpotFeed
from plopp.feeds.coinbase_spot import CoinbaseSpotConfig, CoinbaseSpotFeed
from plopp.feeds.deribit_options import DeribitContextConfig, DeribitContextFeed
from plopp.feeds.kraken_spot import KrakenSpotConfig, KrakenSpotFeed
from plopp.feeds.oracle_feed import OracleFeedConfig, ResolutionOracleFeed
from plopp.feeds.polymarket_clob import PolymarketClobFeed
from plopp.feeds.polymarket_discovery import PolymarketDiscovery
from plopp.storage.metadata_db import MetadataDB
from plopp.storage.parquet_writer import ParquetBatchWriter
from plopp.telemetry.alerts import (
    AlertManager,
    DailySummaryScheduler,
    check_disk_usage,
    dispatch_daily_summary_if_due,
)
from plopp.telemetry.clock import now_ns, probe_clock_drift, probe_endpoint_latencies

log = structlog.get_logger(__name__)


class RecorderAlreadyRunningError(RuntimeError):
    """Raised when a second recorder tries to lock an active data directory."""


_WIN_LOCK_OFFSET = 4096
_OWNER_PID_RE = re.compile(r"\bpid=(\d+)\b")
_OWNER_RUN_RE = re.compile(r"\brun_id=([A-Za-z0-9_-]+)\b")


class RecorderLock:
    """Exclusive OS-level single-instance lock file preventing concurrent DB/Parquet writers.

    Uses OS kernel locks (`fcntl.flock` on POSIX, `msvcrt.locking` on Windows). If a prior
    recorder crashes via `SIGKILL` (even with identical PID 1 inside Docker on restart), the
    kernel automatically drops the lock on process death, so a leftover lock file never blocks
    recovery and is cleanly overwritten with the new owner metadata.
    """

    def __init__(self, lock_path: Path, run_id: str) -> None:
        self._path = lock_path
        self._run_id = run_id
        self._fd: int | None = None

    @staticmethod
    def parse_owner(owner_text: str) -> tuple[int | None, str | None]:
        """Extract (pid, run_id) from lock file metadata text if present."""
        pid_m = _OWNER_PID_RE.search(owner_text)
        run_m = _OWNER_RUN_RE.search(owner_text)
        pid = int(pid_m.group(1)) if pid_m else None
        run_id = run_m.group(1) if run_m else None
        return pid, run_id

    @staticmethod
    def is_pid_alive(pid: int) -> bool:
        """Best-effort check whether a PID exists in the current OS process namespace."""
        if pid <= 0:
            return False
        if sys.platform == "win32":
            import ctypes

            kernel32 = ctypes.windll.kernel32  # type: ignore[attr-defined]
            process_query_limited = 0x1000
            handle = kernel32.OpenProcess(process_query_limited, False, pid)
            if not handle:
                # Access denied means process exists; invalid parameter means gone.
                return ctypes.GetLastError() == 5  # type: ignore[attr-defined]
            try:
                exit_code = ctypes.c_ulong()
                if kernel32.GetExitCodeProcess(handle, ctypes.byref(exit_code)):
                    return exit_code.value == 259  # STILL_ACTIVE
                return True
            finally:
                kernel32.CloseHandle(handle)
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return False
        except PermissionError:
            return True
        except OSError:
            return False
        return True

    def acquire(self) -> None:
        if self._fd is not None:
            return
        self._path.parent.mkdir(parents=True, exist_ok=True)
        flags = os.O_RDWR | os.O_CREAT
        fd = os.open(str(self._path), flags, 0o600)
        try:
            if sys.platform == "win32":
                import msvcrt

                # Lock at byte offset _WIN_LOCK_OFFSET so bytes 0..128 remain readable
                # by contending processes to inspect owner metadata.
                os.lseek(fd, _WIN_LOCK_OFFSET, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            owner = ""
            try:
                os.lseek(fd, 0, os.SEEK_SET)
                owner = os.read(fd, 128).decode(errors="replace").strip()
            except OSError:
                owner = ""
            finally:
                try:
                    os.close(fd)
                except OSError:
                    pass
            detail = f" ({owner})" if owner else ""
            raise RecorderAlreadyRunningError(
                f"Another Plopp recorder is already running with lock {self._path}{detail}"
            ) from exc

        try:
            os.lseek(fd, 0, os.SEEK_SET)
            os.ftruncate(fd, 0)
            payload = f"pid={os.getpid()} run_id={self._run_id}\n".encode()
            os.write(fd, payload)
        except OSError:
            pass
        self._fd = fd

    def release(self) -> None:
        fd = self._fd
        if fd is None:
            return
        self._fd = None
        try:
            if sys.platform == "win32":
                import msvcrt

                os.lseek(fd, _WIN_LOCK_OFFSET, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
            else:
                import fcntl

                fcntl.flock(fd, fcntl.LOCK_UN)
        except OSError:
            pass
        finally:
            try:
                os.close(fd)
            except OSError:
                pass

    def __enter__(self) -> Self:
        self.acquire()
        return self

    def __exit__(self, *_: object) -> None:
        self.release()


class RecorderOrchestrator:
    """Runs Milestone 1 feeds, storage, telemetry, alerts, and dashboard together."""

    def __init__(
        self,
        config: AppConfig,
        *,
        duration_seconds: float | None = None,
        enable_dashboard: bool = True,
    ) -> None:
        self._cfg = config
        self._duration = duration_seconds
        self._enable_dashboard = enable_dashboard
        self._run_id = uuid.uuid4().hex
        self._stop_event = asyncio.Event()

    def request_stop(self) -> None:
        self._stop_event.set()

    def _install_signal_handlers(self, loop: asyncio.AbstractEventLoop) -> Callable[[], None]:
        unix_sigs: list[signal.Signals] = []
        saved_handlers: list[tuple[signal.Signals, Any]] = []
        signals_to_bind: list[signal.Signals] = [signal.SIGINT, signal.SIGTERM]
        sigbreak = getattr(signal, "SIGBREAK", None)
        if sigbreak is not None:
            signals_to_bind.append(sigbreak)

        for sig in signals_to_bind:
            try:
                loop.add_signal_handler(sig, self.request_stop)
                unix_sigs.append(sig)
            except (NotImplementedError, RuntimeError, ValueError):
                # Windows ProactorEventLoop does not implement add_signal_handler
                def _win_handler(_signum: int, _frame: Any) -> None:
                    if not loop.is_closed():
                        loop.call_soon_threadsafe(self.request_stop)

                try:
                    prev = signal.getsignal(sig)
                    signal.signal(sig, _win_handler)
                    saved_handlers.append((sig, prev))
                except (ValueError, OSError):
                    # Signal handlers can only be registered from the main thread
                    pass

        def _restore() -> None:
            for sig in unix_sigs:
                try:
                    if not loop.is_closed():
                        loop.remove_signal_handler(sig)
                except (NotImplementedError, RuntimeError, ValueError):
                    pass
            for sig, prev in saved_handlers:
                try:
                    signal.signal(sig, prev)
                except (ValueError, OSError):
                    pass

        return _restore

    async def _maybe_send_daily_summary(
        self,
        *,
        db: MetadataDB,
        alerts: AlertManager,
        feeds: list[Any],
        scheduler: DailySummaryScheduler,
        now_utc: dt.datetime | None = None,
    ) -> bool:
        """Check 08:00 Europe/Stockholm daily digest schedule without ever crashing."""
        try:
            return await dispatch_daily_summary_if_due(
                config=self._cfg,
                db=db,
                alerts=alerts,
                feeds=feeds,
                scheduler=scheduler,
                now_utc=now_utc,
            )
        except Exception as exc:
            log.exception("daily_summary_dispatch_error", error=str(exc))
            return False

    async def _telemetry_loop(
        self,
        *,
        session: aiohttp.ClientSession,
        db: MetadataDB,
        writer: ParquetBatchWriter,
        alerts: AlertManager,
        feeds: list[Any],
        daily_scheduler: DailySummaryScheduler | None = None,
        now_utc_fn: Callable[[], dt.datetime] | None = None,
    ) -> None:
        last_drift = 0.0
        last_latency = 0.0
        last_disk = 0.0
        summary_scheduler = daily_scheduler or DailySummaryScheduler(
            state_path=self._cfg.metadata_db_path.with_name(".daily_summary_state.json")
        )
        loop = asyncio.get_running_loop()

        while not self._stop_event.is_set():
            now_m = loop.time()

            # 1. Clock drift probe
            if (now_m - last_drift) >= self._cfg.telemetry.clock_drift_poll_seconds:
                last_drift = now_m
                try:
                    sample = await probe_clock_drift(self._cfg.telemetry.ntp_server)
                    await db.insert_clock_drift(
                        {
                            "ts_ns": sample.ts_ns,
                            "source": sample.source,
                            "offset_ms": sample.offset_ms,
                            "error": sample.error,
                        }
                    )
                    if sample.offset_ms is not None:
                        writer.enqueue_nowait(
                            "system",
                            "system_telemetry",
                            {
                                "recv_ts_ns": sample.ts_ns,
                                "monotonic_ns": sample.monotonic_ns,
                                "metric_type": "clock_drift_ms",
                                "region": self._cfg.region,
                                "target": sample.source,
                                "value": sample.offset_ms,
                                "unit": "ms",
                                "details": sample.error,
                            },
                        )
                        if abs(sample.offset_ms) > self._cfg.telemetry.clock_drift_warn_ms:
                            await alerts.send(
                                f"clock_drift:{sample.source}",
                                "Clock drift threshold exceeded",
                                f"offset={sample.offset_ms:.2f}ms source={sample.source}",
                                severity="WARN",
                            )
                except Exception as exc:
                    log.exception("telemetry_clock_drift_error", error=str(exc))

            # 2. Endpoint RTT latency probes
            if (now_m - last_latency) >= self._cfg.telemetry.latency_probe_interval_seconds:
                last_latency = now_m
                try:
                    probes = await probe_endpoint_latencies(session, self._cfg)
                    for p in probes:
                        await db.insert_latency_probe(
                            {
                                "ts_ns": p.ts_ns,
                                "region": p.region,
                                "target": p.target,
                                "rtt_ms": p.rtt_ms,
                                "status_code": p.status_code,
                                "error": p.error,
                            }
                        )
                        if p.rtt_ms is not None:
                            writer.enqueue_nowait(
                                "system",
                                "system_telemetry",
                                {
                                    "recv_ts_ns": p.ts_ns,
                                    "monotonic_ns": p.monotonic_ns,
                                    "metric_type": "endpoint_rtt_ms",
                                    "region": p.region,
                                    "target": p.target,
                                    "value": p.rtt_ms,
                                    "unit": "ms",
                                    "details": f"status={p.status_code}",
                                },
                            )
                except Exception as exc:
                    log.exception("telemetry_latency_probe_error", error=str(exc))

            # 3. Disk usage monitor
            if (now_m - last_disk) >= self._cfg.telemetry.disk_poll_seconds:
                last_disk = now_m
                try:
                    disk = await asyncio.to_thread(check_disk_usage, self._cfg.data_dir)
                    ts_ns, mono_ns = now_ns()
                    writer.enqueue_nowait(
                        "system",
                        "system_telemetry",
                        {
                            "recv_ts_ns": ts_ns,
                            "monotonic_ns": mono_ns,
                            "metric_type": "disk_usage_pct",
                            "region": self._cfg.region,
                            "target": disk.path,
                            "value": disk.used_percent,
                            "unit": "percent",
                            "details": f"free_gb={disk.free_bytes / (1024**3):.2f}",
                        },
                    )
                    if disk.used_percent >= self._cfg.telemetry.disk_crit_percent:
                        await alerts.send(
                            f"disk_crit:{disk.path}",
                            "Disk usage CRITICAL",
                            f"{disk.used_percent:.1f}% used on {disk.path}",
                            severity="CRIT",
                        )
                    elif disk.used_percent >= self._cfg.telemetry.disk_warn_percent:
                        await alerts.send(
                            f"disk_warn:{disk.path}",
                            "Disk usage warning",
                            f"{disk.used_percent:.1f}% used on {disk.path}",
                            severity="WARN",
                        )
                except Exception as exc:
                    log.exception("telemetry_disk_probe_error", error=str(exc))

            # 4. Feed heartbeats + outage alerts
            ts_ns, _ = now_ns()
            for feed in feeds:
                try:
                    st = feed.stats
                    await db.upsert_feed_heartbeat(
                        feed=st.feed,
                        connected=st.connected,
                        uptime_seconds=st.current_uptime_seconds(),
                        total_messages=st.total_messages,
                        gap_count=st.gap_count,
                        last_msg_ts_ns=st.last_msg_ts_ns,
                        last_exchange_ts_ms=st.last_exchange_ts_ms,
                        updated_ts_ns=ts_ns,
                    )
                    outage_s = st.current_outage_seconds()
                    if outage_s > self._cfg.telemetry.outage_alert_seconds and st.connect_count > 0:
                        await alerts.send(
                            f"outage:{st.feed}",
                            f"Feed outage: {st.feed}",
                            f"Disconnected for {outage_s:.1f}s (gaps={st.gap_count})",
                            severity="WARN",
                        )
                except Exception as exc:
                    log.exception("telemetry_heartbeat_error", error=str(exc))

            # 5. Scheduled daily 08:00 Europe/Stockholm (CET/CEST) summary digest
            await self._maybe_send_daily_summary(
                db=db,
                alerts=alerts,
                feeds=feeds,
                scheduler=summary_scheduler,
                now_utc=now_utc_fn() if now_utc_fn is not None else None,
            )

            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=5.0)
            except TimeoutError:
                pass

    async def _supervise_until_stop(
        self,
        worker_tasks: list[asyncio.Task[Any]],
        alerts: AlertManager,
    ) -> BaseException | None:
        """Wait for stop signal or duration limit, failing fast if any child task dies."""
        deadline = (time.monotonic() + self._duration) if self._duration is not None else None
        active_workers = [t for t in worker_tasks if t is not None]

        while not self._stop_event.is_set():
            for wt in active_workers:
                if wt.done():
                    exc: BaseException | None = None
                    if not wt.cancelled():
                        exc = wt.exception()
                    if exc is None:
                        exc = RuntimeError(f"Recorder child task '{wt.get_name()}' exited unexpectedly")
                    log.error("recorder_worker_crashed", worker=wt.get_name(), error=str(exc))
                    try:
                        await alerts.send(
                            f"worker_crash:{wt.get_name()}",
                            f"Recorder worker crashed: {wt.get_name()}",
                            str(exc),
                            severity="CRIT",
                        )
                    except (aiohttp.ClientError, OSError, TimeoutError, RuntimeError):
                        pass
                    self._stop_event.set()
                    return exc

            timeout: float | None = None
            if deadline is not None:
                timeout = max(0.0, deadline - time.monotonic())
                if timeout == 0.0:
                    log.info("recorder_duration_elapsed", duration_seconds=self._duration)
                    self._stop_event.set()
                    return None

            stop_waiter = asyncio.create_task(self._stop_event.wait(), name="stop-signal")
            wait_set: set[asyncio.Task[Any]] = {stop_waiter, *[w for w in active_workers if not w.done()]}
            done, _pending = await asyncio.wait(
                wait_set,
                timeout=timeout,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if not stop_waiter.done():
                stop_waiter.cancel()
                try:
                    await stop_waiter
                except asyncio.CancelledError:
                    pass

            if not done and deadline is not None:
                log.info("recorder_duration_elapsed", duration_seconds=self._duration)
                self._stop_event.set()
                return None

        return None

    def _build_optional_feeds(
        self,
        *,
        session: aiohttp.ClientSession,
        db: MetadataDB,
        writer: ParquetBatchWriter,
        live_state: LiveStateHub | None = None,
    ) -> list[tuple[str, Any]]:
        """Instantiate Milestone 2 auxiliary public feeds strictly when explicitly enabled."""
        built: list[tuple[str, Any]] = []
        if self._cfg.coinbase.enabled:
            built.append(
                (
                    "coinbase-spot",
                    CoinbaseSpotFeed(
                        config=CoinbaseSpotConfig(
                            ws_url=self._cfg.coinbase.ws_base_url,
                            rest_base_url=self._cfg.coinbase.rest_base_url,
                            products=list(self._cfg.coinbase.products),
                            heartbeat_timeout_seconds=self._cfg.coinbase.heartbeat_timeout_seconds,
                            rest_timeout_seconds=self._cfg.coinbase.rest_timeout_seconds,
                        ),
                        session=session,
                        db=db,
                        writer=writer,
                        live_state=live_state,
                    ),
                )
            )
        if self._cfg.kraken.enabled:
            built.append(
                (
                    "kraken-spot",
                    KrakenSpotFeed(
                        config=KrakenSpotConfig(
                            ws_url=self._cfg.kraken.ws_base_url,
                            symbols=list(self._cfg.kraken.pairs),
                            book_depth=self._cfg.kraken.depth_limit,
                            heartbeat_timeout_seconds=self._cfg.kraken.heartbeat_timeout_seconds,
                        ),
                        session=session,
                        db=db,
                        writer=writer,
                        live_state=live_state,
                    ),
                )
            )
        if self._cfg.oracle.enabled:
            ep = self._cfg.oracle.endpoint_url.strip()
            rtds_ws = (
                ep if ep.lower().startswith(("ws://", "wss://")) else "wss://ws-live-data.polymarket.com"
            )
            built.append(
                (
                    "resolution-oracle",
                    ResolutionOracleFeed(
                        config=OracleFeedConfig(
                            rtds_ws_url=rtds_ws,
                            assets=[a.upper() for a in self._cfg.oracle.assets],
                            proxy_poll_interval_seconds=self._cfg.oracle.poll_interval_seconds,
                            rest_timeout_seconds=self._cfg.oracle.rest_timeout_seconds,
                            proxy_fallback_enabled=self._cfg.oracle.is_proxy,
                        ),
                        session=session,
                        db=db,
                        writer=writer,
                        live_state=live_state,
                    ),
                )
            )
        if self._cfg.deribit.enabled:
            currencies = [c.upper() for c in self._cfg.deribit.currencies]
            built.append(
                (
                    "deribit-context",
                    DeribitContextFeed(
                        config=DeribitContextConfig(
                            base_url=self._cfg.deribit.rest_base_url,
                            currencies=currencies,
                            perp_instruments=[f"{c}-PERPETUAL" for c in currencies],
                            poll_interval_seconds=self._cfg.deribit.poll_interval_seconds,
                            rest_timeout_seconds=self._cfg.deribit.rest_timeout_seconds,
                        ),
                        session=session,
                        db=db,
                        writer=writer,
                    ),
                )
            )
        return built

    async def run(self) -> None:
        loop = asyncio.get_running_loop()
        restore_signals = self._install_signal_handlers(loop)

        self._cfg.data_dir.mkdir(parents=True, exist_ok=True)
        lock = RecorderLock(self._cfg.metadata_db_path.with_suffix(".lock"), self._run_id)
        lock_acquired = False

        db = MetadataDB(self._cfg.metadata_db_path)
        db_connected = False
        writer: ParquetBatchWriter | None = None
        runner: web.AppRunner | None = None
        clean_shutdown = True
        run_started = False
        tasks: list[asyncio.Task[Any]] = []
        stop_targets: list[Any] = []

        async def _stop_and_drain_tasks() -> None:
            self._stop_event.set()
            for obj in stop_targets:
                try:
                    obj.stop()
                except Exception as exc:
                    log.exception("recorder_feed_stop_error", error=str(exc))
            pending = [t for t in tasks if not t.done()]
            for t in pending:
                t.cancel()
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)

        try:
            lock.acquire()
            lock_acquired = True

            await db.connect()
            db_connected = True

            writer = ParquetBatchWriter(
                self._cfg.raw_data_dir,
                self._cfg.storage,
                run_id=self._run_id,
                db=db,
            )
            writer.start()

            start_ts_ns, _ = now_ns()
            await db.record_run_start(
                self._run_id,
                self._cfg.region,
                start_ts_ns,
                self._cfg.model_dump_json(),
            )
            run_started = True

            connector = aiohttp.TCPConnector(limit=32)
            headers = {"User-Agent": "plopp-readonly-recorder/0.1"}

            async with aiohttp.ClientSession(connector=connector, headers=headers) as session:
                alerts = AlertManager(self._cfg.alerts, session=session)
                live_state = LiveStateHub(run_id=self._run_id, region=self._cfg.region)

                clob_feed = PolymarketClobFeed(
                    config=self._cfg.polymarket,
                    session=session,
                    db=db,
                    writer=writer,
                    live_state=live_state,
                )
                discovery = PolymarketDiscovery(
                    config=self._cfg.polymarket,
                    session=session,
                    db=db,
                    writer=writer,
                    on_tokens_changed=clob_feed.update_tokens,
                    live_state=live_state,
                )
                binance_feed = BinanceSpotFeed(
                    config=self._cfg.binance,
                    session=session,
                    db=db,
                    writer=writer,
                    live_state=live_state,
                )
                optional_feeds = self._build_optional_feeds(
                    session=session,
                    db=db,
                    writer=writer,
                    live_state=live_state,
                )
                monitored_feeds: list[Any] = [clob_feed, binance_feed, *[f for _name, f in optional_feeds]]
                stop_targets.extend([discovery, *monitored_feeds])
                live_state.attach(
                    clob_feed=clob_feed,
                    binance_feed=binance_feed,
                    discovery=discovery,
                    writer=writer,
                    queue_maxsize=self._cfg.storage.queue_maxsize,
                )

                if self._enable_dashboard:
                    dash_app = create_dashboard_app(self._cfg, live_state=live_state)
                    runner = web.AppRunner(dash_app)
                    await runner.setup()
                    site = web.TCPSite(
                        runner,
                        self._cfg.telemetry.dashboard_host,
                        self._cfg.telemetry.dashboard_port,
                    )
                    await site.start()
                    log.info(
                        "dashboard_started",
                        url=f"http://{self._cfg.telemetry.dashboard_host}:{self._cfg.telemetry.dashboard_port}",
                    )

                async def _live_sampler() -> None:
                    while not self._stop_event.is_set():
                        live_state.sample_1hz()
                        try:
                            await asyncio.wait_for(self._stop_event.wait(), timeout=1.0)
                        except TimeoutError:
                            pass

                tasks = [
                    asyncio.create_task(discovery.run(), name="polymarket-discovery"),
                    asyncio.create_task(clob_feed.run(), name="polymarket-clob"),
                    asyncio.create_task(binance_feed.run(), name="binance-spot"),
                    *[asyncio.create_task(feed.run(), name=name) for name, feed in optional_feeds],
                    asyncio.create_task(_live_sampler(), name="live-state-sampler"),
                    asyncio.create_task(
                        self._telemetry_loop(
                            session=session,
                            db=db,
                            writer=writer,
                            alerts=alerts,
                            feeds=monitored_feeds,
                        ),
                        name="telemetry-loop",
                    ),
                ]
                supervised = [*tasks]
                if writer.task is not None:
                    supervised.append(writer.task)

                log.info(
                    "recorder_started",
                    run_id=self._run_id,
                    region=self._cfg.region,
                    duration_seconds=self._duration,
                )

                fatal_err = await self._supervise_until_stop(supervised, alerts)
                if fatal_err is not None:
                    clean_shutdown = False

                log.info("recorder_stopping", clean=clean_shutdown)

                # Final heartbeat snapshot before cancelling tasks
                try:
                    ts_ns, _ = now_ns()
                    for feed in monitored_feeds:
                        st = feed.stats
                        await db.upsert_feed_heartbeat(
                            feed=st.feed,
                            connected=st.connected,
                            uptime_seconds=st.current_uptime_seconds(),
                            total_messages=st.total_messages,
                            gap_count=st.gap_count,
                            last_msg_ts_ns=st.last_msg_ts_ns,
                            last_exchange_ts_ms=st.last_exchange_ts_ms,
                            updated_ts_ns=ts_ns,
                        )
                except Exception as exc:
                    log.exception("recorder_final_heartbeat_error", error=str(exc))

                await _stop_and_drain_tasks()

                if fatal_err is not None:
                    raise fatal_err

        except BaseException as exc:
            if isinstance(exc, asyncio.CancelledError | KeyboardInterrupt):
                if not self._stop_event.is_set():
                    clean_shutdown = False
                log.warning("recorder_cancelled", clean=clean_shutdown)
            else:
                clean_shutdown = False
                log.exception("recorder_fatal_error", error=str(exc))
            raise
        finally:
            try:
                await _stop_and_drain_tasks()
            except Exception as exc:
                log.exception("recorder_task_cleanup_error", error=str(exc))

            if runner is not None:
                try:
                    await runner.cleanup()
                except Exception as exc:
                    log.exception("recorder_runner_cleanup_error", error=str(exc))

            if writer is not None:
                try:
                    await writer.close()
                except Exception as exc:
                    clean_shutdown = False
                    log.exception("recorder_writer_close_error", error=str(exc))

            if db_connected and run_started:
                try:
                    stop_ts_ns, _ = now_ns()
                    await db.record_run_stop(
                        self._run_id, stop_ts_ns, clean_shutdown=clean_shutdown
                    )
                except Exception as exc:
                    log.exception("recorder_run_stop_db_error", error=str(exc))

            if db_connected:
                try:
                    await db.close()
                except Exception as exc:
                    log.exception("recorder_db_close_error", error=str(exc))

            if lock_acquired:
                lock.release()
            restore_signals()

            if writer is not None:
                log.info(
                    "recorder_stopped",
                    run_id=self._run_id,
                    clean=clean_shutdown,
                    parquet_rows=writer.total_written,
                    parquet_files=writer.total_files,
                    dropped_rows=writer.dropped_rows,
                )
