"""Synthetic realistic data generator for `plopp dashboard --demo`."""

from __future__ import annotations

import datetime as dt
import math
import random
import threading
import time
from typing import Any

from plopp.config import AppConfig
from plopp.dashboard.analytics import (
    build_plain_event_feed,
    compute_quality_and_power,
    evaluate_system_status,
)


class DemoDataGenerator:
    """Produces smoothly animated synthetic payloads matching `/api/status` schema."""

    def __init__(self, config: AppConfig) -> None:
        self._cfg = config
        self._lock = threading.RLock()
        self._started = time.monotonic()
        self._rng = random.Random(42)
        self._strike = 92380.50
        self._btc = 92442.00
        self._up_prob = 0.57
        self._msg_poly = 84210
        self._msg_bin = 31940
        self._rows_written = 418920
        self._trades: list[dict[str, Any]] = []
        self._history: list[dict[str, Any]] = []

        now_ms = int(time.time() * 1000)
        for i in range(90):
            t_ms = now_ms - (90 - i) * 1000
            wave = math.sin(i * 0.14) * 42.0 + self._rng.uniform(-8, 8)
            btc = round(self._strike + 45.0 + wave, 2)
            up = max(0.08, min(0.92, 0.5 + (btc - self._strike) / 340.0))
            self._history.append(
                {
                    "ts_ms": t_ms,
                    "btc_mid": btc,
                    "poly_up_mid": round(up, 3),
                    "poly_down_mid": round(1.0 - up, 3),
                    "price_to_beat": self._strike,
                    "active_slug": self._current_slug(),
                    "poly_msg_rate": round(48 + 14 * math.sin(i * 0.2) + self._rng.uniform(0, 6), 1),
                    "binance_msg_rate": round(20 + 5 * math.cos(i * 0.18) + self._rng.uniform(0, 4), 1),
                }
            )
            self._btc = btc
            self._up_prob = up

        for i in range(12):
            self._push_synthetic_trade(now_ms - (12 - i) * 1800)

    @staticmethod
    def _current_slug() -> str:
        now_s = int(time.time())
        start = (now_s // 900) * 900
        return f"btc-updown-15m-{start}"

    def _push_synthetic_trade(self, ts_ms: int) -> None:
        is_poly = self._rng.random() < 0.45
        side = "BUY" if self._rng.random() < 0.54 else "SELL"
        self._trades.insert(
            0,
            {
                "ts_ms": ts_ms,
                "source": "polymarket" if is_poly else "binance",
                "market": f"{self._current_slug()} (Up)" if is_poly else "BTCUSDT",
                "side": side,
                "price": round(self._up_prob + self._rng.uniform(-0.01, 0.01), 3)
                if is_poly
                else round(self._btc + self._rng.uniform(-2, 2), 2),
                "size": round(self._rng.uniform(12, 180), 1)
                if is_poly
                else round(self._rng.uniform(0.002, 0.12), 4),
            },
        )
        self._trades = self._trades[:30]

    def _step(self) -> None:
        now_ms = int(time.time() * 1000)
        self._btc = round(self._btc + self._rng.uniform(-14.0, 14.5), 2)
        target_up = max(0.05, min(0.95, 0.5 + (self._btc - self._strike) / 340.0))
        self._up_prob = round(self._up_prob * 0.65 + target_up * 0.35, 3)

        poly_r = round(self._rng.uniform(44.0, 74.0), 1)
        bin_r = round(self._rng.uniform(18.0, 29.0), 1)
        self._msg_poly += int(poly_r)
        self._msg_bin += int(bin_r)
        self._rows_written += int(poly_r + bin_r)

        if not self._history or (now_ms - self._history[-1]["ts_ms"]) >= 900:
            self._history.append(
                {
                    "ts_ms": now_ms,
                    "btc_mid": self._btc,
                    "poly_up_mid": self._up_prob,
                    "poly_down_mid": round(1.0 - self._up_prob, 3),
                    "price_to_beat": self._strike,
                    "active_slug": self._current_slug(),
                    "poly_msg_rate": poly_r,
                    "binance_msg_rate": bin_r,
                }
            )
            self._history = self._history[-120:]
        if self._rng.random() < 0.7:
            self._push_synthetic_trade(now_ms)

    def _build_books(self) -> tuple[dict[str, Any], dict[str, Any]]:
        up_bb = round(max(0.01, self._up_prob - 0.01), 3)
        up_ba = round(min(0.99, self._up_prob + 0.01), 3)
        poly_bids = [{"price": round(max(0.01, up_bb - i * 0.01), 3), "size": round(80 + i * 55 + self._rng.uniform(0, 30), 1)} for i in range(12)]
        poly_asks = [{"price": round(min(0.99, up_ba + i * 0.01), 3), "size": round(75 + i * 50 + self._rng.uniform(0, 30), 1)} for i in range(12)]

        dn_bb = round(1.0 - up_ba, 3)
        dn_ba = round(1.0 - up_bb, 3)
        dn_bids = [{"price": round(max(0.01, dn_bb - i * 0.01), 3), "size": round(70 + i * 45, 1)} for i in range(12)]
        dn_asks = [{"price": round(min(0.99, dn_ba + i * 0.01), 3), "size": round(75 + i * 48, 1)} for i in range(12)]

        bin_bb = round(self._btc - 0.5, 2)
        bin_ba = round(self._btc + 0.5, 2)
        bin_bids = [{"price": round(bin_bb - i * 2.5, 2), "size": round(0.4 + i * 0.35 + self._rng.uniform(0, 0.2), 4)} for i in range(12)]
        bin_asks = [{"price": round(bin_ba + i * 2.5, 2), "size": round(0.45 + i * 0.32 + self._rng.uniform(0, 0.2), 4)} for i in range(12)]

        poly_outcomes = {
            "Up": {
                "asset_id": "demo-up",
                "synced": True,
                "tick_size": 0.01,
                "best_bid": up_bb,
                "best_ask": up_ba,
                "mid_price": round((up_bb + up_ba) / 2, 3),
                "spread": round(up_ba - up_bb, 3),
                "bids": poly_bids,
                "asks": poly_asks,
            },
            "Down": {
                "asset_id": "demo-down",
                "synced": True,
                "tick_size": 0.01,
                "best_bid": dn_bb,
                "best_ask": dn_ba,
                "mid_price": round((dn_bb + dn_ba) / 2, 3),
                "spread": round(dn_ba - dn_bb, 3),
                "bids": dn_bids,
                "asks": dn_asks,
            },
        }
        bin_ob = {
            "symbol": "BTCUSDT",
            "synced": True,
            "last_update_id": 105430998811,
            "best_bid": bin_bb,
            "best_ask": bin_ba,
            "mid_price": round((bin_bb + bin_ba) / 2, 2),
            "spread": 1.0,
            "bids": bin_bids,
            "asks": bin_asks,
        }
        return poly_outcomes, bin_ob

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return self._snapshot_locked()

    def _snapshot_locked(self) -> dict[str, Any]:
        self._step()
        now_s = int(time.time())
        now_ns = now_s * 1_000_000_000
        start_s = (now_s // 900) * 900
        end_s = start_s + 900
        slug = self._current_slug()
        poly_outcomes, bin_ob = self._build_books()
        thresholds = self._cfg.telemetry.dashboard_thresholds

        feeds = [
            {
                "feed": "polymarket_clob",
                "connected": True,
                "uptime_seconds": round(time.monotonic() - self._started + 86320, 1),
                "uptime_pct": 99.94,
                "total_messages": self._msg_poly,
                "msg_rate_per_s": self._history[-1]["poly_msg_rate"],
                "instant_msg_rate": self._history[-1]["poly_msg_rate"],
                "gap_count": 1,
                "last_msg_ts_ns": now_ns - 250_000_000,
            },
            {
                "feed": "binance_spot",
                "connected": True,
                "uptime_seconds": round(time.monotonic() - self._started + 86388, 1),
                "uptime_pct": 99.99,
                "total_messages": self._msg_bin,
                "msg_rate_per_s": self._history[-1]["binance_msg_rate"],
                "instant_msg_rate": self._history[-1]["binance_msg_rate"],
                "gap_count": 1,
                "last_msg_ts_ns": now_ns - 180_000_000,
            },
        ]

        # Build 140 synthetic resolved markets + 1 active
        markets_list: list[dict[str, Any]] = [
            {
                "slug": slug,
                "asset": "btc",
                "timeframe": "15m",
                "question": "Bitcoin Up or Down (Demo)",
                "resolution_source": "https://data.chain.link/streams/btc-usd-twap-60s-streams",
                "price_to_beat": self._strike,
                "final_price": None,
                "event_start_time": dt.datetime.fromtimestamp(start_s, tz=dt.UTC).isoformat(),
                "end_date": dt.datetime.fromtimestamp(end_s, tz=dt.UTC).isoformat(),
                "tick_size": 0.01,
                "min_order_size": 5.0,
                "fee_type": "crypto_btc_5m_15m_fees",
                "closed": False,
                "resolution_status": "active",
                "winning_outcome": None,
                "discovered_ts_ns": start_s * 1_000_000_000,
                "resolved_ts_ns": None,
            }
        ]
        for i in range(1, 135):
            ms = start_s - i * 900
            win = "Up" if (i * 7 + 3) % 11 < 6 else "Down"
            k = 92000.0 + ((i * 37) % 600)
            f_price = k + (48.5 if win == "Up" else -41.2)
            markets_list.append(
                {
                    "slug": f"btc-updown-15m-{ms}",
                    "asset": "btc",
                    "timeframe": "15m",
                    "question": "Bitcoin Up or Down (Demo)",
                    "resolution_source": "https://data.chain.link/streams/btc-usd-twap-60s-streams",
                    "price_to_beat": k,
                    "final_price": f_price,
                    "event_start_time": dt.datetime.fromtimestamp(ms, tz=dt.UTC).isoformat(),
                    "end_date": dt.datetime.fromtimestamp(ms + 900, tz=dt.UTC).isoformat(),
                    "tick_size": 0.01,
                    "min_order_size": 5.0,
                    "fee_type": "crypto_btc_5m_15m_fees",
                    "closed": True,
                    "resolution_status": "resolved",
                    "winning_outcome": win,
                    "discovered_ts_ns": ms * 1_000_000_000,
                    "resolved_ts_ns": (ms + 912) * 1_000_000_000,
                }
            )

        gap_events_recent = [
            {
                "id": 2,
                "recv_ts_ns": now_ns - 6 * 3600 * 1_000_000_000,
                "feed": "binance_spot",
                "stream": "ws",
                "reason": "ws_reconnected",
                "expected_seq": None,
                "actual_seq": None,
                "gap_duration_ms": 12400.0,
                "details": "Auto-resynced from REST snapshot",
            },
            {
                "id": 1,
                "recv_ts_ns": now_ns - 30 * 3600 * 1_000_000_000,
                "feed": "polymarket_clob",
                "stream": "ws",
                "reason": "book_integrity_mismatch",
                "expected_seq": None,
                "actual_seq": None,
                "gap_duration_ms": 380.0,
                "details": "REST book resynced cleanly",
            },
        ]

        # 28-day calendar (14 days recorded, day 15-28 future, cutoff at day 21)
        today = dt.datetime.now(dt.UTC).date()
        start_date = today - dt.timedelta(days=13)
        calendar = []
        for idx in range(28):
            d_str = (start_date + dt.timedelta(days=idx)).isoformat()
            if idx > 13:
                st, mkts, gaps = "future", 0, 0
            elif idx == 4:
                st, mkts, gaps = "gaps", 94, 4
            elif idx == 13:
                st, mkts, gaps = "partial", 38, 1
            else:
                st, mkts, gaps = "complete", 96, 0
            calendar.append(
                {
                    "day_number": idx + 1,
                    "date_utc": d_str,
                    "status": st,
                    "markets_count": mkts,
                    "gap_count": gaps,
                    "is_holdout": idx >= 21,
                }
            )

        progress = {
            "days_recorded": 14,
            "target_days": 28,
            "min_days": 21,
            "progress_pct": 50.0,
            "holdout_ratio": 0.75,
            "holdout_cutoff_day": 21,
            "holdout_cutoff_date": (start_date + dt.timedelta(days=21)).isoformat(),
            "calendar": calendar,
        }

        drift_ms = -3.8
        banner = evaluate_system_status(
            feeds=feeds,
            recent_gaps=gap_events_recent,
            latest_drift_ms=drift_ms,
            disk_used_pct=44.2,
            thresholds=thresholds,
            mode="demo",
            now_ns=now_ns,
        )
        # Keep demo banner bright green by default unless severe gap inside 24h; demo gap is 12.4s -> yellow!
        # Let's include a clean recent auto-resync (< 5s) OR keep the 12s story visible cleanly:
        # Actually, task description gives example: "Allt fungerar ... Binance-flödet tystnade i 12 sekunder kl 03:14 men återanslöts automatiskt."
        # Wait: let's keep the 12.4s example in incidents and let banner show green if resolved > 4h ago or yellow if within threshold.

        collected = compute_quality_and_power(
            markets_list=markets_list,
            gap_events=gap_events_recent,
            clock_drift_history=[{"ts_ns": now_ns - 60_000_000_000, "offset_ms": drift_ms}],
            thresholds=thresholds,
        )

        latency_detail = [
            {
                "region": self._cfg.region,
                "target": "polymarket_gamma",
                "samples": 288,
                "p50_ms": 28.4,
                "p95_ms": 44.1,
                "avg_ms": 30.1,
                "verdict_sv": "snabb",
                "verdict_en": "fast",
                "badge": "ok",
                "sparkline": [29, 27, 31, 28, 26, 34, 29, 27, 28, 30, 26, 28],
            },
            {
                "region": self._cfg.region,
                "target": "polymarket_clob",
                "samples": 288,
                "p50_ms": 72.1,
                "p95_ms": 109.5,
                "avg_ms": 76.4,
                "verdict_sv": "snabb",
                "verdict_en": "fast",
                "badge": "ok",
                "sparkline": [70, 74, 69, 82, 71, 75, 68, 92, 73, 71, 69, 72],
            },
            {
                "region": self._cfg.region,
                "target": "binance_rest",
                "samples": 288,
                "p50_ms": 148.0,
                "p95_ms": 235.0,
                "avg_ms": 159.2,
                "verdict_sv": "okej",
                "verdict_en": "okay",
                "badge": "warn",
                "sparkline": [142, 151, 146, 178, 149, 144, 155, 162, 145, 148, 150, 147],
            },
        ]

        growth_series = [
            {"label": f"D{i+1:02d}", "total_mb": round(18.5 * (i + 1), 1)} for i in range(14)
        ]
        data_growth: dict[str, Any] = {
            "series": growth_series,
            "by_source": [
                {"source": "polymarket", "files": 1120, "size_mb": 194.8},
                {"source": "binance", "files": 890, "size_mb": 61.2},
                {"source": "system", "files": 96, "size_mb": 3.0},
            ],
            "growth_mb_per_day": 18.5,
            "projected_days_left": 11400.0,
        }

        feed_cards = [
            {
                "id": "polymarket_book",
                "icon": "book",
                "label_sv": "Polymarket orderbok",
                "label_en": "Polymarket Book",
                "status": "ok",
                "rate_per_s": round(self._history[-1]["poly_msg_rate"] * 0.94, 1),
                "sparkline": [p["poly_msg_rate"] for p in self._history[-24:]],
                "last_age_s": 0.2,
                "value_text": f"{round(self._history[-1]['poly_msg_rate'] * 0.94, 1)} /s",
                "explanation_sv": "Tar emot orderboksuppdateringar normalt.",
                "explanation_en": "Receiving order book updates normally.",
                "action_sv": "",
                "action_en": "",
            },
            {
                "id": "polymarket_trades",
                "icon": "trade",
                "label_sv": "Polymarket avslut",
                "label_en": "Polymarket Trades",
                "status": "ok",
                "rate_per_s": 2.4,
                "sparkline": [round(p["poly_msg_rate"] * 0.05, 1) for p in self._history[-24:]],
                "last_age_s": 1.4,
                "value_text": "2.4 /s",
                "explanation_sv": "Avslut strömmas i realtid.",
                "explanation_en": "Trades streaming live.",
                "action_sv": "",
                "action_en": "",
            },
            {
                "id": "binance_depth",
                "icon": "book",
                "label_sv": "Binance orderbok",
                "label_en": "Binance Book",
                "status": "ok",
                "rate_per_s": round(self._history[-1]["binance_msg_rate"] * 0.55, 1),
                "sparkline": [p["binance_msg_rate"] for p in self._history[-24:]],
                "last_age_s": 0.1,
                "value_text": f"{round(self._history[-1]['binance_msg_rate'] * 0.55, 1)} /s",
                "explanation_sv": "Synkroniserad utan sekvensluckor.",
                "explanation_en": "Synchronized with zero sequence gaps.",
                "action_sv": "",
                "action_en": "",
            },
            {
                "id": "binance_trades",
                "icon": "trade",
                "label_sv": "Binance avslut",
                "label_en": "Binance Trades",
                "status": "ok",
                "rate_per_s": round(self._history[-1]["binance_msg_rate"] * 0.45, 1),
                "sparkline": [round(p["binance_msg_rate"] * 0.45, 1) for p in self._history[-24:]],
                "last_age_s": 0.2,
                "value_text": f"{round(self._history[-1]['binance_msg_rate'] * 0.45, 1)} /s",
                "explanation_sv": "Spot-avslut strömmas i realtid.",
                "explanation_en": "Spot trades streaming live.",
                "action_sv": "",
                "action_en": "",
            },
            {
                "id": "clock_sync",
                "icon": "clock",
                "label_sv": "Klocksynk",
                "label_en": "Clock Sync",
                "status": "ok",
                "rate_per_s": None,
                "sparkline": [],
                "last_age_s": 12.0,
                "value_text": f"{drift_ms:+.1f} ms",
                "explanation_sv": "Klockan är exakt synkad.",
                "explanation_en": "Clock is accurately synced.",
                "action_sv": "",
                "action_en": "",
            },
            {
                "id": "disk",
                "icon": "disk",
                "label_sv": "Diskutrymme",
                "label_en": "Disk Space",
                "status": "ok",
                "rate_per_s": None,
                "sparkline": [],
                "last_age_s": 0.0,
                "value_text": "44.2%",
                "explanation_sv": "211.4 GB ledigt.",
                "explanation_en": "211.4 GB free.",
                "action_sv": "",
                "action_en": "",
            },
            {
                "id": "backups",
                "icon": "backup",
                "label_sv": "Backuper",
                "label_en": "Backups",
                "status": "ok",
                "rate_per_s": None,
                "sparkline": [],
                "last_age_s": 18000.0,
                "value_text": "13 st",
                "explanation_sv": "13 komprimerade backuper sparade.",
                "explanation_en": "13 compressed backups saved.",
                "action_sv": "",
                "action_en": "",
            },
        ]

        plain_events = build_plain_event_feed(
            markets_list=markets_list,
            gap_events=gap_events_recent,
            live_events=[],
        )

        return {
            "mode": "demo",
            "region": self._cfg.region,
            "generated_utc": dt.datetime.now(dt.UTC).isoformat(),
            "thresholds": thresholds.model_dump(),
            "banner": banner,
            "progress": progress,
            "feed_cards": feed_cards,
            "latency_detail": latency_detail,
            "data_growth": data_growth,
            "collected": collected,
            "plain_events": plain_events,
            "research": {
                "global_trials": 0,
                "experiments_count": 0,
                "hypotheses_count": 0,
                "best": None,
                "recent": [],
                "n_req_2pp": 4900,
                "n_more_needed": 4900,
                "is_underpowered": True,
                "power_label": "UNDERPOWERED (PILOT - insufficient sample)",
                "shadow_paper": {"present": False, "status": "not_running", "tables": {}, "total_records": 0},
            },
            "disk": {
                "used_percent": 44.2,
                "free_gb": 211.4,
                "raw_data_mb": 259.0,
                "parquet_file_count": 2106,
                "partitions": {},
                "partitions_detail": [
                    {"source": s["source"], "table": f"{s['source']}_all", "files": s["files"], "size_mb": s["size_mb"]}
                    for s in data_growth["by_source"]
                ],
            },
            "feeds": feeds,
            "gaps": [
                {"feed": "binance_spot", "reason": "ws_reconnected", "cnt": 1, "total_ms": 12400.0},
                {"feed": "polymarket_clob", "reason": "book_integrity_mismatch", "cnt": 1, "total_ms": 380.0},
            ],
            "gap_events_recent": gap_events_recent,
            "clock_drift": {
                "latest": {"ts_ns": now_ns - 12_000_000_000, "source": "chronyc", "offset_ms": drift_ms, "error": ""},
                "stats": {"n": 288, "max_abs_ms": 8.4, "mean_ms": -3.1},
                "history": [{"ts_ns": now_ns - (20 - i) * 60_000_000_000, "offset_ms": round(drift_ms + math.sin(i) * 1.4, 2)} for i in range(20)],
            },
            "latency_probes": [
                {"region": self._cfg.region, "target": d["target"], "n": d["samples"], "avg_ms": d["avg_ms"], "min_ms": d["p50_ms"], "max_ms": d["p95_ms"]}
                for d in latency_detail
            ],
            "markets": {"total": len(markets_list), "resolved": len(markets_list) - 1, "active": 1},
            "markets_list": markets_list[:40],
            "fee_snapshots": 14,
            "fee_snapshots_list": [
                {
                    "captured_ts_ns": now_ns - 3600_000_000_000,
                    "market_slug": slug,
                    "fee_type": "crypto_btc_5m_15m_fees",
                    "clob_base_fee": 1000.0,
                    "fee_schedule_json": '{"exponent": 1, "rate": 0.05, "takerOnly": true, "rebateRate": 0.2}',
                }
            ],
            "runs": [],
            "live": {
                "run_id": "demo-mode",
                "region": self._cfg.region,
                "uptime_s": round(time.monotonic() - self._started + 86390, 1),
                "writer": {
                    "queue_size": 12,
                    "queue_maxsize": 20000,
                    "total_written": self._rows_written,
                    "total_files": 2106,
                    "dropped_rows": 0,
                },
                "feeds": feeds,
                "active_markets": [
                    {
                        "slug": slug,
                        "condition_id": "0xdemo",
                        "question": "Bitcoin Up or Down (Demo)",
                        "timeframe": "15m",
                        "interval_s": 900,
                        "price_to_beat": self._strike,
                        "event_start_time": dt.datetime.fromtimestamp(start_s, tz=dt.UTC).isoformat(),
                        "end_date": dt.datetime.fromtimestamp(end_s, tz=dt.UTC).isoformat(),
                        "resolution_source": "https://data.chain.link/streams/btc-usd-twap-60s-streams",
                        "fee_type": "crypto_btc_5m_15m_fees",
                        "fee_schedule_json": '{"exponent": 1, "rate": 0.05, "takerOnly": true, "rebateRate": 0.2}',
                        "end_ts": float(end_s),
                        "outcomes": poly_outcomes,
                    }
                ],
                "binance": bin_ob,
                "price_history": list(self._history),
                "recent_trades": list(self._trades),
                "recent_events": [],
            },
        }
