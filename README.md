# Plopp — Read-Only Polymarket & Spot Crypto Microstructure Recorder

Plopp is a **strictly read-only** market data recording, replay, and microstructure feasibility research system for Polymarket crypto markets and spot exchanges.

> **Strict Read-Only Guarantee**: This repository contains **zero** trading execution code, **zero** order-signing logic, **zero** private keys, and **zero** wallet integrations. Only public REST and WebSocket market-data endpoints are accessed.

---

## Current Status: Milestone 1

Per the incremental milestone plan, **Milestone 1** implements and verifies the core recorder end-to-end on:
- **1 Polymarket Market Type**: BTC Up/Down 15-minute markets (`btc-updown-15m-{unix_start_ts}`), auto-discovered and auto-rolled each 15m window, with resolution outcome polling and periodic/per-market fee schedule snapshotting.
- **1 Spot Exchange**: Binance `BTCUSDT` (`@depth@100ms` synchronized with REST `/api/v3/depth`, plus `@aggTrade`).
- **Core Reliability & Tooling**: Nanosecond receive timestamps, NTP/SNTP/chrony clock-drift probing, endpoint RTT latency probing tagged by VPS region, sequence-gap detection with explicit gap markers + automatic REST resync, bounded backpressure Parquet batch writer (partitioned by `source/table/date`), SQLite WAL metadata DB with crash-resume, Telegram/Discord outage & disk alerts, data-quality dashboard + CLI report, daily compressed backup utility, chronological multi-source replayer, and pre-registered research protocol ([docs/preregistration.md](docs/preregistration.md)).

**Planned Next Milestones** (awaiting 24h Milestone 1 soak-test verification and user approval):
- **Milestone 2**: Expand to Polymarket BTC/ETH 5m + 15m + hourly/daily/weekly markets, Coinbase & Kraken spot feeds, resolution oracle / proxy feeds, derivatives context (funding, OI, liquidations, Deribit options chain).
- **Milestone 3**: Build analysis modules A–J on the discovery split (first 75% of recorded data).
- **Milestone 4**: Final evaluation on untouched 25% holdout + Feasibility Report (`GO / PIVOT / STOP`).

---

## Legal & Terms of Service Note (Sweden)

- **Geo-restriction Check**: Public endpoint `GET https://polymarket.com/api/geoblock` verified from Sweden (`country: "SE"`) on 2026-12-15 returned `blocked: false`. Sweden is **not** on Polymarket's restricted/blocked jurisdiction list as of that check.
- **No Geo-Circumvention**: This system does **not** use VPNs, proxies, or any mechanism to bypass geo-restrictions, in accordance with Polymarket's Terms of Service.
- **Scope & Disclaimer**: This software only reads publicly available market data (order books, public trades, market metadata, fee schedules) and executes no trades or financial transactions. Regulatory interpretations (including Swedish *Spelinspektionen* / *Finansinspektionen* rules) and platform Terms of Service can change at any time; this note is operational documentation, not legal advice.

---

## Quick Start (Local Development)

### 1. Create Virtual Environment & Install
```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[dev]"
```

### 2. Run Unit Tests
```powershell
.\.venv\Scripts\python.exe -m pytest -v
```

### 3. Configure (Optional)
Copy `.env.example` to `.env` if you want to customize `PLOPP_REGION` or add Telegram/Discord alerts:
```powershell
Copy-Item .env.example .env
```

### 4. Run Recorder (Milestone 1)
Short live smoke test (e.g., 60 seconds):
```powershell
.\.venv\Scripts\python.exe -m plopp.cli record --duration 60
```

24-hour Milestone 1 soak test (recommended before expanding to Milestone 2):
```powershell
.\.venv\Scripts\python.exe -m plopp.cli record --duration 86400
```
While running, open the live quality dashboard at `http://127.0.0.1:8787`.

### 5. Dashboard (Live, Historical & Demo Mode)

![Plopp Dashboard](docs/screenshots/dashboard-desktop.png)

The read-only web dashboard defaults to plain Swedish (with an instant `SV / EN` toggle), dark/light theme, `Enkel / Avancerat` view modes, and an interactive `?` glossary. Running `python run_plopp.py` launches the recorder and spawns the dashboard in an **isolated OS subprocess** so dashboard errors cannot interrupt recording:

```powershell
# Start recorder + isolated live dashboard subprocess (http://127.0.0.1:8787)
python run_plopp.py

# View previously recorded data offline (no recorder needed)
.\.venv\Scripts\python.exe -m plopp.cli dashboard

# Preview the UI with synthetic demo data
.\.venv\Scripts\python.exe -m plopp.cli dashboard --demo --port 18788
```

### 6. Inspect Data Quality, Replay & Backups
```powershell
# Print CLI data-quality report
.\.venv\Scripts\python.exe -m plopp.cli quality-report

# Stream recorded data chronologically (speed=0 unthrottled, speed=1.0 real-time)
.\.venv\Scripts\python.exe -m plopp.cli replay --speed 0 --limit 50

# Create compressed backup of closed UTC date partitions + online WAL SQLite snapshots
.\.venv\Scripts\python.exe -m plopp.cli backup --keep-last 14

# Run continuous daily scheduled backups (00:05 UTC) retaining the newest 14 archives
.\.venv\Scripts\python.exe -m plopp.cli backup --daily --keep-last 14
```

---

## Docker & VPS Deployment (Region Latency Comparison & Safe Remote Access)

Deploy on a Linux VPS (e.g., Frankfurt `eu-central-fra`, London `eu-west-lon`, Dublin `eu-west-dub`, Ashburn `us-east-iad`):

1. Ensure host time sync is active (`chrony` or `systemd-timesyncd`) on the VPS:
   ```bash
   chronyc tracking
   ```
2. Set `PLOPP_REGION` in `.env` (e.g., `PLOPP_REGION=eu-west-lon`).
3. Start the isolated `recorder` and `dashboard` containers (built reproducibly from `python:3.12.8-slim` + `requirements-lock.txt`, `TZ=UTC`, `stop_grace_period: 30s`, bounded memory limits):
   ```bash
   docker compose up -d --build
   docker compose logs -f recorder
   ```
4. **Access the dashboard safely via SSH tunnel** (recommended — keep `dashboard_host` bound to `127.0.0.1` instead of exposing port `8787` publicly):
   ```bash
   ssh -N -L 8787:127.0.0.1:8787 user@your-vps
   ```
   Then open `http://127.0.0.1:8787` locally. If you must expose it behind a reverse proxy, set `PLOPP_TELEMETRY__DASHBOARD_AUTH_TOKEN` in `.env` to require `POST /api/auth` (`HttpOnly; SameSite=Strict` session cookie) or Bearer/Basic headers on all UI and API routes (never via URL query tokens; `/health` and `/api/auth` stay open for login/uptime monitors).
5. Compare measured `endpoint_rtt_ms` across VPS regions in `data/metadata.sqlite` (`latency_probes` table) or via `plopp quality-report` to see Polymarket CLOB vs Binance REST round-trip latencies from each location.

---

## Documentation
- [Pre-Registration Protocol (prereg-v1.1 / Amendment 2)](docs/preregistration.md)
- [Phase 2 Research Report (Pilot)](docs/phase2_report.md)
- [Independent Code Review & Optimization Plan](docs/code_review.md)
- [Primary-Source Verification Checklist](docs/verification.md)
- [Data Dictionary & Schemas](docs/data_dictionary.md)
