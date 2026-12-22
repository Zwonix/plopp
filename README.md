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
.\.venv\Scripts\python.exe -m plopp.cli backup --once --keep-last 14

# Run continuous daily scheduled backups (00:05 UTC) retaining the newest 14 archives
.\.venv\Scripts\python.exe -m plopp.cli backup --loop --keep-last 14

# Verify the latest backup archive in an isolated temp directory (SQLite + Parquet)
.\.venv\Scripts\python.exe -m plopp.cli restore-check --backups-dir ./backups

# Compact closed UTC days and completed intraday hours (add --dry-run to preview)
.\.venv\Scripts\python.exe -m plopp.cli compact --dry-run
.\.venv\Scripts\python.exe -m plopp.cli compact --watch --interval 1800
```

---

## Docker & VPS Deployment Runbook

Deploy on a Linux VPS (e.g., Frankfurt `eu-central-fra`, London `eu-west-lon`, Dublin `eu-west-dub`, Ashburn `us-east-iad`):

### 1. Host Firewall (UFW Checklist)
Lock down inbound ports before starting services — **never expose port `8787` publicly**:
```bash
sudo ufw default deny incoming
sudo ufw default allow outgoing
sudo ufw allow OpenSSH
sudo ufw enable
sudo ufw status verbose
```
`docker-compose.yml` binds the dashboard strictly to `127.0.0.1:8787:8787` so it is unreachable from external network interfaces.

### 2. Host Time Sync Verification (`chrony`)
Verify host NTP discipline is active so container wall-clock timestamps stay accurate:
```bash
sudo systemctl status chrony
chronyc tracking
chronyc sources -v
```
Confirm `Leap status : Normal` and low `System time` offset (recorder `clock_drift` probes also fall back to SNTP UDP against `pool.ntp.org`).

### 3. Configure & Start All Compose Services (`recorder`, `dashboard`, `compactor`, `backup`)
Set `PLOPP_REGION` (e.g., `PLOPP_REGION=eu-west-lon`) and optional alert webhooks in `.env`, then start the stack:
```bash
docker compose config --quiet
docker compose up -d --build
docker compose ps
docker compose logs -f recorder
```
`docker-compose.yml` runs four isolated services built from `python:3.12.8-slim` + `requirements-lock.txt` with `TZ=UTC` and `restart: unless-stopped`:
- **`recorder`** (`plopp-recorder`, `mem_limit: 512m`): headless market-data recorder (`record --config /app/config/default.yaml --no-dashboard`).
- **`dashboard`** (`plopp-dashboard`, `mem_limit: 384m`): read-only web UI bound to `127.0.0.1:8787:8787` with `./data`, `./backups`, `./research_out` mounted `:ro`.
- **`compactor`** (`plopp-compactor`, `mem_limit: 512m`): runs `compact --config /app/config/default.yaml --watch --interval 1800` sharing `./data:/app/data`, losslessly compacting completed UTC hours and closed days under an OS file lock (`.compact.lock`).
- **`backup`** (`plopp-backup`, `mem_limit: 512m`): runs `backup --config /app/config/default.yaml --loop` sharing `./data:/app/data` and `./backups:/app/backups` to write daily compressed `.tar.gz` archives at `00:05 UTC` and prune older archives.

### 4. Log Rotation
Every service configures Docker `json-file` log rotation (`max-size: "25m"`, `max-file: "5"` — capped at 125 MB per container) to prevent disk exhaustion during multi-week soak runs.

### 5. Safe Remote Dashboard Access (SSH Tunnel)
Access the dashboard locally over SSH port forwarding (do not open `8787` in UFW):
```bash
ssh -N -L 8787:127.0.0.1:8787 user@your-vps
```
Then open `http://127.0.0.1:8787` in your browser. If you ever place it behind a TLS reverse proxy, set `PLOPP_TELEMETRY__DASHBOARD_AUTH_TOKEN` in `.env` to require `POST /api/auth` (`HttpOnly; SameSite=Strict` session cookie) or Bearer/Basic headers on all UI and API routes (never via URL query tokens; `/health` and `/api/auth` stay open for login/uptime monitors).

### 6. Compaction & Backup Restore Drill
Run compaction manually when inspecting or reclaiming space on disk:
```bash
# Preview eligible closed UTC days and completed past hours without modifying files
plopp compact --config /app/config/default.yaml --dry-run

# Compact closed days + completed intraday hours once (add --no-hourly for closed days only)
plopp compact --config /app/config/default.yaml
```
Perform a non-destructive backup restore drill regularly (extracts into an isolated temporary directory, runs SQLite `PRAGMA integrity_check`, checks `markets` row count, and reads every `.parquet` file via PyArrow; exits `0` when valid and non-zero on corruption or missing archives):
```bash
# Verify the newest archive in ./backups
plopp restore-check --backups-dir ./backups

# Verify a specific archive
plopp restore-check --archive ./backups/plopp-backup-YYYY-MM-DD.tar.gz

# Or run the drill inside the Compose environment
docker compose run --rm --no-deps backup restore-check --config /app/config/default.yaml
```

### 7. Compare VPS Region Latency
Compare measured `endpoint_rtt_ms` across VPS regions in `data/metadata.sqlite` (`latency_probes` table) or via `plopp quality-report` to see Polymarket CLOB vs Binance REST round-trip latencies from each location.

---

## Optional Gated Live Execution Test ($25 Cap, Post-Hoc Override)

> **Isolation & Provenance Notice**: The recorder, `data/`, dashboard, and `research/` backtester remain 100% read-only. Installing core `[dev]` dependencies does **not** install any wallet or order-signing library. Live CLOB execution lives exclusively in `src/plopp/live/`, uses a separate SQLite ledger (`research_out/live_orders.sqlite`), and requires explicit post-hoc authorization documented in [docs/preregistration.md](docs/preregistration.md).

### 1. Install Optional Live Extra
```powershell
.\.venv\Scripts\python.exe -m pip install -e ".[live]"
```

### 2. Configure Credentials in `.env` (Never Commit Keys)
Set wallet credentials locally in `.env` (copy from `.env.example`):
- `PLOPP_LIVE_PRIVATE_KEY`: Hex signing key (never stored in config/YAML or logs).
- `PLOPP_LIVE_SIGNATURE_TYPE`: `0` (EOA MetaMask/hardware), `1` (Polymarket Proxy/Magic), or `2` (Gnosis Safe).
- `PLOPP_LIVE_FUNDER`: Required funder/proxy address when `PLOPP_LIVE_SIGNATURE_TYPE` is `1` or `2`.

### 3. Run Preflight & Dry-Run Before Arming
Always verify geoblock (`blocked: false`), USDC balance, CLOB collateral allowance, and live 5-share minimum notional (`live_market_preview`) before submitting real orders:
```powershell
# 1. Read-only preflight (geoblock + USDC balance/allowance + live BTC 15m market rules)
.\.venv\Scripts\python.exe -m plopp.cli live check

# 2. Dry-run with full live feeds & zero real orders (recommended first run)
#    Note: `strict_kelly` skips trades under Polymarket's 5-share minimum on a $25 bankroll;
#    use `--sizing-mode fixed_min_test` for bounded ~$4.50-$5.00 live test trades.
.\.venv\Scripts\python.exe -m plopp.cli live run --duration-hours 1 --sizing-mode fixed_min_test --fixed-stake-usd 4.50

# 3. Armed real-money $25 capped test (ONLY when ready & primary verifications checked)
.\.venv\Scripts\python.exe -m plopp.cli live run --duration-hours 18 --bankroll 25 --hard-cap-usd 25 --max-bet-usd 5 --max-daily-loss-usd 10 --sizing-mode fixed_min_test --fixed-stake-usd 4.50 --armed --i-accept-loss-of-funds

# 4. Inspect cumulative spend/PnL or emergency-cancel all open orders
.\.venv\Scripts\python.exe -m plopp.cli live status
.\.venv\Scripts\python.exe -m plopp.cli live cancel-all
```
To trip the emergency file kill-switch at any time, create `research_out/LIVE_KILL_SWITCH` (or press `Ctrl+C`; shutdown automatically calls `cancel_all()`).

---

## Documentation
- [Pre-Registration Protocol (prereg-v1.1 / Amendment 2)](docs/preregistration.md)
- [Phase 2 Research Report (Pilot)](docs/phase2_report.md)
- [Independent Code Review & Optimization Plan](docs/code_review.md)
- [Primary-Source Verification Checklist](docs/verification.md)
- [Data Dictionary & Schemas](docs/data_dictionary.md)
