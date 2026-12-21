FROM python:3.12.8-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    TZ=UTC

WORKDIR /app

# Install tzdata for native ZoneInfo("Europe/Stockholm") support and create non-root runtime user
RUN apt-get update && \
    apt-get install -y --no-install-recommends tzdata && \
    rm -rf /var/lib/apt/lists/* && \
    useradd --create-home --shell /bin/bash plopp

COPY pyproject.toml requirements-lock.txt README.md ./
COPY src ./src
COPY config ./config
COPY docs ./docs

RUN pip install --no-cache-dir -c requirements-lock.txt . && \
    mkdir -p /app/data /app/backups && \
    chown -R plopp:plopp /app

USER plopp

EXPOSE 8787

# Recorder-safe healthcheck: checks /health when embedded dashboard is on :8787, else checks SQLite RO + heartbeat freshness
HEALTHCHECK --interval=30s --timeout=5s --start-period=30s --retries=3 \
    CMD ["python", "-c", "import contextlib, sqlite3, sys, time, urllib.error, urllib.request\ntry:\n    with urllib.request.urlopen('http://127.0.0.1:8787/health', timeout=3) as resp:\n        sys.exit(0 if resp.status == 200 else 1)\nexcept urllib.error.HTTPError:\n    sys.exit(1)\nexcept urllib.error.URLError:\n    pass\nwith contextlib.closing(sqlite3.connect('file:/app/data/metadata.sqlite?mode=ro', uri=True, timeout=2.0)) as conn:\n    conn.execute('SELECT 1').fetchone()\n    run = conn.execute('SELECT started_ts_ns FROM recorder_runs WHERE stopped_ts_ns IS NULL ORDER BY started_ts_ns DESC LIMIT 1').fetchone()\n    if run is not None:\n        hb = conn.execute('SELECT MAX(updated_ts_ns) FROM feed_heartbeats').fetchone()\n        latest_ns = hb[0] if hb and hb[0] is not None else run[0]\n        if (time.time_ns() - int(latest_ns)) > 180_000_000_000:\n            sys.exit(1)\n"]

ENTRYPOINT ["plopp"]
CMD ["record", "--config", "/app/config/default.yaml", "--no-dashboard"]
