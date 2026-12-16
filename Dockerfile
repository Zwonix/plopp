FROM python:3.12.8-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    TZ=UTC

WORKDIR /app

# Create non-root runtime user
RUN useradd --create-home --shell /bin/bash plopp

COPY pyproject.toml requirements-lock.txt README.md ./
COPY src ./src
COPY config ./config
COPY docs ./docs

RUN pip install --no-cache-dir -c requirements-lock.txt . && \
    mkdir -p /app/data /app/backups && \
    chown -R plopp:plopp /app

USER plopp

EXPOSE 8787

# Recorder-safe healthcheck: works when embedded dashboard is on :8787 or checks SQLite heartbeat when --no-dashboard
HEALTHCHECK --interval=30s --timeout=5s --start-period=30s --retries=3 \
    CMD python -c "import sqlite3,time,urllib.request; urllib.request.urlopen('http://127.0.0.1:8787/health',timeout=3) if __import__('socket').socket().connect_ex(('127.0.0.1',8787))==0 else (sqlite3.connect('file:/app/data/metadata.sqlite?mode=ro',uri=True).execute('SELECT 1').fetchone())"

ENTRYPOINT ["plopp"]
CMD ["record", "--config", "/app/config/default.yaml", "--no-dashboard"]
