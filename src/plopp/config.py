"""Pydantic configuration loader combining YAML config and PLOPP_ env overrides."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, Field
from pydantic_settings import BaseSettings, SettingsConfigDict

_TIMEFRAME_SECONDS: dict[str, int] = {
    "5m": 300,
    "15m": 900,
    "1h": 3600,
    "4h": 14400,
    "1d": 86400,
}
_TIMEFRAME_UNIT_SECONDS: dict[str, int] = {
    "m": 60,
    "h": 3600,
    "d": 86400,
}
_TIMEFRAME_RE = re.compile(r"^(\d+)([mhd])$")


def timeframe_to_seconds(timeframe: str) -> int:
    """Convert a timeframe string (e.g. '5m', '15m', '1h', '4h', '1d') to seconds."""
    if not isinstance(timeframe, str):
        raise TypeError(f"Unsupported timeframe type: {type(timeframe).__name__}")
    norm = timeframe.strip().lower()
    if norm in _TIMEFRAME_SECONDS:
        return _TIMEFRAME_SECONDS[norm]
    match = _TIMEFRAME_RE.fullmatch(norm)
    if match is None:
        raise ValueError(f"Unsupported timeframe format: {timeframe!r}")
    count = int(match.group(1))
    if count <= 0:
        raise ValueError(f"Timeframe duration must be positive: {timeframe!r}")
    return count * _TIMEFRAME_UNIT_SECONDS[match.group(2)]


class PolymarketConfig(BaseModel):
    gamma_base_url: str = "https://gamma-api.polymarket.com"
    clob_base_url: str = "https://clob.polymarket.com"
    clob_ws_url: str = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
    asset: str = "btc"
    timeframe: str = "15m"
    interval_seconds: int = 900
    timeframes: list[str] = Field(default_factory=lambda: ["15m"])
    discovery_poll_seconds: float = 15.0
    pre_subscribe_lead_seconds: float = 120.0
    post_expiry_grace_seconds: float = 90.0
    resolution_poll_seconds: float = 30.0
    max_unresolved_poll_hours: float = 72.0
    fee_snapshot_interval_seconds: float = 86400.0
    ping_interval_seconds: float = 10.0
    heartbeat_timeout_seconds: float = 25.0
    data_stall_timeout_seconds: float = 60.0
    book_resync_interval_seconds: float = 300.0
    rest_timeout_seconds: float = 10.0


def effective_timeframes(cfg: PolymarketConfig) -> list[tuple[str, int]]:
    """Resolve configured timeframes into deduplicated (timeframe, interval_seconds) pairs."""
    use_list = "timeframes" in cfg.model_fields_set or cfg.timeframes != ["15m"]
    raw_timeframes = cfg.timeframes if (use_list and cfg.timeframes) else [cfg.timeframe]

    resolved: list[tuple[str, int]] = []
    seen: set[str] = set()
    for tf in raw_timeframes:
        norm = tf.strip().lower()
        secs = timeframe_to_seconds(norm)
        if norm not in seen:
            seen.add(norm)
            resolved.append((norm, secs))
    return resolved


class BinanceConfig(BaseModel):
    rest_base_url: str = "https://api.binance.com"
    ws_base_url: str = "wss://stream.binance.com:9443"
    symbol: str = "BTCUSDT"
    depth_limit: int = 1000
    top_n_levels: int = 20
    snapshot_emit_interval_seconds: float = 5.0
    heartbeat_timeout_seconds: float = 15.0
    rest_timeout_seconds: float = 10.0


class StorageConfig(BaseModel):
    queue_maxsize: int = 20000
    batch_size: int = 5000
    flush_interval_seconds: float = 60.0
    compression: str = "zstd"


class DashboardThresholds(BaseModel):
    warn_uptime_pct: float = 99.0
    error_uptime_pct: float = 95.0
    warn_drift_ms: float = 50.0
    error_drift_ms: float = 100.0
    warn_gap_seconds: float = 5.0
    warn_stale_seconds: float = 20.0
    error_stale_seconds: float = 60.0
    warn_disk_pct: float = 80.0
    error_disk_pct: float = 90.0
    target_days: int = 28
    min_days: int = 21
    holdout_ratio: float = 0.75
    power_target_markets: int = 400


class TelemetryConfig(BaseModel):
    clock_drift_poll_seconds: float = 60.0
    clock_drift_warn_ms: float = 50.0
    ntp_server: str = "pool.ntp.org"
    latency_probe_interval_seconds: float = 300.0
    disk_poll_seconds: float = 60.0
    disk_warn_percent: float = 80.0
    disk_crit_percent: float = 90.0
    outage_alert_seconds: float = 30.0
    dashboard_host: str = "127.0.0.1"
    dashboard_port: int = 8787
    dashboard_auth_token: str = ""
    dashboard_thresholds: DashboardThresholds = Field(default_factory=DashboardThresholds)


class AlertsConfig(BaseModel):
    telegram_bot_token: str = ""
    telegram_chat_id: str = ""
    discord_webhook_url: str = ""
    cooldown_seconds: float = 300.0


class AppConfig(BaseSettings):
    """Top-level application configuration."""

    model_config = SettingsConfigDict(
        env_prefix="PLOPP_",
        env_nested_delimiter="__",
        env_file=".env",
        env_file_encoding="utf-8",
        env_ignore_empty=True,
        extra="ignore",
    )

    region: str = "eu-north-se-local"
    data_dir: Path = Path("./data")
    backup_dir: Path = Path("./backups")
    metadata_db_path: Path = Path("./data/metadata.sqlite")
    log_level: str = "INFO"
    log_format: str = "console"

    polymarket: PolymarketConfig = Field(default_factory=PolymarketConfig)
    binance: BinanceConfig = Field(default_factory=BinanceConfig)
    storage: StorageConfig = Field(default_factory=StorageConfig)
    telemetry: TelemetryConfig = Field(default_factory=TelemetryConfig)
    alerts: AlertsConfig = Field(default_factory=AlertsConfig)

    @property
    def raw_data_dir(self) -> Path:
        return self.data_dir / "raw"


def _deep_merge(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    merged = dict(base)
    for k, v in override.items():
        if isinstance(v, dict) and isinstance(merged.get(k), dict):
            merged[k] = _deep_merge(merged[k], v)
        else:
            merged[k] = v
    return merged


def _strip_empty_overrides(data: dict[str, Any]) -> dict[str, Any]:
    cleaned: dict[str, Any] = {}
    for k, v in data.items():
        if isinstance(v, dict):
            sub = _strip_empty_overrides(v)
            if sub:
                cleaned[k] = sub
        elif v != "":
            cleaned[k] = v
    return cleaned


def load_config(config_path: str | Path | None = None) -> AppConfig:
    """Load config from YAML file (default config/default.yaml if present) with env overrides."""
    yaml_data: dict[str, Any] = {}
    chosen = Path(config_path) if config_path else Path("config/default.yaml")
    if chosen.exists():
        with chosen.open("r", encoding="utf-8") as fh:
            loaded = yaml.safe_load(fh) or {}
            if not isinstance(loaded, dict):
                raise TypeError(f"Config file {chosen} must parse to a mapping")
            yaml_data = loaded
    elif config_path is not None:
        raise FileNotFoundError(f"Config file not found: {chosen}")

    # Load env/.env overrides first, ignore empty strings so blank .env keys never clobber YAML.
    env_cfg = AppConfig()
    env_explicit = _strip_empty_overrides(env_cfg.model_dump(exclude_unset=True))
    merged = _deep_merge(yaml_data, env_explicit)
    return AppConfig(**merged)
