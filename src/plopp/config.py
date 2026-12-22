"""Pydantic configuration loader combining YAML config and PLOPP_ env overrides."""

from __future__ import annotations

import math
import re
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, Field, field_validator, model_validator
from pydantic_settings import (
    BaseSettings,
    DotEnvSettingsSource,
    EnvSettingsSource,
    PydanticBaseSettingsSource,
    SettingsConfigDict,
)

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
_VALID_COMPRESSION = frozenset({"zstd", "snappy", "gzip", "brotli", "lz4", "none"})
_VALID_LOG_LEVELS = frozenset({"DEBUG", "INFO", "WARNING", "WARN", "ERROR", "CRITICAL"})
_VALID_LOG_FORMATS = frozenset({"console", "json"})
_NESTED_SECTIONS = frozenset(
    {
        "polymarket",
        "binance",
        "coinbase",
        "kraken",
        "oracle",
        "deribit",
        "storage",
        "telemetry",
        "alerts",
    }
)


def _require_non_empty(value: str, field_name: str) -> str:
    cleaned = value.strip()
    if not cleaned:
        raise ValueError(f"{field_name} must not be empty")
    return cleaned


def _require_url_scheme(
    value: str, schemes: tuple[str, ...], field_name: str, *, allow_empty: bool = False
) -> str:
    cleaned = value.strip()
    if not cleaned:
        if allow_empty:
            return ""
        raise ValueError(f"{field_name} must not be empty")
    lower = cleaned.lower()
    if not any(lower.startswith(s) for s in schemes):
        allowed = ", ".join(schemes)
        raise ValueError(f"{field_name} must start with one of ({allowed}), got {value!r}")
    return cleaned


def _require_finite_positive(value: float, field_name: str) -> float:
    if not math.isfinite(value) or value <= 0.0:
        raise ValueError(f"{field_name} must be finite and > 0, got {value!r}")
    return value


def _require_finite_non_negative(value: float, field_name: str) -> float:
    if not math.isfinite(value) or value < 0.0:
        raise ValueError(f"{field_name} must be finite and >= 0, got {value!r}")
    return value


def _validate_string_list(
    values: list[str],
    field_name: str,
    *,
    case: str = "preserve",
) -> list[str]:
    if not values:
        raise ValueError(f"{field_name} must contain at least one entry")
    cleaned: list[str] = []
    for item in values:
        norm = _require_non_empty(item, f"{field_name}[]")
        if case == "lower":
            norm = norm.lower()
        elif case == "upper":
            norm = norm.upper()
        cleaned.append(norm)
    return cleaned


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
    assets: list[str] = Field(default_factory=lambda: ["btc"], min_length=1)
    timeframe: str = "15m"
    interval_seconds: int = Field(default=900, ge=1)
    timeframes: list[str] = Field(default_factory=lambda: ["15m"], min_length=1)
    enable_longer_horizon_discovery: bool = False
    discovery_poll_seconds: float = Field(default=15.0, gt=0.0)
    pre_subscribe_lead_seconds: float = Field(default=120.0, ge=0.0)
    post_expiry_grace_seconds: float = Field(default=90.0, ge=0.0)
    resolution_poll_seconds: float = Field(default=30.0, ge=0.0)
    max_unresolved_poll_hours: float = Field(default=72.0, gt=0.0)
    fee_snapshot_interval_seconds: float = Field(default=86400.0, gt=0.0)
    ping_interval_seconds: float = Field(default=10.0, gt=0.0)
    heartbeat_timeout_seconds: float = Field(default=25.0, gt=0.0)
    data_stall_timeout_seconds: float = Field(default=60.0, gt=0.0)
    book_resync_interval_seconds: float = Field(default=300.0, gt=0.0)
    rest_timeout_seconds: float = Field(default=10.0, gt=0.0)

    @field_validator("gamma_base_url", "clob_base_url")
    @classmethod
    def _validate_http_urls(cls, v: str, info: Any) -> str:
        return _require_url_scheme(v, ("http://", "https://"), info.field_name)

    @field_validator("clob_ws_url")
    @classmethod
    def _validate_ws_url(cls, v: str) -> str:
        return _require_url_scheme(v, ("ws://", "wss://"), "clob_ws_url")

    @field_validator("asset")
    @classmethod
    def _validate_asset(cls, v: str) -> str:
        return _require_non_empty(v, "asset").lower()

    @field_validator("assets")
    @classmethod
    def _validate_assets(cls, v: list[str]) -> list[str]:
        return _validate_string_list(v, "assets", case="lower")

    @field_validator("timeframe")
    @classmethod
    def _validate_timeframe(cls, v: str) -> str:
        timeframe_to_seconds(v)
        return v.strip().lower()

    @field_validator("timeframes")
    @classmethod
    def _validate_timeframes(cls, v: list[str]) -> list[str]:
        if not v:
            raise ValueError("timeframes must contain at least one entry")
        cleaned: list[str] = []
        for tf in v:
            timeframe_to_seconds(tf)
            cleaned.append(tf.strip().lower())
        return cleaned

    @field_validator(
        "discovery_poll_seconds",
        "max_unresolved_poll_hours",
        "fee_snapshot_interval_seconds",
        "ping_interval_seconds",
        "heartbeat_timeout_seconds",
        "data_stall_timeout_seconds",
        "book_resync_interval_seconds",
        "rest_timeout_seconds",
    )
    @classmethod
    def _validate_positive_floats(cls, v: float, info: Any) -> float:
        return _require_finite_positive(v, info.field_name)

    @field_validator(
        "pre_subscribe_lead_seconds",
        "post_expiry_grace_seconds",
        "resolution_poll_seconds",
    )
    @classmethod
    def _validate_non_negative_floats(cls, v: float, info: Any) -> float:
        return _require_finite_non_negative(v, info.field_name)

    @model_validator(mode="after")
    def _validate_heartbeat_vs_ping(self) -> PolymarketConfig:
        if self.heartbeat_timeout_seconds <= self.ping_interval_seconds:
            raise ValueError(
                "heartbeat_timeout_seconds "
                f"({self.heartbeat_timeout_seconds}) must exceed ping_interval_seconds ({self.ping_interval_seconds})"
            )
        return self


def effective_assets(cfg: PolymarketConfig) -> list[str]:
    """Resolve configured assets into deduplicated lowercase asset slugs."""
    use_list = "assets" in cfg.model_fields_set or cfg.assets != ["btc"]
    raw_assets = cfg.assets if (use_list and cfg.assets) else [cfg.asset]

    resolved: list[str] = []
    seen: set[str] = set()
    for item in raw_assets:
        norm = _require_non_empty(item, "asset").lower()
        if norm not in seen:
            seen.add(norm)
            resolved.append(norm)
    return resolved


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
    symbols: list[str] = Field(default_factory=lambda: ["BTCUSDT"], min_length=1)
    depth_limit: int = Field(default=1000, ge=1)
    top_n_levels: int = Field(default=20, ge=1)
    snapshot_emit_interval_seconds: float = Field(default=5.0, gt=0.0)
    heartbeat_timeout_seconds: float = Field(default=15.0, gt=0.0)
    rest_timeout_seconds: float = Field(default=10.0, gt=0.0)

    @field_validator("rest_base_url")
    @classmethod
    def _validate_rest_url(cls, v: str) -> str:
        return _require_url_scheme(v, ("http://", "https://"), "rest_base_url")

    @field_validator("ws_base_url")
    @classmethod
    def _validate_ws_url(cls, v: str) -> str:
        return _require_url_scheme(v, ("ws://", "wss://"), "ws_base_url")

    @field_validator("symbol")
    @classmethod
    def _validate_symbol(cls, v: str) -> str:
        return _require_non_empty(v, "symbol")

    @field_validator("symbols")
    @classmethod
    def _validate_symbols(cls, v: list[str]) -> list[str]:
        return _validate_string_list(v, "symbols", case="upper")

    @field_validator(
        "snapshot_emit_interval_seconds",
        "heartbeat_timeout_seconds",
        "rest_timeout_seconds",
    )
    @classmethod
    def _validate_positive_floats(cls, v: float, info: Any) -> float:
        return _require_finite_positive(v, info.field_name)


def effective_symbols(cfg: BinanceConfig) -> list[str]:
    """Resolve configured Binance symbols into deduplicated uppercase symbol strings."""
    use_list = "symbols" in cfg.model_fields_set or cfg.symbols != ["BTCUSDT"]
    raw_symbols = cfg.symbols if (use_list and cfg.symbols) else [cfg.symbol]

    resolved: list[str] = []
    seen: set[str] = set()
    for sym in raw_symbols:
        norm = _require_non_empty(sym, "symbol").upper()
        if norm not in seen:
            seen.add(norm)
            resolved.append(norm)
    return resolved


class CoinbaseConfig(BaseModel):
    """Dormant read-only configuration for Coinbase public spot market data (Milestone 2)."""

    enabled: bool = False
    rest_base_url: str = "https://api.exchange.coinbase.com"
    ws_base_url: str = "wss://ws-feed.exchange.coinbase.com"
    products: list[str] = Field(default_factory=lambda: ["BTC-USD", "ETH-USD"], min_length=1)
    heartbeat_timeout_seconds: float = Field(default=20.0, gt=0.0)
    rest_timeout_seconds: float = Field(default=10.0, gt=0.0)

    @field_validator("rest_base_url")
    @classmethod
    def _validate_rest_url(cls, v: str) -> str:
        return _require_url_scheme(v, ("http://", "https://"), "rest_base_url")

    @field_validator("ws_base_url")
    @classmethod
    def _validate_ws_url(cls, v: str) -> str:
        return _require_url_scheme(v, ("ws://", "wss://"), "ws_base_url")

    @field_validator("products")
    @classmethod
    def _validate_products(cls, v: list[str]) -> list[str]:
        return _validate_string_list(v, "products", case="upper")

    @field_validator("heartbeat_timeout_seconds", "rest_timeout_seconds")
    @classmethod
    def _validate_positive_floats(cls, v: float, info: Any) -> float:
        return _require_finite_positive(v, info.field_name)


class KrakenConfig(BaseModel):
    """Dormant read-only configuration for Kraken public spot market data (Milestone 2)."""

    enabled: bool = False
    rest_base_url: str = "https://api.kraken.com"
    ws_base_url: str = "wss://ws.kraken.com/v2"
    pairs: list[str] = Field(default_factory=lambda: ["BTC/USD", "ETH/USD"], min_length=1)
    depth_limit: int = Field(default=25, ge=1)
    heartbeat_timeout_seconds: float = Field(default=20.0, gt=0.0)
    rest_timeout_seconds: float = Field(default=10.0, gt=0.0)

    @field_validator("rest_base_url")
    @classmethod
    def _validate_rest_url(cls, v: str) -> str:
        return _require_url_scheme(v, ("http://", "https://"), "rest_base_url")

    @field_validator("ws_base_url")
    @classmethod
    def _validate_ws_url(cls, v: str) -> str:
        return _require_url_scheme(v, ("ws://", "wss://"), "ws_base_url")

    @field_validator("pairs")
    @classmethod
    def _validate_pairs(cls, v: list[str]) -> list[str]:
        return _validate_string_list(v, "pairs", case="upper")

    @field_validator("heartbeat_timeout_seconds", "rest_timeout_seconds")
    @classmethod
    def _validate_positive_floats(cls, v: float, info: Any) -> float:
        return _require_finite_positive(v, info.field_name)


class OracleConfig(BaseModel):
    """Dormant read-only configuration for Chainlink / proxy oracle reference feeds (Milestone 2)."""

    enabled: bool = False
    is_proxy: bool = True
    source_name: str = "chainlink_proxy"
    endpoint_url: str = ""
    assets: list[str] = Field(default_factory=lambda: ["btc", "eth"], min_length=1)
    poll_interval_seconds: float = Field(default=5.0, gt=0.0)
    rest_timeout_seconds: float = Field(default=10.0, gt=0.0)

    @field_validator("source_name")
    @classmethod
    def _validate_source_name(cls, v: str) -> str:
        return _require_non_empty(v, "source_name").lower()

    @field_validator("endpoint_url")
    @classmethod
    def _validate_endpoint_url(cls, v: str) -> str:
        return _require_url_scheme(
            v, ("http://", "https://", "ws://", "wss://"), "endpoint_url", allow_empty=True
        )

    @field_validator("assets")
    @classmethod
    def _validate_assets(cls, v: list[str]) -> list[str]:
        return _validate_string_list(v, "assets", case="lower")

    @field_validator("poll_interval_seconds", "rest_timeout_seconds")
    @classmethod
    def _validate_positive_floats(cls, v: float, info: Any) -> float:
        return _require_finite_positive(v, info.field_name)


class DeribitConfig(BaseModel):
    """Dormant read-only configuration for Deribit public derivatives/options context (Milestone 2)."""

    enabled: bool = False
    rest_base_url: str = "https://www.deribit.com/api/v2"
    currencies: list[str] = Field(default_factory=lambda: ["BTC", "ETH"], min_length=1)
    poll_interval_seconds: float = Field(default=60.0, gt=0.0)
    rest_timeout_seconds: float = Field(default=10.0, gt=0.0)

    @field_validator("rest_base_url")
    @classmethod
    def _validate_rest_url(cls, v: str) -> str:
        return _require_url_scheme(v, ("http://", "https://"), "rest_base_url")

    @field_validator("currencies")
    @classmethod
    def _validate_currencies(cls, v: list[str]) -> list[str]:
        return _validate_string_list(v, "currencies", case="upper")

    @field_validator("poll_interval_seconds", "rest_timeout_seconds")
    @classmethod
    def _validate_positive_floats(cls, v: float, info: Any) -> float:
        return _require_finite_positive(v, info.field_name)


class StorageConfig(BaseModel):
    queue_maxsize: int = Field(default=20000, ge=1)
    batch_size: int = Field(default=5000, ge=1)
    flush_interval_seconds: float = Field(default=60.0, gt=0.0)
    compression: str = "zstd"

    @field_validator("flush_interval_seconds")
    @classmethod
    def _validate_flush_interval(cls, v: float) -> float:
        return _require_finite_positive(v, "flush_interval_seconds")

    @field_validator("compression")
    @classmethod
    def _validate_compression(cls, v: str) -> str:
        norm = _require_non_empty(v, "compression").lower()
        if norm not in _VALID_COMPRESSION:
            raise ValueError(f"Unsupported Parquet compression codec: {v!r}")
        return norm


class DashboardThresholds(BaseModel):
    warn_uptime_pct: float = Field(default=99.0, ge=0.0, le=100.0)
    error_uptime_pct: float = Field(default=95.0, ge=0.0, le=100.0)
    warn_drift_ms: float = Field(default=50.0, gt=0.0)
    error_drift_ms: float = Field(default=100.0, gt=0.0)
    warn_gap_seconds: float = Field(default=5.0, gt=0.0)
    warn_stale_seconds: float = Field(default=20.0, gt=0.0)
    error_stale_seconds: float = Field(default=60.0, gt=0.0)
    warn_disk_pct: float = Field(default=80.0, gt=0.0, le=100.0)
    error_disk_pct: float = Field(default=90.0, gt=0.0, le=100.0)
    target_days: int = Field(default=28, ge=1)
    min_days: int = Field(default=21, ge=1)
    holdout_ratio: float = Field(default=0.75, gt=0.0, lt=1.0)
    power_target_markets: int = Field(default=400, ge=1)

    @field_validator(
        "warn_drift_ms",
        "error_drift_ms",
        "warn_gap_seconds",
        "warn_stale_seconds",
        "error_stale_seconds",
        "warn_disk_pct",
        "error_disk_pct",
        "holdout_ratio",
    )
    @classmethod
    def _validate_finite_pos(cls, v: float, info: Any) -> float:
        return _require_finite_positive(v, info.field_name)

    @field_validator("warn_uptime_pct", "error_uptime_pct")
    @classmethod
    def _validate_finite_non_neg(cls, v: float, info: Any) -> float:
        return _require_finite_non_negative(v, info.field_name)

    @model_validator(mode="after")
    def _validate_threshold_ordering(self) -> DashboardThresholds:
        if self.warn_uptime_pct < self.error_uptime_pct:
            raise ValueError("warn_uptime_pct must be >= error_uptime_pct")
        if self.error_drift_ms < self.warn_drift_ms:
            raise ValueError("error_drift_ms must be >= warn_drift_ms")
        if self.error_stale_seconds < self.warn_stale_seconds:
            raise ValueError("error_stale_seconds must be >= warn_stale_seconds")
        if self.error_disk_pct < self.warn_disk_pct:
            raise ValueError("error_disk_pct must be >= warn_disk_pct")
        if self.target_days < self.min_days:
            raise ValueError("target_days must be >= min_days")
        return self


class TelemetryConfig(BaseModel):
    clock_drift_poll_seconds: float = Field(default=60.0, gt=0.0)
    clock_drift_warn_ms: float = Field(default=50.0, gt=0.0)
    ntp_server: str = "pool.ntp.org"
    latency_probe_interval_seconds: float = Field(default=300.0, gt=0.0)
    disk_poll_seconds: float = Field(default=60.0, gt=0.0)
    disk_warn_percent: float = Field(default=80.0, gt=0.0, le=100.0)
    disk_crit_percent: float = Field(default=90.0, gt=0.0, le=100.0)
    outage_alert_seconds: float = Field(default=30.0, gt=0.0)
    dashboard_host: str = "127.0.0.1"
    dashboard_port: int = Field(default=8787, ge=1, le=65535)
    dashboard_auth_token: str = ""
    dashboard_thresholds: DashboardThresholds = Field(default_factory=DashboardThresholds)

    @field_validator("ntp_server", "dashboard_host")
    @classmethod
    def _validate_non_empty_strings(cls, v: str, info: Any) -> str:
        return _require_non_empty(v, info.field_name)

    @field_validator(
        "clock_drift_poll_seconds",
        "clock_drift_warn_ms",
        "latency_probe_interval_seconds",
        "disk_poll_seconds",
        "disk_warn_percent",
        "disk_crit_percent",
        "outage_alert_seconds",
    )
    @classmethod
    def _validate_positive_floats(cls, v: float, info: Any) -> float:
        return _require_finite_positive(v, info.field_name)

    @model_validator(mode="after")
    def _validate_disk_thresholds(self) -> TelemetryConfig:
        if self.disk_crit_percent < self.disk_warn_percent:
            raise ValueError("disk_crit_percent must be >= disk_warn_percent")
        return self


class AlertsConfig(BaseModel):
    telegram_bot_token: str = ""
    telegram_chat_id: str = ""
    discord_webhook_url: str = ""
    cooldown_seconds: float = Field(default=300.0, ge=0.0)

    @field_validator("telegram_bot_token", "telegram_chat_id")
    @classmethod
    def _strip_optional_strings(cls, v: str) -> str:
        return v.strip()

    @field_validator("discord_webhook_url")
    @classmethod
    def _validate_discord_url(cls, v: str) -> str:
        return _require_url_scheme(
            v, ("http://", "https://"), "discord_webhook_url", allow_empty=True
        )

    @field_validator("cooldown_seconds")
    @classmethod
    def _validate_cooldown(cls, v: float) -> float:
        return _require_finite_non_negative(v, "cooldown_seconds")


def _filter_blank_env_source(src: EnvSettingsSource) -> None:
    """Drop empty or whitespace-only values so blank .env entries never fail parsing or clobber YAML."""
    src.env_vars = {
        k: v
        for k, v in src.env_vars.items()
        if v is not None and (not isinstance(v, str) or v.strip() != "")
    }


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
    coinbase: CoinbaseConfig = Field(default_factory=CoinbaseConfig)
    kraken: KrakenConfig = Field(default_factory=KrakenConfig)
    oracle: OracleConfig = Field(default_factory=OracleConfig)
    deribit: DeribitConfig = Field(default_factory=DeribitConfig)
    storage: StorageConfig = Field(default_factory=StorageConfig)
    telemetry: TelemetryConfig = Field(default_factory=TelemetryConfig)
    alerts: AlertsConfig = Field(default_factory=AlertsConfig)

    @field_validator("region")
    @classmethod
    def _validate_region(cls, v: str) -> str:
        return _require_non_empty(v, "region")

    @field_validator("log_level")
    @classmethod
    def _validate_log_level(cls, v: str) -> str:
        norm = _require_non_empty(v, "log_level").upper()
        if norm not in _VALID_LOG_LEVELS:
            raise ValueError(f"Unsupported log_level: {v!r}")
        return norm

    @field_validator("log_format")
    @classmethod
    def _validate_log_format(cls, v: str) -> str:
        norm = _require_non_empty(v, "log_format").lower()
        if norm not in _VALID_LOG_FORMATS:
            raise ValueError(f"Unsupported log_format: {v!r}")
        return norm

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        for src in (env_settings, dotenv_settings):
            if isinstance(src, EnvSettingsSource):
                _filter_blank_env_source(src)
        return init_settings, env_settings, dotenv_settings, file_secret_settings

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
        elif not (isinstance(v, str) and v.strip() == ""):
            cleaned[k] = v
    return cleaned


def _normalize_yaml_data(data: dict[str, Any]) -> dict[str, Any]:
    """Drop empty null nested section headings (e.g. `alerts:`) so defaults apply cleanly."""
    normalized: dict[str, Any] = {}
    for k, v in data.items():
        if k in _NESTED_SECTIONS and v is None:
            continue
        if isinstance(v, dict):
            normalized[k] = _normalize_yaml_data(v)
        else:
            normalized[k] = v
    return normalized


def load_config(config_path: str | Path | None = None) -> AppConfig:
    """Load config from YAML file (default config/default.yaml if present) with env overrides."""
    yaml_data: dict[str, Any] = {}
    chosen = Path(config_path) if config_path else Path("config/default.yaml")
    if chosen.exists():
        with chosen.open("r", encoding="utf-8") as fh:
            loaded = yaml.safe_load(fh) or {}
            if not isinstance(loaded, dict):
                raise TypeError(f"Config file {chosen} must parse to a mapping")
            yaml_data = _normalize_yaml_data(loaded)
    elif config_path is not None:
        raise FileNotFoundError(f"Config file not found: {chosen}")

    # Extract raw .env and env overrides (ignoring blank/whitespace strings) BEFORE
    # instantiating AppConfig so partial env overrides merge cleanly with YAML values.
    dot_src = DotEnvSettingsSource(
        AppConfig,
        env_file=AppConfig.model_config.get("env_file"),
        env_file_encoding=AppConfig.model_config.get("env_file_encoding"),
    )
    env_src = EnvSettingsSource(AppConfig)
    _filter_blank_env_source(dot_src)
    _filter_blank_env_source(env_src)

    dot_explicit = _strip_empty_overrides(dot_src())
    env_explicit = _strip_empty_overrides(env_src())
    merged = _deep_merge(_deep_merge(yaml_data, dot_explicit), env_explicit)
    return AppConfig(**merged)
