"""Structured logging setup with structlog and secret redaction."""

from __future__ import annotations

import logging
import re
import sys
from collections.abc import MutableMapping
from typing import Any

import structlog

_REDACTED = "[REDACTED]"
_SENSITIVE_KEY_EXACT = frozenset(
    {
        "telegrambottoken",
        "bottoken",
        "dashboardauthtoken",
        "authtoken",
        "discordwebhookurl",
        "webhookurl",
        "secret",
        "password",
        "passwd",
        "apikey",
        "apisecret",
        "apipassphrase",
        "passphrase",
        "privatekey",
        "liveprivatekey",
        "ploppliveprivatekey",
        "signingkey",
        "seedphrase",
        "accesstoken",
        "refreshtoken",
        "authorization",
        "cookie",
        "setcookie",
        "xapikey",
        "polyapikey",
        "polyapisecret",
        "polypassphrase",
    }
)
_SENSITIVE_KEY_SUFFIXES = (
    "bottoken",
    "authtoken",
    "webhookurl",
    "secret",
    "password",
    "passwd",
    "passphrase",
    "privatekey",
    "signingkey",
    "accesstoken",
    "refreshtoken",
    "apikey",
)

_TELEGRAM_BOT_URL_RE = re.compile(r"(https?://api\.telegram\.org/bot)[^/\s\"']+", re.IGNORECASE)
_DISCORD_WEBHOOK_RE = re.compile(
    r"(https?://(?:ptb\.|canary\.)?discord(?:app)?\.com/api(?:/v\d+)?/webhooks/[^/\s\"']+/)[^/\s\"']+",
    re.IGNORECASE,
)
_AUTH_SCHEME_RE = re.compile(r"\b(Bearer|Basic)\s+[A-Za-z0-9._~+/=-]+", re.IGNORECASE)
_QUERY_SECRET_RE = re.compile(
    r"([?&](?:token|auth|secret|password|apikey|api_key|access_token)=)[^&\s\"']+",
    re.IGNORECASE,
)


def redact_sensitive_text(text: str) -> str:
    """Scrub Telegram bot tokens, Discord webhook secrets, and auth credentials from text."""
    scrubbed = _TELEGRAM_BOT_URL_RE.sub(rf"\1{_REDACTED}", text)
    scrubbed = _DISCORD_WEBHOOK_RE.sub(rf"\1{_REDACTED}", scrubbed)
    scrubbed = _AUTH_SCHEME_RE.sub(rf"\1 {_REDACTED}", scrubbed)
    return _QUERY_SECRET_RE.sub(rf"\1{_REDACTED}", scrubbed)


def _is_sensitive_key(key: str) -> bool:
    norm = key.lower().replace("-", "").replace("_", "")
    if norm in _SENSITIVE_KEY_EXACT:
        return True
    return norm.endswith(_SENSITIVE_KEY_SUFFIXES)


def _redact_value(value: Any, *, key: str | None = None) -> Any:
    if key is not None and _is_sensitive_key(key):
        if isinstance(value, str) and not value:
            return ""
        return _REDACTED
    if isinstance(value, str):
        return redact_sensitive_text(value)
    if isinstance(value, dict):
        return {k: _redact_value(v, key=str(k)) for k, v in value.items()}
    if isinstance(value, list):
        return [_redact_value(item) for item in value]
    if isinstance(value, tuple):
        return tuple(_redact_value(item) for item in value)
    return value


def _redact_secrets_processor(
    _logger: Any, _method_name: str, event_dict: MutableMapping[str, Any]
) -> MutableMapping[str, Any]:
    """Structlog processor ensuring tokens and webhook URLs never enter logs."""
    return {k: _redact_value(v, key=str(k)) for k, v in event_dict.items()}


class _CurrentStderrHandler(logging.StreamHandler):  # type: ignore[type-arg]
    """StreamHandler that always targets current `sys.stderr` (safe across CliRunner captures)."""

    def emit(self, record: logging.LogRecord) -> None:
        if self.stream is not sys.stderr:
            self.stream = sys.stderr
        super().emit(record)


def configure_logging(level: str = "INFO", log_format: str = "console") -> None:
    """Configure stdlib + structlog structured logging."""
    level_name = level.strip().upper() if isinstance(level, str) else "INFO"
    numeric_level = logging.getLevelNamesMapping().get(level_name, logging.INFO)

    shared_processors: list[structlog.types.Processor] = [
        structlog.contextvars.merge_contextvars,
        structlog.processors.add_log_level,
        structlog.processors.TimeStamper(fmt="iso", utc=True),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
        _redact_secrets_processor,
    ]

    if log_format.strip().lower() == "json":
        renderer: structlog.types.Processor = structlog.processors.JSONRenderer()
    else:
        renderer = structlog.dev.ConsoleRenderer(colors=sys.stderr.isatty())

    structlog.configure(
        processors=[
            *shared_processors,
            structlog.stdlib.ProcessorFormatter.wrap_for_formatter,
        ],
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
        cache_logger_on_first_use=True,
    )

    formatter = structlog.stdlib.ProcessorFormatter(
        processor=renderer,
        foreign_pre_chain=shared_processors,
    )

    handler = _CurrentStderrHandler(sys.stderr)
    handler.setFormatter(formatter)

    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(numeric_level)

    # Quiet noisy third-party loggers slightly
    logging.getLogger("aiohttp.access").setLevel(logging.WARNING)
