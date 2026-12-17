"""Alert dispatching (Telegram/Discord) with rate-limiting and disk space checks."""

from __future__ import annotations

import time
from dataclasses import dataclass
from pathlib import Path

import aiohttp
import psutil
import structlog

from plopp.config import AlertsConfig

log = structlog.get_logger(__name__)


@dataclass(slots=True)
class DiskStatus:
    path: str
    total_bytes: int
    used_bytes: int
    free_bytes: int
    used_percent: float


def check_disk_usage(path: Path) -> DiskStatus:
    """Return filesystem usage for the directory containing data."""
    target = path if path.exists() else path.parent
    if not target.exists():
        target = Path(".")
    usage = psutil.disk_usage(str(target))
    return DiskStatus(
        path=str(target.resolve()),
        total_bytes=int(usage.total),
        used_bytes=int(usage.used),
        free_bytes=int(usage.free),
        used_percent=float(usage.percent),
    )


class AlertManager:
    """Rate-limited Telegram & Discord alert sender."""

    def __init__(self, config: AlertsConfig, session: aiohttp.ClientSession | None = None) -> None:
        self._cfg = config
        self._session = session
        self._last_sent: dict[str, float] = {}

    @property
    def enabled(self) -> bool:
        has_tg = bool(self._cfg.telegram_bot_token and self._cfg.telegram_chat_id)
        has_dc = bool(self._cfg.discord_webhook_url)
        return has_tg or has_dc

    def _should_send(self, key: str) -> bool:
        now = time.monotonic()
        last = self._last_sent.get(key)
        if last is not None and (now - last) < self._cfg.cooldown_seconds:
            return False
        self._last_sent[key] = now
        return True

    async def send(self, key: str, title: str, body: str, severity: str = "WARN") -> bool:
        """Send an alert if not in cooldown; always logs locally."""
        if not self._should_send(key):
            return False

        log.warning("alert_triggered", alert_key=key, severity=severity, title=title, body=body)
        if not self.enabled or self._session is None:
            return False

        text = f"[{severity}] Plopp: {title}\n{body}"
        sent_any = False

        if self._cfg.telegram_bot_token and self._cfg.telegram_chat_id:
            url = f"https://api.telegram.org/bot{self._cfg.telegram_bot_token}/sendMessage"
            try:
                async with self._session.post(
                    url,
                    json={"chat_id": self._cfg.telegram_chat_id, "text": text},
                    timeout=aiohttp.ClientTimeout(total=8.0),
                ) as resp:
                    if resp.status < 300:
                        sent_any = True
                    else:
                        log.error("telegram_alert_failed", status=resp.status)
            except (aiohttp.ClientError, OSError, TimeoutError) as exc:
                log.error("telegram_alert_error", error=str(exc))

        if self._cfg.discord_webhook_url:
            try:
                async with self._session.post(
                    self._cfg.discord_webhook_url,
                    json={"content": text[:1900]},
                    timeout=aiohttp.ClientTimeout(total=8.0),
                ) as resp:
                    if resp.status < 300:
                        sent_any = True
                    else:
                        log.error("discord_alert_failed", status=resp.status)
            except (aiohttp.ClientError, OSError, TimeoutError) as exc:
                log.error("discord_alert_error", error=str(exc))

        return sent_any
