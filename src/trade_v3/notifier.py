"""Lightweight async Telegram alert client for Trade Engine V3."""

from __future__ import annotations

import logging
import aiohttp

from trade_v3.credentials import TelegramCredentials

log = logging.getLogger("trade_v3.notifier")


class TelegramNotifier:
    def __init__(self, creds: TelegramCredentials | None, enabled: bool = True) -> None:
        self._creds = creds
        self._enabled = enabled and creds is not None

    async def send(self, text: str) -> bool:
        if not self._enabled or self._creds is None:
            return False
        url = f"https://api.telegram.org/bot{self._creds.bot_token}/sendMessage"
        payload = {
            "chat_id": self._creds.chat_id,
            "text": text[:3900],
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
        }
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10)) as session:
                async with session.post(url, json=payload) as resp:
                    if resp.status >= 400:
                        body = await resp.text()
                        log.warning("Telegram send HTTP %s: %s", resp.status, body[:160])
                        return False
                    return True
        except Exception as exc:
            log.warning("Telegram send error: %s", exc)
            return False
