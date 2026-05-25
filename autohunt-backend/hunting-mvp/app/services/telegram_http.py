from __future__ import annotations

import os

import requests

TELEGRAM_API_BASE_URL = "https://api.telegram.org"


def get_telegram_request_proxies() -> dict[str, str] | None:
    """Build an explicit requests proxy config for Telegram Bot API calls."""
    common_proxy = os.getenv("TELEGRAM_PROXY", "").strip()
    http_proxy = os.getenv("TELEGRAM_HTTP_PROXY", "").strip() or common_proxy
    https_proxy = os.getenv("TELEGRAM_HTTPS_PROXY", "").strip() or http_proxy or common_proxy

    proxies: dict[str, str] = {}
    if http_proxy:
        proxies["http"] = http_proxy
    if https_proxy:
        proxies["https"] = https_proxy
    return proxies or None


def telegram_api_url(bot_token: str, method: str) -> str:
    return f"{TELEGRAM_API_BASE_URL}/bot{bot_token}/{method}"


def telegram_get(method: str, bot_token: str, **kwargs) -> requests.Response:
    return requests.get(
        telegram_api_url(bot_token, method),
        proxies=get_telegram_request_proxies(),
        **kwargs,
    )


def telegram_post(method: str, bot_token: str, **kwargs) -> requests.Response:
    return requests.post(
        telegram_api_url(bot_token, method),
        proxies=get_telegram_request_proxies(),
        **kwargs,
    )
