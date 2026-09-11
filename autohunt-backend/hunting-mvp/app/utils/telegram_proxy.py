from __future__ import annotations

import os


def get_telegram_proxy_url() -> str | None:
    """Return the default proxy URL for Telegram Bot API clients."""
    value = (
        os.getenv("TELEGRAM_PROXY")
        or os.getenv("TELEGRAM_HTTPS_PROXY")
        or os.getenv("TELEGRAM_HTTP_PROXY")
        or ""
    ).strip()
    return value or None


def get_telegram_requests_proxies() -> dict[str, str] | None:
    """Build a requests-compatible proxies mapping for Telegram Bot API calls."""
    default_proxy = (os.getenv("TELEGRAM_PROXY") or "").strip()
    http_proxy = (os.getenv("TELEGRAM_HTTP_PROXY") or default_proxy).strip()
    https_proxy = (os.getenv("TELEGRAM_HTTPS_PROXY") or default_proxy).strip()
    proxies: dict[str, str] = {}
    if http_proxy:
        proxies["http"] = http_proxy
    if https_proxy:
        proxies["https"] = https_proxy
    return proxies or None
