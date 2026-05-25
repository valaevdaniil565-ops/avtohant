from __future__ import annotations

import os
from urllib.parse import unquote, urlparse


def get_telethon_proxy() -> tuple | None:
    """Build a Telethon proxy tuple from TELEGRAM_MTPROTO_PROXY/TELETHON_PROXY."""
    raw_proxy = (os.getenv("TELEGRAM_MTPROTO_PROXY") or os.getenv("TELETHON_PROXY") or "").strip()
    if not raw_proxy:
        return None

    try:
        import socks
    except ImportError as exc:
        raise RuntimeError("PySocks is required when TELEGRAM_MTPROTO_PROXY or TELETHON_PROXY is set") from exc

    parsed = urlparse(raw_proxy)
    scheme = parsed.scheme.lower()
    proxy_types = {
        "http": socks.HTTP,
        "https": socks.HTTP,
        "socks4": socks.SOCKS4,
        "socks5": socks.SOCKS5,
    }
    proxy_type = proxy_types.get(scheme)
    if proxy_type is None or not parsed.hostname or not parsed.port:
        raise RuntimeError(
            "Invalid Telegram MTProto proxy URL. Use http://host:port, socks4://host:port or socks5://host:port"
        )

    username = unquote(parsed.username) if parsed.username else None
    password = unquote(parsed.password) if parsed.password else None
    return (proxy_type, parsed.hostname, parsed.port, True, username, password)
