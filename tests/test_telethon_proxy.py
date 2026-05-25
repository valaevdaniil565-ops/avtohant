import types

from app.services.telethon_proxy import get_telethon_proxy


def test_telethon_proxy_empty_by_default(monkeypatch):
    monkeypatch.delenv("TELEGRAM_MTPROTO_PROXY", raising=False)
    monkeypatch.delenv("TELETHON_PROXY", raising=False)

    assert get_telethon_proxy() is None


def test_telethon_proxy_parses_http_url(monkeypatch):
    fake_socks = types.SimpleNamespace(HTTP=3, SOCKS4=1, SOCKS5=2)
    monkeypatch.setitem(__import__("sys").modules, "socks", fake_socks)
    monkeypatch.setenv("TELEGRAM_MTPROTO_PROXY", "http://user:pass@proxy.local:3128")

    assert get_telethon_proxy() == (3, "proxy.local", 3128, True, "user", "pass")


def test_telethon_proxy_parses_socks5_url(monkeypatch):
    fake_socks = types.SimpleNamespace(HTTP=3, SOCKS4=1, SOCKS5=2)
    monkeypatch.setitem(__import__("sys").modules, "socks", fake_socks)
    monkeypatch.setenv("TELEGRAM_MTPROTO_PROXY", "socks5://proxy.local:1080")

    assert get_telethon_proxy() == (2, "proxy.local", 1080, True, None, None)
