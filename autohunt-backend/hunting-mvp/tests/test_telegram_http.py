from app.services.telegram_http import get_telegram_request_proxies, telegram_api_url


def test_telegram_request_proxies_empty_by_default(monkeypatch):
    monkeypatch.delenv("TELEGRAM_PROXY", raising=False)
    monkeypatch.delenv("TELEGRAM_HTTP_PROXY", raising=False)
    monkeypatch.delenv("TELEGRAM_HTTPS_PROXY", raising=False)

    assert get_telegram_request_proxies() is None


def test_telegram_request_proxies_use_common_proxy(monkeypatch):
    monkeypatch.setenv("TELEGRAM_PROXY", "http://proxy.local:3128")
    monkeypatch.delenv("TELEGRAM_HTTP_PROXY", raising=False)
    monkeypatch.delenv("TELEGRAM_HTTPS_PROXY", raising=False)

    assert get_telegram_request_proxies() == {
        "http": "http://proxy.local:3128",
        "https": "http://proxy.local:3128",
    }


def test_telegram_request_proxies_allow_scheme_specific_override(monkeypatch):
    monkeypatch.setenv("TELEGRAM_PROXY", "http://proxy.local:3128")
    monkeypatch.setenv("TELEGRAM_HTTP_PROXY", "http://http-proxy.local:3128")
    monkeypatch.setenv("TELEGRAM_HTTPS_PROXY", "http://https-proxy.local:3128")

    assert get_telegram_request_proxies() == {
        "http": "http://http-proxy.local:3128",
        "https": "http://https-proxy.local:3128",
    }


def test_telegram_http_proxy_is_used_for_https_when_no_https_override(monkeypatch):
    monkeypatch.delenv("TELEGRAM_PROXY", raising=False)
    monkeypatch.setenv("TELEGRAM_HTTP_PROXY", "http://http-proxy.local:3128")
    monkeypatch.delenv("TELEGRAM_HTTPS_PROXY", raising=False)

    assert get_telegram_request_proxies() == {
        "http": "http://http-proxy.local:3128",
        "https": "http://http-proxy.local:3128",
    }


def test_telegram_api_url():
    assert telegram_api_url("123:abc", "sendMessage") == "https://api.telegram.org/bot123:abc/sendMessage"
