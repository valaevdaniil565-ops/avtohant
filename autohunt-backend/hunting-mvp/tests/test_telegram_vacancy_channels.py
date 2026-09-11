import asyncio
from types import SimpleNamespace

from backend.app.api.routes import admin


def test_default_vacancy_channel_detected_by_id_and_username():
    assert admin._is_default_vacancy_channel(-1001803850016, "")
    assert admin._is_default_vacancy_channel(0, "IT_Test_Partners")
    assert admin._is_default_vacancy_channel(0, "https://t.me/AGIMA_Outsource")


def test_default_vacancy_channel_does_not_match_unknown_channel():
    assert not admin._is_default_vacancy_channel(-1001111111111, "unknown_partner_channel")


def test_public_channel_resolve_uses_bot_api_before_telethon(monkeypatch):
    def fake_get_settings():
        raise AssertionError("Telethon settings should not be required for public channel Bot API resolve")

    def fake_get(*args, **kwargs):
        return SimpleNamespace(
            content=b"{}",
            json=lambda: {
                "ok": True,
                "result": {
                    "id": -1001234567890,
                    "title": "DEX vacancy channel",
                    "username": "dexagregator",
                },
            },
        )

    monkeypatch.setattr(admin, "get_legacy_settings", lambda: SimpleNamespace(BOT_TOKEN="123:abc"))
    monkeypatch.setattr(admin.CollectorSettings, "load", fake_get_settings)
    monkeypatch.setattr(admin.requests, "get", fake_get)

    resolved = asyncio.run(
        admin._resolve_telegram_channel_payload(
            admin.TelegramChannelUpsertRequest(
                channel_ref="https://t.me/dexagregator",
                source_kind="vacancy",
                is_active=True,
            )
        )
    )

    assert resolved == {
        "telegram_id": -1001234567890,
        "title": "DEX vacancy channel",
        "username": "dexagregator",
        "source_kind": "vacancy",
        "is_active": True,
    }
