from __future__ import annotations

from app.services.vacancy_notify import (
    notify_morning_health,
    notify_new_vacancies,
    parse_notify_chat_ids,
    render_morning_health_notification,
    render_new_vacancy_notification,
    resolve_vacancy_notify_chat_ids,
    vacancy_notify_enabled,
)


def test_resolve_vacancy_notify_chat_ids_prefers_db_setting(monkeypatch):
    monkeypatch.setenv("VACANCY_NOTIFY_CHAT_IDS", "111")
    monkeypatch.setattr(
        "app.services.vacancy_notify.get_setting",
        lambda engine, key: "1604697780" if key == "vacancy_notify_chat_ids" else None,
    )
    assert resolve_vacancy_notify_chat_ids(engine=object()) == [1604697780]


def test_parse_notify_chat_ids_dedupes_and_skips_junk():
    assert parse_notify_chat_ids("101, 101, abc, -202, 303") == [101, -202, 303]


def test_vacancy_notify_disabled_without_destination(monkeypatch):
    monkeypatch.delenv("VACANCY_NOTIFY_CHAT_IDS", raising=False)
    monkeypatch.delenv("COLLECTOR_NOTIFY_CHAT_IDS", raising=False)
    monkeypatch.setenv("BOT_TOKEN", "123:abc")
    assert vacancy_notify_enabled() is False


def test_render_new_vacancy_notification_contains_core_fields():
    html = render_new_vacancy_notification(
        {
            "role": "Python-разработчик",
            "grade": "Middle",
            "rate_min": 3000,
            "rate_max": 3200,
            "currency": "RUB",
            "stack": ["Python", "FastAPI"],
            "company": "Acme",
            "location": "Remote",
            "chat_title": "jobs_channel",
            "message_url": "https://t.me/jobs_channel/42",
        }
    )
    assert "Новая вакансия" in html
    assert "Python-разработчик" in html
    assert "Middle" in html
    assert "3000–3200 RUB" in html
    assert "Python, FastAPI" in html
    assert "Acme" in html
    assert "jobs_channel" in html
    assert "https://t.me/jobs_channel/42" in html


def test_notify_new_vacancies_noop_without_chat_ids(monkeypatch):
    monkeypatch.delenv("VACANCY_NOTIFY_CHAT_IDS", raising=False)
    monkeypatch.delenv("COLLECTOR_NOTIFY_CHAT_IDS", raising=False)
    monkeypatch.setenv("BOT_TOKEN", "123:abc")
    sent: list[tuple[str, int, str]] = []

    result = notify_new_vacancies(
        [{"role": "Python", "entity_id": "v1"}],
        send_html=lambda token, chat_id, html: sent.append((token, chat_id, html)),
    )

    assert result == {"candidates": 1, "delivered": 0, "failed": 0, "skipped": 1}
    assert sent == []


def test_notify_new_vacancies_delivers_to_all_chat_ids(monkeypatch):
    monkeypatch.setenv("BOT_TOKEN", "123:abc")
    monkeypatch.setenv("VACANCY_NOTIFY_CHAT_IDS", "11,22")
    sent: list[tuple[str, int, str]] = []

    result = notify_new_vacancies(
        [
            {
                "role": "React",
                "grade": "Senior",
                "rate_max": 4000,
                "message_url": "https://t.me/x/1",
                "entity_id": "v2",
            }
        ],
        send_html=lambda token, chat_id, html: sent.append((token, chat_id, html)),
    )

    assert result["candidates"] == 1
    assert result["delivered"] == 2
    assert result["failed"] == 0
    assert [chat_id for _, chat_id, _ in sent] == [11, 22]
    assert all("React" in html for _, _, html in sent)


def test_render_morning_health_notification_success():
    html = render_morning_health_notification(refresh_ok=True)
    assert "Сервис работает" in html
    assert "08:00" in html


def test_notify_morning_health_delivers(monkeypatch):
    monkeypatch.setenv("BOT_TOKEN", "123:abc")
    monkeypatch.setenv("VACANCY_NOTIFY_CHAT_IDS", "1604697780,804029349")
    sent: list[tuple[str, int, str]] = []

    result = notify_morning_health(
        refresh_ok=True,
        send_html=lambda token, chat_id, html: sent.append((token, chat_id, html)),
    )

    assert result == {"delivered": 2, "failed": 0, "skipped": 0}
    assert [chat_id for _, chat_id, _ in sent] == [1604697780, 804029349]
    assert all("успешно" in html for _, _, html in sent)
