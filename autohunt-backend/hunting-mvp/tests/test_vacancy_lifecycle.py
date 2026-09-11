from __future__ import annotations

from datetime import datetime, timezone

from app.services.vacancy_lifecycle import (
    VACANCY_TTL_CALENDAR_DAYS,
    calendar_days_elapsed,
    resolve_vacancy_expiration_action,
    resolve_vacancy_expires_at,
)


def _dt(year: int, month: int, day: int, hour: int = 12) -> datetime:
    return datetime(year, month, day, hour, tzinfo=timezone.utc)


def test_deadline_in_message_is_used() -> None:
    expires_at = resolve_vacancy_expires_at(
        {"description": "Senior Python developer, deadline 30.06.2026"},
        "",
        now=_dt(2026, 6, 24),
    )

    assert expires_at.date().isoformat() == "2026-06-30"


def test_legacy_vacancy_without_deadline_is_closed_after_ttl() -> None:
    expired, reason, resolved_expires_at = resolve_vacancy_expiration_action(
        created_at=_dt(2026, 6, 1),
        updated_at=None,
        expires_at=None,
        original_text="Senior Python developer",
        now=_dt(2026, 6, 18),
    )

    assert calendar_days_elapsed(_dt(2026, 6, 1), _dt(2026, 6, 18)) > VACANCY_TTL_CALENDAR_DAYS
    assert expired is True
    assert reason == f"expired:older_than_{VACANCY_TTL_CALENDAR_DAYS}_calendar_days"
    assert resolved_expires_at is not None


def test_legacy_vacancy_without_deadline_stays_active_inside_ttl() -> None:
    expired, reason, resolved_expires_at = resolve_vacancy_expiration_action(
        created_at=_dt(2026, 6, 15),
        updated_at=None,
        expires_at=None,
        original_text="Senior Python developer",
        now=_dt(2026, 6, 24),
    )

    assert expired is False
    assert reason == ""
    assert resolved_expires_at is not None


def test_channel_publication_in_source_meta_drives_ttl() -> None:
    expires_at = resolve_vacancy_expires_at(
        {
            "description": "Senior Python developer",
            "source_meta": {"message_date": "2026-06-01T12:00:00+00:00"},
        },
        "",
        now=_dt(2026, 6, 24),
    )

    assert expires_at.date().isoformat() == "2026-06-15"


def test_db_insert_time_does_not_override_channel_publication() -> None:
    expired, reason, resolved_expires_at = resolve_vacancy_expiration_action(
        created_at=_dt(2026, 8, 19),
        updated_at=_dt(2026, 8, 19),
        expires_at=_dt(2026, 9, 2),
        published_at=_dt(2026, 8, 3),
        original_text="Senior Python developer",
        now=_dt(2026, 8, 19),
    )

    assert expired is True
    assert reason == f"expired:older_than_{VACANCY_TTL_CALENDAR_DAYS}_calendar_days"
    assert resolved_expires_at is not None
    assert resolved_expires_at.date().isoformat() == "2026-08-17"


def test_publication_date_drives_default_ttl() -> None:
    expires_at = resolve_vacancy_expires_at(
        {"description": "Senior Python developer", "published_at": _dt(2026, 6, 1)},
        "",
        now=_dt(2026, 6, 24),
    )

    assert expires_at.date().isoformat() == "2026-06-15"


def test_message_deadline_can_extend_past_two_weeks() -> None:
    expired, reason, resolved_expires_at = resolve_vacancy_expiration_action(
        created_at=_dt(2026, 6, 1),
        updated_at=None,
        expires_at=None,
        original_text="Senior Python developer, deadline 30.06",
        now=_dt(2026, 6, 24),
    )

    assert expired is False
    assert reason == ""
    assert resolved_expires_at is not None
    assert resolved_expires_at.date().isoformat() == "2026-06-30"


def test_future_deadline_inside_publication_ttl_stays_active() -> None:
    expired, reason, resolved_expires_at = resolve_vacancy_expiration_action(
        created_at=_dt(2026, 6, 22),
        updated_at=None,
        expires_at=None,
        original_text="Senior Python developer, deadline 30.06",
        now=_dt(2026, 6, 24),
    )

    assert expired is False
    assert reason == ""
    assert resolved_expires_at is not None
    assert resolved_expires_at.date().isoformat() == "2026-06-30"


def test_resolve_expires_uses_message_deadline() -> None:
    expires_at = resolve_vacancy_expires_at(
        {"description": "Senior Python developer, прием заявок: 31.08", "published_at": _dt(2026, 7, 30)},
        "",
        now=_dt(2026, 8, 17),
    )

    assert expires_at.date().isoformat() == "2026-08-31"


def test_russian_deadline_until_date_is_used() -> None:
    expires_at = resolve_vacancy_expires_at(
        {"description": "Ищем Python разработчика, дедлайн до 05.09.2026"},
        "",
        now=_dt(2026, 8, 20),
    )

    assert expires_at.date().isoformat() == "2026-09-05"


def test_hyphen_deadline_and_month_name_are_used() -> None:
    hyphen = resolve_vacancy_expires_at(
        {"description": "Java developer, deadline 08-09-2026"},
        "",
        now=_dt(2026, 8, 20),
    )
    named = resolve_vacancy_expires_at(
        {"description": "Ищем аналитика, дедлайн до 8 сентября 2026"},
        "",
        now=_dt(2026, 8, 20),
    )

    assert hyphen.date().isoformat() == "2026-09-08"
    assert named.date().isoformat() == "2026-09-08"


def test_past_russian_deadline_closes_vacancy() -> None:
    expired, reason, resolved_expires_at = resolve_vacancy_expiration_action(
        created_at=_dt(2026, 8, 20),
        updated_at=None,
        expires_at=_dt(2026, 9, 3),
        published_at=_dt(2026, 8, 20),
        original_text="Ищем QA, дедлайн до 01.09.2026",
        now=_dt(2026, 9, 8),
    )

    assert expired is True
    assert reason == "expired:deadline"
    assert resolved_expires_at is not None
    assert resolved_expires_at.date().isoformat() == "2026-09-01"


def test_past_explicit_deadline_closes_vacancy() -> None:
    expired, reason, resolved_expires_at = resolve_vacancy_expiration_action(
        created_at=_dt(2026, 6, 1),
        updated_at=None,
        expires_at=None,
        original_text="Senior Python developer, deadline 10.06.2026",
        now=_dt(2026, 6, 24),
    )

    assert expired is True
    assert reason == "expired:deadline"
    assert resolved_expires_at is not None
