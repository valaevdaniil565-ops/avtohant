from __future__ import annotations

from datetime import datetime, timezone

from app.services.vacancy_lifecycle import (
    VACANCY_TTL_BUSINESS_DAYS,
    business_days_elapsed,
    resolve_vacancy_expiration_action,
    resolve_vacancy_expires_at,
)


def _dt(year: int, month: int, day: int, hour: int = 12) -> datetime:
    return datetime(year, month, day, hour, tzinfo=timezone.utc)


def test_deadline_wins_over_default_business_ttl() -> None:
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

    assert business_days_elapsed(_dt(2026, 6, 1), _dt(2026, 6, 18)) > VACANCY_TTL_BUSINESS_DAYS
    assert expired is True
    assert reason == f"expired:older_than_{VACANCY_TTL_BUSINESS_DAYS}_business_days"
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


def test_publication_date_drives_default_ttl() -> None:
    expires_at = resolve_vacancy_expires_at(
        {"description": "Senior Python developer", "published_at": _dt(2026, 6, 1)},
        "",
        now=_dt(2026, 6, 24),
    )

    assert expires_at.date().isoformat() == "2026-06-15"


def test_published_old_vacancy_closes_even_with_later_stored_expiration() -> None:
    expired, reason, resolved_expires_at = resolve_vacancy_expiration_action(
        created_at=_dt(2026, 6, 23),
        updated_at=None,
        expires_at=_dt(2026, 7, 7),
        published_at=_dt(2026, 6, 1),
        original_text="Senior Python developer",
        now=_dt(2026, 6, 24),
    )

    assert expired is True
    assert reason == f"expired:older_than_{VACANCY_TTL_BUSINESS_DAYS}_business_days"
    assert resolved_expires_at is not None
    assert resolved_expires_at.date().isoformat() == "2026-06-15"


def test_future_deadline_keeps_old_vacancy_active_until_deadline() -> None:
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
