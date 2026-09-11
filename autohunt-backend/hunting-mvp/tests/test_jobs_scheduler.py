from __future__ import annotations

from datetime import datetime, timezone

from app.use_cases.jobs import _daily_msk_schedule_key


def _utc(year: int, month: int, day: int, hour: int, minute: int = 0) -> datetime:
    return datetime(year, month, day, hour, minute, tzinfo=timezone.utc)


def test_daily_msk_schedule_waits_until_configured_time() -> None:
    assert _daily_msk_schedule_key(_utc(2026, 7, 23, 4, 59), hour=8, minute=0, prefix="full_refresh") is None


def test_daily_msk_schedule_returns_msk_day_key_after_8() -> None:
    assert _daily_msk_schedule_key(_utc(2026, 7, 23, 5, 0), hour=8, minute=0, prefix="full_refresh") == "full_refresh:202607230800"


def test_daily_msk_schedule_uses_msk_calendar_day() -> None:
    assert _daily_msk_schedule_key(_utc(2026, 7, 23, 21, 30), hour=0, minute=15, prefix="full_refresh") == "full_refresh:202607240015"
