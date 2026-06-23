from __future__ import annotations

from datetime import datetime, time, timedelta, timezone
import re
from typing import Any

VACANCY_TTL_BUSINESS_DAYS = 10

_VACANCY_DEADLINE_RE = re.compile(
    r"(?i)(?:deadline|\u0434\u0435\u0434\u043b\u0430\u0439\u043d|\u043f\u0440\u0438[\u0435\u0451]?\u043c\s+\u0437\u0430\u044f\u0432\u043e\u043a|\u0434\u043e)\D{0,24}(\d{1,2})[./](\d{1,2})(?:[./](\d{2,4}))?"
)


def _ensure_aware_utc(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def parse_datetime_value(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return _ensure_aware_utc(value)
    raw = str(value or "").strip()
    if not raw:
        return None
    normalized = raw.replace("Z", "+00:00")
    try:
        return _ensure_aware_utc(datetime.fromisoformat(normalized))
    except ValueError:
        return None


def add_business_days(start: datetime | None = None, *, business_days: int = VACANCY_TTL_BUSINESS_DAYS) -> datetime:
    cursor = _ensure_aware_utc(start) or datetime.now(timezone.utc)
    remaining = max(1, int(business_days))
    while remaining > 0:
        cursor += timedelta(days=1)
        if cursor.weekday() < 5:
            remaining -= 1
    return cursor.replace(hour=23, minute=59, second=59, microsecond=0)


def extract_vacancy_deadline(*values: Any, now: datetime | None = None) -> datetime | None:
    text_value = "\n".join(str(value or "") for value in values if value)
    if not text_value:
        return None
    match = _VACANCY_DEADLINE_RE.search(text_value)
    if not match:
        return None
    current = _ensure_aware_utc(now) or datetime.now(timezone.utc)
    try:
        day = int(match.group(1))
        month = int(match.group(2))
        raw_year = match.group(3)
        year = int(raw_year) if raw_year else current.year
        if year < 100:
            year += 2000
        deadline = datetime.combine(datetime(year, month, day, tzinfo=timezone.utc).date(), time(23, 59, 59), tzinfo=timezone.utc)
        if not raw_year and deadline < current - timedelta(days=1):
            deadline = deadline.replace(year=deadline.year + 1)
        return deadline
    except ValueError:
        return None


def _vacancy_publication_anchor(data: dict[str, Any], *, now: datetime | None = None) -> datetime:
    for key in ("published_at", "message_date", "publication_date", "posted_at", "source_created_at"):
        parsed = parse_datetime_value(data.get(key))
        if parsed is not None:
            return parsed
    return _ensure_aware_utc(now) or datetime.now(timezone.utc)


def resolve_vacancy_expires_at(data: dict[str, Any], original_text: str, *, now: datetime | None = None) -> datetime:
    anchor = _vacancy_publication_anchor(data, now=now)
    return extract_vacancy_deadline(
        original_text,
        data.get("description"),
        data.get("deadline"),
        data.get("due_date"),
        data.get("expires_at"),
        now=anchor,
    ) or add_business_days(anchor, business_days=VACANCY_TTL_BUSINESS_DAYS)


def business_days_elapsed(start: datetime | None, end: datetime | None = None) -> int:
    start_dt = _ensure_aware_utc(start)
    end_dt = _ensure_aware_utc(end) or datetime.now(timezone.utc)
    if start_dt is None or start_dt.date() >= end_dt.date():
        return 0
    cursor = start_dt.date() + timedelta(days=1)
    end_date = end_dt.date()
    elapsed = 0
    while cursor <= end_date:
        if cursor.weekday() < 5:
            elapsed += 1
        cursor += timedelta(days=1)
    return elapsed


def resolve_vacancy_expiration_action(
    *,
    created_at: datetime | None,
    updated_at: datetime | None,
    expires_at: datetime | None,
    published_at: Any = None,
    original_text: Any = None,
    description: Any = None,
    now: datetime | None = None,
) -> tuple[bool, str, datetime | None]:
    current = _ensure_aware_utc(now) or datetime.now(timezone.utc)
    anchor = parse_datetime_value(published_at) or _ensure_aware_utc(created_at) or _ensure_aware_utc(updated_at) or current
    parsed_deadline = extract_vacancy_deadline(original_text, description, now=anchor)
    rule_expires_at = parsed_deadline or add_business_days(anchor)
    explicit_expires_at = _ensure_aware_utc(expires_at)
    if explicit_expires_at is not None:
        effective_expires_at = min(explicit_expires_at, rule_expires_at)
        if effective_expires_at <= current:
            if parsed_deadline is not None and parsed_deadline <= current:
                return True, "expired:deadline", effective_expires_at
            if business_days_elapsed(anchor, current) > VACANCY_TTL_BUSINESS_DAYS:
                return True, f"expired:older_than_{VACANCY_TTL_BUSINESS_DAYS}_business_days", effective_expires_at
            return True, "expired:stored_expires_at", effective_expires_at
        return False, "", effective_expires_at

    if parsed_deadline is not None:
        return parsed_deadline <= current, "expired:deadline" if parsed_deadline <= current else "", parsed_deadline

    elapsed = business_days_elapsed(anchor, current)
    if elapsed > VACANCY_TTL_BUSINESS_DAYS:
        return True, f"expired:older_than_{VACANCY_TTL_BUSINESS_DAYS}_business_days", rule_expires_at
    return False, "", rule_expires_at
