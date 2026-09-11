from __future__ import annotations

from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo
import re
from typing import Any

MSK = ZoneInfo("Europe/Moscow")
VACANCY_TTL_CALENDAR_DAYS = 14
# Kept for older callers/tests; visibility is calendar days, not business days.
VACANCY_TTL_BUSINESS_DAYS = VACANCY_TTL_CALENDAR_DAYS
# Calendar window for Telegram vacancy ingest: every post from all source channels.
VACANCY_SOURCE_LOOKBACK_DAYS = VACANCY_TTL_CALENDAR_DAYS

_VACANCY_DEADLINE_KEYWORD_RE = re.compile(
    r"(?i)(?:deadline|\bdl\b|\u0434\u0435\u0434\u043b\u0430\u0439\u043d|"
    r"\u0441\u0440\u043e\u043a(?:\s+\u043f\u043e\u0434\u0430\u0447\u0438)?|"
    r"\u043f\u0440\u0438[\u0435\u0451]?\u043c\s+\u0437\u0430\u044f\u0432\u043e\u043a|"
    r"\u0430\u043a\u0442\u0443\u0430\u043b\u044c\u043d[оo]\s+\u0434\u043e|"
    r"\u0437\u0430\u043a\u0440\u044b\u0442(?:\u0438[e\u0435\u044f])?\s+\u0434\u043e)"
)
_VACANCY_NUMERIC_DATE_RE = re.compile(
    r"(?i)(?:deadline|\bdl\b|\u0434\u0435\u0434\u043b\u0430\u0439\u043d|"
    r"\u0441\u0440\u043e\u043a(?:\s+\u043f\u043e\u0434\u0430\u0447\u0438)?|"
    r"\u043f\u0440\u0438[\u0435\u0451]?\u043c\s+\u0437\u0430\u044f\u0432\u043e\u043a|"
    r"\u0430\u043a\u0442\u0443\u0430\u043b\u044c\u043d[оo]|"
    r"\u0437\u0430\u043a\u0440\u044b\u0442(?:\u0438[e\u0435\u044f])?)"
    r".{0,40}?(?:до|until|till|по)?"
    r"\D{0,12}(?:(\d{4})-(\d{1,2})-(\d{1,2})|(\d{1,2})[./\-](\d{1,2})(?:[./\-](\d{2,4}))?)"
)
_VACANCY_MONTH_NAME_RE = re.compile(
    r"(?i)(?:deadline|\bdl\b|\u0434\u0435\u0434\u043b\u0430\u0439\u043d|"
    r"\u0441\u0440\u043e\u043a(?:\s+\u043f\u043e\u0434\u0430\u0447\u0438)?|"
    r"\u043f\u0440\u0438[\u0435\u0451]?\u043c\s+\u0437\u0430\u044f\u0432\u043e\u043a|"
    r"\u0430\u043a\u0442\u0443\u0430\u043b\u044c\u043d[оo]|"
    r"\u0437\u0430\u043a\u0440\u044b\u0442(?:\u0438[e\u0435\u044f])?)"
    r".{0,40}?(?:до|until|till|по)?"
    r"\D{0,8}(\d{1,2})\s+"
    r"(январ[яь]?|феврал[яь]?|март[ае]?|апрел[яь]?|ма[йяе]|июн[яь]?|июл[яь]?|"
    r"август[ае]?|сентябр[яь]?|октябр[яь]?|ноябр[яь]?|декабр[яь]?|"
    r"january|february|march|april|may|june|july|august|september|october|november|december|"
    r"jan|feb|mar|apr|jun|jul|aug|sep|sept|oct|nov|dec)"
    r"(?:\s+(\d{2,4}))?"
)
_MONTH_NAME_TO_NUMBER = {
    "январ": 1,
    "феврал": 2,
    "март": 3,
    "апрел": 4,
    "июн": 6,
    "июл": 7,
    "август": 8,
    "сентябр": 9,
    "октябр": 10,
    "ноябр": 11,
    "декабр": 12,
    "май": 5,
    "мая": 5,
    "мае": 5,
    "january": 1,
    "february": 2,
    "march": 3,
    "april": 4,
    "may": 5,
    "june": 6,
    "july": 7,
    "august": 8,
    "september": 9,
    "october": 10,
    "november": 11,
    "december": 12,
    "jan": 1,
    "feb": 2,
    "mar": 3,
    "apr": 4,
    "jun": 6,
    "jul": 7,
    "aug": 8,
    "sep": 9,
    "sept": 9,
    "oct": 10,
    "nov": 11,
    "dec": 12,
}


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


def add_calendar_days(start: datetime | None = None, *, days: int = VACANCY_TTL_CALENDAR_DAYS) -> datetime:
    cursor = _ensure_aware_utc(start) or datetime.now(timezone.utc)
    end_msk = cursor.astimezone(MSK) + timedelta(days=max(1, int(days)))
    return end_msk.replace(hour=23, minute=59, second=59, microsecond=0).astimezone(timezone.utc)


def add_business_days(start: datetime | None = None, *, business_days: int = VACANCY_TTL_CALENDAR_DAYS) -> datetime:
    """Compatibility wrapper. Vacancy TTL is 14 calendar days."""
    return add_calendar_days(start, days=business_days)


def _month_from_name(value: str) -> int | None:
    compact = str(value or "").casefold().replace("ё", "е")
    for prefix, number in sorted(_MONTH_NAME_TO_NUMBER.items(), key=lambda item: -len(item[0])):
        if compact.startswith(prefix):
            return number
    return None


def _deadline_at_end_of_msk_day(year: int, month: int, day: int, *, now: datetime, year_was_guessed: bool) -> datetime | None:
    try:
        deadline_msk = datetime(year, month, day, 23, 59, 59, tzinfo=MSK)
    except ValueError:
        return None
    deadline = deadline_msk.astimezone(timezone.utc)
    if year_was_guessed and deadline < now - timedelta(days=1):
        try:
            deadline = deadline_msk.replace(year=deadline_msk.year + 1).astimezone(timezone.utc)
        except ValueError:
            return deadline
    return deadline


def extract_vacancy_deadline(*values: Any, now: datetime | None = None) -> datetime | None:
    current = _ensure_aware_utc(now) or datetime.now(timezone.utc)
    found: list[datetime] = []
    for value in values:
        if isinstance(value, datetime):
            parsed = _ensure_aware_utc(value)
            if parsed is not None:
                found.append(parsed)
            continue
        raw = str(value or "").strip()
        if not raw:
            continue
        if re.fullmatch(r"\d{4}-\d{2}-\d{2}(?:[T\s].*)?", raw) or re.fullmatch(r"\d{1,2}[./-]\d{1,2}[./-]\d{2,4}", raw):
            parsed = parse_datetime_value(raw)
            if parsed is None and re.fullmatch(r"\d{1,2}[./-]\d{1,2}[./-]\d{2,4}", raw):
                parts = re.split(r"[./-]", raw)
                try:
                    day, month, year = int(parts[0]), int(parts[1]), int(parts[2])
                    if year < 100:
                        year += 2000
                    parsed = _deadline_at_end_of_msk_day(year, month, day, now=current, year_was_guessed=False)
                except (TypeError, ValueError):
                    parsed = None
            if parsed is not None:
                found.append(parsed)

    text_value = "\n".join(str(value or "") for value in values if value and not isinstance(value, datetime))
    if text_value:
        for match in _VACANCY_NUMERIC_DATE_RE.finditer(text_value):
            try:
                if match.group(1):
                    year, month, day = int(match.group(1)), int(match.group(2)), int(match.group(3))
                    year_was_guessed = False
                else:
                    day, month = int(match.group(4)), int(match.group(5))
                    raw_year = match.group(6)
                    year_was_guessed = not raw_year
                    year = int(raw_year) if raw_year else current.astimezone(MSK).year
                    if year < 100:
                        year += 2000
            except (TypeError, ValueError):
                continue
            parsed = _deadline_at_end_of_msk_day(year, month, day, now=current, year_was_guessed=year_was_guessed)
            if parsed is not None:
                found.append(parsed)
        for match in _VACANCY_MONTH_NAME_RE.finditer(text_value):
            month = _month_from_name(match.group(2))
            if month is None:
                continue
            try:
                day = int(match.group(1))
                raw_year = match.group(3)
                year_was_guessed = not raw_year
                year = int(raw_year) if raw_year else current.astimezone(MSK).year
                if year < 100:
                    year += 2000
            except (TypeError, ValueError):
                continue
            parsed = _deadline_at_end_of_msk_day(year, month, day, now=current, year_was_guessed=year_was_guessed)
            if parsed is not None:
                found.append(parsed)
    if not found:
        return None
    return min(found)


def _vacancy_publication_anchor(data: dict[str, Any], *, now: datetime | None = None) -> datetime:
    nested = data.get("source_meta") if isinstance(data.get("source_meta"), dict) else {}
    for source in (data, nested):
        if not isinstance(source, dict):
            continue
        for key in ("published_at", "message_date", "publication_date", "posted_at", "source_created_at"):
            parsed = parse_datetime_value(source.get(key))
            if parsed is not None:
                return parsed
    return _ensure_aware_utc(now) or datetime.now(timezone.utc)


def resolve_vacancy_expires_at(data: dict[str, Any], original_text: str, *, now: datetime | None = None) -> datetime:
    anchor = _vacancy_publication_anchor(data, now=now)
    parsed_deadline = extract_vacancy_deadline(
        original_text,
        data.get("description"),
        data.get("deadline"),
        data.get("due_date"),
        data.get("expires_at") if not isinstance(data.get("expires_at"), datetime) else None,
        now=anchor,
    )
    if parsed_deadline is not None:
        return parsed_deadline
    return add_calendar_days(anchor, days=VACANCY_TTL_CALENDAR_DAYS)


def calendar_days_elapsed(start: datetime | None, end: datetime | None = None) -> int:
    start_dt = _ensure_aware_utc(start)
    end_dt = _ensure_aware_utc(end) or datetime.now(timezone.utc)
    if start_dt is None:
        return 0
    start_date = start_dt.astimezone(MSK).date()
    end_date = end_dt.astimezone(MSK).date()
    return max(0, (end_date - start_date).days)


def business_days_elapsed(start: datetime | None, end: datetime | None = None) -> int:
    """Compatibility wrapper around calendar-day elapsed count."""
    return calendar_days_elapsed(start, end)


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
    # TTL starts from the channel post time. DB insert/update time is only a last resort
    # for funnel/manual vacancies that were never published in a source channel.
    anchor = parse_datetime_value(published_at) or _ensure_aware_utc(created_at) or _ensure_aware_utc(updated_at) or current
    parsed_deadline = extract_vacancy_deadline(original_text, description, now=anchor)
    rule_expires_at = parsed_deadline if parsed_deadline is not None else add_calendar_days(anchor)
    if rule_expires_at <= current:
        reason = "expired:deadline" if parsed_deadline is not None else f"expired:older_than_{VACANCY_TTL_CALENDAR_DAYS}_calendar_days"
        return True, reason, rule_expires_at
    return False, "", rule_expires_at
