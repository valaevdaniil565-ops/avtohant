from __future__ import annotations

import json
import logging
import re
from typing import Any

from app.pipeline import preprocess_for_llm

log = logging.getLogger(__name__)

_ROLE_LIKE_NAME_RE = re.compile(
    r"(?i)\b("
    r"developer|engineer|designer|manager|architect|analyst|consultant|specialist|candidate|"
    r"разработчик|дизайнер|менеджер|архитектор|аналитик|специалист|кандидат|"
    r"frontend|backend|fullstack|qa|devops|python|java|react|flutter|android|ios|mobile|middle|senior|junior|lead"
    r")\b"
)


def safe_json_loads(model_text: str) -> dict[str, Any]:
    try:
        t = (model_text or "").strip()
        if t.startswith("```"):
            t = t.strip("`")
            t = t.replace("json", "", 1).strip()
        start = t.find("{")
        end = t.rfind("}")
        if start != -1 and end != -1 and end > start:
            t = t[start : end + 1]
        parsed = json.loads(t)
        return parsed if isinstance(parsed, dict) else {}
    except Exception:
        log.warning("safe_json_loads: failed to parse model response (len=%s)", len(model_text or ""))
        return {}


def truncate_text(value: Any, limit: int) -> str | None:
    if value is None:
        return None
    text_value = re.sub(r"\s+", " ", str(value)).strip()
    if not text_value:
        return None
    return text_value[:limit]


def looks_like_stack_blob(value: str) -> bool:
    candidate = (value or "").strip()
    if not candidate:
        return False
    if len(candidate) > 120:
        return True
    if re.search(r"(?i)\b(langs?|databases?|devops|stack|tools?|frameworks?)\s*:", candidate):
        return True
    if candidate.count(",") >= 5 or candidate.count("\n") >= 2:
        return True
    return False


def looks_like_urlish(value: str) -> bool:
    candidate = (value or "").strip().lower()
    return bool(candidate and ("http://" in candidate or "https://" in candidate or "docs.google.com/" in candidate or "t.me/" in candidate))


def real_url(value: Any) -> str | None:
    candidate = str(value or "").strip()
    return candidate if candidate.lower().startswith(("http://", "https://")) else None


def normalize_stack_token(value: str) -> str:
    s = (value or "").strip().lower()
    s = s.replace(".net", "dotnet").replace("c#", "csharp")
    s = re.sub(r"[^a-z0-9а-я]+", "", s)
    aliases = {
        "са": "systemanalyst",
        "ca": "systemanalyst",
        "системныйаналитик": "systemanalyst",
        "systemanalyst": "systemanalyst",
        "ба": "businessanalyst",
        "бизнесаналитик": "businessanalyst",
        "businessanalyst": "businessanalyst",
        "qaengineer": "qa",
    }
    return aliases.get(s, s)


def merge_stack_values(*values: Any) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for value in values:
        for item in sanitize_stack_values(value):
            key = normalize_stack_token(item)
            if not key or key in seen:
                continue
            seen.add(key)
            out.append(item)
    return out[:20]


def sanitize_stack_values(value: Any) -> list[str]:
    raw_values: list[str] = []
    if isinstance(value, list):
        raw_values = [str(v) for v in value if str(v).strip()]
    elif isinstance(value, str) and value.strip():
        raw_values = [value]

    out: list[str] = []
    seen: set[str] = set()
    for raw in raw_values:
        parts = re.split(r"[\n,;]|(?:\s{2,})", raw)
        for part in parts:
            cleaned = re.sub(r"(?i)^(langs?|databases?|devops|stack|tools?|frameworks?)\s*:\s*", "", part).strip()
            if not cleaned:
                continue
            if ":" in cleaned and len(cleaned) > 40:
                continue
            if len(cleaned) > 80:
                continue
            key = normalize_stack_token(cleaned)
            if not key or key in seen:
                continue
            seen.add(key)
            out.append(cleaned)
    return out[:20]


def coerce_entity_role(role: Any, *, stack: list[str], raw_unit_text: str, kind: str) -> str:
    candidate = str(role or "").strip()
    if candidate and not looks_like_stack_blob(candidate) and not looks_like_urlish(candidate):
        return truncate_text(candidate, 255) or "Unknown"

    pre = preprocess_for_llm(raw_unit_text, kind=kind)
    hinted = str((pre.hints.get("role") or "")).strip()
    if hinted and not looks_like_stack_blob(hinted) and not looks_like_urlish(hinted):
        return truncate_text(hinted, 255) or "Unknown"

    for token in stack:
        if re.search(r"(?i)\b(developer|engineer|analyst|designer|manager|architect|разработ|аналит|дизайн|менедж|архитект)\w*\b", token):
            return truncate_text(token, 255) or "Unknown"

    for token in stack:
        if not looks_like_urlish(token):
            return truncate_text(token, 255) or "Unknown"

    return "Unknown"


_VACANCY_ROLE_SPLIT_RE = re.compile(
    r"(?i)\s+(?:требования|обязанности|задачи|условия|описание|детальнее)\s*:"
)
_VACANCY_ROLE_OWNER_RE = re.compile(r"(?i)\s+(?:заказчик|клиент|компания)\s*[:\-–—]")
_VACANCY_ROLE_PREFIX_RE = re.compile(r"(?i)^(?:запрос\s+\d{4,8}|вакансия|ищем|нужен|нужна|требуется)\s*[:\-–—]?\s*")
_VACANCY_ROLE_MARKERS_RE = re.compile(
    r"(?i)\b("
    r"developer|engineer|architect|analyst|designer|manager|devops|qa|data|backend|frontend|fullstack|"
    r"разработ|инженер|архитект|аналит|дизайн|менедж|специалист|администратор|тестиров|руководител"
    r")"
)
_VACANCY_SKIP_LINE_RE = re.compile(
    r"(?i)^(?:клиент|заказчик|компания|ставка|рейт|бюджет|локац|город|формат|период|старт|"
    r"номер\s+потребн|при[её]м\s+заяв|пишите|контакт|требования|обязанности|задачи)\s*[:\-–—]"
)


def _clean_vacancy_role_value(value: Any) -> str:
    candidate = truncate_text(value, 255) or ""
    candidate = re.sub(r"^[=\~\-\—\•\*🟡🟢🔴⚪️\s]+", "", candidate).strip()
    candidate = _VACANCY_ROLE_PREFIX_RE.sub("", candidate).strip()
    candidate = _VACANCY_ROLE_SPLIT_RE.split(candidate, maxsplit=1)[0].strip()
    candidate = _VACANCY_ROLE_OWNER_RE.split(candidate, maxsplit=1)[0].strip()
    return candidate.strip(" \t\r\n-–—:;,.")


def _same_readable_value(left: Any, right: Any) -> bool:
    left_text = re.sub(r"\s+", " ", str(left or "")).strip().casefold()
    right_text = re.sub(r"\s+", " ", str(right or "")).strip().casefold()
    return bool(left_text and right_text and left_text == right_text)


def _vacancy_role_from_text(raw_unit_text: str, *, company: str | None = None, client: str | None = None) -> str | None:
    pre = preprocess_for_llm(raw_unit_text, kind="VACANCY")
    hinted = _clean_vacancy_role_value(pre.hints.get("role"))
    if hinted and not _same_readable_value(hinted, company) and not _same_readable_value(hinted, client):
        return hinted

    for line in (raw_unit_text or "").splitlines()[:14]:
        candidate = _clean_vacancy_role_value(line)
        if not candidate or looks_like_urlish(candidate) or _VACANCY_SKIP_LINE_RE.search(candidate):
            continue
        if _same_readable_value(candidate, company) or _same_readable_value(candidate, client):
            continue
        if _VACANCY_ROLE_MARKERS_RE.search(candidate) or any(token in candidate for token in ("/", "+")):
            return truncate_text(candidate, 255)
    return None


def coerce_vacancy_role(role: Any, *, stack: list[str], raw_unit_text: str, company: str | None = None, client: str | None = None) -> str:
    candidate = _clean_vacancy_role_value(coerce_entity_role(role, stack=stack, raw_unit_text=raw_unit_text, kind="VACANCY"))
    if (
        candidate
        and candidate != "Unknown"
        and not looks_like_stack_blob(candidate)
        and not looks_like_urlish(candidate)
        and not _same_readable_value(candidate, company)
        and not _same_readable_value(candidate, client)
    ):
        return truncate_text(candidate, 255) or "Unknown"

    fallback = _vacancy_role_from_text(raw_unit_text, company=company, client=client)
    if fallback:
        return fallback
    return "Unknown"


def coerce_person_name(fields: dict[str, Any], raw_unit_text: str, *, role: str | None = None) -> str | None:
    def _clean_name(value: Any) -> str | None:
        candidate = truncate_text(value, 120)
        if not candidate:
            return None
        if looks_like_urlish(candidate):
            return None
        if role and candidate.casefold() == str(role).strip().casefold():
            return None
        if any(ch.isdigit() for ch in candidate):
            return None
        if _ROLE_LIKE_NAME_RE.search(candidate):
            return None
        return candidate

    direct = _clean_name(fields.get("name"))
    if direct:
        return direct

    for line in (raw_unit_text or "").splitlines():
        if ":" not in line:
            continue
        key, value = line.split(":", 1)
        norm_key = re.sub(r"[^a-zа-яё0-9]+", " ", key.strip().lower()).strip()
        if any(token in norm_key for token in ("имя", "фио", "кандидат", "специалист", "name", "candidate", "specialist")):
            named = _clean_name(value)
            if named:
                return named

    for line in (raw_unit_text or "").splitlines()[:12]:
        candidate = line.strip()
        if not candidate or ":" in candidate or looks_like_urlish(candidate):
            continue
        if len(candidate.split()) > 4:
            continue
        if _ROLE_LIKE_NAME_RE.search(candidate):
            continue
        if re.match(r"^[A-ZА-ЯЁ][a-zа-яё]+(?:\s+[A-ZА-ЯЁ][a-zа-яё.]+){0,2}$", candidate):
            return candidate
    return None


def structured_rate(value: Any) -> int | None:
    return _normalize_money_number(str(value)) if value not in (None, "") else None


_RATE_CONTEXT_RE = re.compile(
    r"(?i)(ставк|рейт|rate|salary|зарплат|зп|бюджет|вилка|оплат|компенсац|"
    r"₽|руб|rub|р/ч|рч|\$|usd|€|eur|ндс|vat)"
)
_NON_RATE_CONTEXT_RE = re.compile(
    r"(?i)(номер\s+потребн|потребност[ьи]|при[её]м\s+заяв|заявок|дата|старт|"
    r"период|продолжительност|срок|месяц|мес\.?|год|года|лет)"
)


def _normalize_money_number(value: str) -> int | None:
    raw = str(value or "").strip()
    decimal_match = re.match(r"^(\d[\d\s]*)([.,])(\d{1,2})$", raw)
    if decimal_match:
        fraction = decimal_match.group(3)
        if set(fraction) == {"0"}:
            raw = decimal_match.group(1)
    digits = re.sub(r"[^\d]", "", raw)
    if not digits:
        return None
    try:
        return int(digits)
    except ValueError:
        return None


def _detect_currency(text_value: str, fallback: Any = None) -> str | None:
    low = str(text_value or "").lower()
    if "$" in text_value or "usd" in low or "доллар" in low:
        return "USD"
    if "€" in text_value or "eur" in low or "евро" in low:
        return "EUR"
    if "₽" in text_value or "руб" in low or "rub" in low or "р/ч" in low or "рч" in low:
        return "RUB"
    return truncate_text(fallback, 10)


def _rate_candidate_lines(raw_unit_text: str) -> list[str]:
    lines: list[str] = []
    for line in (raw_unit_text or "").splitlines():
        cleaned = re.sub(r"\s+", " ", line).strip()
        if not cleaned:
            continue
        has_rate_context = bool(_RATE_CONTEXT_RE.search(cleaned))
        has_money_symbol = bool(re.search(r"(?i)(₽|руб|rub|р/ч|рч|\$|usd|€|eur)", cleaned))
        if not has_rate_context:
            continue
        if _NON_RATE_CONTEXT_RE.search(cleaned) and not has_money_symbol:
            continue
        lines.append(cleaned)
    return lines


def _extract_grounded_rate(raw_unit_text: str, *, fallback_currency: Any = None) -> tuple[int | None, int | None, str | None]:
    haystack = "\n".join(_rate_candidate_lines(raw_unit_text))
    if not haystack:
        return None, None, _detect_currency(raw_unit_text, fallback_currency)

    currency = _detect_currency(haystack, fallback_currency)
    number_re = r"\d[\d\s]{1,12}(?:[.,]\d+)?"
    range_match = re.search(rf"({number_re})\s*(?:-|–|—|до)\s*({number_re})", haystack, flags=re.IGNORECASE)
    if range_match:
        left = _normalize_money_number(range_match.group(1))
        right = _normalize_money_number(range_match.group(2))
        if left and right and 100 <= left <= 10_000_000 and 100 <= right <= 10_000_000:
            return min(left, right), max(left, right), currency

    upto_match = re.search(rf"\bдо\s*({number_re})", haystack, flags=re.IGNORECASE)
    if upto_match:
        value = _normalize_money_number(upto_match.group(1))
        if value and 100 <= value <= 10_000_000:
            return None, value, currency

    from_match = re.search(rf"\bот\s*({number_re})", haystack, flags=re.IGNORECASE)
    if from_match:
        value = _normalize_money_number(from_match.group(1))
        if value and 100 <= value <= 10_000_000:
            return value, None, currency

    values = [_normalize_money_number(item) for item in re.findall(number_re, haystack)]
    values = [item for item in values if item and 100 <= item <= 10_000_000]
    if len(values) >= 2:
        return min(values[:2]), max(values[:2]), currency
    if len(values) == 1:
        return values[0], values[0], currency
    return None, None, currency


def coerce_vacancy_rate(fields: dict[str, Any], raw_unit_text: str) -> tuple[int | None, int | None, str | None]:
    rate_min, rate_max, currency = _extract_grounded_rate(raw_unit_text, fallback_currency=fields.get("currency"))
    if rate_min is not None or rate_max is not None:
        return rate_min, rate_max, currency
    return None, None, currency


_CLOSED_VACANCY_RE = re.compile(
    r"(?i)(\bclosed\b|\bfilled\b|\bon\s+hold\b|закрыт|стоп|неактуаль|архив|пропал[аио]?\s+потребност)"
)

_STRIKETHROUGH_RE = re.compile(r"(?is)(<s>|</s>|<strike>|</strike>|<del>|</del>|~~.+?~~)")
_VACANCY_SIGNAL_RE = re.compile(
    r"(?i)\b("
    r"vacancy|role|position|requirements?|responsibilities|budget|rate|salary|"
    r"developer|engineer|architect|analyst|designer|manager|devops|qa|backend|frontend|fullstack|"
    r"ваканс|роль|позици|требован|обязан|задач|ставк|бюджет|"
    r"разработ|инженер|архитект|аналит|дизайн|менедж|тестиров"
    r")\b"
)

_VACANCY_NOISE_RE = re.compile(
    "|".join(
        re.escape(marker)
        for marker in (
            "\u0430\u043a\u0442\u0443\u0430\u043b\u044c\u043d\u044b\u0435 \u0437\u0430\u043f\u0440\u043e\u0441\u044b",
            "\u043a\u043b\u044e\u0447\u0435\u0432\u044b\u043c \u0437\u0430\u043a\u0430\u0437\u0447\u0438\u043a\u0430\u043c",
            "\u043d\u0435 \u0441\u043c\u043e\u0442\u0440\u0438\u043c \u043f\u0435\u0440\u0435\u043a\u0443\u043f",
            "\u0441 \u043a\u0435\u043c \u0432\u044b \u043d\u0435 \u0440\u0430\u0431\u043e\u0442\u0430\u0435\u0442\u0435 \u043d\u0430\u043f\u0440\u044f\u043c\u0443\u044e",
            "\u0440\u0430\u0431\u043e\u0442\u0430\u0435\u0442\u0435 \u043d\u0430\u043f\u0440\u044f\u043c\u0443\u044e",
            "\u0432\u0438\u0434\u043e\u0441\u0438\u043a\u043e\u0432 \u043d\u0435\u0442",
            "\u0434\u0430\u0439\u0442\u0435 \u0440\u0435\u0430\u043a\u0446\u0438\u044e",
            "\u0437\u0430\u0431\u044b\u043b \u0441\u043f\u0440\u043e\u0441\u0438\u0442\u044c",
            "\u0438\u043b\u0438 \u0442\u0430\u043a \u043b\u0443\u0447\u0448\u0435",
            "\u0430 \u0432\u044b \u0432\u043e\u043e\u0431\u0449\u0435 \u0437\u0430\u043c\u0435\u0442\u0438\u043b\u0438",
        )
    ),
    re.IGNORECASE,
)
_VACANCY_NOISE_ROLES = {
    "",
    "-",
    "/",
    "\\",
    "s",
    "unknown",
    "\u2014",
    "\u043d\u0435\u0442 \u0438\u043d\u0444\u043e\u0440\u043c\u0430\u0446\u0438\u0438 \u0432 \u043f\u043e\u0441\u0442\u0435",
}


def coerce_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    text_value = str(value).strip().lower()
    if text_value in {"true", "1", "yes", "y", "да"}:
        return True
    if text_value in {"false", "0", "no", "n", "нет", ""}:
        return False
    return bool(value)


def detect_vacancy_closed(fields: dict[str, Any], raw_unit_text: str) -> tuple[bool, str | None]:
    haystack = "\n".join(
        str(value or "")
        for value in (
            raw_unit_text,
            fields.get("status"),
            fields.get("close_reason"),
            fields.get("description"),
        )
    )
    if _CLOSED_VACANCY_RE.search(haystack):
        return True, "stop_word"
    if _STRIKETHROUGH_RE.search(str(raw_unit_text or "")) and _VACANCY_SIGNAL_RE.search(haystack):
        return True, "invalid_vacancy:strikethrough"
    return False, None


def has_vacancy_signal(fields: dict[str, Any], raw_unit_text: str, *, role: str | None = None, stack: list[str] | None = None) -> bool:
    values = (
        raw_unit_text,
        fields.get("requirements_text"),
        fields.get("responsibilities_text"),
        fields.get("description"),
    )
    haystack = "\n".join(str(value or "") for value in values)
    return bool(_VACANCY_SIGNAL_RE.search(haystack))


def looks_like_vacancy_noise(fields: dict[str, Any], raw_unit_text: str, *, role: str | None = None) -> bool:
    role_value = re.sub(r"\s+", " ", str(role or fields.get("role") or "").strip().lower())
    if role_value in _VACANCY_NOISE_ROLES:
        return True
    haystack = "\n".join(
        str(value or "")
        for value in (
            raw_unit_text,
            fields.get("role"),
            fields.get("company"),
            fields.get("client"),
            fields.get("description"),
            fields.get("requirements_text"),
            fields.get("responsibilities_text"),
        )
    )
    return bool(_VACANCY_NOISE_RE.search(haystack))


def structured_description(fields: dict[str, Any], raw_unit_text: str) -> str:
    parts: list[str] = []
    for key in ("description", "requirements_text", "responsibilities_text", "english", "availability", "resume_url"):
        value = fields.get(key)
        if value:
            parts.append(str(value))
    parts.append(raw_unit_text.strip())
    return "\n".join(p for p in parts if p).strip()[:2000]


def build_structured_specialist_item(fields: dict[str, Any], raw_unit_text: str) -> dict[str, Any]:
    stack = sanitize_stack_values(fields.get("stack"))
    role = coerce_entity_role(fields.get("role"), stack=stack, raw_unit_text=raw_unit_text, kind="BENCH")
    stack = stack or ([role] if role != "Unknown" else [])
    description = structured_description(fields, raw_unit_text)
    availability = str(fields.get("availability") or "").lower()
    is_available = not bool(re.search(r"(?i)\b(not available|занят|недоступ|hired|off)\b", availability))
    return {
        "name": coerce_person_name(fields, raw_unit_text, role=role),
        "role": role,
        "stack": stack,
        "grade": truncate_text(fields.get("grade"), 50),
        "experience_years_min": None,
        "experience_years_max": None,
        "rate_min": structured_rate(fields.get("rate_min")),
        "rate_max": None,
        "currency": truncate_text(fields.get("currency"), 10),
        "rate_period": None,
        "rate_is_net": None,
        "location": truncate_text(fields.get("location"), 255),
        "work_format": truncate_text(fields.get("work_format"), 120),
        "timezone": None,
        "availability_weeks": 0 if availability in {"asap", "now", "сразу"} else None,
        "is_available": is_available,
        "contacts": [],
        "source_urls": [real_url(fields.get("resume_url"))] if real_url(fields.get("resume_url")) else [],
        "languages": [str(fields["english"])] if fields.get("english") else [],
        "relocation": None,
        "description": description or None,
    }


def build_structured_vacancy_item(fields: dict[str, Any], raw_unit_text: str) -> dict[str, Any]:
    pre = preprocess_for_llm(raw_unit_text, kind="VACANCY")
    stack = merge_stack_values(fields.get("stack"), pre.hints.get("stack"))
    company = truncate_text(fields.get("company"), 255)
    client = truncate_text(fields.get("client"), 255)
    role = coerce_vacancy_role(fields.get("role"), stack=stack, raw_unit_text=raw_unit_text, company=company, client=client)
    stack = stack or ([role] if role != "Unknown" else [])
    description = structured_description(fields, raw_unit_text)
    rate_min, rate_max, currency = coerce_vacancy_rate(fields, raw_unit_text)
    detected_closed, detected_close_reason = detect_vacancy_closed(fields, raw_unit_text)
    is_closed = coerce_bool(fields.get("is_closed")) or detected_closed
    close_reason = fields.get("close_reason") or detected_close_reason
    if looks_like_vacancy_noise(fields, raw_unit_text, role=role):
        is_closed = True
        close_reason = close_reason or "invalid_vacancy:noise"
    if not has_vacancy_signal(fields, raw_unit_text, role=role, stack=stack):
        is_closed = True
        close_reason = close_reason or "invalid_vacancy:no_vacancy_signal"
    return {
        "role": role,
        "stack": stack,
        "grade": truncate_text(fields.get("grade"), 50),
        "experience_years_min": None,
        "experience_years_max": None,
        "rate_min": rate_min,
        "rate_max": rate_max,
        "currency": currency,
        "rate_period": None,
        "rate_is_net": None,
        "company": company,
        "client": client,
        "location": truncate_text(fields.get("location"), 255),
        "work_format": truncate_text(fields.get("work_format"), 120),
        "timezone": None,
        "employment_type": truncate_text(fields.get("employment_type"), 120),
        "start_date": None,
        "duration_months": None,
        "responsibilities": [str(fields["responsibilities_text"])] if fields.get("responsibilities_text") else [],
        "requirements": [str(fields["requirements_text"])] if fields.get("requirements_text") else [],
        "nice_to_have": [],
        "benefits": [],
        "contacts": [],
        "source_urls": [],
        "is_closed": is_closed,
        "close_reason": close_reason,
        "description": description,
    }


def normalize_vacancy_item(item: dict[str, Any], raw_unit_text: str) -> dict[str, Any]:
    fields = dict(item or {})
    normalized = build_structured_vacancy_item(fields, raw_unit_text)
    for key, value in fields.items():
        if key not in normalized:
            normalized[key] = value
    for key in ("responsibilities", "requirements", "nice_to_have", "benefits", "contacts", "source_urls"):
        source_value = fields.get(key)
        if isinstance(source_value, list):
            normalized[key] = [str(item) for item in source_value if str(item or "").strip()]
    return normalized
