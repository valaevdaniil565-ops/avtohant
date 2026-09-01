from __future__ import annotations

import re

_SECTION_HEADER_NAME_RE = re.compile(
    r"(?i)^("
    r"описание\s+проекта|"
    r"описание\s+вакансии|"
    r"требования\s+(?:к\s+)?(?:кандидату|кандидата|специалисту)?|"
    r"требования|"
    r"обязанности|"
    r"основные\s+задачи|"
    r"условия|"
    r"стек(?:\s+технологий)?|"
    r"grade|грейд|уровень|"
    r"локация|location|город|"
    r"column\s*\d+|"
    r"row\s*\d+|"
    r"специалист|кандидат|"
    r"select\s+.+\s+from|"
    r"insert\s+into|"
    r"update\s+.+\s+set|"
    r"delete\s+from"
    r")\s*[:.\-–—]*\s*$"
)

_GARBAGE_NAME_MARKERS = (
    "описание проекта",
    "описание вакансии",
    "требования к кандидату",
    "требования кандидата",
    "требования:",
    "обязанности",
    "опыт работы",
    "основные задачи",
    "стек технологий",
    "column 1",
    "column 2",
    "нет информации",
    "external source kind",
    "entity type hint",
)


def looks_like_garbage_person_name(value: object) -> bool:
    text = str(value or "").strip()
    if not text or text in {"—", "-", "Unknown", "нет информации в посте"}:
        return True
    if _SECTION_HEADER_NAME_RE.match(text):
        return True
    lowered = text.lower()
    if any(marker in lowered for marker in _GARBAGE_NAME_MARKERS):
        return True
    if re.search(r"(?i)\b(select|insert|update|delete)\b.+\b(from|into|set)\b", text):
        return True
    if text.startswith(("http://", "https://", "www.")):
        return True
    if len(text.split()) > 5:
        return True
    return False


def clean_person_name(value: object) -> str | None:
    text = str(value or "").strip()
    if looks_like_garbage_person_name(text):
        return None
    return text[:120]
