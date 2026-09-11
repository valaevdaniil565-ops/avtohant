"""Правила видимости карточки специалиста.

Карточку без ссылки на резюме показывать в подборе нельзя: рекрутеру не с чем
идти к заказчику. Разовая зачистка базы тут не работает — апсерт специалиста
перезаписывает статус на каждом повторном импорте, поэтому правило должно
применяться при импорте.

Ссылка на саму таблицу-источник есть в тексте у каждой строки, поэтому за
резюме она не считается.
"""

import re
from typing import Any

_URL_RE = re.compile(r"https?://[^\s,;)\]]+")
_RESUME_FIELD_RE = re.compile(r"(?:Резюме|Ссылка на резюме|CV)\s*:\s*https?://", re.IGNORECASE)
_SOURCE_URL_RE = re.compile(r"External source URL:\s*(\S+)")

# Строка о юридическом лице: система налогообложения и услуги вместо человека.
_COMPANY_MARKER_RE = re.compile(r"УСН|Аутстаффинг|Аутсорсинг", re.IGNORECASE)
_PERSON_FIELD_RE = re.compile(r"(?:Грейд|Уровень|Ставка|Имя)\s*:", re.IGNORECASE)

NO_CV_REASON = "нет ссылки на резюме"
COMPANY_ROW_REASON = "строка о компании, а не о человеке"

# Заголовки секций таблиц вакансий/бенча, которые раньше попадали в ФИО.
_SECTION_HEADER_NAME_RE = re.compile(
    r"(?i)^\s*("
    r"описание(?:\s+(?:проекта|вакансии|задачи|роли))?|"
    r"требования(?:\s+к\s+(?:кандидату|специалисту))?|"
    r"обязанности|задачи|условия|компенсация|о\s+компании|"
    r"стек(?:\s+технологий)?|технологии|навыки|"
    r"формат(?:\s+работы)?|локация|грейд|ставка|"
    r"резюме|cv|контакты|комментарий|примечания|"
    r"external\s+source|entity\s+type\s+hint|row|"
    r"наш\s+бенч|own\s+bench|bench|бенч"
    r")\s*$"
)


def looks_like_garbage_person_name(value: Any) -> bool:
    """True for sheet section titles and non-person labels that must not become ФИО."""
    text = re.sub(r"\s+", " ", str(value or "").strip())
    if not text:
        return True
    if _SECTION_HEADER_NAME_RE.match(text):
        return True
    normalized = text.casefold().replace("ё", "е")
    if normalized.startswith(("описание ", "требования ", "обязанности ", "условия ")):
        return True
    return False


def _blob(description: Any, original_text: Any) -> str:
    return f"{description or ''}\n{original_text or ''}"


def has_cv_link(description: Any, original_text: Any = "") -> bool:
    text_blob = _blob(description, original_text)
    if _RESUME_FIELD_RE.search(text_blob):
        return True
    source_match = _SOURCE_URL_RE.search(text_blob)
    source_url = source_match.group(1) if source_match else ""
    return any(url != source_url for url in _URL_RE.findall(text_blob))


def is_company_row(description: Any, original_text: Any = "") -> bool:
    text_blob = _blob(description, original_text)
    return bool(_COMPANY_MARKER_RE.search(text_blob)) and not _PERSON_FIELD_RE.search(text_blob)


def specialist_hide_reason(description: Any, original_text: Any = "") -> str | None:
    """Почему карточку нельзя показывать в подборе, или None если можно."""
    if is_company_row(description, original_text):
        return COMPANY_ROW_REASON
    if not has_cv_link(description, original_text):
        return NO_CV_REASON
    return None


def resolve_specialist_status(status: Any, description: Any, original_text: Any = "") -> str:
    """Скрываем только активные карточки.

    Статус «hired» несёт факт о человеке и остаётся как есть: в доступном пуле
    его всё равно нет.
    """
    current = str(status or "").strip()
    if current != "active":
        return current
    if specialist_hide_reason(description, original_text):
        return "hidden"
    return current
