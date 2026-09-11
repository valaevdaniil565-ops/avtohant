# app/pipeline.py
from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass
from typing import Optional, List, Dict

<<<<<<< HEAD
=======
from app.services.grade_catalog import normalize_grade
from app.services.role_catalog import apply_dictionary_role, get_default_role_dictionary

>>>>>>> gitlab-backend/master
# --- public API -------------------------------------------------------------

@dataclass
class PreprocessResult:
    raw: str
    text: str
    contacts: List[str]
    urls: List[str]
    hints: Dict[str, object]  # role/grade/stack/kind guesses etc.


def preprocess_for_llm(text: str, kind: Optional[str] = None, max_chars: int = 7000) -> PreprocessResult:
    """
    kind: "VACANCY" | "BENCH" | None
    """
    raw = text or ""
    t = raw

    t = _normalize_unicode(t)
    t = _strip_forward_headers(t)
    t = _strip_markdown_noise(t)
    t = _normalize_bullets(t)
    t = _strip_emojis_soft(t)
    t = _collapse_whitespace(t)

    contacts = _extract_contacts(t)
    urls = _extract_urls(t)

    # --- IMPORTANT: do not "compress" batch messages (several benches/vacancies) ---
    is_batch = _looks_like_batch(t)

    # Если очень длинно — делаем rule-based "сжатие", НО только если это не пачка
    if (not is_batch) and len(t) > max_chars:
        t = _keep_relevant_blocks(t, max_lines=180)

    # Даже если не длинно — слегка “подчистим” и оставим важное, НО только если это не пачка
    if not is_batch:
        t2 = _keep_relevant_blocks(t, max_lines=220)
        # если вдруг получилось слишком коротко — оставим исходное нормализованное
        if len(t2) >= 250:
            t = t2

    hints = {
        "role": _guess_role(t),
        "grade": _guess_grade(t),
        "stack": _guess_stack(t),
        "contacts": contacts,
        "urls": urls,
        "kind": kind,
        "is_batch": is_batch,
    }
    return PreprocessResult(raw=raw, text=t, contacts=contacts, urls=urls, hints=hints)


<<<<<<< HEAD
def build_fallback_vacancy_item(pre: PreprocessResult) -> dict:
=======
_ROLEISH_HINT_RE = re.compile(
    r"(?i)developer|engineer|architect|analyst|designer|manager|devops|qa|"
    r"backend|frontend|fullstack|consultant|"
    r"разработ|инженер|архитект|аналит|дизайн|менедж|тестиров|консультант|специалист|"
    r"программист"
)


def _usable_role_hint(value: object) -> str | None:
    text = str(value or "").strip()
    if not text or text.casefold() in {"unknown", "none", "null"}:
        return None
    if len(text) > 90:
        return None
    if re.fullmatch(r"(?i)новый запрос!?", text):
        return None
    if not _ROLEISH_HINT_RE.search(text):
        return None
    return text


def build_fallback_vacancy_item(pre: PreprocessResult, *, role_entries=None) -> dict:
>>>>>>> gitlab-backend/master
    """
    Минимальная вакансия, если LLM вернул items=[] (и мы форсили VACANCY).
    Ничего не выдумываем: роль/grade/stack по эвристикам, description — кусок текста.
    """
<<<<<<< HEAD
    role = _extract_role(pre.text) or ((pre.hints.get("role") or "Unknown") if isinstance(pre.hints.get("role"), str) else "Unknown")
    grade = _extract_grade(pre.text) or (pre.hints.get("grade") if isinstance(pre.hints.get("grade"), str) else None)
    stack = _extract_stack(pre.text) or (pre.hints.get("stack") if isinstance(pre.hints.get("stack"), list) else [])
=======
    role_hint = _usable_role_hint(_extract_role(pre.text)) or _usable_role_hint(pre.hints.get("role"))
    grade = _extract_grade(pre.text) or (pre.hints.get("grade") if isinstance(pre.hints.get("grade"), str) else None)
    stack = _dedupe_stack([*_extract_stack(pre.text), *(pre.hints.get("stack") if isinstance(pre.hints.get("stack"), list) else [])])
    mapped_role = apply_dictionary_role(
        role_entries or get_default_role_dictionary(),
        role=role_hint,
        description=pre.text,
        stack=stack,
    )
    role = str(
        (mapped_role.get("role") if mapped_role.get("role_mapped") else None)
        or role_hint
        or "Unknown"
    )
>>>>>>> gitlab-backend/master
    rate_min, rate_max, currency = _extract_rate(pre.text)
    location = _extract_location(pre.text)
    work_format = _extract_work_format(pre.text)
    company = _extract_company(pre.text)
    return {
        "role": role,
        "stack": stack,
        "grade": grade,
        "experience_years_min": None,
        "experience_years_max": None,
        "rate_min": rate_min,
        "rate_max": rate_max,
        "currency": currency,
        "rate_period": None,
        "rate_is_net": None,
        "company": company,
        "client": company,
        "location": location,
        "work_format": work_format,
        "employment_type": None,
        "timezone": None,
        "start_date": None,
        "duration_months": None,
        "responsibilities": [],
        "requirements": [],
        "nice_to_have": [],
        "benefits": [],
        "contacts": pre.contacts,
        "source_urls": pre.urls,
        "is_closed": False,
        "close_reason": None,
        "description": (pre.text[:1500] if pre.text else "").strip(),
    }


<<<<<<< HEAD
def build_fallback_specialist_item(pre: PreprocessResult) -> dict:
    role = _extract_role(pre.text) or ((pre.hints.get("role") or "Unknown") if isinstance(pre.hints.get("role"), str) else "Unknown")
    grade = _extract_grade(pre.text) or (pre.hints.get("grade") if isinstance(pre.hints.get("grade"), str) else None)
    stack = _extract_stack(pre.text) or (pre.hints.get("stack") if isinstance(pre.hints.get("stack"), list) else [])
    rate_min, rate_max, currency = _extract_rate(pre.text)
    location = _extract_location(pre.text)
    work_format = _extract_work_format(pre.text)
    return {
=======
def build_fallback_specialist_item(pre: PreprocessResult, *, role_entries=None) -> dict:
    role = _extract_role(pre.text) or ((pre.hints.get("role") or "Unknown") if isinstance(pre.hints.get("role"), str) else "Unknown")
    grade = _extract_grade(pre.text) or (pre.hints.get("grade") if isinstance(pre.hints.get("grade"), str) else None)
    stack = _dedupe_stack([*_extract_stack(pre.text), *(pre.hints.get("stack") if isinstance(pre.hints.get("stack"), list) else [])])
    role = str(
        apply_dictionary_role(
            role_entries or get_default_role_dictionary(),
            role=role,
            description=pre.text,
            stack=stack,
        ).get("role")
        or "Unknown"
    )
    from app.use_cases.extraction import coerce_person_name

    rate_min, rate_max, currency = _extract_rate(pre.text)
    location = _extract_location(pre.text)
    work_format = _extract_work_format(pre.text)
    name = coerce_person_name({}, pre.text, role=role)
    return {
        "name": name,
>>>>>>> gitlab-backend/master
        "role": role,
        "stack": stack,
        "grade": grade,
        "experience_years_min": None,
        "experience_years_max": None,
        "rate_min": rate_min,
        "rate_max": rate_max,
        "currency": currency,
        "rate_period": None,
        "rate_is_net": None,
        "location": location,
        "work_format": work_format,
        "timezone": None,
        "availability_weeks": None,
        "is_available": True,
        "contacts": pre.contacts,
        "source_urls": pre.urls,
        "languages": [],
        "relocation": None,
        "description": (pre.text[:1000] if pre.text else "").strip() or None,
    }


# --- internals --------------------------------------------------------------

def _normalize_unicode(t: str) -> str:
    t = t.replace("\u00A0", " ")  # NBSP
    t = t.replace("\u200b", "")   # zero-width space
    return unicodedata.normalize("NFKC", t)


_FORWARD_HDR_RE = re.compile(r"^.{1,80},\s*\[[^\]]{6,60}\]\s*:\s*$", re.IGNORECASE)

def _strip_forward_headers(t: str) -> str:
    # убираем строки вида "Имя, [Feb 17, 2026 at 11:39 PM]:"
    lines = t.splitlines()
    out = []
    for ln in lines:
        if _FORWARD_HDR_RE.match(ln.strip()):
            continue
        out.append(ln)
    return "\n".join(out)


def _strip_markdown_noise(t: str) -> str:
    # зачёркивание / жирный / код / лишние символы форматирования
    t = t.replace("~~", "")
    t = t.replace("**", "")
    t = t.replace("__", "")
    t = t.replace("`", "")
    return t


_BULLET_PREFIX_RE = re.compile(r"^\s*([•●▪▫‣∙–—\-]+)\s+")

def _normalize_bullets(t: str) -> str:
    lines = t.splitlines()
    out = []
    for ln in lines:
        ln2 = ln
        m = _BULLET_PREFIX_RE.match(ln2)
        if m:
            ln2 = _BULLET_PREFIX_RE.sub("- ", ln2)
        # частый случай: "●текст" без пробела
        ln2 = re.sub(r"^\s*[•●▪▫]\s*", "- ", ln2)
        out.append(ln2)
    return "\n".join(out)


def _strip_emojis_soft(t: str) -> str:
    # мягкое удаление emoji/символов категории So/Sk, не трогаем буквы/цифры/пунктуацию
    out_chars = []
    for ch in t:
        cat = unicodedata.category(ch)
        # эмодзи обычно So, иногда Sk; но оставим валюты и базовую пунктуацию
<<<<<<< HEAD
        if cat in ("So", "Sk") and ch not in ("$", "€", "£", "₽"):
=======
        if cat in ("So", "Sk", "Mn") and ch not in ("$", "€", "£", "₽"):
            continue
        if ch == "\uFE0F":
>>>>>>> gitlab-backend/master
            continue
        out_chars.append(ch)
    return "".join(out_chars)


def _collapse_whitespace(t: str) -> str:
    # нормализуем пробелы/пустые строки
    t = re.sub(r"[ \t]+", " ", t)
    t = re.sub(r"\n{3,}", "\n\n", t)
    return t.strip()


def _extract_contacts(t: str) -> List[str]:
    contacts = set()

    for u in re.findall(r"@[A-Za-z0-9_]{4,64}", t):
        contacts.add(u)

    for em in re.findall(r"[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}", t):
        contacts.add(em)

    for ph in re.findall(r"(?:(?:\+7|7|8)\s*)?(?:\(?\d{3}\)?\s*)?\d{3}[\s\-]?\d{2}[\s\-]?\d{2}", t):
        # грубо, но для MVP ок
        p = re.sub(r"\s+", "", ph)
        if len(re.sub(r"\D", "", p)) >= 10:
            contacts.add(ph.strip())

    return sorted(contacts)


def _extract_urls(t: str) -> List[str]:
    urls = set()
    for u in re.findall(r"(https?://[^\s)]+)", t):
        urls.add(u.strip().rstrip(".,;"))
    for u in re.findall(r"\bt\.me/[^\s)]+", t):
        urls.add(("https://" + u.strip()).rstrip(".,;"))
    return sorted(urls)


def _strip_value_tail(value: str) -> str:
    value = re.split(r"\s{2,}|\s*[;|]\s*", value or "", maxsplit=1)[0]
    return value.strip(" \t\r\n-:;,.")


def _extract_labeled_value(t: str, labels: tuple[str, ...], *, max_len: int = 120) -> Optional[str]:
    label_re = "|".join(re.escape(label) for label in labels)
    pattern = re.compile(rf"(?im)^\s*(?:{label_re})\s*[:\-–—]\s*(.+)$")
    for match in pattern.finditer(t or ""):
        value = _strip_value_tail(match.group(1))
        if value:
            return value[:max_len].strip()
    inline = re.compile(rf"(?i)\b(?:{label_re})\s*[:\-–—]\s*([^\n\r;|]{{2,{max_len}}})")
    match = inline.search(t or "")
    if match:
        value = _strip_value_tail(match.group(1))
        if value:
            return value[:max_len].strip()
    return None


def _normalize_money_number(value: str) -> Optional[int]:
<<<<<<< HEAD
    digits = re.sub(r"[^\d]", "", value or "")
=======
    raw = str(value or "").strip()
    decimal_match = re.match(r"^(\d[\d\s]*)([.,])(\d{1,2})$", raw)
    if decimal_match:
        fraction = decimal_match.group(3)
        if set(fraction) == {"0"}:
            raw = decimal_match.group(1)
    digits = re.sub(r"[^\d]", "", raw)
>>>>>>> gitlab-backend/master
    if not digits:
        return None
    try:
        return int(digits)
    except ValueError:
        return None


<<<<<<< HEAD
=======
_RATE_CONTEXT_RE = re.compile(
    r"(?i)(ставк|рейт|rate|salary|зарплат|зп|бюджет|вилка|оплат|компенсац|"
    r"₽|руб|rub|р/ч|рч|\$|usd|€|eur|ндс|vat)"
)
_NON_RATE_CONTEXT_RE = re.compile(
    r"(?i)(номер\s+потребн|потребност[ьи]|при[её]м\s+заяв|заявок|дата|старт|"
    r"период|продолжительност|срок|месяц|мес\.?|год|года|лет)"
)


def _rate_candidate_text(text: str) -> str:
    lines = []
    for line in (text or "").splitlines():
        cleaned = line.strip()
        if not cleaned:
            continue
        low = cleaned.lower()
        has_rate_context = bool(_RATE_CONTEXT_RE.search(cleaned))
        has_money_symbol = bool(re.search(r"(?i)(₽|руб|rub|р/ч|рч|\$|usd|€|eur)", cleaned))
        if not has_rate_context:
            continue
        if _NON_RATE_CONTEXT_RE.search(low) and not has_money_symbol:
            continue
        lines.append(cleaned)
    return "\n".join(lines)


>>>>>>> gitlab-backend/master
def _extract_rate(t: str) -> tuple[Optional[int], Optional[int], Optional[str]]:
    text = t or ""
    currency = None
    low = text.lower()
    if "$" in text or "usd" in low or "доллар" in low:
        currency = "USD"
    elif "€" in text or "eur" in low or "евро" in low:
        currency = "EUR"
    elif "₽" in text or "руб" in low or "rub" in low:
        currency = "RUB"

    rate_line = _extract_labeled_value(
        text,
        ("ставка", "рейт", "rate", "salary", "зарплата", "зп", "бюджет", "вилка"),
        max_len=160,
    )
<<<<<<< HEAD
    haystack = rate_line or text
=======
    haystack = rate_line or _rate_candidate_text(text)
    if not haystack:
        return None, None, currency
>>>>>>> gitlab-backend/master
    number_re = r"\d[\d\s]{1,12}(?:[.,]\d+)?"

    range_match = re.search(rf"({number_re})\s*(?:-|–|—|до)\s*({number_re})", haystack, flags=re.IGNORECASE)
    if range_match:
        left = _normalize_money_number(range_match.group(1))
        right = _normalize_money_number(range_match.group(2))
        if left and right and 100 <= left <= 10_000_000 and 100 <= right <= 10_000_000:
            return min(left, right), max(left, right), currency or "RUB"

    upto_match = re.search(rf"\bдо\s*({number_re})", haystack, flags=re.IGNORECASE)
    if upto_match:
        value = _normalize_money_number(upto_match.group(1))
        if value and 100 <= value <= 10_000_000:
            return None, value, currency or "RUB"

    from_match = re.search(rf"\bот\s*({number_re})", haystack, flags=re.IGNORECASE)
    if from_match:
        value = _normalize_money_number(from_match.group(1))
        if value and 100 <= value <= 10_000_000:
            return value, None, currency or "RUB"

    if rate_line:
        values = [_normalize_money_number(item) for item in re.findall(number_re, rate_line)]
        values = [item for item in values if item and 100 <= item <= 10_000_000]
        if len(values) >= 2:
            return min(values[:2]), max(values[:2]), currency or "RUB"
        if len(values) == 1:
            return values[0], values[0], currency or "RUB"

    return None, None, currency


def _extract_role(t: str) -> Optional[str]:
    role = _extract_labeled_value(
        t,
        ("роль", "позиция", "должность", "вакансия", "специализация", "role", "position"),
        max_len=120,
    )
    if role and not re.search(r"(?i)^entity type hint", role):
<<<<<<< HEAD
        return role
=======
        return _clean_role_line(role)
>>>>>>> gitlab-backend/master
    return None


def _extract_grade(t: str) -> Optional[str]:
    grade = _extract_labeled_value(t, ("грейд", "уровень", "grade", "level"), max_len=60)
    return _normalize_grade(grade) if grade else None


def _extract_stack(t: str) -> List[str]:
    stack = _extract_labeled_value(
        t,
        ("стек", "технологии", "технология", "skills", "stack", "tech stack"),
        max_len=300,
    )
<<<<<<< HEAD
    if not stack:
        return []
    parts = re.split(r"[,;/|]+|\s+\+\s+", stack)
    out: List[str] = []
    seen: set[str] = set()
    for part in parts:
        item = part.strip(" \t\r\n-")
        if not item:
            continue
        key = item.casefold()
=======
    parts = re.split(r"[,;/|]+|\s+\+\s+", stack) if stack else []
    out: List[str] = []
    seen: set[str] = set()
    for part in [*parts, *_guess_stack(t)]:
        item = part.strip(" \t\r\n-")
        if not item:
            continue
        key = re.sub(r"[^a-z0-9а-я]+", "", item.casefold())
>>>>>>> gitlab-backend/master
        if key in seen:
            continue
        seen.add(key)
        out.append(item[:80])
    return out[:25]


<<<<<<< HEAD
=======
def _dedupe_stack(values: List[str]) -> List[str]:
    out: List[str] = []
    seen: set[str] = set()
    for value in values:
        item = str(value or "").strip()
        if not item:
            continue
        key = re.sub(r"[^a-z0-9а-я]+", "", item.casefold())
        if not key or key in seen:
            continue
        seen.add(key)
        out.append(item[:80])
    return out[:25]


>>>>>>> gitlab-backend/master
def _extract_location(t: str) -> Optional[str]:
    explicit = _extract_labeled_value(
        t,
        ("локация", "город", "location", "гео", "регион"),
        max_len=120,
    )
    if explicit:
        return explicit
    if re.search(r"(?i)\b(remote|удален|удалён|удаленно|удалённо|удал)\b", t or ""):
        return "Удаленно"
    return None


def _extract_work_format(t: str) -> Optional[str]:
    low = (t or "").lower()
    explicit = _extract_labeled_value(t, ("формат", "work format", "режим"), max_len=80)
    if explicit:
        return explicit
    if re.search(r"\b(remote|удален|удалён|удаленно|удалённо|удал)\b", low):
        return "remote"
    if "гибрид" in low or "hybrid" in low:
        return "hybrid"
    if "офис" in low or "office" in low:
        return "office"
    return None


def _extract_company(t: str) -> Optional[str]:
    return _extract_labeled_value(
        t,
        ("компания", "клиент", "заказчик", "проект", "company", "client"),
        max_len=120,
    )


def _looks_like_batch(t: str) -> bool:
    """
    Эвристика: сообщение похоже на "пачку" (несколько бенчей или несколько вакансий).
    Важно: для пачек НЕ делаем keep_relevant_blocks(), чтобы не ломать границы карточек.
    """
    low = (t or "").lower()
    if not low:
        return False

    # 1) много явных разделителей карточек
    # строки, начинающиеся с = или ~
    sep_lines = re.findall(r"(?m)^\s*[=~]\s*\S", t)
    if len(sep_lines) >= 2:
        return True

    # 2) повторы "якорей" (как минимум 2 вхождения ключевых заголовков)
    bench_hits = 0
    vac_hits = 0

    bench_hits += len(re.findall(r"(?i)\bуровень\b\s*[:\-]", t))
    bench_hits += len(re.findall(r"(?i)\bопыт\b\s*[:\-]", t))
    bench_hits += len(re.findall(r"(?i)\bстек\b\s*[:\-]", t))
    bench_hits += len(re.findall(r"(?i)\bлокац(?:ия|ион)\b\s*[:\-]", t))
    bench_hits += len(re.findall(r"(?i)\bготовност(?:ь|и)\b\s*[:\-]", t))
    bench_hits += len(re.findall(r"(?i)\b(рейт|ставка)\b\s*[:\-]", t))

    vac_hits += len(re.findall(r"(?i)\bтребован(?:ия|ий)\b\s*[:\-]", t))
    vac_hits += len(re.findall(r"(?i)\bобязанност(?:и|ей)\b\s*[:\-]", t))
    vac_hits += len(re.findall(r"(?i)\bуслов(?:ия|ий)\b\s*[:\-]", t))
    vac_hits += len(re.findall(r"(?i)\bзадач(?:и|)\b\s*[:\-]", t))

    if bench_hits >= 2 or vac_hits >= 2:
        return True

    # 3) fallback: несколько "уровень/опыт/требования" без двоеточия
    # (часто в реальных текстах)
    if low.count("уровень") >= 2 or low.count("опыт") >= 2 or low.count("требован") >= 2:
        return True

    return False


# “умное” сжатие: оставляем шапку + релевантные линии
_KEEP_KEYWORDS = (
    # вакансии/проекты
<<<<<<< HEAD
    "требован", "обязан", "задач", "ответствен", "услов", "ставк", "оплат", "срок", "дедлайн", "подач",
=======
    "требован", "обязан", "задач", "ответствен", "услов", "ставк", "оплат",     "срок", "дедлайн", "подач",
>>>>>>> gitlab-backend/master
    "локац", "формат", "удал", "remote", "гибрид", "офис", "заказчик", "клиент", "компан",
    "контакт", "рекрутер", "telegram", "tg", "присылать", "прислать",
    # анкеты/бенчи
    "уровень", "опыт", "стек", "готовн", "рейт", "кандид", "специал",
<<<<<<< HEAD
=======
    "имя", "фио", "грейд", "name", "grade", "level", "rate", "salary",
>>>>>>> gitlab-backend/master
    # инструменты
    "jira", "confluence", "atlassian", "bitbucket", "bamboo", "crowd",
    # налоги/платёжные
    "ндс", "vat", "net", "gross",
    # прочее
    "резюме", "cv",
)

def _keep_relevant_blocks(t: str, max_lines: int = 200) -> str:
    lines = [ln.strip() for ln in t.splitlines()]
    lines = [ln for ln in lines if ln]  # убираем пустые

    if not lines:
        return ""

    header = lines[:12]  # первые строки почти всегда важны

    def is_relevant(ln: str) -> bool:
        low = ln.lower()
        if "@" in ln or "t.me/" in low or "http" in low:
            return True
        if re.search(r"\b\d{2}\.\d{2}\.\d{4}\b", ln):  # даты
            return True
        if re.search(r"\b\d{3,6}\b", ln) and any(x in low for x in ("руб", "rub", "usd", "eur", "₽", "$", "€", "ндс", "vat", "day", "дней", "дня")):
            return True
        return any(k in low for k in _KEEP_KEYWORDS)

    body = []
    for ln in lines[12:]:
        if is_relevant(ln):
            body.append(ln)

    # Если “релевантных” очень мало — добавим чуть больше (буллеты после заголовков)
    if len(body) < 12:
        body = lines[12: min(len(lines), 80)]

    out = header + [""] + body
    out = out[:max_lines]
    return "\n".join(out).strip()


def _guess_role(t: str) -> Optional[str]:
    # берём первую “сильную” строку
    lines = [ln.strip() for ln in t.splitlines() if ln.strip()]
    if not lines:
        return None

    for ln in lines[:6]:
        first = ln.strip()
        if re.search(r"(?i)^entity type hint\s*:", first):
            continue

        # убрать лидирующие маркеры карточек: "= ", "~ ", "- ", "— ", "• ", "* "
        first = re.sub(r"^[=\~\-\—\•\*]+\s*", "", first)

<<<<<<< HEAD
        # частые префиксы вакансий
        first = re.sub(
            r"^(требуется|нужен|нужна|ищем|вакансия)\s*[:\-]?\s*",
            "",
            first,
            flags=re.IGNORECASE,
        )
=======
        first = _clean_role_line(first)
>>>>>>> gitlab-backend/master
        first = re.sub(r"(?i)\b(id|ид)\s*[:#]?\s*\d+\b", "", first).strip()
        first = re.split(
            r"(?i)\s+(?:ставка|рейт|rate|локация|формат|грейд|уровень|опыт|город)\s*[:\-–—]",
            first,
            maxsplit=1,
        )[0].strip()

        first = first[:120].strip()
<<<<<<< HEAD
        if len(first) >= 3:
=======
        if re.fullmatch(r"\d{2,8}", first):
            continue
        if re.fullmatch(r"(?i)(?:id|ид|запрос)\s*[№#:]?\s*\d+", first):
            continue
        if re.fullmatch(r"(?i)новый запрос!?", first):
            continue
        if re.search(r"(?i)^(добр(?:ый|ое)\b|коллеги\b|всем привет\b)", first):
            continue
        if len(first) >= 3 and _usable_role_hint(first):
>>>>>>> gitlab-backend/master
            return first

    # fallback: всё же вернем первую строку, если совсем не нашли
    first = re.sub(r"^[=\~\-\—\•\*]+\s*", "", lines[0]).strip()
    first = first[:120].strip()
    return first or None


<<<<<<< HEAD
=======
def _clean_role_line(value: str) -> str:
    first = str(value or "").strip()
    first = re.sub(r"^[=\~\-\—\•\*🟡🟢🔴⚪️\s]+", "", first)
    first = re.sub(
        r"^(требуется|нужен|нужна|ищем|вакансия)\s*[:\-]?\s*",
        "",
        first,
        flags=re.IGNORECASE,
    )
    first = re.sub(r"(?i)^запрос\s*[№#:]?\s*\d{2,8}\s*", "", first).strip()
    first = first.replace("\uFE0F", "")
    first = re.split(
        r"(?i)\s+(?:требования|обязанности|задачи|условия|описание)\s*:",
        first,
        maxsplit=1,
    )[0].strip()
    first = re.split(
        r"(?i)\s+(?:заказчик|клиент|компания)\s*[:\-–—]",
        first,
        maxsplit=1,
    )[0].strip()
    first = re.sub(r"\s+\d{3,5}$", "", first).strip()
    return first.strip(" \t\r\n-–—:;,.")


>>>>>>> gitlab-backend/master
def _guess_grade(t: str) -> Optional[str]:
    m = re.search(r"(уровень|грейд)\s*[:\-]\s*([A-Za-zА-Яа-я+/ ]{3,30})", t, flags=re.IGNORECASE)
    if m:
        g = m.group(2).strip()
        return _normalize_grade(g)

    # иногда пишут "Middle/Middle+"
<<<<<<< HEAD
    m2 = re.search(r"\b(Junior|Middle\+?|Senior|Lead|Architect)\b", t, flags=re.IGNORECASE)
=======
    m2 = re.search(r"(?<![A-Za-z])(Junior\+?|Middle[-+]?|Senior[-+]?|Lead)(?![A-Za-z])", t, flags=re.IGNORECASE)
>>>>>>> gitlab-backend/master
    if m2:
        return _normalize_grade(m2.group(1))
    return None


def _normalize_grade(g: str) -> Optional[str]:
<<<<<<< HEAD
    g = g.strip().lower().replace(" ", "")
    if "junior" in g:
        return "Junior"
    if "middle+" in g or "middleplus" in g:
        return "Middle+"
    if "middle" in g:
        return "Middle"
    if "senior" in g:
        return "Senior"
    if "lead" in g:
        return "Lead"
    if "architect" in g or "архит" in g:
        return "Architect"
    return None


_TECH_WORDS = (
    "jira", "confluence", "atlassian", "bitbucket", "bamboo", "crowd",
    "ms office", "excel", "powerpoint", "visio", "bpmn", "uml",
    "sql", "postgres", "api", "rest", "soap",
)

def _guess_stack(t: str) -> List[str]:
    low = t.lower()
    found = []
    for w in _TECH_WORDS:
        if w in low:
            # нормализуем вид
            norm = w.title() if w not in ("sql", "api", "rest", "soap") else w.upper()
            if w == "jira":
                norm = "Jira"
            if w == "confluence":
                norm = "Confluence"
            if w == "atlassian":
                norm = "Atlassian"
            if w == "ms office":
                norm = "MS Office"
            found.append(norm)
=======
    return normalize_grade(g)


_TECH_PATTERNS: tuple[tuple[str, str], ...] = (
    ("Java", r"\bjava\b(?!\s*script)"),
    ("JavaScript", r"\bjava\s*script\b|\bjavascript\b|\bjs\b"),
    ("TypeScript", r"\btype\s*script\b|\btypescript\b|\bts\b"),
    ("Python", r"\bpython\b|\bpy\b|питон"),
    ("Go", r"\bgo(?:lang)?\b"),
    ("Kotlin", r"\bkotlin\b"),
    ("Swift", r"\bswift\b"),
    ("PHP", r"\bphp\b"),
    ("C#", r"\bc#\b|\bcsharp\b"),
    (".NET", r"\.net\b|\bdotnet\b|\basp\.?net\b"),
    ("C++", r"\bc\+\+\b|\bcpp\b"),
    ("Spring", r"\bspring\b"),
    ("Spring Boot", r"\bspring\s*boot\b"),
    ("React", r"\breact(?:\.js)?\b"),
    ("Vue", r"\bvue(?:\.js)?\b"),
    ("Angular", r"\bangular(?:\.js)?\b"),
    ("Node.js", r"\bnode\.?\s*js\b"),
    ("SQL", r"\bsql\b"),
    ("PostgreSQL", r"\bpostgres(?:ql)?\b"),
    ("MySQL", r"\bmysql\b"),
    ("MSSQL", r"\bmssql\b|\bsql\s*server\b"),
    ("OracleDB", r"\boracle(?:db)?\b"),
    ("GreenPlum", r"\bgreen\s*plum\b|\bgreenplum\b"),
    ("ClickHouse", r"\bclick\s*house\b|\bclickhouse\b"),
    ("Redis", r"\bredis\b"),
    ("MongoDB", r"\bmongo(?:db)?\b"),
    ("Kafka", r"\bkafka\b"),
    ("RabbitMQ", r"\brabbit\s*mq\b|\brabbitmq\b"),
    ("Airflow", r"\bairflow\b"),
    ("Spark", r"\bspark\b|\bpyspark\b"),
    ("Hadoop", r"\bhadoop\b"),
    ("HDFS", r"\bhdfs\b"),
    ("S3", r"\bs3\b"),
    ("NLP", r"\bnlp\b"),
    ("LLM", r"\bllm\b|\bgpt\b"),
    ("Docker", r"\bdocker\b"),
    ("Kubernetes", r"\bkubernetes\b|\bk8s\b|\bkuber\b"),
    ("Terraform", r"\bterraform\b"),
    ("Ansible", r"\bansible\b"),
    ("Linux", r"\blinux\b"),
    ("Camunda", r"\bcamunda\b"),
    ("BPMN", r"\bbpmn\b"),
    ("UML", r"\buml\b"),
    ("ER", r"\ber[-\s]?диаграм|er[-\s]?diagram"),
    ("REST", r"\brest\b"),
    ("SOAP", r"\bsoap\b"),
    ("API", r"\bapi\b"),
    ("Jira", r"\bjira\b"),
    ("Confluence", r"\bconfluence\b"),
    ("Atlassian", r"\batlassian\b"),
    ("Bitbucket", r"\bbitbucket\b"),
    ("Bamboo", r"\bbamboo\b"),
    ("Figma", r"\bfigma\b"),
    ("Power BI", r"\bpower\s*bi\b|\bpowerbi\b"),
    ("MS Office", r"\bms\s*office\b"),
    ("Excel", r"\bexcel\b"),
    ("Visio", r"\bvisio\b"),
)

def _guess_stack(t: str) -> List[str]:
    found = []
    for label, pattern in _TECH_PATTERNS:
        if re.search(pattern, t or "", flags=re.IGNORECASE):
            found.append(label)
>>>>>>> gitlab-backend/master

    # уникализируем, сохраняем порядок
    uniq = []
    for x in found:
        if x not in uniq:
            uniq.append(x)
    return uniq[:25]
