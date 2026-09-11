from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

<<<<<<< HEAD
from app.services.app_settings import ROLE_DICTIONARY_KEY, get_setting, set_setting
=======
from sqlalchemy import text

from app.services.app_settings import ROLE_DICTIONARY_KEY, get_setting, set_setting
from app.services.grade_catalog import normalize_grade
>>>>>>> gitlab-backend/master

_ROLE_DICTIONARY_FILE = Path(__file__).with_name("role_dictionary.default.json")

_FALLBACK_ROLE_DICTIONARY: list[dict[str, Any]] = [
    {"id": "python", "label": "Python Developer", "aliases": ["python", "fastapi", "django", "flask", "aiohttp"]},
    {"id": "java", "label": "Java Developer", "aliases": ["java", "spring", "spring boot", "kotlin"]},
    {"id": "frontend", "label": "Frontend Developer", "aliases": ["frontend", "front-end", "react", "vue", "angular", "javascript", "typescript"]},
    {"id": "qa", "label": "QA Engineer", "aliases": ["qa", "quality assurance", "tester", "test automation", "manual qa", "sdet", "тестировщик", "авто qa"]},
    {"id": "devops", "label": "DevOps Engineer", "aliases": ["devops", "sre", "platform engineer", "kubernetes", "terraform", "argocd", "argo cd"]},
    {"id": "analyst", "label": "Analyst", "aliases": ["analyst", "business analyst", "system analyst", "data analyst", "аналитик", "системный аналитик", "бизнес-аналитик"]},
    {"id": "data", "label": "Data Engineer", "aliases": ["data engineer", "dwh", "etl", "bi engineer", "data platform"]},
<<<<<<< HEAD
    {"id": "data_science", "label": "Data Scientist", "aliases": ["data scientist", "ml engineer", "machine learning", "ml", "ai engineer"]},
=======
    {"id": "data_science", "label": "Data Scientist", "aliases": ["data scientist", "machine learning"]},
    {"id": "ai_engineer", "label": "AI Engineer", "aliases": ["ai engineer", "ai-инженер", "llm engineer", "ml engineer", "genai", "rag engineer"]},
>>>>>>> gitlab-backend/master
    {"id": "go", "label": "Go Developer", "aliases": ["golang", "go developer", " go "]},
    {"id": "php", "label": "PHP Developer", "aliases": ["php", "laravel", "symfony", "bitrix"]},
    {"id": "mobile", "label": "Mobile Developer", "aliases": ["android", "ios", "flutter", "react native", "swift", "mobile developer"]},
    {"id": "designer", "label": "Designer", "aliases": ["designer", "ux", "ui", "product designer", "дизайнер"]},
    {"id": "pm", "label": "Project / Product Manager", "aliases": ["product manager", "project manager", "delivery manager", "scrum master", "pm"]},
    {"id": "one_c", "label": "1C Developer", "aliases": ["1с", "1c developer", "1c", "разработчик 1с"]},
    {"id": "technical_writer", "label": "Technical Writer", "aliases": ["technical writer", "технический писатель"]},
]

<<<<<<< HEAD
=======
_ROLE_ALIAS_PATCHES: dict[str, tuple[str, ...]] = {
    "тестировщик qa ручное тестирование": (
        "Тестировщик (QA)",
        "тестировщик (QA)",
        "тестировщик QA",
        "тестировщик",
        "QA tester",
        "tester QA",
    ),
    "аналитик 1с": (
        "1C-аналитик",
        "1c-аналитик",
        "1C аналитик",
        "1c аналитик",
    ),
    "руководитель проектов": (
        "Руководитель проекта",
        "руководитель проекта",
        "руководитель IT проекта",
        "руководитель it проекта",
        "руководитель it-проекта",
        "руководитель ИТ проекта",
        "руководитель ИТ-проекта",
        "менеджер проектов",
        "менеджер проекта",
        "project manager",
        "project lead",
        "project coordinator",
        "pm",
        "рп",
    ),
}

>>>>>>> gitlab-backend/master

def _load_role_dictionary_file() -> list[dict[str, Any]]:
    if not _ROLE_DICTIONARY_FILE.is_file():
        return list(_FALLBACK_ROLE_DICTIONARY)
    try:
        parsed = json.loads(_ROLE_DICTIONARY_FILE.read_text(encoding="utf-8"))
    except Exception:
        return list(_FALLBACK_ROLE_DICTIONARY)
    if not isinstance(parsed, list):
        return list(_FALLBACK_ROLE_DICTIONARY)
    return parsed


<<<<<<< HEAD
def _normalize_text(value: Any) -> str:
    return re.sub(r"\s+", " ", str(value or "").strip().lower())
=======
# В таблицах технологии пишут кириллицей вперемешку с латиницей. Из-за «С#»
# с русской «С» словарь не узнавал роль у 42 специалистов прода.
_CYRILLIC_TO_LATIN = str.maketrans(
    {
        "а": "a",
        "в": "b",
        "е": "e",
        "к": "k",
        "м": "m",
        "н": "h",
        "о": "o",
        "р": "p",
        "с": "c",
        "т": "t",
        "у": "y",
        "х": "x",
    }
)
_LATIN_LETTER_RE = re.compile(r"[a-z]")
_CYRILLIC_LETTER_RE = re.compile(r"[а-яё]")
# «с#» и «с++» — это язык программирования. Цифра признаком не считается,
# иначе «1с» превратилось бы в «1c» и перестало быть платформой 1С.
_TECH_LETTER_SYMBOL_RE = re.compile(r"^[а-яё](?:#|\+\+)$")


def _latinize_mixed_token(token: str) -> str:
    mixed_scripts = _LATIN_LETTER_RE.search(token) and _CYRILLIC_LETTER_RE.search(token)
    if mixed_scripts or _TECH_LETTER_SYMBOL_RE.match(token):
        return token.translate(_CYRILLIC_TO_LATIN)
    return token


def _normalize_text(value: Any) -> str:
    text = str(value or "").strip().lower()
    text = re.sub(r"[-‐‑‒–—/|_,;:()\[\]{}<>]+", " ", text)
    text = re.sub(r"\s+", " ", text)
    return " ".join(_latinize_mixed_token(token) for token in text.split())
>>>>>>> gitlab-backend/master


def _prepare_entries(raw_entries: list[dict[str, Any]]) -> list[dict[str, Any]]:
    prepared: list[dict[str, Any]] = []
    for index, entry in enumerate(raw_entries):
        if not isinstance(entry, dict):
            continue
        label = str(entry.get("label") or "").strip()
        if not label:
            continue
        role_id = str(entry.get("id") or f"role_{index + 1}").strip()
        aliases = []
        for alias in entry.get("aliases") or []:
            alias_text = str(alias or "").strip()
            if alias_text:
                aliases.append(alias_text)
        if label not in aliases:
            aliases.append(label)
<<<<<<< HEAD
        prepared.append({"id": role_id, "label": label, "aliases": aliases})
    return prepared


=======
        for alias in _ROLE_ALIAS_PATCHES.get(_normalize_text(label), ()):
            if _normalize_text(alias) not in {_normalize_text(existing) for existing in aliases}:
                aliases.append(alias)
        prepared_entry = dict(entry)
        prepared_entry.update(
            {
                "id": role_id,
                "label": label,
                "aliases": aliases,
                "specialty_number": _specialty_number_from_entry(entry, index),
            }
        )
        prepared.append(prepared_entry)
    return prepared


def _specialty_number_from_entry(entry: dict[str, Any], index: int | None = None) -> int | None:
    raw_number = entry.get("specialty_number") or entry.get("number")
    if raw_number is not None:
        try:
            number = int(raw_number)
            return number if number > 0 else None
        except (TypeError, ValueError):
            pass

    role_id = str(entry.get("id") or "").strip()
    match = re.search(r"(\d+)$", role_id)
    if match:
        try:
            number = int(match.group(1))
            return number if number > 0 else None
        except ValueError:
            pass

    return index + 1 if index is not None else None


>>>>>>> gitlab-backend/master
def get_default_role_dictionary() -> list[dict[str, Any]]:
    return _prepare_entries(_load_role_dictionary_file())


<<<<<<< HEAD
def load_role_dictionary(engine) -> list[dict[str, Any]]:
    raw = str(get_setting(engine, ROLE_DICTIONARY_KEY) or "").strip()
    if not raw:
        return get_default_role_dictionary()
    try:
        parsed = json.loads(raw)
    except Exception:
        return get_default_role_dictionary()
    if not isinstance(parsed, list):
        return get_default_role_dictionary()
    prepared = _prepare_entries(parsed)
    return prepared or get_default_role_dictionary()
=======
def _merge_role_dictionaries(default_entries: list[dict[str, Any]], custom_entries: list[dict[str, Any]]) -> list[dict[str, Any]]:
    merged: list[dict[str, Any]] = []
    positions: dict[str, int] = {}

    def key_for(entry: dict[str, Any]) -> str:
        role_id = str(entry.get("id") or "").strip()
        if role_id:
            return f"id:{role_id.lower()}"
        return f"label:{_normalize_text(entry.get('label'))}"

    def add_entries(entries: list[dict[str, Any]]) -> None:
        for entry in entries:
            key = key_for(entry)
            aliases = [str(alias or "").strip() for alias in (entry.get("aliases") or []) if str(alias or "").strip()]
            label = str(entry.get("label") or "").strip()
            if label and label not in aliases:
                aliases.append(label)

            if key in positions:
                target = merged[positions[key]]
                if label:
                    target["label"] = label
                for field in (
                    "group",
                    "grades",
                    "junior_rate",
                    "middle_rate",
                    "senior_rate",
                    "lead_rate",
                    "frequency",
                    "priority",
                    "source",
                    "comment",
                    "specialty_number",
                ):
                    if entry.get(field) not in (None, "", []):
                        target[field] = entry.get(field)
                seen = {_normalize_text(alias) for alias in target.get("aliases") or []}
                for alias in aliases:
                    normalized_alias = _normalize_text(alias)
                    if normalized_alias and normalized_alias not in seen:
                        target.setdefault("aliases", []).append(alias)
                        seen.add(normalized_alias)
                continue

            positions[key] = len(merged)
            merged.append(
                {
                    **entry,
                    "id": str(entry.get("id") or f"role_{len(merged) + 1}").strip(),
                    "label": label,
                    "aliases": aliases,
                    "specialty_number": _specialty_number_from_entry(entry, len(merged)),
                }
            )

    add_entries(default_entries)
    add_entries(custom_entries)
    return merged


def load_role_dictionary(engine) -> list[dict[str, Any]]:
    defaults = get_default_role_dictionary()
    raw = str(get_setting(engine, ROLE_DICTIONARY_KEY) or "").strip()
    if not raw:
        return defaults
    try:
        parsed = json.loads(raw)
    except Exception:
        return defaults
    if not isinstance(parsed, list):
        return defaults
    prepared = _prepare_entries(parsed)
    return prepared or defaults
>>>>>>> gitlab-backend/master


def save_role_dictionary(engine, entries: list[dict[str, Any]]) -> list[dict[str, Any]]:
    prepared = _prepare_entries(entries)
    set_setting(engine, ROLE_DICTIONARY_KEY, json.dumps(prepared, ensure_ascii=False))
<<<<<<< HEAD
    return prepared


def map_role(entries: list[dict[str, Any]], *, role: Any = None, description: Any = None, stack: Any = None) -> dict[str, Any]:
    normalized_role = _normalize_text(role)
    stack_items = [str(item or "").strip() for item in (stack or []) if str(item or "").strip()]
    combined_source = " ".join(
        part for part in [
            str(role or "").strip(),
=======
    return prepared or get_default_role_dictionary()


def format_role_dictionary_for_prompt(entries: list[dict[str, Any]] | None = None) -> str:
    catalog = _prepare_entries(entries or get_default_role_dictionary())
    lines: list[str] = [
        "СТРОГИЙ СПРАВОЧНИК РОЛЕЙ:",
        "Поле role заполняй ТОЛЬКО каноническим названием из списка ниже.",
        "Сначала определи должность по заголовку и фразам «ищем/нужен/требуется».",
        "Не выбирай роль по технологиям из блока требований, если должность уже названа.",
        "Не копируй формулировку из исходного текста и не выдумывай новые роли.",
        "Если ни одна запись справочника не подходит — role=null.",
        "Допустимые роли:",
    ]
    for entry in catalog:
        label = str(entry.get("label") or "").strip()
        if not label:
            continue
        aliases = [
            str(alias).strip()
            for alias in (entry.get("aliases") or [])
            if str(alias).strip() and _normalize_text(alias) != _normalize_text(label)
        ][:8]
        suffix = f" (также: {', '.join(aliases)})" if aliases else ""
        lines.append(f"- {label}{suffix}")
    return "\n".join(lines)


UNKNOWN_ROLE_LABEL = "Unknown"
UNMAPPED_SPECIALIST_ROLE_LABEL = "Роль не определена"

_SHORT_ROLE_ALLOWLIST = {
    "qa",
    "aqa",
    "pm",
    "po",
    "ba",
    "sa",
    "ca",
    "са",
    "1c",
    "1с",
    "hr",
    "ui",
    "ux",
    "ml",
    "sre",
}

_DURATION_ROLE_RE = re.compile(
    r"(?i)^\d+(?:[.,]\d+)?\s*(?:лет|года|год|мес(?:яц(?:а|ев)?)?|years?|yrs?|months?)$"
)


def apply_dictionary_role(
    entries: list[dict[str, Any]] | None,
    *,
    role: Any = None,
    description: Any = None,
    stack: Any = None,
) -> dict[str, Any]:
    mapped = map_role(entries or get_default_role_dictionary(), role=role, description=description, stack=stack)
    canonical = str(mapped.get("canonical_role") or "").strip()
    if mapped.get("role_mapped") and canonical:
        return {**mapped, "role": canonical, "canonical_role": canonical}
    return {
        "role": UNKNOWN_ROLE_LABEL,
        "canonical_role": None,
        "role_alias": None,
        "role_dictionary_id": None,
        "role_mapped": False,
        "specialty_number": None,
    }


def _rate_key_for_grade(grade: Any) -> str | None:
    normalized = normalize_grade(grade)
    if not normalized:
        return None
    if normalized.startswith("Junior"):
        return "junior_rate"
    if normalized.startswith("Middle"):
        return "middle_rate"
    if normalized.startswith("Senior"):
        return "senior_rate"
    if normalized == "Lead":
        return "lead_rate"
    return None


def default_rate_for_role_mapping(entries: list[dict[str, Any]], role_mapping: dict[str, Any], grade: Any = None) -> int | None:
    role_id = str((role_mapping or {}).get("role_dictionary_id") or "").strip()
    canonical_role = _normalize_text((role_mapping or {}).get("canonical_role"))
    rate_key = _rate_key_for_grade(grade)
    if not rate_key:
        return None

    for entry in entries or []:
        entry_id = str(entry.get("id") or "").strip()
        entry_label = _normalize_text(entry.get("label"))
        if role_id and entry_id != role_id:
            continue
        if not role_id and canonical_role and entry_label != canonical_role:
            continue
        raw_rate = entry.get(rate_key)
        if raw_rate is None and rate_key == "lead_rate":
            raw_rate = entry.get("senior_rate")
        try:
            rate = int(float(str(raw_rate).replace(" ", "").replace(",", ".")))
        except (TypeError, ValueError):
            return None
        return rate if rate > 0 else None
    return None


def ensure_specialty_catalog(engine, entries: list[dict[str, Any]]) -> None:
    if engine is None:
        return
    prepared = _prepare_entries(entries or [])
    if not prepared:
        return

    with engine.begin() as conn:
        conn.execute(
            text(
                """
                CREATE TABLE IF NOT EXISTS specialty_catalog (
                  specialty_number INTEGER PRIMARY KEY,
                  role_dictionary_id TEXT,
                  label TEXT NOT NULL,
                  aliases JSONB NOT NULL DEFAULT '[]'::jsonb,
                  grade_rates JSONB NOT NULL DEFAULT '{}'::jsonb,
                  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
                """
            )
        )
        conn.execute(text("ALTER TABLE specialty_catalog ADD COLUMN IF NOT EXISTS role_dictionary_id TEXT"))
        conn.execute(text("ALTER TABLE specialty_catalog ADD COLUMN IF NOT EXISTS aliases JSONB NOT NULL DEFAULT '[]'::jsonb"))
        conn.execute(text("ALTER TABLE specialty_catalog ADD COLUMN IF NOT EXISTS grade_rates JSONB NOT NULL DEFAULT '{}'::jsonb"))
        conn.execute(text("ALTER TABLE specialty_catalog ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()"))
        for index, entry in enumerate(prepared):
            number = _specialty_number_from_entry(entry, index)
            if not number:
                continue
            grade_rates = {
                key: entry.get(key)
                for key in ("junior_rate", "middle_rate", "senior_rate", "lead_rate")
                if entry.get(key) not in (None, "")
            }
            conn.execute(
                text(
                    """
                    INSERT INTO specialty_catalog(
                      specialty_number, role_dictionary_id, label, aliases, grade_rates, updated_at
                    )
                    VALUES (:number, :role_id, :label, CAST(:aliases AS jsonb), CAST(:grade_rates AS jsonb), NOW())
                    ON CONFLICT (specialty_number) DO UPDATE
                      SET role_dictionary_id = EXCLUDED.role_dictionary_id,
                          label = EXCLUDED.label,
                          aliases = EXCLUDED.aliases,
                          grade_rates = EXCLUDED.grade_rates,
                          updated_at = NOW()
                    """
                ),
                {
                    "number": number,
                    "role_id": str(entry.get("id") or "").strip() or None,
                    "label": str(entry.get("label") or "").strip(),
                    "aliases": json.dumps(entry.get("aliases") or [], ensure_ascii=False),
                    "grade_rates": json.dumps(grade_rates, ensure_ascii=False),
                },
            )


_UNKNOWN_ROLE_VALUES = {
    "",
    "-",
    "unknown",
    "none",
    "null",
    "нет информации в посте",
    "не указано",
}

_WEAK_ROLE_ALIASES = {
    "api",
    "backend",
    "bpmn",
    "business",
    "confluence",
    "css",
    "developer",
    "django",
    "docker",
    "engineer",
    "fastapi",
    "figma",
    "flask",
    "frontend",
    "git",
    "hibernate",
    "html",
    "java",
    "javascript",
    "jira",
    "kafka",
    "kotlin",
    "manual",
    "microservices",
    "postgres",
    "postgresql",
    "processes",
    "pytest",
    "python",
    "qa",
    "react",
    "requirements",
    "selenium",
    "spring",
    "spring boot",
    "sql",
    "tester",
    "typescript",
    "ui",
    "uml",
    "ux",
    "vue",
    "автотесты",
    "интеграции",
    "микросервисы",
    "процессы",
    "ручное тестирование",
    "требования",
}

_DISAMBIGUATION_IGNORED_TERMS = {
    "candidate",
    "developer",
    "engineer",
    "specialist",
    "tester",
    "разработчик",
    "инженер",
    "кандидат",
    "специалист",
    "тестировщик",
}

_STRONG_ROLE_HINT_RE = re.compile(
    r"(?i)\b("
    r"developer|engineer|architect|analyst|designer|manager|devops|sre|sdet|qa|aqa|"
    r"разработчик|инженер|архитектор|аналитик|дизайнер|менеджер|тестировщик|автотестировщик|администратор|писатель"
    r")\b"
)

# Короткие названия технологий, однозначно указывающие на роль: «Developer Backend C#»
# не должен остаться без роли только потому, что алиас короче четырёх символов.
_DISTINCTIVE_TECH_ALIASES = {"c#", ".net", "asp.net", "dotnet"}


_CYRILLIC_RE = re.compile(r"[а-яё]")

# Longest first: "разработчика" -> "разработчик", "системного" -> "системн".
_RU_TOKEN_ENDINGS = (
    "ами",
    "ями",
    "ого",
    "его",
    "ому",
    "ему",
    "ыми",
    "ими",
    "ов",
    "ев",
    "ей",
    "ий",
    "ый",
    "ой",
    "ая",
    "яя",
    "ое",
    "ее",
    "ам",
    "ям",
    "ах",
    "ях",
    "ом",
    "ем",
    "ым",
    "им",
    "а",
    "е",
    "и",
    "о",
    "у",
    "ы",
    "ю",
    "я",
)


def _stem_ru_token(token: str) -> str:
    if len(token) < 6 or not _CYRILLIC_RE.search(token):
        return token
    for ending in _RU_TOKEN_ENDINGS:
        if token.endswith(ending) and len(token) - len(ending) >= 4:
            return token[: -len(ending)]
    return token


def _stem_normalized_text(normalized: str) -> str:
    """Приводим падежи к одной форме: «ищем системного аналитика» ~ «системный аналитик»."""
    if not normalized:
        return ""
    return " ".join(_stem_ru_token(token) for token in normalized.split())


# Слово-профессия на русском и английском — это одно слово: «ML-инженер» должен
# находить алиас «ML Engineer», а «1С-разработчик» — алиас «разработчик 1С».
_ROLE_WORD_SYNONYMS = {
    "developer": "dev",
    "dev": "dev",
    "разработчик": "dev",
    "разработка": "dev",
    "программист": "dev",
    "engineer": "eng",
    "инженер": "eng",
    "analyst": "analyst",
    "аналитик": "analyst",
    "manager": "manager",
    "менеджер": "manager",
    "architect": "architect",
    "архитектор": "architect",
    "designer": "designer",
    "дизайнер": "designer",
    "tester": "qa",
    "тестировщик": "qa",
    "administrator": "admin",
    "администратор": "admin",
    "consultant": "consultant",
    "консультант": "consultant",
    "specialist": "specialist",
    "специалист": "specialist",
}

# Эти слова роль не сужают, поэтому «Frontend разработчик» и «Frontend» должны
# попадать в одну запись словаря.
_ROLE_FILLER_TOKENS = frozenset({"dev", "eng", "specialist"})

_JS_SUFFIX_RE = re.compile(r"^([a-z][a-z0-9+]*)\.js$")


def _role_token_key(token: str) -> str:
    js_match = _JS_SUFFIX_RE.match(token)
    if js_match:
        token = js_match.group(1)
    if token in _ROLE_WORD_SYNONYMS:
        return _ROLE_WORD_SYNONYMS[token]
    stemmed = _stem_ru_token(token)
    return _ROLE_WORD_SYNONYMS.get(stemmed, stemmed)


# Грейд роль не определяет: «Senior Архитектор» и «Архитектор» — одна запись словаря.
# Однобуквенные s/m/j — сокращения грейда из заголовков вроде «Data Engineer S»;
# «c» в этот список не входит, это язык программирования.
_GRADE_NOISE_TOKENS = frozenset(
    {
        "junior",
        "middle",
        "senior",
        "principal",
        "intern",
        "trainee",
        "джуниор",
        "джун",
        "мидл",
        "синьор",
        "сеньор",
        "стажер",
        "стажёр",
        "s",
        "m",
        "j",
    }
)


# Предлог роль не меняет: «Разработчик для Android» — это «Android Developer».
_ROLE_STOPWORD_TOKENS = frozenset({"в", "во", "для", "от", "на", "по", "с", "со", "и", "the", "of", "for"})

# Слой разработки. В таблицах бенча роль пишут как «технология + слой»
# («Python Backend», «React.js Frontend»), а слово «разработчик» опускают.
_ROLE_LAYER_TOKENS = frozenset(
    {
        "backend",
        "back",
        "frontend",
        "front",
        "fullstack",
        "бэкенд",
        "бекенд",
        "фронтенд",
        "фронт",
        "фулстак",
        "фуллстак",
    }
)

# Уточнение вида «(общий)» технологией не является: после отбрасывания слоя
# «Backend-разработчик (общий)» не должен сжиматься до одного слова «общий».
_ROLE_QUALIFIER_TOKENS = frozenset({"общий", "общая", "общее", "general", "generic"})


def _role_token_set(normalized: str) -> frozenset[str]:
    return frozenset(
        _role_token_key(token)
        for token in normalized.split()
        if token and token not in _GRADE_NOISE_TOKENS and token not in _ROLE_STOPWORD_TOKENS
    )


def _significant_token_set(normalized: str) -> frozenset[str]:
    significant = frozenset(
        token for token in _role_token_set(normalized) if token not in _ROLE_FILLER_TOKENS
    )
    # Слой уточняет технологию, но сам профессию не называет: «Python Backend» —
    # это питонист. Отбрасываем слой только если рядом осталась технология:
    # иначе «Frontend» перестал бы быть ролью, а «Backend-разработчик (общий)»
    # сократился бы до «общий» и совпал бы с фронтендовым тёзкой.
    technology = significant - _ROLE_LAYER_TOKENS - _ROLE_QUALIFIER_TOKENS
    if not technology:
        return significant
    return frozenset(token for token in significant if token not in _ROLE_LAYER_TOKENS)


def _role_tokens_match(alias_normalized: str, role_normalized: str) -> bool:
    """Сравниваем роль и алиас как набор слов: порядок и язык слова-профессии не важны."""
    if not alias_normalized or not role_normalized:
        return False
    if not _significant_token_set(role_normalized):
        # «разработчик» или «специалист» сами по себе роль не называют.
        return False
    alias_tokens = _role_token_set(alias_normalized)
    role_tokens = _role_token_set(role_normalized)
    if alias_tokens and alias_tokens == role_tokens:
        return True
    alias_significant = _significant_token_set(alias_normalized)
    if not alias_significant:
        return False
    return alias_significant == _significant_token_set(role_normalized)


def _entry_alias_vocabulary(entry: dict[str, Any]) -> frozenset[str]:
    """Все значимые слова алиасов записи словаря."""
    vocabulary: set[str] = set()
    for alias in entry.get("aliases") or []:
        vocabulary |= _significant_token_set(_normalize_text(alias))
    return frozenset(vocabulary)


_TECH_LIST_ANCHOR_TOKENS = frozenset(
    {
        "python",
        "java",
        "javascript",
        "typescript",
        "php",
        "golang",
        "go",
        "csharp",
        "c#",
        "cpp",
        "c++",
        "ruby",
        "scala",
        "kotlin",
        "swift",
        "rust",
        "django",
        "fastapi",
        "flask",
        "spring",
        "hibernate",
        "laravel",
        "react",
        "vue",
        "angular",
        "flutter",
        "node",
        "nodejs",
        "nest",
        "bitrix",
        "1c",
        "1с",
        "llm",
        "rag",
        "langchain",
        "pytorch",
        "tensorflow",
        "huggingface",
        "langgraph",
        "openai",
    }
)


def _match_technology_list(entries: list[dict[str, Any]], role_normalized: str) -> dict[str, Any] | None:
    """Роль-перечисление вида «Python, Django Backend» называет одну запись словаря.

    В таблицах бенча роль пишут списком технологий, поэтому точного совпадения
    по алиасу нет. Одиночное слово здесь не рассматриваем: по одному имени
    технологии словарь намеренно не ищет, иначе «python» из описания подменял бы
    роль. Общий инфрак стек без языка (kafka/postgres) не должен становиться Java.
    Если технологии тянут в разные записи, роль остаётся нераспознанной.
    """
    tokens = _significant_token_set(role_normalized)
    if len(tokens) < 2:
        return None
    if not (tokens & _TECH_LIST_ANCHOR_TOKENS):
        return None
    matches = [entry for entry in entries if tokens <= _entry_alias_vocabulary(entry)]
    if len(matches) == 1:
        return matches[0]
    return None


def _match_layer_entry(entries: list[dict[str, Any]], role_normalized: str) -> dict[str, Any] | None:
    """«Angular, React.js Frontend» перечисляет технологии из разных записей словаря.

    Одну из них выбрать нельзя, зато роль прямо называет слой — значит это общая
    роль слоя. Требуем, чтобы все перечисленные технологии были словарю знакомы:
    иначе под правило попал бы любой текст со словом «backend».
    """
    layers = _role_token_set(role_normalized) & _ROLE_LAYER_TOKENS
    if len(layers) != 1:
        return None
    technologies = _significant_token_set(role_normalized)
    if len(technologies) < 2:
        return None
    vocabularies = [_entry_alias_vocabulary(entry) for entry in entries]
    if not all(any(token in vocabulary for vocabulary in vocabularies) for token in technologies):
        return None

    layer = next(iter(layers))
    for entry in entries:
        for alias in entry.get("aliases") or []:
            if _normalize_text(alias) == layer:
                return entry
    return None


def _is_unknown_role(value: Any) -> bool:
    return _normalize_text(value) in _UNKNOWN_ROLE_VALUES


def _unmapped_role_result() -> dict[str, Any]:
    return {
        "canonical_role": None,
        "role_alias": None,
        "role_dictionary_id": None,
        "role_mapped": False,
        "specialty_number": None,
    }


# Заглавная буква обязательна, поэтому регистронезависимость здесь недопустима:
# «в Наполеон ИТ» — заказчик, а «в банковской сфере» — часть названия роли.
_ROLE_COMPANY_TAIL_RE = re.compile(r"\s+в\s+[«\"']?[A-ZА-ЯЁ][^,;]*$")
_ROLE_ENGAGEMENT_TAIL_RE = re.compile(
    r"(?i)\s+(?:на|в)\s+(?:аутстаф+|аутсорс|outstaff|outsource|проекте?)\s*$"
)


def _strip_role_context_tail(text: str) -> str:
    """Отрезаем хвост про заказчика или формат участия: «Data Engineer в Наполеон ИТ»."""
    trimmed = _ROLE_ENGAGEMENT_TAIL_RE.sub("", str(text or ""))
    trimmed = _ROLE_COMPANY_TAIL_RE.sub("", trimmed)
    return trimmed.strip()


def _strip_role_candidate(value: Any) -> str:
    text = str(value or "").strip()
    text = re.sub(r"[\s:;,.\-]+$", "", text)
    # Точка перед буквой — часть названия («.NET Developer»), а не мусорный префикс.
    text = re.sub(r"^(?:[\s:;,\-]+|\.(?![^\W\d_]))+", "", text)
    return text.strip()


def _is_invalid_role_candidate(value: Any) -> bool:
    raw = str(value or "").strip()
    if not raw:
        return False
    cleaned = _strip_role_candidate(raw)
    if not cleaned:
        return True
    if _DURATION_ROLE_RE.fullmatch(cleaned) or _DURATION_ROLE_RE.fullmatch(_normalize_text(cleaned)):
        return True
    compact = _normalize_text(cleaned).replace(" ", "")
    if len(compact) <= 1:
        return True
    if len(compact) <= 2 and compact not in _SHORT_ROLE_ALLOWLIST:
        return True
    return False


def _alias_allows_contains(alias_normalized: str) -> bool:
    if not alias_normalized:
        return False
    compact = alias_normalized.replace(" ", "")
    if compact in _DISTINCTIVE_TECH_ALIASES:
        return True
    if compact in _WEAK_ROLE_ALIASES or len(compact) <= 3:
        return False
    return _is_strong_alias_for_contains(alias_normalized)


def _is_strong_alias_for_contains(alias_normalized: str) -> bool:
    if not alias_normalized:
        return False
    if alias_normalized in _WEAK_ROLE_ALIASES:
        return False
    if _STRONG_ROLE_HINT_RE.search(alias_normalized):
        return True
    if alias_normalized in {"ba", "sa", "ca", "pm", "po", "rp", "рп", "ба", "са", "aqa", "sdet"}:
        return True
    tokens = alias_normalized.split()
    if len(tokens) >= 2 and not all(token in _WEAK_ROLE_ALIASES for token in tokens):
        return True
    return False


def _role_text_allows_alias_contains(role_normalized: str) -> bool:
    if not role_normalized:
        return False
    tokens = role_normalized.split()
    # If the "role" field looks like a sentence/description, do not map it by a random alias inside.
    return len(role_normalized) <= 64 and len(tokens) <= 6


_QA_AUTOMATION_HINT_RE = re.compile(
    r"(?i)\b(aqa|sdet|qa\s+engineer|automation\s+qa|qa\s+auto|autotests?|selenium|playwright|cypress|xunit|junit|pytest)\b|"
    r"автотест|автотестировщик|автоматизатор|автоматизац|инженер по тестированию"
)
# Ручное тестирование — отдельная роль словаря, а не признак автоматизации.
_QA_MANUAL_HINT_RE = re.compile(r"(?i)\bmanual\s+qa\b|ручн\w*\s+тестировщик|ручн\w*\s+тестирован")


def _prefer_qa_automation_entry(entries: list[dict[str, Any]], *, role: Any = None, description: Any = None, stack: Any = None) -> dict[str, Any] | None:
    role_text = _normalize_text(role)
    if "qa" not in role_text and "тест" not in role_text:
        return None
    if _QA_MANUAL_HINT_RE.search(role_text) and not _QA_AUTOMATION_HINT_RE.search(role_text):
        return None
    stack_items = [str(item or "").strip() for item in (stack or []) if str(item or "").strip()]
    haystack = " ".join([str(role or ""), str(description or ""), " ".join(stack_items)])
    if not _QA_AUTOMATION_HINT_RE.search(haystack):
        return None
    for entry in entries:
        entry_text = _normalize_text(" ".join([str(entry.get("id") or ""), str(entry.get("label") or ""), " ".join(str(alias or "") for alias in entry.get("aliases") or [])]))
        if "aqa" in entry_text or "sdet" in entry_text or "auto" in entry_text or "авто" in entry_text:
            return entry
    return None


def _entry_disambiguation_score(
    entry: dict[str, Any],
    *,
    alias_normalized: str,
    role_normalized: str,
    context_normalized: str,
) -> int:
    """Prefer the duplicated-alias role whose dictionary keywords appear in the full text."""
    terms: set[str] = set()
    for value in (
        entry.get("label"),
        entry.get("group"),
        entry.get("comment"),
        *(entry.get("aliases") or []),
    ):
        normalized = _normalize_text(value)
        if not normalized or normalized == alias_normalized:
            continue
        if normalized in _DISAMBIGUATION_IGNORED_TERMS:
            continue
        terms.add(normalized)
        for token in normalized.split():
            if token and token not in _DISAMBIGUATION_IGNORED_TERMS and len(token) >= 3:
                terms.add(token)

    score = 0
    for term in terms:
        if f" {term} " in role_normalized:
            score += 6 + min(len(term), 30)
        if f" {term} " in context_normalized:
            score += 2 + min(len(term), 20)
    return score


def map_role(entries: list[dict[str, Any]], *, role: Any = None, description: Any = None, stack: Any = None) -> dict[str, Any]:
    if _is_invalid_role_candidate(role):
        return _unmapped_role_result()
    role_text = _strip_role_candidate(role)
    normalized_role = _normalize_text(role_text)
    stack_items = [str(item or "").strip() for item in (stack or []) if str(item or "").strip()]
    role_search_normalized = f" {normalized_role} " if normalized_role and not _is_unknown_role(role_text) else ""
    combined_source = " ".join(
        part for part in [
            role_text,
>>>>>>> gitlab-backend/master
            str(description or "").strip(),
            " ".join(stack_items),
        ] if part
    )
    combined_normalized = f" {_normalize_text(combined_source)} "
<<<<<<< HEAD

    best_match: dict[str, Any] | None = None
    best_length = -1
    best_alias = ""

    for entry in entries:
=======
    role_search_stemmed = f" {_stem_normalized_text(role_search_normalized.strip())} " if role_search_normalized else ""
    combined_stemmed = f" {_stem_normalized_text(combined_normalized.strip())} "
    normalized_role_stemmed = _stem_normalized_text(normalized_role)

    candidates: list[tuple[int, int, int, int, dict[str, Any], str]] = []

    if normalized_role == "manual":
        for entry in entries:
            entry_text = _normalize_text(" ".join([str(entry.get("id") or ""), str(entry.get("label") or ""), " ".join(str(alias or "") for alias in entry.get("aliases") or [])]))
            if "qa" in entry_text and ("manual" in entry_text or "тест" in entry_text):
                canonical = str(entry.get("label") or "").strip() or None
                return {
                    "canonical_role": canonical,
                    "role_alias": "manual",
                    "role_dictionary_id": str(entry.get("id") or "").strip() or None,
                    "role_mapped": bool(canonical),
                    "specialty_number": _specialty_number_from_entry(entry),
                }

    qa_automation_entry = _prefer_qa_automation_entry(entries, role=role, description=description, stack=stack)
    if qa_automation_entry is not None:
        canonical = str(qa_automation_entry.get("label") or "").strip() or None
        return {
            "canonical_role": canonical,
            "role_alias": "qa automation",
            "role_dictionary_id": str(qa_automation_entry.get("id") or "").strip() or None,
            "role_mapped": bool(canonical),
            "specialty_number": _specialty_number_from_entry(qa_automation_entry),
        }

    for entry_index, entry in enumerate(entries):
>>>>>>> gitlab-backend/master
        for alias in entry.get("aliases") or []:
            alias_text = str(alias or "").strip()
            if not alias_text:
                continue
            alias_normalized = _normalize_text(alias_text)
            if not alias_normalized:
                continue
<<<<<<< HEAD
            exact_match = alias_normalized == normalized_role
            contains_match = f" {alias_normalized} " in combined_normalized
            if not exact_match and not contains_match:
                continue
            alias_length = len(alias_normalized)
            if alias_length > best_length:
                best_match = entry
                best_length = alias_length
                best_alias = alias_text

    if best_match is None:
        fallback_role = str(role or "").strip()
        return {
            "canonical_role": fallback_role or None,
            "role_alias": None,
            "role_dictionary_id": None,
            "role_mapped": False,
        }

    return {
        "canonical_role": str(best_match.get("label") or "").strip() or str(role or "").strip() or None,
        "role_alias": best_alias or None,
        "role_dictionary_id": str(best_match.get("id") or "").strip() or None,
        "role_mapped": True,
=======
            alias_stemmed = _stem_normalized_text(alias_normalized)
            exact_match = (
                alias_normalized == normalized_role
                or alias_stemmed == normalized_role_stemmed
                or _role_tokens_match(alias_normalized, normalized_role)
            )
            contains_in_role = bool(
                role_search_normalized
                and _role_text_allows_alias_contains(normalized_role)
                and _alias_allows_contains(alias_normalized)
                and (
                    f" {alias_normalized} " in role_search_normalized
                    or f" {alias_stemmed} " in role_search_stemmed
                )
            )
            contains_in_full_text = (
                not role_search_normalized
                and _is_strong_alias_for_contains(alias_normalized)
                and (
                    f" {alias_normalized} " in combined_normalized
                    or f" {alias_stemmed} " in combined_stemmed
                )
            )
            contains_match = contains_in_role or contains_in_full_text
            if not exact_match and not contains_match:
                continue
            alias_length = len(alias_normalized)
            match_strength = 2 if exact_match else 1
            disambiguation_score = _entry_disambiguation_score(
                entry,
                alias_normalized=alias_normalized,
                role_normalized=role_search_normalized,
                context_normalized=combined_normalized,
            )
            candidates.append((match_strength, alias_length, disambiguation_score, -entry_index, entry, alias_text))

    if not candidates:
        best_match = None
        best_alias = ""
    else:
        _, _, _, _, best_match, best_alias = max(candidates, key=lambda item: item[:4])

    if best_match is None:
        listed_entry = _match_technology_list(entries, normalized_role) or _match_layer_entry(
            entries, normalized_role
        )
        if listed_entry is not None:
            best_match, best_alias = listed_entry, role_text
        else:
            # Хвост про заказчика или формат участия срезаем только как последнюю попытку,
            # иначе «Разработчик для Android» потерял бы главное слово.
            trimmed = _strip_role_context_tail(role_text)
            if trimmed and trimmed != role_text:
                return map_role(entries, role=trimmed, description=description, stack=stack)
            return _unmapped_role_result()

    canonical = str(best_match.get("label") or "").strip() or None
    return {
        "canonical_role": canonical,
        "role_alias": best_alias or None,
        "role_dictionary_id": str(best_match.get("id") or "").strip() or None,
        "role_mapped": bool(canonical),
        "specialty_number": _specialty_number_from_entry(best_match),
>>>>>>> gitlab-backend/master
    }
