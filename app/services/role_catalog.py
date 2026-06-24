from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

from app.services.app_settings import ROLE_DICTIONARY_KEY, get_setting, set_setting

_ROLE_DICTIONARY_FILE = Path(__file__).with_name("role_dictionary.default.json")

_FALLBACK_ROLE_DICTIONARY: list[dict[str, Any]] = [
    {"id": "python", "label": "Python Developer", "aliases": ["python", "fastapi", "django", "flask", "aiohttp"]},
    {"id": "java", "label": "Java Developer", "aliases": ["java", "spring", "spring boot", "kotlin"]},
    {"id": "frontend", "label": "Frontend Developer", "aliases": ["frontend", "front-end", "react", "vue", "angular", "javascript", "typescript"]},
    {"id": "qa", "label": "QA Engineer", "aliases": ["qa", "quality assurance", "tester", "test automation", "manual qa", "sdet", "тестировщик", "авто qa"]},
    {"id": "devops", "label": "DevOps Engineer", "aliases": ["devops", "sre", "platform engineer", "kubernetes", "terraform", "argocd", "argo cd"]},
    {"id": "analyst", "label": "Analyst", "aliases": ["analyst", "business analyst", "system analyst", "data analyst", "аналитик", "системный аналитик", "бизнес-аналитик"]},
    {"id": "data", "label": "Data Engineer", "aliases": ["data engineer", "dwh", "etl", "bi engineer", "data platform"]},
    {"id": "data_science", "label": "Data Scientist", "aliases": ["data scientist", "ml engineer", "machine learning", "ml", "ai engineer"]},
    {"id": "go", "label": "Go Developer", "aliases": ["golang", "go developer", " go "]},
    {"id": "php", "label": "PHP Developer", "aliases": ["php", "laravel", "symfony", "bitrix"]},
    {"id": "mobile", "label": "Mobile Developer", "aliases": ["android", "ios", "flutter", "react native", "swift", "mobile developer"]},
    {"id": "designer", "label": "Designer", "aliases": ["designer", "ux", "ui", "product designer", "дизайнер"]},
    {"id": "pm", "label": "Project / Product Manager", "aliases": ["product manager", "project manager", "delivery manager", "scrum master", "pm"]},
    {"id": "one_c", "label": "1C Developer", "aliases": ["1с", "1c developer", "1c", "разработчик 1с"]},
    {"id": "technical_writer", "label": "Technical Writer", "aliases": ["technical writer", "технический писатель"]},
]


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


def _normalize_text(value: Any) -> str:
    text = str(value or "").strip().lower()
    text = re.sub(r"[-‐‑‒–—/|_,;:()\[\]{}<>]+", " ", text)
    return re.sub(r"\s+", " ", text)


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
        prepared.append({"id": role_id, "label": label, "aliases": aliases})
    return prepared


def get_default_role_dictionary() -> list[dict[str, Any]]:
    return _prepare_entries(_load_role_dictionary_file())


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
                    "id": str(entry.get("id") or f"role_{len(merged) + 1}").strip(),
                    "label": label,
                    "aliases": aliases,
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
    return _merge_role_dictionaries(defaults, prepared) if prepared else defaults


def save_role_dictionary(engine, entries: list[dict[str, Any]]) -> list[dict[str, Any]]:
    prepared = _prepare_entries(entries)
    set_setting(engine, ROLE_DICTIONARY_KEY, json.dumps(prepared, ensure_ascii=False))
    return _merge_role_dictionaries(get_default_role_dictionary(), prepared)


def map_role(entries: list[dict[str, Any]], *, role: Any = None, description: Any = None, stack: Any = None) -> dict[str, Any]:
    normalized_role = _normalize_text(role)
    stack_items = [str(item or "").strip() for item in (stack or []) if str(item or "").strip()]
    combined_source = " ".join(
        part for part in [
            str(role or "").strip(),
            str(description or "").strip(),
            " ".join(stack_items),
        ] if part
    )
    combined_normalized = f" {_normalize_text(combined_source)} "

    best_match: dict[str, Any] | None = None
    best_length = -1
    best_alias = ""

    for entry in entries:
        for alias in entry.get("aliases") or []:
            alias_text = str(alias or "").strip()
            if not alias_text:
                continue
            alias_normalized = _normalize_text(alias_text)
            if not alias_normalized:
                continue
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
        return {
            "canonical_role": None,
            "role_alias": None,
            "role_dictionary_id": None,
            "role_mapped": False,
        }

    return {
        "canonical_role": str(best_match.get("label") or "").strip() or str(role or "").strip() or None,
        "role_alias": best_alias or None,
        "role_dictionary_id": str(best_match.get("id") or "").strip() or None,
        "role_mapped": True,
    }
