from __future__ import annotations

import re
from typing import Any

GRADE_LABELS = (
    "Junior",
    "Junior+",
    "Middle-",
    "Middle",
    "Middle+",
    "Senior-",
    "Senior",
    "Senior+",
    "Lead",
)

GRADE_LEVELS = {
    "junior": 1,
    "junior+": 2,
    "middle-": 3,
    "middle": 4,
    "middle+": 5,
    "senior-": 6,
    "senior": 7,
    "senior+": 8,
    "lead": 9,
}


_GRADE_TOKEN_LABELS = {
    "junior+": "Junior+",
    "jun+": "Junior+",
    "jr+": "Junior+",
    "джун+": "Junior+",
    "junior": "Junior",
    "jun": "Junior",
    "jr": "Junior",
    "джун": "Junior",
    "джуниор": "Junior",
    "middle+": "Middle+",
    "mid+": "Middle+",
    "мидл+": "Middle+",
    "middle-": "Middle-",
    "mid-": "Middle-",
    "мидл-": "Middle-",
    "middle": "Middle",
    "mid": "Middle",
    "мидл": "Middle",
    "миддл": "Middle",
    "senior+": "Senior+",
    "sen+": "Senior+",
    "sr+": "Senior+",
    "сеньор+": "Senior+",
    "senior-": "Senior-",
    "sen-": "Senior-",
    "sr-": "Senior-",
    "сеньор-": "Senior-",
    "senior": "Senior",
    "sen": "Senior",
    "sr": "Senior",
    "сеньор": "Senior",
    "сеньёр": "Senior",
    "lead": "Lead",
    "teamlead": "Lead",
    "techlead": "Lead",
    "лид": "Lead",
    "тимлид": "Lead",
    "техлид": "Lead",
}

_GRADE_MULTIWORD_RE = re.compile(r"(?i)\b(team|tech)\s+lead\b")
# Знак «+» или «-» относится к грейду только если за ним не идёт слово:
# «middle-» — это грейд, а «mid-level» — просто написание слова «middle».
_GRADE_TOKEN_RE = re.compile(r"[a-zа-яё]+(?:[+\-](?![a-zа-яё]))?")


def normalize_grade(value: Any) -> str | None:
    """Грейд ищем по словам, а не по подстроке: иначе «SSR» становится Senior,
    «June 2026» — Junior, а «консолидация» — Lead."""
    text = str(value or "").strip().lower()
    if not text:
        return None
    text = _GRADE_MULTIWORD_RE.sub(lambda match: f"{match.group(1)}lead", text)
    for token in _GRADE_TOKEN_RE.findall(text):
        label = _GRADE_TOKEN_LABELS.get(token)
        if label:
            return label
    return None


def normalize_grade_key(value: Any) -> str | None:
    label = normalize_grade(value)
    return label.lower() if label else None
