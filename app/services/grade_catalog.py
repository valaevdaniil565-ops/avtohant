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


def normalize_grade(value: Any) -> str | None:
    text = str(value or "").strip().lower()
    if not text:
        return None
    compact = re.sub(r"\s+", "", text)
    spaced = re.sub(r"[-_/]+", " ", text)

    if any(token in compact for token in ("junior+", "jun+", "jr+")):
        return "Junior+"
    if any(token in compact for token in ("junior", "jun", "jr", "джун")):
        return "Junior"

    if any(token in compact for token in ("middle+", "mid+", "мидл+")):
        return "Middle+"
    if any(token in compact for token in ("middle-", "mid-", "мидл-")):
        return "Middle-"
    if any(token in compact for token in ("middle", "mid", "мидл")):
        return "Middle"

    if any(token in compact for token in ("senior+", "sen+", "sr+", "сеньор+")):
        return "Senior+"
    if any(token in compact for token in ("senior-", "sen-", "sr-", "сеньор-")):
        return "Senior-"
    if any(token in compact for token in ("senior", "sen", "sr", "сеньор", "сеньёр")):
        return "Senior"

    if any(token in spaced for token in ("team lead", "tech lead")):
        return "Lead"
    if any(token in compact for token in ("lead", "лид", "тимлид", "техлид")):
        return "Lead"

    return None


def normalize_grade_key(value: Any) -> str | None:
    label = normalize_grade(value)
    return label.lower() if label else None
