from __future__ import annotations

import re
import unicodedata
from typing import Any


_TEXT_REPLACEMENTS = {
    "\ufeff": "",
    "\u00a0": " ",
    "\u20bd": " руб",
}


def normalize_text_for_storage(value: str | None, *, max_len: int | None = None) -> str | None:
    if value is None:
        return None
    text = unicodedata.normalize("NFC", str(value))
    for old, new in _TEXT_REPLACEMENTS.items():
        text = text.replace(old, new)
    text = text.encode("cp1251", errors="ignore").decode("cp1251")
    text = text.strip()
    return text[:max_len] if max_len is not None else text


def normalize_payload_for_storage(value: Any) -> Any:
    if isinstance(value, str):
        return normalize_text_for_storage(value)
    if isinstance(value, list):
        return [normalize_payload_for_storage(item) for item in value]
    if isinstance(value, tuple):
        return [normalize_payload_for_storage(item) for item in value]
    if isinstance(value, dict):
        out: dict[str, Any] = {}
        for key, item in value.items():
            safe_key = normalize_text_for_storage(str(key)) or ""
            out[safe_key] = normalize_payload_for_storage(item)
        return out
    return value


_MOJIBAKE_RE = re.compile(r"[ГђГ‘]|Р[А-яЁёA-Za-z]|С[А-яЁёA-Za-z]|Ð|Ñ|Ѓ|\uFFFD")


def _looks_like_urlish(value: str) -> bool:
    return bool(re.search(r"(?i)(https?://|docs\.google\.com/|t\.me/|disk\.(?:360\.)?yandex\.ru/)", value))


def looks_like_mojibake_text(value: Any) -> bool:
    text = str(value or "").strip()
    if not text:
        return False
    return bool(_MOJIBAKE_RE.search(text))


def repair_mojibake_text(value: Any) -> str:
    """audit/PRIORITY.md, С11 -- the one shared implementation of "this looks
    like cp1251-decoded-as-utf8 mangled Cyrillic, try to fix it". Previously
    duplicated 3x (backend/app/api/serializers.py, app/use_cases/entities.py,
    backend/app/api/routes/inbox.py) with different failure behavior:
    serializers.py fell back to the original text when repair didn't help
    (safe); entities.py's copy returned "" on the same failure (silent data
    loss on screen -- a field that was merely hard to repair, not actually
    empty, would render blank); inbox.py's copy never checked whether the
    "best" candidate still looked broken and always returned it (could
    surface visibly mangled text with no fallback at all). This is the
    serializers.py behavior -- the safe one -- kept as the single
    implementation; entities.py and inbox.py now both call this instead of
    their own copies.
    """
    text = str(value or "").strip()
    if not text or _looks_like_urlish(text):
        return text

    candidates = [text]
    for encoding in ("cp1251", "latin1"):
        try:
            repaired = text.encode(encoding, errors="ignore").decode("utf-8", errors="ignore").strip()
        except Exception:
            repaired = ""
        if repaired:
            candidates.append(repaired)

    def _score(candidate: str) -> tuple[int, int, int]:
        cyr = len(re.findall(r"[А-Яа-яЁё]", candidate))
        lat = len(re.findall(r"[A-Za-z]", candidate))
        penalty = 1000 if looks_like_mojibake_text(candidate) else 0
        return (cyr + lat - penalty, cyr, lat)

    best = max(candidates, key=_score)
    if looks_like_mojibake_text(best):
        return text
    return best
