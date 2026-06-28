from __future__ import annotations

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
