from __future__ import annotations

import json
import re
from datetime import datetime
from uuid import UUID

_MOJIBAKE_RE = re.compile(r"[ГђГ‘]|Р[А-яЁёA-Za-z]|С[А-яЁёA-Za-z]|Ð|Ñ|Ѓ|�")


def _parse_json_field(value, fallback):
    if isinstance(value, (list, dict)):
        return value
    if not isinstance(value, str):
        return fallback
    raw = value.strip()
    if not raw:
        return fallback
    try:
        return json.loads(raw)
    except Exception:
        return fallback


def to_jsonable(value):
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, datetime):
        return value
    if isinstance(value, list):
        return [to_jsonable(item) for item in value]
    if isinstance(value, dict):
        return {str(key): to_jsonable(item) for key, item in value.items()}
    return value


def _looks_like_urlish(value: str) -> bool:
    return bool(re.search(r"(?i)(https?://|docs\.google\.com/|t\.me/|disk\.(?:360\.)?yandex\.ru/)", value))


def _looks_broken_text(value):
    text = str(value or "").strip()
    if not text:
        return False
    return bool(_MOJIBAKE_RE.search(text))


def _repair_text_value(value):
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

    def _score(candidate):
        cyr = len(re.findall(r"[А-Яа-яЁё]", candidate))
        lat = len(re.findall(r"[A-Za-z]", candidate))
        penalty = 1000 if _looks_broken_text(candidate) else 0
        return (cyr + lat - penalty, cyr, lat)

    best = max(candidates, key=_score)
    if _looks_broken_text(best):
        return text
    return best


def _sanitize_payload(value):
    if isinstance(value, dict):
        return {str(key): _sanitize_payload(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_sanitize_payload(item) for item in value]
    if isinstance(value, tuple):
        return [_sanitize_payload(item) for item in value]
    if isinstance(value, str):
        return _repair_text_value(value)
    return value


def normalize_row(row: dict) -> dict:
    out = _sanitize_payload({key: to_jsonable(value) for key, value in dict(row).items()})
    if "stack" in out:
        parsed_stack = _parse_json_field(out.get("stack"), [])
        out["stack"] = _sanitize_payload(parsed_stack if isinstance(parsed_stack, list) else [])
    if "source_meta" in out:
        parsed_meta = _parse_json_field(out.get("source_meta"), {})
        out["source_meta"] = _sanitize_payload(parsed_meta if isinstance(parsed_meta, dict) else {})
    if "role" in out and not str(out.get("role") or "").strip():
        out["role"] = "Unknown"
    return out
