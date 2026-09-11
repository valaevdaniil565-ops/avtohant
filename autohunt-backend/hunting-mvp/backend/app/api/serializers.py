from __future__ import annotations

import json
<<<<<<< HEAD
import re
from datetime import datetime
from uuid import UUID

_MOJIBAKE_RE = re.compile(r"[ГђГ‘]|Р[А-яЁёA-Za-z]|С[А-яЁёA-Za-z]|Ð|Ñ|Ѓ|�")
=======
from datetime import datetime
from uuid import UUID

from app.services.text_safety import repair_mojibake_text
>>>>>>> gitlab-backend/master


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


<<<<<<< HEAD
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


=======
>>>>>>> gitlab-backend/master
def _sanitize_payload(value):
    if isinstance(value, dict):
        return {str(key): _sanitize_payload(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_sanitize_payload(item) for item in value]
    if isinstance(value, tuple):
        return [_sanitize_payload(item) for item in value]
    if isinstance(value, str):
<<<<<<< HEAD
        return _repair_text_value(value)
=======
        return repair_mojibake_text(value)
>>>>>>> gitlab-backend/master
    return value


def normalize_row(row: dict) -> dict:
    out = _sanitize_payload({key: to_jsonable(value) for key, value in dict(row).items()})
    if "stack" in out:
        parsed_stack = _parse_json_field(out.get("stack"), [])
<<<<<<< HEAD
        out["stack"] = _sanitize_payload(parsed_stack if isinstance(parsed_stack, list) else [])
    if "source_meta" in out:
        parsed_meta = _parse_json_field(out.get("source_meta"), {})
        out["source_meta"] = _sanitize_payload(parsed_meta if isinstance(parsed_meta, dict) else {})
=======
        stack = parsed_stack if isinstance(parsed_stack, list) else []
        out["stack"] = [str(item) for item in _sanitize_payload(stack) if item is not None and str(item).strip()]
    if "source_meta" in out:
        parsed_meta = _parse_json_field(out.get("source_meta"), {})
        out["source_meta"] = _sanitize_payload(parsed_meta if isinstance(parsed_meta, dict) else {})
    for key in ("rate_min", "rate_max", "experience_years", "match_count", "public_id"):
        value = out.get(key)
        if value is None or value == "":
            if key == "match_count":
                out[key] = 0
            continue
        try:
            out[key] = int(float(value))
        except (TypeError, ValueError):
            out[key] = 0 if key == "match_count" else None
    if not str(out.get("role") or "").strip():
        out["role"] = "Unknown"
>>>>>>> gitlab-backend/master
    return out
