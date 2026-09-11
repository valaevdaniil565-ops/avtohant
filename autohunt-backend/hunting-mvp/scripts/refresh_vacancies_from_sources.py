from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

os.environ.setdefault("PGCLIENTENCODING", "UTF8")
os.environ.setdefault("SKIP_IMPORT_MATCHING", "1")
os.environ.setdefault("TELEGRAM_FAST_PARSE", "true")

from sqlalchemy import text

from app.use_cases import extraction as extraction_use_cases
from app.use_cases import matching as matching_use_cases
from app.use_cases.entities import list_vacancies
from backend.app.api.routes.admin import (
    _prune_stale_matches,
    _rebuild_matching_now,
    import_telegram_vacancies,
    reconcile_vacancy_statuses,
)
from backend.app.db.session import get_engine


def _count(engine, table: str, where: str = "") -> int:
    with engine.begin() as connection:
        return int(connection.execute(text(f"SELECT COUNT(*) FROM {table} {where}")).scalar_one() or 0)


def _source_for_vacancy(engine, vacancy_id: str) -> dict[str, object]:
    query = text(
        """
        SELECT s.raw_text, s.message_url, s.external_url
        FROM sources s
        WHERE s.entity_type = 'vacancy'
          AND s.entity_id = CAST(:vacancy_id AS uuid)
        ORDER BY s.created_at DESC
        LIMIT 1
        """
    )
    with engine.begin() as connection:
        row = connection.execute(query, {"vacancy_id": vacancy_id}).mappings().first()
    return dict(row or {})


def _profile(item: dict[str, object], *, kind: str) -> set[str]:
    profile = matching_use_cases._build_stack_profile(item, entity_kind=kind)  # type: ignore[attr-defined]
    primary = {
        str(value)
        for value in (profile.get("primary") or [])
        if value and not str(value).startswith("profile_")
    }
    if primary:
        return primary
    return {
        str(value)
        for value in (profile.get("secondary") or [])
        if value and not str(value).startswith("profile_")
    }


def _family_overlap(left: set[str], right: set[str]) -> bool:
    if left & right:
        return True
    family_map = getattr(matching_use_cases, "_PRIMARY_ROLE_FAMILY", {})
    left_families = {family_map.get(value) for value in left} - {None}
    right_families = {family_map.get(value) for value in right} - {None}
    return bool(left_families & right_families)


def audit_vacancy_sources(engine) -> list[dict[str, object]]:
    issues: list[dict[str, object]] = []
    for vacancy in list_vacancies(engine, limit=5000, offset=0):
        vacancy_id = str(vacancy.get("id") or "")
        source = _source_for_vacancy(engine, vacancy_id)
        raw_text = str(source.get("raw_text") or vacancy.get("original_text") or "")
        if not raw_text.strip():
            issues.append({"id": vacancy_id, "role": vacancy.get("role"), "reason": "no_source_text"})
            continue

        reparsed_source = dict(vacancy)
        reparsed_source["role"] = None
        reparsed_source["stack"] = []
        parsed = extraction_use_cases.normalize_vacancy_item(reparsed_source, raw_text)
        current_profile = _profile(dict(vacancy), kind="VACANCY")
        parsed_profile = _profile(parsed, kind="VACANCY")
        if current_profile and parsed_profile and not _family_overlap(current_profile, parsed_profile):
            issues.append(
                {
                    "id": vacancy_id,
                    "role": vacancy.get("role"),
                    "parsed_role": parsed.get("role"),
                    "source_url": source.get("message_url") or source.get("external_url"),
                    "reason": "role_source_profile_mismatch",
                }
            )
    return issues


def _counts(engine) -> dict[str, int]:
    return {
        "vacancies": _count(engine, "vacancies"),
        "active_vacancies": _count(engine, "vacancies", "WHERE status='active'"),
        "vacancy_sources": _count(engine, "sources", "WHERE entity_type='vacancy'"),
        "matches": _count(engine, "matches"),
        "tg_raw": _count(engine, "tg_messages_raw"),
    }


def refresh_vacancies(*, reset: bool, limit: int, allow_empty_raw: bool) -> dict[str, object]:
    engine = get_engine()
    before = _counts(engine)
    if reset and before["tg_raw"] <= 0 and not allow_empty_raw:
        raise RuntimeError("tg_messages_raw is empty; refusing to reset vacancies without --allow-empty-raw")

    if reset:
        with engine.begin() as connection:
            connection.execute(text("DELETE FROM matches"))
            connection.execute(text("DELETE FROM sources WHERE entity_type='vacancy'"))
            connection.execute(text("DELETE FROM vacancies"))

    imported = import_telegram_vacancies(limit=limit)
    reconciled = reconcile_vacancy_statuses(limit=5000)
    stale_removed = _prune_stale_matches(engine)
    rebuilt = _rebuild_matching_now(engine, limit=5000)
    issues = audit_vacancy_sources(engine)
    after = _counts(engine)

    return {
        "before": before,
        "after": after,
        "import": json.loads(imported.model_dump_json()),
        "reconcile": json.loads(reconciled.model_dump_json()),
        "stale_matches_removed": stale_removed,
        "rebuild": json.loads(rebuilt.model_dump_json()),
        "source_issues_count": len(issues),
        "source_issues": issues[:50],
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Refresh vacancies and matches from stored Telegram raw messages.")
    parser.add_argument("--reset", action="store_true", help="Delete vacancies, vacancy sources and matches before import.")
    parser.add_argument("--limit", type=int, default=5000, help="Max raw Telegram messages to import.")
    parser.add_argument("--allow-empty-raw", action="store_true", help="Allow reset even when tg_messages_raw is empty.")
    args = parser.parse_args()

    result = refresh_vacancies(reset=args.reset, limit=args.limit, allow_empty_raw=args.allow_empty_raw)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 2 if result["source_issues_count"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
