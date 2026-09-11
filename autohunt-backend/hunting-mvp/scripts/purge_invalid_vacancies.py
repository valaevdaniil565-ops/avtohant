from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any

from sqlalchemy import create_engine, text

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.services.role_catalog import ensure_specialty_catalog, load_role_dictionary, map_role
from app.use_cases.entities import _is_our_funnel_vacancy, _parse_json_object


def _loads_stack(value: Any) -> list[str]:
    if isinstance(value, list):
        return [str(item).strip() for item in value if str(item).strip()]
    if not value:
        return []
    try:
        parsed = json.loads(str(value))
    except (TypeError, ValueError, json.JSONDecodeError):
        return []
    if not isinstance(parsed, list):
        return []
    return [str(item).strip() for item in parsed if str(item).strip()]


def purge_invalid_vacancies(database_url: str, *, apply: bool = False) -> dict[str, int]:
    engine = create_engine(database_url, pool_pre_ping=True)
    role_entries = load_role_dictionary(engine)
    ensure_specialty_catalog(engine, role_entries)

    select_sql = text(
        """
        SELECT
          id,
          role,
          specialty_number,
          stack::text AS stack,
          description,
          original_text,
          company,
          status
        FROM vacancies
        WHERE COALESCE(status, 'active') <> 'hidden'
        ORDER BY updated_at DESC
        """
    )
    update_sql = text(
        """
        UPDATE vacancies
        SET role = :role,
            specialty_number = :specialty_number,
            updated_at = NOW()
        WHERE id = CAST(:id AS uuid)
        """
    )
    delete_matches_sql = text("DELETE FROM matches WHERE vacancy_id = CAST(:id AS uuid)")
    delete_sources_sql = text("DELETE FROM sources WHERE entity_type='vacancy' AND entity_id = CAST(:id AS uuid)")
    delete_vacancy_sql = text("DELETE FROM vacancies WHERE id = CAST(:id AS uuid)")

    scanned = remapped = deleted = would_delete = 0
    with engine.begin() as connection:
        rows = connection.execute(select_sql).mappings().all()
        scanned = len(rows)
        for row in rows:
            item = dict(row)
            item["source_meta"] = _parse_json_object(None)
            if _is_our_funnel_vacancy(item):
                continue
            mapping = map_role(
                role_entries,
                role=row.get("role"),
                description=" ".join(str(part or "") for part in [row.get("description"), row.get("original_text")] if part),
                stack=_loads_stack(row.get("stack")),
            )
            if mapping.get("role_mapped") and mapping.get("canonical_role") and mapping.get("specialty_number"):
                if row.get("role") != mapping["canonical_role"] or row.get("specialty_number") != mapping["specialty_number"]:
                    remapped += 1
                    if apply:
                        connection.execute(
                            update_sql,
                            {
                                "id": str(row["id"]),
                                "role": str(mapping["canonical_role"]),
                                "specialty_number": int(mapping["specialty_number"]),
                            },
                        )
                continue

            would_delete += 1
            if apply:
                connection.execute(delete_matches_sql, {"id": str(row["id"])})
                connection.execute(delete_sources_sql, {"id": str(row["id"])})
                connection.execute(delete_vacancy_sql, {"id": str(row["id"])})
                deleted += 1

    return {
        "scanned": scanned,
        "remapped": remapped,
        "would_delete": would_delete,
        "deleted": deleted,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Remove vacancies whose role cannot be mapped to the role dictionary.")
    parser.add_argument("--database-url", default=os.getenv("DATABASE_URL"), help="PostgreSQL SQLAlchemy URL. Defaults to DATABASE_URL.")
    parser.add_argument("--apply", action="store_true", help="Apply changes. Without this flag only prints a dry-run summary.")
    args = parser.parse_args()
    if not args.database_url:
        raise SystemExit("DATABASE_URL is required")

    result = purge_invalid_vacancies(args.database_url, apply=bool(args.apply))
    print(json.dumps({"status": "ok", "apply": bool(args.apply), **result}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
