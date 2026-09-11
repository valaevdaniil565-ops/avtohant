from __future__ import annotations

import argparse
import json
import os
from typing import Any

from sqlalchemy import create_engine, text

from app.config import get_settings
from app.services.role_catalog import load_role_dictionary, map_role


def _parse_stack(value: Any) -> list[str]:
    if isinstance(value, list):
        return [str(item).strip() for item in value if str(item).strip()]
    raw = str(value or "").strip()
    if not raw:
        return []
    try:
        parsed = json.loads(raw)
    except Exception:
        parsed = None
    if isinstance(parsed, list):
        return [str(item).strip() for item in parsed if str(item).strip()]
    return [part.strip() for part in raw.split(",") if part.strip()]


def _remap_table(engine, table: str, *, apply: bool) -> dict[str, int]:
    entries = load_role_dictionary(engine)
    rows = []
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                f"""
                SELECT id, role, specialty_number, stack, description, original_text
                FROM {table}
                """
            )
        ).mappings().all()

    updates: list[dict[str, Any]] = []
    for row in rows:
        mapping = map_role(
            entries,
            role=row.get("role"),
            description=" ".join(
                part
                for part in [str(row.get("description") or "").strip(), str(row.get("original_text") or "").strip()]
                if part
            ),
            stack=_parse_stack(row.get("stack")),
        )
        new_role = str(mapping.get("canonical_role") or "Unknown").strip() or "Unknown"
        new_specialty_number = mapping.get("specialty_number")
        old_role = str(row.get("role") or "").strip() or "Unknown"
        old_specialty_number = row.get("specialty_number")
        if old_role == new_role and old_specialty_number == new_specialty_number:
            continue
        updates.append(
            {
                "id": row["id"],
                "role": new_role,
                "specialty_number": new_specialty_number,
            }
        )

    if apply and updates:
        with engine.begin() as conn:
            conn.execute(
                text(
                    f"""
                    UPDATE {table}
                    SET role = CAST(:role AS text),
                        specialty_number = :specialty_number,
                        updated_at = NOW()
                    WHERE id = :id
                    """
                ),
                updates,
            )

    return {
        "checked": len(rows),
        "changed": len(updates),
        "mapped": sum(1 for item in updates if item["role"] != "Unknown"),
        "unknown": sum(1 for item in updates if item["role"] == "Unknown"),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Backfill vacancy/specialist roles using only the role dictionary.")
    parser.add_argument("--apply", action="store_true", help="Apply updates. Without this flag the script is a dry run.")
    args = parser.parse_args()

    database_url = os.environ.get("DATABASE_URL") or get_settings().DATABASE_URL
    engine = create_engine(database_url, pool_pre_ping=True)

    for table in ("vacancies", "specialists"):
        result = _remap_table(engine, table, apply=args.apply)
        mode = "applied" if args.apply else "dry-run"
        print(
            f"{table}: {mode}; checked={result['checked']}; "
            f"changed={result['changed']}; mapped={result['mapped']}; unknown={result['unknown']}"
        )


if __name__ == "__main__":
    main()
