"""Убрать мусорные «имена» из original_text / description специалистов.

Имя в БД не хранится отдельной колонкой — UI собирает ФИО из меток
«Имя:», «Column 1:» и source_meta. Заголовки секций таблиц («Описание проекта»,
«Требования к кандидату») попадали туда из‑за слабого мэппинга заголовков.

Скрипт чистит уже сохранённые тексты. Dry-run по умолчанию; --apply пишет.
"""

from __future__ import annotations

import argparse
import csv
import os
import re
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))
os.environ.setdefault("BOT_TOKEN", "1:test")
os.environ.setdefault("DATABASE_URL", "postgresql://x/y")

from sqlalchemy import create_engine, text

from app.services.specialist_quality import looks_like_garbage_person_name

URL = os.getenv("RECOMPUTE_DATABASE_URL")
if not URL:
    raise SystemExit(
        "RECOMPUTE_DATABASE_URL is required (a real DB connection string -- "
        "the DATABASE_URL default above is just a placeholder for settings import)"
    )
BACKUP = PROJECT_ROOT / "garbage_names_backup.csv"

_LABEL_LINE_RE = re.compile(
    r"(?im)^(?:Имя|ФИО|Name|Column\s*1|Кандидат|Специалист)\s*:\s*(.+)$"
)


def _scrub_text(value: str | None) -> tuple[str | None, list[str]]:
    if value is None:
        return None, []
    removed: list[str] = []
    lines_out: list[str] = []
    for line in str(value).splitlines():
        match = _LABEL_LINE_RE.match(line.strip())
        if match and looks_like_garbage_person_name(match.group(1)):
            removed.append(match.group(1).strip())
            continue
        lines_out.append(line)
    cleaned = "\n".join(lines_out)
    if cleaned == str(value):
        return value, []
    return cleaned, removed


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()

    engine = create_engine(URL, connect_args={"connect_timeout": 15})
    with engine.begin() as connection:
        rows = connection.execute(
            text(
                """
                SELECT id::text AS id, status, original_text, description
                FROM specialists
                WHERE status IN ('active', 'hidden')
                """
            )
        ).fetchall()

    changes: list[dict[str, str]] = []
    for row in rows:
        new_original, removed_o = _scrub_text(row.original_text)
        new_description, removed_d = _scrub_text(row.description)
        removed = removed_o + removed_d
        if not removed:
            continue
        changes.append(
            {
                "id": row.id,
                "status": row.status,
                "removed": " | ".join(dict.fromkeys(removed)),
                "original_text": new_original if new_original is not None else "",
                "description": new_description if new_description is not None else "",
            }
        )

    print(f"просмотрено: {len(rows)}")
    print(f"с мусорным именем в тексте: {len(changes)}")
    samples = {}
    for change in changes:
        samples[change["removed"]] = samples.get(change["removed"], 0) + 1
    print("топ значений:")
    for label, count in sorted(samples.items(), key=lambda item: -item[1])[:15]:
        print(f"  {count:4}  {label[:80]}")

    if not args.apply:
        print("\nпробный прогон: ничего не записано")
        return

    write_header = not BACKUP.exists()
    with BACKUP.open("a", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        if write_header:
            writer.writerow(["id", "status", "removed"])
        for change in changes:
            writer.writerow([change["id"], change["status"], change["removed"]])
    print(f"\nрезерв: {BACKUP.name}")

    with engine.begin() as connection:
        for change in changes:
            connection.execute(
                text(
                    """
                    UPDATE specialists
                    SET original_text = :original_text,
                        description = NULLIF(:description, ''),
                        updated_at = NOW()
                    WHERE id = CAST(:id AS uuid)
                    """
                ),
                change,
            )
    print(f"обновлено записей: {len(changes)}")


if __name__ == "__main__":
    main()
