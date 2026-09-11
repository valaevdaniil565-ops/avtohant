"""Пересчёт ролей у специалистов и вакансий по текущему словарю.

Без --apply только считает и показывает, что изменится.

Роль берём из сохранённого поля, а если словарь её не узнаёт — из исходного
текста: у строк из таблиц бенча в поле role лежит служебный заголовок
(«External source kind: google_sheet»), а настоящая роль написана в «Роль:».
"""

import argparse
import csv
import os
import re
import sys
from collections import Counter
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))
os.environ.setdefault("BOT_TOKEN", "1:test")
os.environ.setdefault("DATABASE_URL", "postgresql://x/y")

from sqlalchemy import create_engine, text

from app.services.role_catalog import get_default_role_dictionary, map_role

URL = os.getenv("RECOMPUTE_DATABASE_URL")
if not URL:
    raise SystemExit(
        "RECOMPUTE_DATABASE_URL is required (a real DB connection string -- "
        "the DATABASE_URL default above is just a placeholder for settings import)"
    )

# Поля исходного текста, в которых написана настоящая роль. «Специалицация» —
# опечатка в исходной таблице, встречается в 87 записях.
_ROLE_FIELD_RE = re.compile(
    r"(?:^|\n)\s*(?:Роль|Специализация|Специалицация|Должность)\s*:\s*([^\n]+)",
    re.IGNORECASE,
)
_GARBAGE_ROLE_RE = re.compile(r"^(?:External source|Unknown|Вакансия|-)\s*", re.IGNORECASE)


def role_candidates(stored_role: str, original_text: str) -> list[str]:
    """Сохранённая роль, затем первое поле роли из исходного текста.

    Дальше первого поля не идём: в одной строке таблицы таких полей несколько, и
    перебор до первого распознанного уводил C#-разработчиков в DevOps по
    случайному соседнему полю.
    """
    candidates: list[str] = []
    stored = str(stored_role or "").strip()
    if stored and not _GARBAGE_ROLE_RE.match(stored):
        candidates.append(stored)
    match = _ROLE_FIELD_RE.search(str(original_text or ""))
    if match:
        candidate = re.sub(r"\s+", " ", match.group(1)).strip()
        if candidate and candidate not in candidates:
            candidates.append(candidate)
    return candidates


def resolve_role(entries, stored_role: str, original_text: str):
    for candidate in role_candidates(stored_role, original_text):
        mapping = map_role(entries, role=candidate)
        if mapping.get("role_mapped"):
            return mapping, candidate
    return None, ""


def process(table: str, engine, entries, apply: bool) -> None:
    with engine.begin() as c:
        rows = c.execute(text(f"""
            SELECT id, role, specialty_number, original_text
            FROM {table}
        """)).fetchall()

    changes = []
    stats = Counter()
    transitions = Counter()

    for row in rows:
        stored = str(row.role or "").strip()
        mapping, used = resolve_role(entries, stored, row.original_text)
        was_mapped = row.specialty_number is not None
        if mapping is None:
            stats["осталось нераспознанным" if not was_mapped else "было распознано, стало нет"] += 1
            continue
        new_role = mapping["canonical_role"]
        new_number = mapping["specialty_number"]
        if new_role == stored and new_number == row.specialty_number:
            stats["без изменений"] += 1
            continue
        stats["изменится"] += 1
        transitions[f"{stored[:38]}  ->  {new_role}"] += 1
        changes.append({"id": row.id, "role": new_role, "specialty_number": new_number})

    print(f"\n===== {table}: {len(rows)} записей =====")
    for label, n in stats.most_common():
        print(f"  {label}: {n}")
    print(f"\n  топ изменений:")
    for label, n in transitions.most_common(20):
        print(f"    {n:>4}  {label}")

    if not apply:
        print(f"\n  пробный прогон: ничего не записано")
        return

    backup = PROJECT_ROOT / f"role_backup_{table}.csv"
    with engine.begin() as c, backup.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["id", "role", "specialty_number"])
        ids = [change["id"] for change in changes]
        for chunk_start in range(0, len(ids), 500):
            chunk = ids[chunk_start : chunk_start + 500]
            for row in c.execute(
                text(f"SELECT id, role, specialty_number FROM {table} WHERE id = ANY(:ids)"),
                {"ids": chunk},
            ):
                writer.writerow([row.id, row.role, row.specialty_number])
    print(f"\n  прежние значения сохранены: {backup.name}")

    with engine.begin() as c:
        for chunk_start in range(0, len(changes), 200):
            chunk = changes[chunk_start : chunk_start + 200]
            c.execute(
                text(f"""
                    UPDATE {table}
                    SET role = :role, specialty_number = :specialty_number, updated_at = NOW()
                    WHERE id = :id
                """),
                chunk,
            )
    print(f"\n  записано изменений: {len(changes)}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply", action="store_true", help="записать изменения в базу")
    args = parser.parse_args()

    engine = create_engine(URL, connect_args={"connect_timeout": 15})
    entries = get_default_role_dictionary()
    print(f"записей в словаре: {len(entries)}")

    for table in ("specialists", "vacancies"):
        process(table, engine, entries, args.apply)


if __name__ == "__main__":
    main()
