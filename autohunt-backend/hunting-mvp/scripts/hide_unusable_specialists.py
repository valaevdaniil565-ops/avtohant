"""Скрывает активные карточки специалистов, которые нельзя показывать в подборе.

Правило то же, что применяет импорт (app/services/specialist_quality.py): нет
ссылки на резюме либо это строка о компании-партнёре, а не о человеке. Скрипт
нужен для разовой зачистки того, что уже лежит в базе, — дальше правило
поддерживает импорт сам.

Скрываем, а не удаляем: решение обратимо, а из выдачи и мэтчинга скрытые записи
уходят так же, как удалённые.

  python scripts/hide_unusable_specialists.py            пробный прогон
  python scripts/hide_unusable_specialists.py --apply    записать
  python scripts/hide_unusable_specialists.py --revert   вернуть прежние статусы
"""

import argparse
import csv
import os
import sys
from collections import Counter
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))
os.environ.setdefault("BOT_TOKEN", "1:test")
os.environ.setdefault("DATABASE_URL", "postgresql://x/y")

from sqlalchemy import create_engine, text

from app.services.specialist_quality import specialist_hide_reason

URL = os.getenv("RECOMPUTE_DATABASE_URL")
if not URL:
    raise SystemExit(
        "RECOMPUTE_DATABASE_URL is required (a real DB connection string -- "
        "the DATABASE_URL default above is just a placeholder for settings import)"
    )
BACKUP = PROJECT_ROOT / "hidden_specialists_backup.csv"


def hide(engine, apply: bool) -> None:
    with engine.begin() as c:
        rows = c.execute(text("""
            SELECT id, role, status, description, original_text
            FROM specialists
            WHERE status = 'active'
        """)).fetchall()

    targets = []
    reasons = Counter()
    for row in rows:
        reason = specialist_hide_reason(row.description, row.original_text)
        if reason is None:
            continue
        targets.append(row)
        reasons[reason] += 1

    print(f"незакрытых специалистов: {len(rows)}")
    print(f"под скрытие: {len(targets)}")
    print(f"останется видимыми: {len(rows) - len(targets)}")
    print("\nпо причине:")
    for reason, n in reasons.most_common():
        print(f"  {reason}: {n}")

    if not apply:
        print("\nпробный прогон: ничего не записано")
        return

    write_header = not BACKUP.exists()
    with BACKUP.open("a", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        if write_header:
            writer.writerow(["id", "status"])
        for row in targets:
            writer.writerow([row.id, row.status])
    print(f"\nпрежние статусы дописаны в {BACKUP.name}")

    ids = [row.id for row in targets]
    with engine.begin() as c:
        for start in range(0, len(ids), 500):
            c.execute(
                text("""
                    UPDATE specialists
                    SET status = 'hidden', updated_at = NOW()
                    WHERE id = ANY(:ids)
                """),
                {"ids": ids[start : start + 500]},
            )
    print(f"скрыто записей: {len(ids)}")


def revert(engine) -> None:
    if not BACKUP.exists():
        print(f"копии {BACKUP.name} нет, возвращать нечего")
        return
    with BACKUP.open(encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    with engine.begin() as c:
        for row in rows:
            c.execute(
                text("""
                    UPDATE specialists
                    SET status = :status, updated_at = NOW()
                    WHERE id = :id
                """),
                {"id": row["id"], "status": row["status"]},
            )
    print(f"возвращено записей: {len(rows)}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply", action="store_true", help="записать изменения")
    parser.add_argument("--revert", action="store_true", help="вернуть прежние статусы")
    args = parser.parse_args()

    engine = create_engine(URL, connect_args={"connect_timeout": 15})
    if args.revert:
        revert(engine)
        return
    hide(engine, args.apply)


if __name__ == "__main__":
    main()
