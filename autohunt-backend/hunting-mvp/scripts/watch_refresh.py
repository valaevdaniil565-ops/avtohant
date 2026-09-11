"""Показывает свежие прогоны из таблицы jobs: длительность, статус, ошибки.

Нужен, чтобы наблюдать за обновлением со стороны базы, когда HTTP-порт
приложения недоступен.

  python scripts/watch_refresh.py           последние прогоны
  python scripts/watch_refresh.py --since "2026-08-26 17:00"
"""

import argparse
import os
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))
os.environ.setdefault("BOT_TOKEN", "1:test")
os.environ.setdefault("DATABASE_URL", "postgresql://x/y")

from sqlalchemy import create_engine, text

URL = os.getenv("RECOMPUTE_DATABASE_URL")
if not URL:
    raise SystemExit(
        "RECOMPUTE_DATABASE_URL is required (a real DB connection string -- "
        "the DATABASE_URL default above is just a placeholder for settings import)"
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--since", default=None, help="показать прогоны позже этого времени")
    parser.add_argument("--limit", type=int, default=12)
    args = parser.parse_args()

    engine = create_engine(URL, connect_args={"connect_timeout": 15})
    with engine.begin() as c:
        print("=== часы базы ===")
        print(f"  сейчас: {c.execute(text('SELECT NOW()')).scalar()}")

        print("\n=== свежесть данных ===")
        row = c.execute(text("""
            SELECT
              (SELECT MAX(message_date) FROM tg_messages_raw) AS newest_message,
              (SELECT COUNT(*) FROM tg_messages_raw) AS raw_messages,
              (SELECT COUNT(*) FROM vacancies) AS vacancies,
              (SELECT COUNT(*) FROM vacancies WHERE pipeline_stage = 'inbox') AS inbox,
              (SELECT COUNT(*) FROM specialists WHERE status = 'active') AS active_specialists,
              (SELECT COUNT(*) FROM matches) AS matches
        """)).fetchone()
        print(f"  самое свежее сообщение Telegram: {row.newest_message}")
        print(f"  сырых сообщений={row.raw_messages}  вакансий={row.vacancies} (во «Новых»={row.inbox})")
        print(f"  активных специалистов={row.active_specialists}  совпадений={row.matches}")

        where = "WHERE started_at > :since" if args.since else ""
        params = {"since": args.since} if args.since else {}
        print(f"\n=== прогоны {'после ' + args.since if args.since else '(последние)'} ===")
        rows = c.execute(
            text(f"""
                SELECT kind, status, started_at, finished_at,
                       ROUND(EXTRACT(EPOCH FROM (COALESCE(finished_at, NOW()) - started_at))::numeric, 0) AS secs,
                       error, result
                FROM jobs
                {where}
                ORDER BY started_at DESC NULLS LAST
                LIMIT {args.limit}
            """),
            params,
        ).fetchall()
        if not rows:
            print("  прогонов нет")
        for r in rows:
            running = "" if r.finished_at else "  <-- ИДЁТ СЕЙЧАС"
            print(f"\n  {str(r.started_at)[:19]}  {r.kind:24} {r.status:10} {r.secs}s{running}")
            if r.error:
                print(f"      ошибка: {str(r.error)[:220]}")
            result = r.result if isinstance(r.result, dict) else {}
            errors = result.get("errors") or []
            for message in errors[:6]:
                print(f"      - {str(message)[:190]}")
            counts = {
                key: result[key]
                for key in ("imported_vacancies", "tg_raw_messages", "updated_matches", "closed_vacancies")
                if key in result
            }
            if counts:
                print(f"      итоги: {counts}")

        print("\n=== есть ли ещё та SQL-ошибка апсерта ===")
        n = c.execute(text("""
            SELECT COUNT(*) FROM jobs
            WHERE result::text LIKE '%syntax error at or near%'
              AND started_at > NOW() - INTERVAL '2 days'
        """)).scalar()
        print(f"  прогонов с syntax error за 2 дня: {n}")


if __name__ == "__main__":
    main()
