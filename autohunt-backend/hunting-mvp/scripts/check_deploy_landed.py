"""Проверка со стороны базы: доехали ли до прода правки из master.

Прямого HTTP-доступа к сервису нет, поэтому смотрим на следы работы кода:
  * подключения к базе — работает ли сервис вообще;
  * SQL-ошибка апсерта вакансий — она есть только в старом коде;
  * специалисты без резюме — новый код держит их скрытыми при каждом импорте,
    старый возвращал их в активные.
"""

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

MY_VPN_ADDRESS = "192.168.189.38"


def main() -> None:
    engine = create_engine(URL, connect_args={"connect_timeout": 15})
    with engine.begin() as c:
        print(f"время базы: {c.execute(text('SELECT NOW()')).scalar()}")

        print("\n=== работает ли сервис ===")
        rows = c.execute(
            text(
                """
                SELECT COALESCE(client_addr::text, 'локально') AS addr, COUNT(*) AS n
                FROM pg_stat_activity
                WHERE datname = 'autorecruiter'
                GROUP BY addr ORDER BY n DESC
                """
            )
        ).fetchall()
        foreign = [r for r in rows if MY_VPN_ADDRESS not in r.addr]
        for r in rows:
            mine = "  (это я через VPN)" if MY_VPN_ADDRESS in r.addr else "  <-- сервис"
            print(f"  {r.addr:20} подключений={r.n}{mine}")
        print(
            "  ВЫВОД: сервис подключён к базе"
            if foreign
            else "  ВЫВОД: подключений сервиса нет — приложение не работает"
        )

        print("\n=== последняя активность кода ===")
        row = c.execute(
            text(
                """
                SELECT
                  (SELECT MAX(updated_at) FROM specialists) AS specialists,
                  (SELECT MAX(updated_at) FROM vacancies) AS vacancies,
                  (SELECT MAX(started_at) FROM jobs) AS newest_job,
                  (SELECT MAX(message_date) FROM tg_messages_raw) AS newest_message
                """
            )
        ).fetchone()
        print(f"  специалистов трогали:   {str(row.specialists)[:19]}")
        print(f"  вакансии трогали:       {str(row.vacancies)[:19]}")
        print(f"  последний прогон:       {str(row.newest_job)[:19]}")
        print(f"  свежее сообщение TG:    {str(row.newest_message)[:19]}")

        print("\n=== признак старого кода: SQL-ошибка апсерта вакансий ===")
        row = c.execute(
            text(
                """
                SELECT
                  COUNT(*) FILTER (WHERE started_at > NOW() - INTERVAL '1 day') AS last_day,
                  MAX(started_at) AS newest
                FROM jobs
                WHERE result::text LIKE '%syntax error at or near%'
                """
            )
        ).fetchone()
        print(f"  прогонов с этой ошибкой за сутки: {row.last_day}")
        print(f"  последний раз она встречалась:     {str(row.newest)[:19]}")

        print("\n=== признак нового кода: специалисты без резюме остаются скрытыми ===")
        row = c.execute(
            text(
                """
                SELECT
                  COUNT(*) FILTER (WHERE status = 'active') AS active,
                  COUNT(*) FILTER (WHERE status = 'hidden') AS hidden,
                  COUNT(*) FILTER (WHERE status = 'hired') AS hired
                FROM specialists
                """
            )
        ).fetchone()
        print(f"  активных={row.active}  скрытых={row.hidden}  нанятых={row.hired}")
        print("  ожидание: активных остаётся 326; рост означает, что работает старый код")

        print("\n=== последние прогоны ===")
        rows = c.execute(
            text(
                """
                SELECT kind, status, started_at,
                       ROUND(EXTRACT(EPOCH FROM (COALESCE(finished_at, NOW()) - started_at))::numeric, 0) AS secs,
                       error
                FROM jobs
                ORDER BY started_at DESC NULLS LAST
                LIMIT 6
                """
            )
        ).fetchall()
        if not rows:
            print("  прогонов нет")
        for r in rows:
            print(f"  {str(r.started_at)[:19]}  {r.kind:22} {r.status:10} {r.secs}s")
            if r.error:
                print(f"      ошибка: {str(r.error)[:200]}")


if __name__ == "__main__":
    main()
