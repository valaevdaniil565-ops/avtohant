"""SQL в репозитории собирается вручную, и опечатка в нём падает только в проде.

Живой пример: `WHEN EXCLUDED.status IN ('closed',)` — лишняя запятая ломала
апсерт вакансии, из-за чего повторный импорт уже известной вакансии не сохранялся.
"""

import re
from pathlib import Path

import pytest

APP_ROOT = Path(__file__).resolve().parents[1] / "app"

_TRIPLE_QUOTED_RE = re.compile(r'"""(.*?)"""', re.DOTALL)
_SQL_STATEMENT_RE = re.compile(r"(?i)\b(select|insert\s+into|update\s+\w+\s+set|delete\s+from)\b")
_TRAILING_COMMA_IN_LIST_RE = re.compile(r"IN\s*\('[^()]*,\s*\)", re.IGNORECASE)
_DANGLING_COMMA_RE = re.compile(r",\s*(?:FROM|WHERE|GROUP\s+BY|ORDER\s+BY|RETURNING)\b", re.IGNORECASE)


def _sql_blocks(path: Path) -> list[str]:
    source = path.read_text(encoding="utf-8")
    return [block for block in _TRIPLE_QUOTED_RE.findall(source) if _SQL_STATEMENT_RE.search(block)]


def _files_with_sql() -> list[Path]:
    return sorted(path for path in APP_ROOT.rglob("*.py") if _sql_blocks(path))


SQL_FILES = _files_with_sql()


def test_sql_blocks_are_actually_found():
    """Если извлечение SQL сломается, проверки ниже станут пустыми и бесполезными."""
    assert len(SQL_FILES) >= 3


@pytest.mark.parametrize("path", SQL_FILES, ids=lambda path: path.name)
def test_sql_has_no_trailing_comma_in_an_in_list(path):
    broken = [
        block for block in _sql_blocks(path) if _TRAILING_COMMA_IN_LIST_RE.search(block)
    ]

    assert not broken, f"{path.name}: список IN с лишней запятой"


@pytest.mark.parametrize("path", SQL_FILES, ids=lambda path: path.name)
def test_sql_has_no_dangling_comma_before_a_clause(path):
    broken = [block for block in _sql_blocks(path) if _DANGLING_COMMA_RE.search(block)]

    assert not broken, f"{path.name}: запятая перед ключевым словом"


def test_the_guard_catches_the_bug_it_was_written_for():
    """Регрессия: именно такая строка ломала прод."""
    broken_sql = "UPDATE vacancies SET status = CASE WHEN EXCLUDED.status IN ('closed',) THEN 1 END"

    assert _TRAILING_COMMA_IN_LIST_RE.search(broken_sql)
    assert not _TRAILING_COMMA_IN_LIST_RE.search(broken_sql.replace("IN ('closed',)", "= 'closed'"))
