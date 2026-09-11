from __future__ import annotations

from app.use_cases import matching


class _FakeResult:
    def __init__(self, *, rowcount: int = 0, rows: list[dict] | None = None):
        self.rowcount = rowcount
        self._rows = rows or []

    def mappings(self):
        return self

    def all(self):
        return self._rows


class _FakeConnection:
    def __init__(self, existing_rows: list[dict]):
        self.existing_rows = existing_rows
        self.deleted = False
        self.inserted: list[dict] = []

    def execute(self, statement, params=None):
        sql = str(statement)
        if "ALTER TABLE matches" in sql:
            return _FakeResult()
        if "SELECT" in sql and "FROM matches" in sql:
            return _FakeResult(rows=self.existing_rows)
        if "DELETE FROM matches" in sql:
            self.deleted = True
            return _FakeResult(rowcount=len(self.existing_rows))
        if "INSERT INTO matches" in sql:
            self.inserted.extend(params or [])
            return _FakeResult(rowcount=len(params or []))
        return _FakeResult()


class _FakeBegin:
    def __init__(self, connection: _FakeConnection):
        self.connection = connection

    def __enter__(self):
        return self.connection

    def __exit__(self, exc_type, exc, tb):
        return False


class _FakeEngine:
    def __init__(self, connection: _FakeConnection):
        self.connection = connection

    def begin(self):
        return _FakeBegin(self.connection)


def test_replace_matches_for_rebuild_removes_old_pairs_and_keeps_feedback():
    old_kept = {
        "vacancy_id": "vacancy-1",
        "specialist_id": "specialist-1",
        "hr_feedback": "approved",
        "hr_feedback_reason": "ok",
        "hr_feedback_comment": "works",
        "hr_feedback_at": "2026-06-29T10:00:00Z",
    }
    old_removed = {
        "vacancy_id": "vacancy-1",
        "specialist_id": "specialist-old",
        "hr_feedback": "rejected",
        "hr_feedback_reason": "stack_mismatch",
        "hr_feedback_comment": "old strategy",
        "hr_feedback_at": "2026-06-28T10:00:00Z",
    }
    connection = _FakeConnection([old_kept, old_removed])
    result = matching.replace_matches_for_rebuild(
        _FakeEngine(connection),
        vacancy_ids=["vacancy-1"],
        match_rows=[
            {"vacancy_id": "vacancy-1", "specialist_id": "specialist-1", "score": 0.91, "rank": 1},
            {"vacancy_id": "vacancy-1", "specialist_id": "specialist-2", "score": 0.74, "rank": 2},
        ],
    )

    assert connection.deleted
    assert result == {"replaced_matches": 2, "removed_matches": 1, "updated_matches": 2}
    assert [row["specialist_id"] for row in connection.inserted] == ["specialist-1", "specialist-2"]
    assert connection.inserted[0]["hr_feedback"] == "approved"
    assert connection.inserted[0]["hr_feedback_reason"] == "ok"
    assert connection.inserted[1]["hr_feedback"] == ""
