from fastapi import HTTPException
import inspect

from backend.app.api.routes import matches
from app.use_cases import matching as matching_use_cases


def test_match_threshold_is_seventy_percent_for_all_sources():
    assert matching_use_cases.MIN_MATCH_SCORE == 0.70
    assert matching_use_cases.OWN_BENCH_MATCH_THRESHOLD == 0.70
    assert matching_use_cases.MATCH_THRESHOLD == 0.70

    below = {"sim": 0.69, "is_own_bench_source": True}
    at_threshold = {"sim": 0.70, "is_own_bench_source": False}

    assert not matching_use_cases.passes_match_threshold(below)
    assert matching_use_cases.passes_match_threshold(at_threshold)


def test_own_bench_condition_uses_valid_active_registry_without_url_filter():
    condition = matching_use_cases._own_bench_specialist_condition_sql(include_own_url=True, specialist_alias="s")

    assert "own_specialists_registry" in condition
    assert "reg.is_active = TRUE" in condition
    assert "parse_status" in condition
    assert "resume_url" in condition
    assert "cv_url" in condition
    assert "blocked_reg.is_active = FALSE" in condition
    assert "blocked_reg.last_error" in condition
    assert "hidden_registry_row" in condition
    assert "on[[:space:]]+project" in condition
    assert "own_url" not in condition


def test_active_vacancy_filter_excludes_obvious_chat_noise():
    condition = matching_use_cases._active_vacancy_filter_sql("v")

    assert "COALESCE(v.status, 'active') <> 'hidden'" in condition
    assert "\u0432\u0438\u0434\u043e\u0441\u0438\u043a\u043e\u0432 \u043d\u0435\u0442" in condition
    assert "\u0434\u0430\u0439\u0442\u0435 \u0440\u0435\u0430\u043a\u0446\u0438\u044e" in condition
    assert "\u0430\u043a\u0442\u0443\u0430\u043b\u044c\u043d\u044b\u0435 \u0437\u0430\u043f\u0440\u043e\u0441\u044b" in condition
    assert "LOWER(BTRIM(COALESCE(v.role, ''))) = 's'" in condition
    assert "LOWER(BTRIM(COALESCE(v.role, ''))) = E'\\\\'" in condition


def test_visible_specialist_filter_treats_null_status_as_visible():
    condition = matching_use_cases._visible_specialist_filter_sql("s")

    assert "COALESCE(s.status, 'active') <> 'hidden'" in condition
    assert "s.status='active'" not in condition


def test_visible_specialist_filter_requires_cv_even_for_table_specialists():
    condition = matching_use_cases._visible_specialist_filter_sql("s")

    assert "own_specialists_registry own_visible_reg" in condition
    assert "table_src.source_meta -> 'row_map' IS NOT NULL" in condition
    assert "sources cv_src" in condition
    assert "resume_url" in condition
    assert "cv_url" in condition
    assert "COALESCE(cv_src.external_url" not in condition
    status_pos = condition.find("COALESCE(s.status, 'active') <> 'hidden'")
    cv_pos = condition.find("sources cv_src")
    table_pos = condition.find("table_src.source_meta -> 'row_map' IS NOT NULL")
    assert 0 <= status_pos < cv_pos < table_pos


def test_listed_specialist_filter_requires_cv():
    condition = matching_use_cases._listed_specialist_filter_sql("s")

    assert "COALESCE(s.status, 'active') <> 'hidden'" in condition
    assert "sources cv_src" in condition
    assert "own_specialists_registry cv_reg" in condition
    assert "резюме" in condition


def test_rank_specialist_hits_marks_source_based_own_bench():
    ranked, has_own = matching_use_cases.rank_specialist_hits(
        {"role": "Python Developer", "stack": ["Python"], "grade": "Middle"},
        [
            {
                "id": "own-source",
                "role": "Python Developer",
                "stack": ["Python"],
                "grade": "Middle",
                "is_internal": False,
                "is_own_bench_source": True,
            }
        ],
    )

    assert [hit["id"] for hit in ranked] == ["own-source"]
    assert has_own is True


def test_prefer_own_bench_hits_keeps_partners_after_our_specialists():
    ordered = matching_use_cases.prefer_own_bench_hits(
        [
            {"id": "partner-high", "sim": 0.99, "is_own_bench_source": False, "is_internal": False},
            {"id": "own-mid", "sim": 0.72, "is_own_bench_source": True, "is_internal": True},
            {"id": "partner-mid", "sim": 0.88, "is_own_bench_source": False},
            {"id": "own-low", "sim": 0.71, "is_own_bench_source": True},
        ]
    )

    assert [hit["id"] for hit in ordered] == ["own-mid", "own-low", "partner-high", "partner-mid"]


def test_match_queries_order_own_bench_before_partners():
    import inspect

    own_first = matching_use_cases._own_bench_first_order_sql("own_flag")
    assert "THEN 0 ELSE 1 END" in own_first
    assert "own_flag" in own_first
    assert "_own_bench_first_order_sql" in inspect.getsource(matching_use_cases.search_specialists)
    assert "_own_bench_first_order_sql" in inspect.getsource(matching_use_cases.list_recent_matches)
    assert "_own_bench_first_order_sql" in inspect.getsource(matching_use_cases.list_stored_specialist_matches_for_vacancy)
    assert "_own_bench_first_order_sql" in inspect.getsource(matching_use_cases.list_active_specialists_for_matching)


def test_rank_specialists_rejects_python_developer_for_tester_vacancy():
    vacancy = {
        "role": "Unknown",
        "stack": ["Python", "SQL", "Linux"],
        "grade": "Middle",
        "original_text": "Ищем тестировщика QA Middle\nСтек: Python, SQL",
        "description": "ручное тестирование веб-приложений",
    }
    ranked, _ = matching_use_cases.rank_specialist_hits(
        vacancy,
        [
            {
                "id": "python-dev",
                "role": "Python-разработчик",
                "stack": ["Python", "Django"],
                "grade": "Junior+",
                "sim": 0.9,
                "is_own_bench_source": True,
                "name": "Даниил В.",
            },
            {
                "id": "qa-manual",
                "role": "Тестировщик (QA): ручное тестирование",
                "stack": ["Manual", "QA Engineer"],
                "grade": "Middle",
                "sim": 0.8,
                "is_own_bench_source": True,
                "name": "Ростислав В.",
            },
        ],
    )

    assert [hit["id"] for hit in ranked] == ["qa-manual"]


def test_rank_specialists_keeps_python_developer_when_jd_mentions_tests():
    vacancy = {
        "role": "Python-разработчик",
        "stack": ["Python", "Django"],
        "grade": "Middle",
        "description": "писать автотесты на pytest, покрывать сервисы",
    }
    ranked, _ = matching_use_cases.rank_specialist_hits(
        vacancy,
        [
            {
                "id": "python-dev",
                "role": "Python-разработчик",
                "stack": ["Python", "Django"],
                "grade": "Junior+",
                "sim": 0.9,
            },
            {
                "id": "qa-manual",
                "role": "Тестировщик (QA): ручное тестирование",
                "stack": ["Manual", "QA Engineer"],
                "grade": "Middle",
                "sim": 0.9,
            },
        ],
    )

    assert [hit["id"] for hit in ranked] == ["python-dev"]


def test_list_matches_default_uses_one_query(monkeypatch):
    engine = object()
    calls = []

    def fake_list_recent_matches(engine_arg, *, limit, source_fetcher, source_scope=None, own_bench_url=None, **kwargs):
        calls.append((engine_arg, limit, source_fetcher, source_scope, own_bench_url, kwargs.get("offset", 0)))
        return [
            {
                "vacancy_id": "vacancy-partner",
                "specialist_id": "specialist-partner",
                "is_internal": False,
                "is_own_bench_source": False,
            }
        ]

    monkeypatch.setattr(matches, "get_engine", lambda: engine)
    monkeypatch.setattr(matches, "get_effective_own_bench_source_url", lambda engine_arg: "own-url")
    monkeypatch.setattr(matches, "get_source_fetcher", lambda: "fetcher")
    monkeypatch.setattr(matches, "ensure_own_specialists_registry_table", lambda engine_arg: None)
    monkeypatch.setattr(matches, "_ensure_match_feedback_storage", lambda engine_arg: None)
    monkeypatch.setattr(matches, "list_recent_matches", fake_list_recent_matches)
    monkeypatch.setattr(matches, "count_recent_matches", lambda *args, **kwargs: 1)

    response = matches.list_matches(with_live_refs=True, limit=10, scope=None)

    assert response["items"] == [
        {
            "vacancy_id": "vacancy-partner",
            "specialist_id": "specialist-partner",
            "is_internal": False,
            "is_own_bench_source": False,
        }
    ]
    assert response["limit"] == 10
    assert response["offset"] == 0
    assert response["total"] == 1
    assert calls == [(engine, 10, "fetcher", None, "own-url", 0)]


def test_list_matches_own_scope_queries_own_before_limit(monkeypatch):
    calls = []

    def fake_list_recent_matches(engine_arg, *, limit, source_fetcher, source_scope=None, own_bench_url=None, **kwargs):
        calls.append(source_scope)
        return [{"vacancy_id": "v", "specialist_id": "own"}]

    engine = object()

    monkeypatch.setattr(matches, "get_engine", lambda: engine)
    monkeypatch.setattr(matches, "get_effective_own_bench_source_url", lambda engine_arg: "own-url")
    monkeypatch.setattr(matches, "get_source_fetcher", lambda: None)
    monkeypatch.setattr(matches, "ensure_own_specialists_registry_table", lambda engine_arg: None)
    monkeypatch.setattr(matches, "_ensure_match_feedback_storage", lambda engine_arg: None)
    monkeypatch.setattr(matches, "list_recent_matches", fake_list_recent_matches)
    monkeypatch.setattr(matches, "count_recent_matches", lambda *args, **kwargs: 1)

    response = matches.list_matches(limit=10, scope="own")

    assert response["items"] == [{"vacancy_id": "v", "specialist_id": "own"}]
    assert response["total"] == 1
    assert calls == ["own"]


def test_list_matches_own_scope_does_not_fall_back_to_live_matches(monkeypatch):
    engine = object()

    def fake_list_recent_matches(engine_arg, *, limit, source_fetcher, source_scope=None, own_bench_url=None, **kwargs):
        return []

    monkeypatch.setattr(matches, "get_engine", lambda: engine)
    monkeypatch.setattr(matches, "get_effective_own_bench_source_url", lambda engine_arg: "own-url")
    monkeypatch.setattr(matches, "get_source_fetcher", lambda: None)
    monkeypatch.setattr(matches, "ensure_own_specialists_registry_table", lambda engine_arg: None)
    monkeypatch.setattr(matches, "_ensure_match_feedback_storage", lambda engine_arg: None)
    monkeypatch.setattr(matches, "list_recent_matches", fake_list_recent_matches)
    monkeypatch.setattr(matches, "count_recent_matches", lambda *args, **kwargs: 0)

    response = matches.list_matches(limit=10, scope="own")

    assert response["items"] == []
    assert response["total"] == 0


def test_reject_feedback_requires_reason():
    try:
        matches._normalize_match_feedback_payload(matches.MatchFeedbackRequest(action="reject"))
    except HTTPException as exc:
        assert exc.status_code == 400
        assert exc.detail == "reject_reason_required"
    else:
        raise AssertionError("reject without reason must fail")


def test_reject_feedback_other_requires_comment():
    try:
        matches._normalize_match_feedback_payload(
            matches.MatchFeedbackRequest(action="reject", reason_code="other")
        )
    except HTTPException as exc:
        assert exc.status_code == 400
        assert exc.detail == "reject_comment_required_for_other"
    else:
        raise AssertionError("other reject reason without comment must fail")


def test_reject_feedback_normalizes_learning_payload():
    normalized = matches._normalize_match_feedback_payload(
        matches.MatchFeedbackRequest(
            action="reject",
            reason_code="stack_mismatch",
            reason_text="",
            comment="  стек не совпал  ",
            score=1.5,
            rank=0,
        )
    )

    assert normalized["feedback"] == "rejected"
    assert normalized["reason_code"] == "stack_mismatch"
    assert normalized["reason_text"] == matches.REJECT_REASON_LABELS["stack_mismatch"]
    assert normalized["comment"] == "стек не совпал"
    assert normalized["score"] == 1.0
    assert normalized["rank"] == 1


def test_approve_feedback_clears_reject_reason():
    normalized = matches._normalize_match_feedback_payload(
        matches.MatchFeedbackRequest(
            action="approve",
            reason_code="bad_vacancy",
            reason_text="wrong",
            comment="ignore",
            score=0.75,
            rank=4,
        )
    )

    assert normalized["feedback"] == "approved"
    assert normalized["reason_code"] == ""
    assert normalized["reason_text"] == ""
    assert normalized["comment"] == ""
    assert normalized["score"] == 0.75
    assert normalized["rank"] == 4


def test_list_recent_matches_keeps_nameless_own_bench_and_funnel_vacancies():
    source = inspect.getsource(matching_use_cases.list_recent_matches)

    assert "_has_own_bench_display_name" not in source
    assert "наша воронка" in source
    assert "funnel_match_src" in source
    assert "specialty_number IS NOT NULL" in source
    assert "WITH page AS" in source
    assert "OFFSET :page_offset" in source
    assert "int(limit) * 4" not in source
