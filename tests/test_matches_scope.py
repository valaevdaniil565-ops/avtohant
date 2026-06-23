from fastapi import HTTPException

from backend.app.api.routes import matches
from app.use_cases import matching as matching_use_cases


def test_own_bench_match_threshold_is_lower_than_partner_threshold():
    own_hit = {
        "sim": matching_use_cases.OWN_BENCH_MATCH_THRESHOLD,
        "is_own_bench_source": True,
    }
    partner_hit = {
        "sim": matching_use_cases.OWN_BENCH_MATCH_THRESHOLD,
        "is_own_bench_source": False,
    }

    assert matching_use_cases.passes_match_threshold(own_hit)
    assert not matching_use_cases.passes_match_threshold(partner_hit)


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

    assert "v.status='active'" in condition
    assert "\u0432\u0438\u0434\u043e\u0441\u0438\u043a\u043e\u0432 \u043d\u0435\u0442" in condition
    assert "\u0434\u0430\u0439\u0442\u0435 \u0440\u0435\u0430\u043a\u0446\u0438\u044e" in condition
    assert "\u0430\u043a\u0442\u0443\u0430\u043b\u044c\u043d\u044b\u0435 \u0437\u0430\u043f\u0440\u043e\u0441\u044b" in condition
    assert "LOWER(BTRIM(COALESCE(v.role, ''))) = 's'" in condition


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


def test_list_matches_default_supplements_own_scope(monkeypatch):
    engine = object()
    calls = []

    def fake_list_recent_matches(engine_arg, *, limit, source_fetcher, source_scope=None, own_bench_url=None):
        calls.append((engine_arg, limit, source_fetcher, source_scope, own_bench_url))
        if source_scope == "own":
            return [
                {
                    "vacancy_id": "vacancy-own",
                    "specialist_id": "specialist-own",
                    "is_internal": True,
                    "is_own_bench_source": True,
                }
            ]
        return [
            {
                "vacancy_id": "vacancy-partner",
                "specialist_id": "specialist-partner",
                "is_internal": False,
                "is_own_bench_source": False,
            }
        ]

    monkeypatch.setattr(matches, "get_engine", lambda: engine)
    monkeypatch.setattr(matches, "get_setting", lambda engine_arg, key: "own-url")
    monkeypatch.setattr(matches, "get_source_fetcher", lambda: "fetcher")
    monkeypatch.setattr(matches, "ensure_own_specialists_registry_table", lambda engine_arg: None)
    monkeypatch.setattr(matches, "_ensure_match_feedback_storage", lambda engine_arg: None)
    monkeypatch.setattr(matches, "list_recent_matches", fake_list_recent_matches)

    response = matches.list_matches(with_live_refs=True, limit=10, scope=None)

    assert response["items"] == [
        {
            "vacancy_id": "vacancy-partner",
            "specialist_id": "specialist-partner",
            "is_internal": False,
            "is_own_bench_source": False,
        },
        {
            "vacancy_id": "vacancy-own",
            "specialist_id": "specialist-own",
            "is_internal": True,
            "is_own_bench_source": True,
        },
    ]
    assert calls == [
        (engine, 10, "fetcher", None, "own-url"),
        (engine, 10, "fetcher", "own", "own-url"),
        (engine, 10, "fetcher", "partner", "own-url"),
    ]


def test_list_matches_own_scope_queries_own_before_limit(monkeypatch):
    calls = []

    def fake_list_recent_matches(engine_arg, *, limit, source_fetcher, source_scope=None, own_bench_url=None):
        calls.append(source_scope)
        return [{"vacancy_id": "v", "specialist_id": "own"}]

    engine = object()

    monkeypatch.setattr(matches, "get_engine", lambda: engine)
    monkeypatch.setattr(matches, "get_setting", lambda engine_arg, key: "own-url")
    monkeypatch.setattr(matches, "get_source_fetcher", lambda: None)
    monkeypatch.setattr(matches, "ensure_own_specialists_registry_table", lambda engine_arg: None)
    monkeypatch.setattr(matches, "_ensure_match_feedback_storage", lambda engine_arg: None)
    monkeypatch.setattr(matches, "list_recent_matches", fake_list_recent_matches)

    response = matches.list_matches(limit=10, scope="own")

    assert response["items"] == [{"vacancy_id": "v", "specialist_id": "own"}]
    assert calls == ["own"]


def test_list_matches_own_scope_falls_back_to_live_matches(monkeypatch):
    engine = object()

    def fake_list_recent_matches(engine_arg, *, limit, source_fetcher, source_scope=None, own_bench_url=None):
        return []

    monkeypatch.setattr(matches, "get_engine", lambda: engine)
    monkeypatch.setattr(matches, "get_setting", lambda engine_arg, key: "own-url")
    monkeypatch.setattr(matches, "get_source_fetcher", lambda: None)
    monkeypatch.setattr(matches, "ensure_own_specialists_registry_table", lambda engine_arg: None)
    monkeypatch.setattr(matches, "_ensure_match_feedback_storage", lambda engine_arg: None)
    monkeypatch.setattr(matches, "list_recent_matches", fake_list_recent_matches)
    monkeypatch.setattr(
        matches,
        "list_live_own_bench_matches",
        lambda engine_arg, *, limit, own_bench_url=None: [{"vacancy_id": "v", "specialist_id": "live-own"}],
    )

    response = matches.list_matches(limit=10, scope="own")

    assert response["items"] == [{"vacancy_id": "v", "specialist_id": "live-own"}]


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
