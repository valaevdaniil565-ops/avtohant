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
    assert calls == [(engine, 10, "fetcher", None, "own-url"), (engine, 10, "fetcher", "own", "own-url")]


def test_list_matches_own_scope_queries_own_before_limit(monkeypatch):
    calls = []

    def fake_list_recent_matches(engine_arg, *, limit, source_fetcher, source_scope=None, own_bench_url=None):
        calls.append(source_scope)
        return [{"vacancy_id": "v", "specialist_id": "own"}]

    monkeypatch.setattr(matches, "get_engine", lambda: object())
    monkeypatch.setattr(matches, "get_setting", lambda engine_arg, key: "own-url")
    monkeypatch.setattr(matches, "get_source_fetcher", lambda: None)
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
    monkeypatch.setattr(matches, "list_recent_matches", fake_list_recent_matches)
    monkeypatch.setattr(
        matches,
        "list_live_own_bench_matches",
        lambda engine_arg, *, limit, own_bench_url=None: [{"vacancy_id": "v", "specialist_id": "live-own"}],
    )

    response = matches.list_matches(limit=10, scope="own")

    assert response["items"] == [{"vacancy_id": "v", "specialist_id": "live-own"}]
