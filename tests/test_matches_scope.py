from backend.app.api.routes import matches


def test_list_matches_default_supplements_own_scope(monkeypatch):
    engine = object()
    calls = []

    def fake_list_recent_matches(engine_arg, *, limit, source_fetcher, source_scope=None):
        calls.append((engine_arg, limit, source_fetcher, source_scope))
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
    assert calls == [(engine, 10, "fetcher", None), (engine, 10, "fetcher", "own")]


def test_list_matches_own_scope_queries_own_before_limit(monkeypatch):
    calls = []

    def fake_list_recent_matches(engine_arg, *, limit, source_fetcher, source_scope=None):
        calls.append(source_scope)
        return [{"vacancy_id": "v", "specialist_id": "own"}]

    monkeypatch.setattr(matches, "get_engine", lambda: object())
    monkeypatch.setattr(matches, "get_source_fetcher", lambda: None)
    monkeypatch.setattr(matches, "list_recent_matches", fake_list_recent_matches)

    response = matches.list_matches(limit=10, scope="own")

    assert response["items"] == [{"vacancy_id": "v", "specialist_id": "own"}]
    assert calls == ["own"]
