from app.bots.manager_bot import (
    _compose_own_bench_empty_text,
    _extract_own_bench_hits,
    _merge_specialist_hits,
    _rank_specialist_hits,
    _rank_vacancy_hits,
    _stack_gate_passes,
    extract_archive_declared_type,
    extract_archive_payload_text,
    format_own_bench_block,
)
<<<<<<< HEAD
from app.services.availability import resolve_specialist_is_available


=======
from app.use_cases import matching as matching_use_cases
from app.services.availability import resolve_specialist_is_available


def test_rank_specialist_hit_rejects_python_for_java_vacancy():
    vacancy = {
        "role": "Java-разработчик",
        "stack": ["Java", "Spring"],
        "grade": "Middle",
        "rate_min": 2800,
        "location": "РФ",
    }
    python_hit = {
        "id": "python-1",
        "role": "Python-разработчик",
        "stack": ["Python", "Django"],
        "grade": "Middle",
        "rate_min": 2700,
        "location": "РФ",
        "sim": 0.96,
        "is_internal": False,
    }

    assert matching_use_cases.rank_specialist_hit(vacancy, python_hit) is None
    assert matching_use_cases.rank_specialist_hit(
        {"role": "Python-разработчик", "stack": ["Python"], "grade": "Middle", "rate_min": 2700},
        {**python_hit, "role": "Java-разработчик", "stack": ["Java"]},
    ) is None


def test_hydrate_keeps_stored_python_role_when_description_mentions_java():
    hydrated = matching_use_cases._hydrate_match_entity(
        {
            "role": "Python-разработчик",
            "stack": '["Python", "Django"]',
            "description": "Интеграция с Java-сервисом через Kafka и PostgreSQL",
            "original_text": "Роль: Python-разработчик\nСтек: Python, Django",
        },
        entity_type="vacancy",
    )

    assert hydrated["role"] == "Python-разработчик"


def test_business_family_gate_rejects_python_vs_java():
    gate = matching_use_cases._business_family_gate(
        {"role": "Java-разработчик", "stack": ["Java"]},
        {"role": "Python-разработчик", "stack": ["Python"]},
        required_kind="VACANCY",
        candidate_kind="BENCH",
    )
    assert gate["passes"] is False


def test_business_family_gate_rejects_python_vs_ai_engineer():
    gate = matching_use_cases._business_family_gate(
        {"role": "AI-инженер", "stack": ["LangChain", "RAG", "LLM"]},
        {"role": "Python-разработчик", "stack": ["Python", "Django"]},
        required_kind="VACANCY",
        candidate_kind="BENCH",
    )
    assert gate["passes"] is False


>>>>>>> gitlab-backend/master
def test_stack_gate_requires_overlap():
    assert _stack_gate_passes(["Python", "PostgreSQL"], ["Python", "Redis"])
    assert not _stack_gate_passes(["Python"], ["Java"])
    assert not _stack_gate_passes([], ["Python"])
    assert not _stack_gate_passes(["React"], ["JavaScript", "TypeScript"])
    assert _stack_gate_passes(["C#"], [".NET", "ASP.NET"])


def test_rank_specialists_uses_match_score_for_global_order():
    hits = [
<<<<<<< HEAD
        {"id": "ext-high", "stack": ["Python"], "sim": 0.92, "is_internal": False, "is_own_bench_source": False},
        {"id": "own-mid", "stack": ["Python"], "sim": 0.65, "is_internal": True, "is_own_bench_source": True},
        {"id": "own-low", "stack": ["Python"], "sim": 0.49, "is_internal": True, "is_own_bench_source": True},
        {"id": "ext-mismatch", "stack": ["Java"], "sim": 0.99, "is_internal": False, "is_own_bench_source": False},
    ]

    ranked, has_own = _rank_specialist_hits({"stack": ["Python"]}, hits)

    assert has_own is True
    assert [h["id"] for h in ranked] == ["ext-high", "own-mid", "own-low"]
=======
        {"id": "ext-high", "role": "Python Developer", "stack": ["Python"], "grade": "Middle", "sim": 0.92, "is_internal": False, "is_own_bench_source": False},
        {"id": "own-mid", "role": "Python Developer", "stack": ["Python"], "grade": "Middle", "sim": 0.65, "is_internal": True, "is_own_bench_source": True},
        {"id": "own-low", "role": "Python Developer", "stack": ["Python"], "grade": "Middle", "sim": 0.49, "is_internal": True, "is_own_bench_source": True},
        {"id": "ext-mismatch", "role": "Java Developer", "stack": ["Java"], "grade": "Middle", "sim": 0.99, "is_internal": False, "is_own_bench_source": False},
    ]

    ranked, has_own = _rank_specialist_hits({"role": "Python Developer", "stack": ["Python"], "grade": "Middle"}, hits)

    assert has_own is True
    # Свой бенч идёт выше внешних кандидатов независимо от силы совпадения.
    assert [h["id"] for h in ranked] == ["own-mid", "own-low", "ext-high"]
>>>>>>> gitlab-backend/master
    assert ranked[0]["sim"] >= 0.50
    assert ranked[-1]["sim"] >= 0.50


def test_rank_vacancies_filters_by_stack():
    hits = [
        {"id": "vac-1", "stack": ["Python"], "sim": 0.10},
        {"id": "vac-2", "stack": ["Java"], "sim": 0.99},
    ]

    ranked = _rank_vacancy_hits({"stack": ["Python"]}, hits)

    assert [h["id"] for h in ranked] == ["vac-1"]
    assert ranked[0]["sim"] >= 0.50


def test_rank_specialists_requires_primary_stack_not_tooling():
    vacancy = {"role": "Middle", "stack": ["PVS-Studio"]}
    hits = [
        {"id": "cpp", "role": "C/C++", "stack": ["C++", "Qt", "Boost"], "sim": 0.95, "is_internal": False},
        {"id": "dotnet", "role": "C# / .Net", "stack": [".NET", "C#"], "sim": 0.90, "is_internal": False},
    ]

    ranked, has_own = _rank_specialist_hits(vacancy, hits)

    assert has_own is False
    assert ranked == []


<<<<<<< HEAD
def test_rank_specialists_prefers_business_fit_after_stack_match():
    vacancy = {"stack": ["Python"], "grade": "Senior", "rate_min": 2500, "location": "РФ"}
    hits = [
        {
            "id": "semantic-only",
            "stack": ["Python"],
            "grade": "Junior",
=======
def test_rank_specialists_requires_specific_stack_when_vacancy_has_it():
    vacancy = {"role": "Data Engineer", "stack": ["SQL", "PostgreSQL", "ClickHouse"], "grade": "Middle"}
    hits = [
        {
            "id": "generic-data",
            "role": "Data Engineer",
            "stack": ["SQL", "PostgreSQL"],
            "grade": "Middle",
            "sim": 0.95,
            "is_internal": False,
        },
        {
            "id": "clickhouse-data",
            "role": "Data Engineer",
            "stack": ["SQL", "PostgreSQL", "ClickHouse"],
            "grade": "Middle",
            "sim": 0.70,
            "is_internal": False,
        },
    ]

    ranked, _ = _rank_specialist_hits(vacancy, hits)

    assert [h["id"] for h in ranked] == ["clickhouse-data"]


def test_rank_specialists_uses_role_family_before_incidental_stack():
    vacancy = {
        "role": "Автотестировщик Middle",
        "stack": ["Java", "SQL", "API"],
        "grade": "Middle",
        "description": "Разработка и поддержка автотестов, регрессионное тестирование",
    }
    hits = [
        {"id": "java-dev", "role": "Java", "stack": ["Java"], "grade": "Middle", "sim": 0.95, "is_internal": True},
        {"id": "manual-qa", "role": "Manual", "stack": ["Manual", "QA Engineer"], "grade": "Middle", "sim": 0.70, "is_internal": True},
    ]

    ranked, _ = _rank_specialist_hits(vacancy, hits)

    assert [h["id"] for h in ranked] == []


def test_rank_specialists_treats_generic_qa_with_automation_as_aqa():
    vacancy = {
        "role": "QA Middle Senior",
        "stack": ["Jira", "SQL", "API"],
        "grade": "Middle",
        "description": "От 2 лет чистой автоматизации, автотесты Java, интеграционное тестирование, CI/CD",
    }
    hits = [
        {"id": "manual-qa", "role": "Manual", "stack": ["Manual", "QA Engineer"], "grade": "Middle", "sim": 0.70, "is_internal": True},
    ]

    ranked, _ = _rank_specialist_hits(vacancy, hits)

    assert ranked == []


def test_rank_specialists_rejects_manual_qa_for_aqa_vacancy():
    vacancy = {
        "role": "AQA Engineer",
        "stack": ["Java", "Selenium", "API"],
        "grade": "Middle",
        "rate_min": 2500,
        "description": "Test automation, автотесты, CI/CD",
    }
    hits = [
        {
            "id": "manual-qa",
            "role": "Manual QA",
            "stack": ["Manual QA", "Jira", "Confluence"],
            "grade": "Middle",
            "rate_min": 2400,
            "sim": 0.98,
            "is_internal": True,
            "is_own_bench_source": True,
        }
    ]

    ranked, _ = _rank_specialist_hits(vacancy, hits)

    assert ranked == []


def test_rank_specialists_rejects_aqa_for_manual_testing_vacancy():
    vacancy = {
        "role": "Manual QA",
        "stack": ["Jira", "Confluence"],
        "grade": "Middle",
        "rate_min": 2500,
        "description": "Ручное тестирование веб-приложений, тест-кейсы, баг-репорты",
    }
    hits = [
        {
            "id": "aqa",
            "role": "AQA Engineer",
            "stack": ["Java", "Selenium", "Playwright"],
            "grade": "Middle",
            "rate_min": 2400,
            "sim": 0.98,
            "is_internal": True,
            "is_own_bench_source": True,
        }
    ]

    ranked, _ = _rank_specialist_hits(vacancy, hits)

    assert ranked == []


def test_rank_specialists_keeps_manual_qa_for_manual_testing():
    vacancy = {
        "role": "Ручной тестировщик Middle",
        "stack": ["Jira", "Confluence"],
        "grade": "Middle",
        "description": "Опыт ручного тестирования веб- и мобильных приложений",
    }
    hits = [
        {"id": "manual-qa", "role": "Manual", "stack": ["Manual", "QA Engineer"], "grade": "Middle", "sim": 0.70, "is_internal": True},
        {"id": "java-dev", "role": "Java", "stack": ["Java"], "grade": "Middle", "sim": 0.95, "is_internal": True},
    ]

    ranked, _ = _rank_specialist_hits(vacancy, hits)

    assert [h["id"] for h in ranked] == ["manual-qa"]


def test_rank_specialists_rejects_analyst_as_designer_even_with_figma():
    vacancy = {
        "role": "Бизнес аналитик Senior",
        "stack": ["Jira", "Confluence", "Figma", "UML"],
        "grade": "Senior",
    }
    hits = [
        {"id": "designer", "role": "UX / UI", "stack": ["UX", "UI", "Figma"], "grade": "Middle", "sim": 0.92, "is_internal": True},
    ]

    ranked, _ = _rank_specialist_hits(vacancy, hits)

    assert ranked == []


def test_rank_specialists_rejects_data_bi_analyst_as_project_manager():
    vacancy = {
        "role": "Data/BI analyst Senior в X5",
        "stack": ["Jira", "Confluence", "SQL"],
        "grade": "Senior",
        "description": "Process/Task Mining, BI systems, Tableau, Power BI, Qlik, Agile Scrum",
    }
    hits = [
        {"id": "pm", "role": "РП", "stack": ["Agile", "Scrum", "Jira"], "grade": "Senior", "sim": 0.92, "is_internal": True},
    ]

    ranked, _ = _rank_specialist_hits(vacancy, hits)

    assert ranked == []


def test_rank_specialists_rejects_python_developer_for_tester_vacancy():
    vacancy = {
        "role": "Unknown",
        "stack": ["Python", "SQL", "Linux"],
        "grade": "Middle",
        "original_text": "Ищем тестировщика QA Middle\nСтек: Python, SQL",
        "description": "ручное и автотестирование",
    }
    hits = [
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
    ]

    ranked, _ = _rank_specialist_hits(vacancy, hits)

    assert [hit["id"] for hit in ranked] == ["qa-manual"]


def test_rank_specialists_rejects_angular_and_fullstack_for_react_only_bench():
    hits = [
        {"id": "react", "role": "React", "stack": ["React", "Frontend Developer"], "grade": "Senior", "sim": 0.92, "is_internal": True},
    ]

    angular_ranked, _ = _rank_specialist_hits(
        {"role": "Angular разработчик Middle", "stack": ["Angular", "TypeScript"], "grade": "Middle"},
        hits,
    )
    fullstack_ranked, _ = _rank_specialist_hits(
        {"role": "Full-stack разработчик Bitrix + Next.js", "stack": ["Bitrix", "Next.js", "React"], "grade": "Senior"},
        hits,
    )

    assert angular_ranked == []
    assert fullstack_ranked == []


def test_rank_specialists_keeps_react_when_vacancy_stack_was_not_extracted():
    vacancy = {
        "role": "Разработчик Front (React) Senior в МосБиржа Требования: Опыт работы front разработчика от 5 лет",
        "stack": [],
        "grade": "Senior",
        "description": "JavaScript React xBPM Docker Kubernetes GitLab CI-CD KYC процессы",
    }
    hits = [
        {"id": "react-senior", "role": "React", "stack": ["React", "Frontend Developer"], "grade": "Senior", "sim": 0.78, "is_internal": True},
        {"id": "react-middle", "role": "React", "stack": ["React", "Frontend Developer"], "grade": "Middle", "sim": 0.78, "is_internal": True},
    ]

    ranked, _ = _rank_specialist_hits(vacancy, hits)

    assert [h["id"] for h in ranked] == ["react-senior"]


def test_rank_specialists_rejects_vue_frontend_for_react_only_bench():
    vacancy = {
        "role": "Frontend Middle+ в Металлургическая компания",
        "stack": ["API"],
        "grade": "Middle",
        "description": "Опыт с Vue 3, TypeScript, HTML, web components и реактивной моделью состояния",
    }
    hits = [
        {"id": "react", "role": "React", "stack": ["React", "Frontend Developer"], "grade": "Middle", "sim": 0.92, "is_internal": True},
    ]

    ranked, _ = _rank_specialist_hits(vacancy, hits)

    assert ranked == []


def test_rank_specialists_rejects_digest_posts_as_vacancies():
    vacancy = {
        "role": "Актуальные запросы на 26.05 по ключевым заказчикам",
        "stack": ["SQL"],
        "grade": "Middle",
        "description": "Не смотрим перекуп. Есть ручной QA, Senior, AQA инженеры и React разработчик",
    }
    hits = [
        {"id": "manual-qa", "role": "Manual", "stack": ["Manual", "QA Engineer"], "grade": "Middle", "sim": 0.70, "is_internal": True},
    ]

    ranked, _ = _rank_specialist_hits(vacancy, hits)

    assert ranked == []


def test_rank_specialists_keeps_product_designer_for_ux_ui_bench():
    vacancy = {
        "role": "Продуктовый дизайнер на Инвестиции Middle",
        "stack": ["Figma", "UX", "UI", "Auto Layout"],
        "grade": "Middle",
    }
    hits = [
        {"id": "designer", "role": "UX / UI", "stack": ["UX", "UI", "Дизайнеры"], "grade": "Middle", "sim": 0.92, "is_internal": True},
    ]

    ranked, _ = _rank_specialist_hits(vacancy, hits)

    assert [h["id"] for h in ranked] == ["designer"]


def test_rank_specialists_applies_partner_rate_margin_before_text_scoring():
    vacancy = {
        "role": "DevOps",
        "stack": ["DevOps", "Kubernetes"],
        "grade": "Senior",
        "rate_min": 2400,
        "rate_max": 2400,
    }
    hits = [
        {
            "id": "partner-devops",
            "role": "DevOps",
            "stack": ["DevOps", "Kubernetes"],
            "grade": "Senior",
            "rate_min": 2300,
            "rate_max": 2300,
            "sim": 0.95,
            "is_internal": False,
            "is_own_bench_source": False,
            "_partner_rate_margin_percent": 10,
        }
    ]

    ranked, _ = matching_use_cases.rank_specialist_hits(vacancy, hits)

    assert ranked == []


def test_rank_specialists_rejects_partner_at_same_rate_as_vacancy():
    vacancy = {
        "role": "Golang-разработчик",
        "stack": ["Go"],
        "grade": "Middle",
        "rate_min": 2800,
        "rate_max": 2800,
    }
    hits = [
        {
            "id": "partner-go",
            "role": "Golang-разработчик",
            "stack": ["Go"],
            "grade": "Middle",
            "rate_min": 2800,
            "rate_max": 2800,
            "sim": 0.95,
            "is_internal": False,
            "is_own_bench_source": False,
        }
    ]

    ranked, _ = matching_use_cases.rank_specialist_hits(vacancy, hits)

    assert ranked == []


def test_stored_specialist_matches_drop_pairs_rejected_by_current_rerank(monkeypatch):
    class _Rows:
        def mappings(self):
            return self

        def all(self):
            return [
                {
                    "similarity_score": 0.95,
                    "rank": 1,
                    "id": "22222222-2222-2222-2222-222222222222",
                    "role": "React-разработчик",
                    "stack": '["React"]',
                    "grade": "Senior",
                    "rate_min": 3200,
                    "rate_max": 3200,
                    "currency": "RUB",
                    "location": "",
                    "description": "",
                    "original_text": "",
                    "is_internal": False,
                    "url": "https://example.test/cv",
                    "source_display": "Партнёр",
                    "source_meta": "{}",
                    "is_own_bench_source": False,
                }
            ]

    class _Connection:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return False

        def execute(self, *_args, **_kwargs):
            return _Rows()

    class _Engine:
        def begin(self):
            return _Connection()

    monkeypatch.setattr(matching_use_cases, "_attach_partner_rate_margin", lambda _engine, hits: hits)
    monkeypatch.setattr(matching_use_cases, "_has_own_bench_display_name", lambda _hit: True)
    monkeypatch.setattr(matching_use_cases, "rank_specialist_hit", lambda _vacancy, _hit: None)

    result = matching_use_cases.list_stored_specialist_matches_for_vacancy(
        _Engine(),
        {"id": "11111111-1111-1111-1111-111111111111", "role": "Vue-разработчик", "stack": ["Vue"], "rate_min": 3200},
    )

    assert result == []


def test_rank_specialists_prefers_business_fit_after_stack_match():
    """Партнёрский специалист должен укладываться в бюджет с маржой: не дороже «бюджет − 300»."""
    vacancy = {"role": "Python Developer", "stack": ["Python"], "grade": "Senior", "rate_min": 2500, "location": "РФ"}
    hits = [
        {
            "id": "semantic-only",
            "role": "Python Developer",
            "stack": ["Python"],
            "grade": "Middle",
>>>>>>> gitlab-backend/master
            "rate_min": 3800,
            "location": "EU",
            "sim": 0.98,
            "is_internal": False,
        },
        {
            "id": "business-fit",
<<<<<<< HEAD
            "stack": ["Python"],
            "grade": "Senior",
            "rate_min": 2300,
=======
            "role": "Python Developer",
            "stack": ["Python"],
            "grade": "Senior",
            "rate_min": 2100,
>>>>>>> gitlab-backend/master
            "location": "РФ",
            "sim": 0.61,
            "is_internal": False,
        },
    ]

    ranked, _ = _rank_specialist_hits(vacancy, hits)

<<<<<<< HEAD
    assert [h["id"] for h in ranked] == ["business-fit", "semantic-only"]
    assert ranked[0]["sim"] > ranked[1]["sim"]


def test_rank_specialists_equal_score_prefers_lower_rate():
    vacancy = {"stack": ["Python"]}
    hits = [
        {"id": "higher-rate", "stack": ["Python"], "rate_min": 2500, "sim": 0.70, "is_internal": False},
        {"id": "lower-rate", "stack": ["Python"], "rate_min": 1800, "sim": 0.70, "is_internal": False},
        {"id": "no-rate", "stack": ["Python"], "sim": 0.70, "is_internal": False},
=======
    assert [h["id"] for h in ranked] == ["business-fit"]
    assert ranked[0]["sim"] >= 0.50


def test_rank_specialists_rejects_a_partner_rate_without_margin():
    """Запрос 2300 при бюджете 2500 маржу не оставляет, поэтому кандидат отбраковывается."""
    vacancy = {"role": "Python Developer", "stack": ["Python"], "grade": "Senior", "rate_min": 2500}
    hits = [
        {
            "id": "no-margin",
            "role": "Python Developer",
            "stack": ["Python"],
            "grade": "Senior",
            "rate_min": 2300,
            "sim": 0.90,
            "is_internal": False,
        }
    ]

    ranked, _ = _rank_specialist_hits(vacancy, hits)

    assert ranked == []


def test_rank_specialists_equal_score_prefers_lower_rate():
    vacancy = {"role": "Python Developer", "stack": ["Python"]}
    hits = [
        {"id": "higher-rate", "role": "Python Developer", "stack": ["Python"], "rate_min": 2500, "sim": 0.70, "is_internal": False},
        {"id": "lower-rate", "role": "Python Developer", "stack": ["Python"], "rate_min": 1800, "sim": 0.70, "is_internal": False},
        {"id": "no-rate", "role": "Python Developer", "stack": ["Python"], "sim": 0.70, "is_internal": False},
>>>>>>> gitlab-backend/master
    ]

    ranked, _ = _rank_specialist_hits(vacancy, hits)

    assert [h["id"] for h in ranked] == ["lower-rate", "higher-rate", "no-rate"]
    assert ranked[0]["sim"] == ranked[1]["sim"] == ranked[2]["sim"]


def test_rank_vacancies_uses_budget_direction():
<<<<<<< HEAD
    bench = {"stack": ["Python"], "grade": "Senior", "rate_min": 2400}
    hits = [
        {"id": "budget-fit", "stack": ["Python"], "grade": "Senior", "rate_min": 2600, "sim": 0.40},
=======
    """Вакансия подходит, если её бюджет покрывает запрос специалиста с маржой 300."""
    bench = {"stack": ["Python"], "grade": "Senior", "rate_min": 2400}
    hits = [
        {"id": "budget-fit", "stack": ["Python"], "grade": "Senior", "rate_min": 2800, "sim": 0.40},
>>>>>>> gitlab-backend/master
        {"id": "budget-low", "stack": ["Python"], "grade": "Senior", "rate_min": 1800, "sim": 0.95},
    ]

    ranked = _rank_vacancy_hits(bench, hits)

<<<<<<< HEAD
    assert [h["id"] for h in ranked] == ["budget-fit", "budget-low"]
    assert ranked[0]["sim"] > ranked[1]["sim"]
=======
    assert [h["id"] for h in ranked] == ["budget-fit"]
>>>>>>> gitlab-backend/master


def test_own_bench_block_uses_source_marker():
    hits = [
        {"id": "own-1", "stack": ["Python"], "sim": 0.81, "is_internal": True, "is_own_bench_source": True, "role": "Python Dev", "grade": "Senior", "location": "Remote", "rate_min": 100, "rate_max": 120, "currency": "RUB", "source_display": "Менеджер: -; Ссылка на файл: https://disk.360.yandex.ru/i/Az1YZ4V0D1jx2g; Специалист: Иван Иванов"},
        {"id": "ext-1", "stack": ["Python"], "sim": 0.79, "is_internal": False, "is_own_bench_source": False, "role": "Python Dev", "grade": "Middle", "location": "Remote", "rate_min": 100, "rate_max": 120, "currency": "RUB"},
    ]

    own_hits = _extract_own_bench_hits(hits)
    block = format_own_bench_block(own_hits)

    assert [h["id"] for h in own_hits] == ["own-1"]
    assert "<b>НАШ БЕНЧ</b>" in block
    assert "Python Dev" in block


<<<<<<< HEAD
=======
def test_own_bench_extract_requires_active_registry_marker():
    hits = [
        {"id": "own-internal", "is_internal": True, "is_own_bench_source": False},
        {"id": "partner", "is_internal": False, "is_own_bench_source": False},
    ]

    assert _extract_own_bench_hits(hits) == []


>>>>>>> gitlab-backend/master
def test_own_bench_block_empty_text():
    assert format_own_bench_block([]) == "<b>НАШ БЕНЧ</b>\nНа нашем бенче нет подходящих специалистов."


def test_own_bench_empty_text_reports_sync_failure(monkeypatch):
    settings = {
        "own_bench_sync_last_success_at": "2026-03-23T00:15:00+00:00",
        "own_bench_sync_last_error": "RuntimeError: Слишком большой файл",
    }

    monkeypatch.setattr(
        "app.use_cases.own_bench.get_setting",
        lambda _engine, key: settings.get(key),
    )
    monkeypatch.setattr(
        "app.use_cases.own_bench.get_json_setting",
        lambda _engine, key: {},
    )

    text_out = _compose_own_bench_empty_text(object())

    assert "не синхронизирован" in text_out
    assert "Слишком большой файл" in text_out


def test_merge_specialist_hits_preserves_own_bench_marker():
    merged = _merge_specialist_hits(
        [
            {
                "id": "spec-1",
                "role": "UX/UI",
                "sim": 0.73,
                "is_internal": False,
                "is_own_bench_source": False,
            }
        ],
        [
            {
                "id": "spec-1",
                "role": "UX/UI",
                "sim": 0.0,
                "is_internal": True,
                "is_own_bench_source": True,
                "source_display": "Менеджер: -; Ссылка на файл: https://disk.360.yandex.ru/i/Az1YZ4V0D1jx2g; Специалист: Дарья И.",
            }
        ],
    )

    assert len(merged) == 1
    assert merged[0]["id"] == "spec-1"
    assert merged[0]["sim"] == 0.73
    assert merged[0]["is_internal"] is True
    assert merged[0]["is_own_bench_source"] is True


def test_archive_payload_helpers_support_new_header():
    text_in = (
        "Источник: chat / -100123\n"
        "Дата исходного сообщения: 2026-03-13 10:00:00 UTC\n"
        "Отправитель: @user / 42\n"
        "Тип: vacancy\n\n"
        "-- копия исходного сообщения --\n"
        "Ищем Python developer"
    )

    assert extract_archive_declared_type(text_in) == "VACANCY"
    assert extract_archive_payload_text(text_in) == "Ищем Python developer"


def test_explicit_busy_specialist_is_not_available():
    data = {"is_available": True, "availability_weeks": None}
    raw_text = "Senior Python developer, на проекте до конца месяца"

    assert resolve_specialist_is_available(data, raw_text) is False


def test_specialist_with_future_availability_is_not_available_now():
    data = {"is_available": True, "availability_weeks": 2}
    raw_text = "Senior QA, available in 2 weeks"

    assert resolve_specialist_is_available(data, raw_text) is False


def test_explicit_bench_keeps_available_status():
    data = {"is_available": True, "availability_weeks": 0}
    raw_text = "Middle Java developer, на бенче, available now"

    assert resolve_specialist_is_available(data, raw_text) is True
