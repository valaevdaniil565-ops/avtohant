from datetime import datetime, timezone

from app.use_cases import entities, matching
from app.db import repo


def test_vacancy_select_reads_specialty_number_column():
    sql = entities._entity_select("vacancies", include_company=True)

    assert "e.specialty_number" in sql
    assert "e.pipeline_stage" in sql


def test_frontend_vacancy_filter_keeps_rows_for_calendar_ttl():
    sql = matching._frontend_vacancy_visible_filter_sql("v")

    assert "INTERVAL '14 days'" in sql
    assert "v.expires_at" in sql
    assert "specialty_number IS NOT NULL" not in sql
    assert "raw.message_date" in sql


def test_active_vacancy_filter_requires_dictionary_role():
    sql = matching._active_vacancy_filter_sql("v")

    assert "v.specialty_number IS NOT NULL" in sql


def test_specialist_table_filter_requires_cv():
    sql = entities._specialist_table_visible_filter_sql("e")

    assert "COALESCE(e.status, 'active') <> 'hidden'" in sql
    assert "specialty_number IS NOT NULL" not in sql
    assert "rate_min" not in sql
    assert "source_meta ?" not in sql
    assert "own_specialists_registry cv_reg" in sql
    assert "resume_url" in sql
    assert "резюме" in sql


def test_active_vacancy_filter_uses_channel_publication_not_db_insert():
    sql = matching._active_vacancy_filter_sql("v")

    assert "raw.message_date" in sql
    assert "source_meta ->> 'message_date'" in sql
    assert "v.updated_at," not in sql
    assert "NOW()\n      )" not in sql
    assert "v_pub_funnel" in sql


def test_active_vacancy_filter_keeps_manual_funnel_vacancies():
    sql = matching._active_vacancy_filter_sql("v")

    assert "наша воронка" in sql
    assert "manual_run" in sql
    assert "~* '^https?://'" in sql
    assert "OR" in sql
    noise_idx = sql.find("нет информации в посте")
    funnel_idx = sql.rfind("наша воронка")
    assert noise_idx == -1 or funnel_idx > 0


def test_specialist_select_reads_specialty_number_column():
    sql = entities._entity_select("specialists", include_internal=True)

    assert "e.specialty_number" in sql


def test_vacancy_schema_guard_adds_specialty_number_column():
    statements: list[str] = []

    class _Connection:
        def execute(self, statement):
            statements.append(str(statement))

    class _Begin:
        def __enter__(self):
            return _Connection()

        def __exit__(self, exc_type, exc, traceback):
            return False

    class _Engine:
        def begin(self):
            return _Begin()

    repo.ensure_vacancy_extra_columns(_Engine())

    assert any("ALTER TABLE vacancies ADD COLUMN IF NOT EXISTS specialty_number INTEGER" in item for item in statements)
    assert any("pipeline_stage VARCHAR(20) DEFAULT 'funnel'" in item for item in statements)


def test_vacancy_pipeline_filter_splits_inbox_and_funnel():
    inbox_sql = entities._vacancy_pipeline_filter_sql("e", "inbox")
    funnel_sql = entities._vacancy_pipeline_filter_sql("e", "funnel")
    all_sql = entities._vacancy_pipeline_filter_sql("e", "all")

    assert "= 'inbox'" in inbox_sql
    assert "<> 'inbox'" in funnel_sql
    assert all_sql == "TRUE"


def test_process_units_accepts_telegram_pipeline_stage():
    from inspect import signature

    from app.use_cases.imports import _process_units

    assert "pipeline_stage" in signature(_process_units).parameters


def test_promote_inbox_vacancies_moves_inbox_to_funnel():
    statements: list[str] = []
    params_seen: list[dict] = []

    class _Result:
        rowcount = 4

    class _Connection:
        def execute(self, statement, *args, **kwargs):
            statements.append(str(statement))
            if args:
                params_seen.append(args[0] if isinstance(args[0], dict) else {})
            elif kwargs:
                params_seen.append(kwargs)
            return _Result()

    class _Begin:
        def __enter__(self):
            return _Connection()

        def __exit__(self, exc_type, exc, traceback):
            return False

    class _Engine:
        def begin(self):
            return _Begin()

    result = entities.promote_inbox_vacancies(_Engine())

    assert result["promoted"] == 4
    assert any("pipeline_stage = 'funnel'" in item for item in statements)
    assert any("= 'inbox'" in item for item in statements)

    from datetime import datetime, timezone

    entities.promote_inbox_vacancies(_Engine(), older_than=datetime(2026, 8, 25, tzinfo=timezone.utc))
    assert any("older_than" in item for item in statements)
    assert any("older_than" in (params or {}) for params in params_seen)


def test_specialist_display_and_role_recover_from_russian_row_map(monkeypatch):
    monkeypatch.setattr(entities, "load_role_dictionary", lambda engine: [])
    monkeypatch.setattr(
        entities,
        "map_role",
        lambda entries, **kwargs: {
            "canonical_role": kwargs.get("role"),
            "role_mapped": bool(kwargs.get("role")),
        },
    )

    source_meta = {
        "row_map": {
            "\u0418\u043c\u044f": "\u0410\u043b\u0435\u043a\u0441\u0435\u0439 \u0421.",
            "\u0421\u0442\u0435\u043a": "CA",
            "\u0413\u0440\u0435\u0439\u0434": "Middle+",
            "\u041b\u043e\u043a\u0430\u0446\u0438\u044f": "\u0420\u043e\u0441\u0441\u0438\u044f, \u0422\u0432\u0435\u0440\u044c",
            "CV": "https://disk.360.yandex.ru/i/cv-alexey",
        }
    }
    row = {
        "role": "",
        "stack": "[]",
        "grade": "",
        "location": "",
        "description": "",
        "original_text": "",
        "source_meta": source_meta,
    }

    mapped = entities._map_entity_role(object(), row)

    assert entities._specialist_display_name(mapped) == "\u0410\u043b\u0435\u043a\u0441\u0435\u0439 \u0421."
    assert mapped["role"] == "CA"
    assert mapped["stack"] == ["CA"]
    assert mapped["grade"] == "Middle+"
    assert mapped["location"] == "\u0420\u043e\u0441\u0441\u0438\u044f, \u0422\u0432\u0435\u0440\u044c"


def test_unmapped_roles_keep_extracted_role_on_frontend():
    vacancy = entities._normalize_vacancy_role_for_display(
        {
            "role": "Kafka",
            "canonical_role": None,
            "role_mapped": False,
            "company": "ITFB",
            "grade": "Middle",
            "rate_min": 1950,
            "rate_max": 1950,
            "stack": ["Kafka"],
            "original_text": "Ищем Kafka инженера Middle ставка 1950",
        }
    )
    specialist = entities._normalize_specialist_role_for_display(
        {
            "role": "Коллеги, привет!",
            "canonical_role": None,
            "role_mapped": False,
            "name": "Иван",
            "grade": "Middle",
            "rate_max": 2000,
            "source_meta": {"source_person_name": "Иван"},
        }
    )

    assert vacancy is not None
    assert vacancy["role"] == "Kafka"
    assert specialist is not None
    assert specialist["name"] == "Иван"
    assert specialist["role"] == entities.UNMAPPED_SPECIALIST_ROLE_LABEL


def test_incomplete_specialist_stays_visible():
    specialist = entities._normalize_specialist_role_for_display(
        {
            "role": "Java-разработчик",
            "canonical_role": "Java-разработчик",
            "role_mapped": True,
            "grade": "Middle",
            "rate_max": 2500,
            "source_meta": {},
        }
    )

    assert specialist is not None
    assert specialist["role"] == "Java-разработчик"
    assert specialist["grade"] == "Middle"


def test_unmapped_table_specialist_uses_dictionary_fallback_label():
    specialist = entities._normalize_specialist_role_for_display(
        {
            "role": "1C-аналитик",
            "canonical_role": None,
            "role_mapped": False,
            "name": "Мария К.",
            "grade": "Senior",
            "rate_max": 3200,
            "source_meta": {"row_map": {"Роль": "1C-аналитик", "Имя": "Мария К."}},
        }
    )

    assert specialist is not None
    assert specialist["name"] == "Мария К."
    assert specialist["role"] == entities.UNMAPPED_SPECIALIST_ROLE_LABEL
    assert specialist["grade"] == "Senior"


def test_non_dictionary_specialist_labels_are_not_shown():
    for raw_role in ("6 лет", "ИИ", "Тестировщик (QA):"):
        specialist = entities._normalize_specialist_role_for_display(
            {
                "role": raw_role,
                "canonical_role": None,
                "role_mapped": False,
                "name": "Кандидат",
                "grade": "—",
            }
        )

        assert specialist is not None
        assert specialist["role"] == entities.UNMAPPED_SPECIALIST_ROLE_LABEL
        assert specialist["grade"] is None


def test_complete_specialist_stays_visible():
    specialist = entities._normalize_specialist_role_for_display(
        {
            "role": "Java-разработчик",
            "canonical_role": "Java-разработчик",
            "role_mapped": True,
            "grade": "Middle",
            "rate_max": 2500,
            "source_meta": {"source_person_name": "Антон К."},
        }
    )

    assert specialist is not None
    assert specialist["name"] == "Антон К."
    assert specialist["role"] == "Java-разработчик"
    assert specialist["grade"] == "Middle"


def test_funnel_vacancy_stays_visible_without_mapped_role():
    vacancy = entities._normalize_vacancy_role_for_display(
        {
            "role": "Python Developer",
            "canonical_role": None,
            "role_mapped": False,
            "company": "наша воронка",
            "partner_company": "наша воронка",
            "manual_run": True,
            "source_meta": {"manual_run": True, "partner_company": "наша воронка"},
            "grade": "Middle",
            "original_text": "Ищем Python разработчика Django FastAPI",
        }
    )

    assert vacancy is not None
    assert vacancy["partner_company"] == "наша воронка"
    assert vacancy["company"] == "наша воронка"
    assert vacancy["role"]


def test_numeric_vacancy_role_does_not_leak_to_display():
    vacancy = entities._normalize_vacancy_role_for_display(
        {
            "role": "1",
            "canonical_role": None,
            "role_mapped": False,
            "company": "IT Outstaff",
            "grade": "Middle",
            "rate_min": 2000,
            "rate_max": 2000,
            "stack": [],
        }
    )

    assert vacancy is not None
    assert vacancy["role"] != "1"


def test_dictionary_action_hides_unmapped_telegram_junk():
    action = entities._vacancy_dictionary_action(
        {
            "role": "Unknown",
            "company": "IT Outstaff",
            "description": "нет информации в посте",
            "original_text": "дайте реакцию если актуально",
        },
        {"role_mapped": False, "canonical_role": None, "specialty_number": None},
    )

    assert action == "hide"


def test_dictionary_action_keeps_unmapped_funnel_vacancy():
    action = entities._vacancy_dictionary_action(
        {
            "role": "Вакансия",
            "company": "наша воронка",
            "manual_run": True,
            "source_meta": {"manual_run": True, "partner_company": "наша воронка"},
            "description": "Ищем Python разработчика Django FastAPI",
        },
        {"role_mapped": False, "canonical_role": None, "specialty_number": None},
    )

    assert action == "keep"


def test_dictionary_action_remaps_mapped_role():
    action = entities._vacancy_dictionary_action(
        {
            "role": "Java Developer",
            "specialty_number": None,
            "company": "ITFB",
            "description": "Java developer Spring",
        },
        {"role_mapped": True, "canonical_role": "Java-разработчик", "specialty_number": 6},
    )

    assert action == "remap"


def test_vacancy_display_prefers_stored_dictionary_role_over_source_hint(monkeypatch):
    monkeypatch.setattr(entities, "load_role_dictionary", lambda engine: [])
    monkeypatch.setattr(
        entities,
        "map_role",
        lambda entries, **kwargs: {
            "canonical_role": kwargs.get("role"),
            "role_mapped": bool(kwargs.get("role")),
            "specialty_number": 6,
        },
    )

    vacancy = entities._map_entity_role(
        object(),
        {
            "role": "Java-разработчик",
            "company": "ITFB",
            "stack": "[]",
            "grade": "Middle",
            "description": "",
            "original_text": "Project Manager в штат - сырой заголовок поста",
            "source_meta": {
                "structured_fields": {
                    "role": "Project Manager в штат - сырой заголовок поста",
                },
            },
        },
    )

    assert vacancy["role"] == "Java-разработчик"
    assert vacancy["canonical_role"] == "Java-разработчик"


def test_vacancy_map_exposes_visible_deadline(monkeypatch):
    monkeypatch.setattr(entities, "load_role_dictionary", lambda engine: [])
    monkeypatch.setattr(
        entities,
        "map_role",
        lambda entries, **kwargs: {
            "canonical_role": kwargs.get("role"),
            "role_mapped": bool(kwargs.get("role")),
        },
    )

    vacancy = entities._map_entity_role(
        object(),
        {
            "role": "Python",
            "company": "ITFB",
            "stack": "[]",
            "grade": "Middle",
            "description": "Python developer. \u0414\u0435\u0434\u043b\u0430\u0439\u043d 30.08.2026",
            "original_text": "",
            "source_meta": {},
        },
    )
    vacancy_without_deadline = entities._map_entity_role(
        object(),
        {
            "role": "Python",
            "company": "ITFB",
            "stack": "[]",
            "grade": "Middle",
            "description": "Python developer",
            "published_at": datetime(2026, 8, 3, 12, tzinfo=timezone.utc),
            "original_text": "",
            "source_meta": {},
        },
    )
    vacancy_without_publication_date = entities._map_entity_role(
        object(),
        {
            "role": "Python",
            "company": "ITFB",
            "stack": "[]",
            "grade": "Middle",
            "description": "Python developer",
            "original_text": "",
            "source_meta": {},
        },
    )

    assert vacancy["deadline_at"] is not None
    assert vacancy["deadline_at"].date().isoformat() == "2026-08-30"
    assert vacancy_without_deadline["deadline_at"] is not None
    assert vacancy_without_deadline["deadline_at"].date().isoformat() == "2026-08-17"
    assert vacancy_without_publication_date["deadline_at"] is None


def test_specialist_list_marks_own_bench_membership():
    sql = entities._specialist_list_select()

    assert "AS is_own_bench_source" in sql
    assert "e.is_internal" in sql
    assert "own_specialists_registry own_list_reg" in sql
    assert "WITH page AS" in sql
    assert "LEFT JOIN LATERAL" not in sql
    assert "IN (SELECT id FROM page)" in sql
    assert "embedding" not in sql
    assert "tg_messages_raw" not in sql
    assert "LEFT(e.original_text, 2000)" in sql
    assert "ORDER BY e.updated_at DESC NULLS LAST, e.id DESC" in sql
    assert "jsonb_build_object(" in sql


def test_specialist_list_sql_paginates_in_database():
    sql = entities._specialist_list_select()

    assert "LIMIT :limit" in sql
    assert "OFFSET :offset" in sql
    assert "FROM specialists e" in sql
    assert "'external_url'" in sql
    assert "'partner_source_url'" in sql
    assert "'source_url'" in sql


def test_labeled_specialist_fields_are_read_from_inline_row():
    sql_value = entities._extract_labeled_value(
        "Имя: Анна С. | Грейд: Middle+ | Ставка: 2800 руб",
        ["Грейд", "Grade"],
    )
    name = entities._extract_labeled_value(
        "Имя: Анна С. | Грейд: Middle+ | Ставка: 2800 руб",
        ["Имя", "Name"],
    )
    rate = entities._table_rate_number(
        entities._extract_labeled_value(
            "Имя: Анна С. | Грейд: Middle+ | Ставка: 2800 руб",
            ["Ставка", "Rate"],
        )
    )

    assert name == "Анна С."
    assert sql_value == "Middle+"
    assert rate == 2800


def test_lite_vacancy_with_past_deadline_is_dropped():
    hidden = entities._map_vacancy_row_lite(
        {
            "role": "Python-разработчик",
            "original_text": "Ищем Python, дедлайн до 01.09.2026",
            "description": "",
            "created_at": datetime(2026, 8, 20, tzinfo=timezone.utc),
            "published_at": datetime(2026, 8, 20, tzinfo=timezone.utc),
            "source_meta": {},
        }
    )

    assert hidden is None


def test_unmapped_vacancy_keeps_source_role(monkeypatch):
    monkeypatch.setattr(entities, "load_role_dictionary", lambda engine: [])
    monkeypatch.setattr(
        entities,
        "map_role",
        lambda entries, **kwargs: {
            "canonical_role": None,
            "role_mapped": False,
        },
    )

    vacancy = entities._map_entity_role(
        object(),
        {
            "role": "Kafka инженер",
            "company": "ITFB",
            "stack": "[]",
            "grade": "Middle",
            "description": "Ищем Kafka инженера",
            "original_text": "Ищем Kafka инженера Middle ставка 1950",
            "source_meta": {},
        },
    )

    assert vacancy["role"] == "Kafka инженер"
    assert vacancy["role_mapped"] is False


def test_vacancy_list_sql_paginates_in_database():
    sql = entities._vacancy_list_fast_select_sql("funnel")

    assert "WITH page AS" in sql
    assert "LIMIT :limit" in sql
    assert "OFFSET :offset" in sql
    assert "ORDER BY e.updated_at DESC" in sql
    assert "tg_messages_raw" not in sql
    assert "LEFT(e.original_text, 2500)" in sql
    assert "lite_pub.source_meta" in sql


def test_vacancy_count_sql_uses_count_star():
    sql = entities._vacancy_count_select_sql("inbox")

    assert "SELECT COUNT(*)" in sql
    assert "FROM vacancies e" in sql
    assert "embedding" not in sql.lower()
    assert "LIMIT :limit" not in sql
    assert "OFFSET :offset" not in sql


def test_specialist_totals_sql_counts_own_and_partner_together():
    sql = entities._specialist_totals_select_sql()

    assert "COUNT(*) AS all_count" in sql
    assert "COUNT(*) FILTER (WHERE" in sql
    assert "own_specialists_registry own_list_reg" in sql
    assert "FROM specialists e" in sql


def test_own_bench_list_membership_includes_internal_and_registry():
    sql = entities._own_bench_list_membership_sql("e")

    assert "COALESCE(e.is_internal, FALSE)" in sql
    assert "own_specialists_registry own_list_reg" in sql
    assert "own_list_reg.is_active" in sql
    assert "hidden_registry_row" not in sql


def test_own_bench_lite_mapping_uses_sheet_name_and_specialization():
    mapped = entities._map_entity_role(
        object(),
        {
            "role": "Тестировщик (QA): ручное тестирование",
            "stack": '["Manual", "QA Engineer"]',
            "grade": "Middle",
            "is_internal": True,
            "is_own_bench_source": True,
            "original_text": (
                "Entity type hint: BENCH\n"
                "Имя: Ростислав В.\n"
                "Роль: Manual\n"
                "Специализация: Manual\n"
                "Грейд: Middle\n"
            ),
            "source_meta": {"row_map": {"Column 1": "бенч", "Имя": "Ростислав В.", "role": "Manual"}},
        },
        light=True,
    )

    assert mapped["name"] == "Ростислав В."
    assert mapped["role"] == "Manual"
    assert mapped["canonical_role"] == "Manual"
    assert mapped["role_mapped"] is True


def test_own_bench_full_display_keeps_sheet_specialization():
    specialist = entities._normalize_specialist_role_for_display(
        {
            "role": "Тестировщик (QA): ручное тестирование",
            "canonical_role": "Тестировщик (QA): ручное тестирование",
            "role_mapped": False,
            "is_internal": True,
            "is_own_bench_source": True,
            "name": "",
            "original_text": "Имя: Ростислав В.\nСпециализация: Manual\n",
            "source_meta": {"source_person_name": "Ростислав В."},
        }
    )

    assert specialist is not None
    assert specialist["name"] == "Ростислав В."
    assert specialist["role"] == "Manual"


def test_specialist_list_sql_reads_registry_person_name():
    sql = entities._specialist_list_select()

    assert "own_specialists_registry own_name_reg" in sql
    assert "parsed_payload ->> 'name'" in sql
    assert "LEFT(e.original_text, 2000)" in sql
