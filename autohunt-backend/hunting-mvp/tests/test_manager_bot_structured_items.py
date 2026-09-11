from app.bots.manager_bot import _build_structured_specialist_item, _build_structured_vacancy_item


def test_build_structured_specialist_item_sanitizes_role_blob_and_splits_stack():
    fields = {
        "role": (
            "Стек:\n"
            "Langs: Javascript, Typescript, node js\n"
            "Databases: Postgresql, MySql, Mongodb\n"
            "Devops: docker, nginx\n"
            "Stack: React.js, Next.js, Redux"
        ),
        "stack": [
            "Стек:\nLangs: Javascript, Typescript, node js\nDatabases: Postgresql, MySql, Mongodb",
            "Devops: docker, nginx",
            "Stack: React.js, Next.js, Redux",
        ],
        "grade": "Senior",
        "currency": "RUB",
        "location": "РФ, СПБ",
    }
    raw = "Frontend Разработчик\nКирилл З.\nMiddle+\nLangs: Javascript, Typescript, node js"

    item = _build_structured_specialist_item(fields, raw)

    assert "Langs:" not in item["role"]
    assert len(item["role"]) <= 255
    assert "Javascript" in item["stack"]
    assert "Typescript" in item["stack"]
    assert "node js" in item["stack"]
    assert "docker" in item["stack"]


def test_build_structured_vacancy_item_sanitizes_blob_role():
    fields = {
        "role": "Stack: Java, Spring Boot, Kafka, PostgreSQL, Docker, Kubernetes, AWS",
        "stack": "Java, Spring Boot, Kafka, PostgreSQL, Docker, Kubernetes, AWS",
        "company": "Acme",
    }
    raw = "Senior Java Developer\nSpring Boot, Kafka, PostgreSQL\nAcme"

    item = _build_structured_vacancy_item(fields, raw)

    assert "Stack:" not in item["role"]
    assert item["role"] != fields["role"]
    assert "Java" in item["stack"]


<<<<<<< HEAD
=======
def test_build_structured_vacancy_item_uses_role_from_raw_when_model_returns_company():
    fields = {
        "role": "Московская биржа",
        "company": "Московская биржа",
        "stack": ["SQL", "Postgres"],
    }
    raw = (
        "🟡 Запрос 270526 Архитектор/Senior на аутстаф\n\n"
        "Заказчик - Московская биржа\n"
        "Задачи:\n"
        "1. Участие в разработке новых фич на Java\n"
        "2. Проработка микросервисной архитектуры\n"
        "Требуется опыт работы с Camunda"
    )

    item = _build_structured_vacancy_item(fields, raw)

    # Роль берётся из заголовка поста и приводится к словарю: грейд и «на аутстаф» — шум.
    assert item["role"] == "Архитектор ПО"
    assert item["role"] != "Московская биржа"
    assert "Java" in item["stack"]
    assert "Camunda" in item["stack"]


def test_build_structured_vacancy_item_does_not_parse_need_number_as_rate():
    fields = {
        "role": "Data Engineer S в Наполеон ИТ Требования:",
        "stack": ["SQL", "Postgres"],
        "rate_min": 1094,
        "rate_max": 2026,
        "currency": "RUB",
    }
    raw = (
        "🟢 Data Engineer S в Наполеон ИТ\n\n"
        "Требования:\n"
        "Опыт работы с реляционными БД (PostgreSQL)\n"
        "Опыт работы с ClickHouse\n"
        "Номер потребности: П2026-1094\n"
        "Прием заявок: 31.05"
    )

    item = _build_structured_vacancy_item(fields, raw)

    # Заказчик в хвосте и сокращение грейда не мешают распознать Data Engineer.
    assert item["role"] == "Data/DWH-аналитик"
    assert item["rate_min"] is None
    assert item["rate_max"] is None
    assert "ClickHouse" in item["stack"]


def test_build_structured_vacancy_item_closes_message_without_vacancy_signal():
    item = _build_structured_vacancy_item(
        {"role": "QA Engineer", "stack": ["Manual"], "description": ""},
        "\u043d\u0435\u0442 \u0438\u043d\u0444\u043e\u0440\u043c\u0430\u0446\u0438\u0438 \u0432 \u043f\u043e\u0441\u0442\u0435",
    )

    assert item["is_closed"] is True
    assert item["close_reason"] == "invalid_vacancy:no_vacancy_signal"


def test_build_structured_vacancy_item_closes_struck_vacancy_text():
    item = _build_structured_vacancy_item(
        {"role": "QA Engineer", "stack": ["Manual"], "description": ""},
        "~~Vacancy: QA Engineer, requirements: Manual testing~~",
    )

    assert item["is_closed"] is True
    assert item["close_reason"] == "invalid_vacancy:strikethrough"


def test_build_structured_vacancy_item_closes_partner_specialist_offer():
    item = _build_structured_vacancy_item(
        {"role": "Java Developer", "grade": "Senior", "stack": ["Java"], "description": "available candidate"},
        "Предлагаем специалиста Java Senior. Ищет проект, CV: https://example.com/cv.pdf",
    )

    assert item["is_closed"] is True
    assert item["close_reason"] == "invalid_vacancy:partner_specialist_offer"


def test_build_structured_vacancy_item_closes_digest_noise():
    item = _build_structured_vacancy_item(
        {"role": "Senior", "grade": "Senior", "description": ""},
        (
            "\u0410\u043a\u0442\u0443\u0430\u043b\u044c\u043d\u044b\u0435 \u0437\u0430\u043f\u0440\u043e\u0441\u044b \u043d\u0430 09.06 \u043f\u043e "
            "\u043a\u043b\u044e\u0447\u0435\u0432\u044b\u043c \u0437\u0430\u043a\u0430\u0437\u0447\u0438\u043a\u0430\u043c. "
            "\u041d\u0435 \u0441\u043c\u043e\u0442\u0440\u0438\u043c \u043f\u0435\u0440\u0435\u043a\u0443\u043f: "
            "\u0441\u043f\u0435\u0446\u0438\u0430\u043b\u0438\u0441\u0442\u043e\u0432, \u0441 \u043a\u0435\u043c \u0432\u044b \u041d\u0415 "
            "\u0440\u0430\u0431\u043e\u0442\u0430\u0435\u0442\u0435 \u043d\u0430\u043f\u0440\u044f\u043c\u0443\u044e"
        ),
    )

    assert item["is_closed"] is True
    assert item["close_reason"] == "invalid_vacancy:noise"


def test_build_structured_vacancy_item_closes_meeting_summary_noise():
    item = _build_structured_vacancy_item(
        {"role": "DevOps", "grade": "Senior", "description": ""},
        (
            "\u0418\u0442\u043e\u0433\u043e\u0432\u043e\u0435 \u0441\u0430\u043c\u043c\u0435\u0440\u0438 "
            "\u0432\u0441\u0442\u0440\u0435\u0447\u0438. \u0427\u0435\u043a-\u043b\u0438\u0441\u0442 "
            "\u043f\u0440\u0430\u0432\u043e\u043a: \u0434\u0432\u0443\u0445\u0444\u0430\u0437\u043d\u044b\u0439 "
            "\u0430\u043b\u0433\u043e\u0440\u0438\u0442\u043c \u043c\u044d\u0442\u0447\u0438\u043d\u0433\u0430."
        ),
    )

    assert item["is_closed"] is True
    assert item["close_reason"] == "invalid_vacancy:noise"


def test_build_structured_vacancy_item_closes_single_role_word_without_job_context():
    item = _build_structured_vacancy_item({"role": "DevOps", "stack": ["DevOps"]}, "DevOps")

    assert item["is_closed"] is True
    assert item["close_reason"] == "invalid_vacancy:no_vacancy_signal"


def test_build_structured_vacancy_item_keeps_real_job_post_with_rate_and_requirements():
    item = _build_structured_vacancy_item(
        {"role": "Senior DevOps", "stack": ["DevOps", "Kubernetes"], "grade": "Senior"},
        "Looking for Senior DevOps engineer. Requirements: Kubernetes, CI/CD. Rate up to 2400 RUB.",
    )

    assert item["is_closed"] is False
    assert item["close_reason"] is None


def test_telegram_fast_parse_keeps_outstaff_posts_with_rate():
    from app.pipeline import build_fallback_vacancy_item, preprocess_for_llm
    from app.use_cases.extraction import normalize_vacancy_item

    samples = [
        (
            "🆔 6272\n"
            "Lead QA тестировщик\n"
            "Число позиций: 3\n"
            "Локация специалиста: РФ\n"
            "Ставка закупки: 2000\n"
            "Условия оплаты: 45 р/д\n"
            "Загрузка специалиста Full-time\n"
            "Требования: опыт тестирования API\n"
            "анализ, ревью требований и сценариев использования"
        ),
        (
            "SAP QM Консультант K4/K5\n\n"
            "Ставка: до 2300 руб вкл ндс\n"
            "Локация: РФ\n"
            "Гражданство: РФ\n"
            "Требования: опыт SAP QM"
        ),
        (
            "Новый запрос!\n\n"
            "30081 MLOps / DevOps Engineer\n\n"
            "Зарплата: кост+\n\n"
            "Требования: Опыт DevOps от 3 лет (Docker, Helm, Jenkins / GitLab CI, Python)"
        ),
        (
            "⭐️Ищем QA Manual в ИТ-компанию (НДА)\n"
            "Грейд: Middle/Middle+/Senior\n"
            "Локация: РФ\n"
            "Формат: Удаленно\n"
            "Ставка: 2500 руб/час\n"
            "Требования: тестовая документация"
        ),
    ]
    for raw in samples:
        item = normalize_vacancy_item(
            build_fallback_vacancy_item(preprocess_for_llm(raw, kind="VACANCY")),
            raw,
        )
        assert item["is_closed"] is False, raw[:80]


def test_telegram_fast_parse_still_closes_greeting_without_job_signal():
    from app.pipeline import build_fallback_vacancy_item, preprocess_for_llm
    from app.use_cases.extraction import normalize_vacancy_item

    raw = "Добрый день, коллеги!"
    item = normalize_vacancy_item(
        build_fallback_vacancy_item(preprocess_for_llm(raw, kind="VACANCY")),
        raw,
    )
    assert item["is_closed"] is True


def test_telegram_fast_parse_keeps_closed_tender_and_cpp_rate_posts():
    from app.pipeline import build_fallback_vacancy_item, preprocess_for_llm
    from app.use_cases.extraction import normalize_vacancy_item

    tender = (
        "Запрос 320826 DevOps/SRE на аутстаф\n"
        "Коллеги, очень просим помощи для закрытого тендера\n"
        "Ставка: 3500 руб/час\n"
        "Требования: Kubernetes, Terraform"
    )
    cpp = (
        "🆔17260\n"
        "❗️Разработчик C++ ❗️ 1750\n"
        "Локация РФ\n"
        "Требования: опыт работы с алгоритмами и разработкой архитектуры"
    )
    classified = (
        "Ищем QA Manual в ИТ-компанию (НДА)\n"
        "Грейд: Middle\n"
        "Ставка: 2500 руб/час\n"
        "Требования: работа с закрытой документацией, тестовая документация"
    )
    for raw in (tender, cpp, classified):
        item = normalize_vacancy_item(
            build_fallback_vacancy_item(preprocess_for_llm(raw, kind="VACANCY")),
            raw,
        )
        assert item["is_closed"] is False, raw[:80]


def test_closed_vacancy_word_still_hides_filled_posts():
    from app.pipeline import build_fallback_vacancy_item, preprocess_for_llm
    from app.use_cases.extraction import normalize_vacancy_item

    raw = "ЗАКРЫТА\nLead QA тестировщик\nСтавка: 2000\nТребования: API"
    item = normalize_vacancy_item(
        build_fallback_vacancy_item(preprocess_for_llm(raw, kind="VACANCY")),
        raw,
    )
    assert item["is_closed"] is True


>>>>>>> gitlab-backend/master
def test_build_structured_specialist_item_uses_stack_when_role_is_url_and_extracts_name():
    fields = {
        "role": "https://docs.google.com/spreadsheets/d/example/edit?gid=0#gid=0",
        "stack": ["React.js"],
        "grade": "Middle",
    }
    raw = (
        "https://docs.google.com/spreadsheets/d/example/edit?gid=0#gid=0\n\n"
        "---\n"
        "Имя: Кирилл З.\n"
        "Стек: React.js\n"
        "Грейд: Middle"
    )

    item = _build_structured_specialist_item(fields, raw)

<<<<<<< HEAD
    assert item["role"] == "React.js"
=======
    # Ссылку на таблицу роль не подменяет: стек даёт запись словаря, а не «React.js».
    assert item["role"] == "React-разработчик"
>>>>>>> gitlab-backend/master
    assert item["name"] == "Кирилл З."


def test_build_structured_specialist_item_keeps_stack_phrase_without_comma_as_single_value():
    fields = {
        "role": "QA Engineer",
        "stack": "Авто QA Python",
        "grade": "Middle",
    }

    item = _build_structured_specialist_item(fields, "QA Engineer\nАвто QA Python\nMiddle")

    assert item["stack"] == ["Авто QA Python"]
