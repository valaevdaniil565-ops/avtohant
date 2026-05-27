from datetime import date

from app.use_cases.dashboard import dashboard_activity_from_rows


def test_dashboard_activity_uses_real_daily_rows():
    activity = dashboard_activity_from_rows(
        [
            {"day_key": "2026-05-21", "label": "21.05", "bench": 1, "vacancies": 0},
            {"day_key": "2026-05-22", "label": "22.05", "bench": 0, "vacancies": 3},
        ]
    )

    assert activity == {
        "labels": ["21.05", "22.05"],
        "bench": [1, 0],
        "vacancies": [0, 3],
    }


def test_dashboard_activity_fallback_labels_follow_current_week():
    activity = dashboard_activity_from_rows([], today=date(2026, 5, 27), days=7)

    assert activity["labels"] == ["21.05", "22.05", "23.05", "24.05", "25.05", "26.05", "27.05"]
    assert activity["bench"] == [0, 0, 0, 0, 0, 0, 0]
    assert activity["vacancies"] == [0, 0, 0, 0, 0, 0, 0]
