from types import SimpleNamespace

from backend.app.api.routes import manual_run
from backend.app.api.schemas import ManualRunRequest


def test_manual_run_imports_vacancy_immediately_with_funnel_tag(monkeypatch):
    calls = []
    engine = object()

    monkeypatch.setattr(manual_run, "get_engine", lambda: engine)
    monkeypatch.setattr(manual_run, "get_repo", lambda: "repo")
    monkeypatch.setattr(manual_run, "get_ollama_client", lambda: "ollama")

    def fake_process_text_import(
        job_id,
        *,
        engine,
        repo,
        ollama,
        text,
        forced_type=None,
        manual_run=False,
        partner_company=None,
        added_by_user_id=None,
        added_by_name=None,
        rate=None,
        **kwargs,
    ):
        calls.append(
            {
                "job_id": job_id,
                "engine": engine,
                "repo": repo,
                "text": text,
                "forced_type": forced_type,
                "manual_run": manual_run,
                "partner_company": partner_company,
                "added_by_name": added_by_name,
                "rate": rate,
            }
        )
        return SimpleNamespace(
            vacancies=1,
            entity_refs=[{"entity_type": "vacancy", "entity_id": "vac-1"}],
        )

    monkeypatch.setattr(manual_run, "process_text_import", fake_process_text_import)
    monkeypatch.setattr(
        manual_run,
        "preview_manual_matches",
        lambda engine_arg, **kwargs: {
            "mode": "vacancy",
            "title": "Топ-10 специалистов под вакансию",
            "description": "ok",
            "matched_profile": "Python Developer",
            "items": [],
            "sections": [],
        },
    )

    response = manual_run.preview_manual_run(
        ManualRunRequest(mode="vacancy", text="Python vacancy", limit=10, rate=2500),
        current_user={"id": "user-1", "full_name": "Жаворонков А.", "email": "hr@example.com"},
    )

    assert response.imported_vacancies == 1
    assert response.import_status == "completed"
    assert calls[0]["forced_type"] == "VACANCY"
    assert calls[0]["manual_run"] is True
    assert calls[0]["partner_company"] == "наша воронка"
    assert calls[0]["added_by_name"] == "Жаворонков А."
    assert calls[0]["rate"] == 2500
    assert calls[0]["text"] == "Python vacancy"
