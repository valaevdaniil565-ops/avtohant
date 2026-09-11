from pathlib import Path

from app.collectors.tg_collector.settings import resolve_telethon_session_stem


def test_session_stem_strips_session_suffix(tmp_path: Path) -> None:
    session = tmp_path / "collector.session"
    session.write_bytes(b"sqlite")
    stem = resolve_telethon_session_stem("collector.session", repo_root=tmp_path, cwd=tmp_path)
    assert stem == str(tmp_path / "collector")
    assert Path(stem).with_suffix(".session").is_file()


def test_session_stem_finds_storage_sessions(tmp_path: Path) -> None:
    stored = tmp_path / "storage" / "sessions"
    stored.mkdir(parents=True)
    (stored / "collector.session").write_bytes(b"sqlite")
    stem = resolve_telethon_session_stem("missing/path/collector", repo_root=tmp_path, cwd=tmp_path)
    assert stem == str(stored / "collector")


def test_absolute_session_path_keeps_a_single_suffix(tmp_path: Path) -> None:
    """TG_SESSION=/srv/.../telethon.session не должен превращаться в telethon.session.session."""
    session = tmp_path / "telethon.session"
    session.write_bytes(b"sqlite")

    for configured in (str(session), str(tmp_path / "telethon")):
        stem = resolve_telethon_session_stem(configured, repo_root=tmp_path, cwd=tmp_path)
        assert Path(stem).with_suffix(".session") == session, configured


def test_login_scripts_share_the_collector_session_resolver() -> None:
    """Вход должен писать сессию туда же, откуда её читает коллектор."""
    scripts_dir = Path(__file__).resolve().parents[1] / "scripts"

    for name in ("tg_login_qr.py", "tg_login_debug.py"):
        source = (scripts_dir / name).read_text(encoding="utf-8")
        assert "resolve_telethon_session_stem" in source, name
        assert "ensure_session_dir" not in source, name
