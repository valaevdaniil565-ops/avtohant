from contextlib import asynccontextmanager
import os
import logging
<<<<<<< HEAD

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.services.app_settings import ensure_app_settings_table
from app.services.audit_log import ensure_audit_log_table
=======
import socket
import threading
import time
import uuid
from pathlib import Path
from typing import Callable

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from app.services.app_settings import ensure_app_settings_table
from app.services.audit_log import ensure_audit_log_table
from app.services.auth import ensure_auth_tables, ensure_default_admin_user
from app.services.role_catalog import ensure_specialty_catalog, load_role_dictionary
from app.db.repo import ensure_specialist_extra_columns, ensure_vacancy_extra_columns
from app.use_cases.source_trace import ensure_sources_extra_columns
>>>>>>> gitlab-backend/master
from app.use_cases.jobs import ensure_jobs_table
from backend.app.api.router import api_router
from backend.app.core.config import get_backend_settings
from backend.app.db.session import bootstrap_db, get_engine


logger = logging.getLogger(__name__)
<<<<<<< HEAD
=======
_background_jobs_started = False
_background_jobs_lock = threading.Lock()
>>>>>>> gitlab-backend/master

DEFAULT_CORS_ORIGINS = [
    "http://localhost:5173",
    "http://127.0.0.1:5173",
    "http://localhost:4173",
    "http://127.0.0.1:4173",
    "http://localhost:4174",
    "http://127.0.0.1:4174",
    "http://localhost:4175",
    "http://127.0.0.1:4175",
]


def get_cors_origins() -> list[str]:
    configured = os.getenv("BACKEND_CORS_ORIGINS", "")
    extra_origins = [origin.strip().rstrip("/") for origin in configured.split(",") if origin.strip()]
    return [*DEFAULT_CORS_ORIGINS, *extra_origins]


def get_cors_origin_regex() -> str:
    return os.getenv("BACKEND_CORS_ORIGIN_REGEX", r"https://.*\.vercel\.app").strip()


<<<<<<< HEAD
@asynccontextmanager
async def lifespan(_: FastAPI):
    try:
        bootstrap_db()
=======
def get_frontend_dist_dir() -> Path | None:
    app_root = Path(__file__).resolve().parents[2]
    candidates = [
        app_root / "frontend" / "dist",
        app_root / "autohunt-frondend" / "dist",
    ]
    for candidate in candidates:
        if (candidate / "index.html").is_file():
            return candidate
    return None


def mount_frontend(app: FastAPI) -> None:
    frontend_dist = get_frontend_dist_dir()
    if frontend_dist is None:
        logger.info("Frontend dist directory was not found; serving API only.")
        return

    assets_dir = frontend_dist / "assets"
    if assets_dir.is_dir():
        app.mount("/assets", StaticFiles(directory=assets_dir), name="frontend-assets")

    index_file = frontend_dist / "index.html"

    @app.get("/", include_in_schema=False)
    async def serve_frontend_index() -> FileResponse:
        return FileResponse(index_file)

    @app.get("/{full_path:path}", include_in_schema=False)
    async def serve_frontend_file(full_path: str) -> FileResponse:
        if full_path.startswith("api/"):
            raise HTTPException(status_code=404, detail="Not found")

        requested = (frontend_dist / full_path).resolve()
        if frontend_dist == requested or frontend_dist in requested.parents:
            if requested.is_file():
                return FileResponse(requested)
        return FileResponse(index_file)


def _scheduler_loop(stop_event: threading.Event) -> None:
    from app.use_cases.jobs import schedule_interval_jobs

    settings = get_backend_settings()
    engine = get_engine()
    poll_interval = max(10.0, float(settings.scheduler_poll_sec or 30.0))
    logger.info("Embedded scheduler started poll_interval=%s", poll_interval)
    while not stop_event.is_set():
        try:
            queued = schedule_interval_jobs(engine)
            if queued:
                logger.info("Embedded scheduler touched jobs=%s", [(job.kind, job.id) for job in queued])
        except Exception:
            logger.exception("Embedded scheduler tick failed")
        stop_event.wait(poll_interval)


def _worker_loop(stop_event: threading.Event) -> None:
    from backend.app.api.deps import get_ollama_client, get_repo, get_source_fetcher
    from app.use_cases.jobs import worker_loop

    settings = get_backend_settings()
    worker_id = os.getenv("JOB_WORKER_ID", f"{socket.gethostname()}-{uuid.uuid4().hex[:8]}")
    logger.info("Embedded worker started worker_id=%s poll_interval=%s", worker_id, settings.jobs_poll_sec)
    worker_loop(
        get_engine(),
        repo=get_repo(),
        ollama=get_ollama_client(),
        source_fetcher=get_source_fetcher(),
        worker_id=worker_id,
        poll_interval_sec=float(settings.jobs_poll_sec or 3.0),
        stop_event=stop_event,
    )


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)) or default)
    except (TypeError, ValueError):
        return default


def _bootstrap_db_with_retry() -> None:
    """audit/PRIORITY.md, К4 -- lifespan() used to call bootstrap_db() once and,
    on any failure (including a plain transient connection blip while Postgres
    is still coming up, e.g. right after a container restart), silently give up
    on the scheduler/worker threads for the rest of the process's life -- HTTP
    kept answering the whole time, hiding the problem. Retry a few times first.
    """
    attempts = max(1, _env_int("DB_BOOTSTRAP_RETRY_ATTEMPTS", 5))
    delay_sec = max(0.0, float(os.getenv("DB_BOOTSTRAP_RETRY_DELAY_SEC", "2") or "2"))
    last_exc: Exception | None = None
    for attempt in range(1, attempts + 1):
        try:
            bootstrap_db()
            return
        except Exception as exc:
            last_exc = exc
            if attempt < attempts:
                logger.warning(
                    "bootstrap_db() failed (attempt %s/%s), retrying in %.1fs: %s",
                    attempt, attempts, delay_sec, exc,
                )
                time.sleep(delay_sec)
    assert last_exc is not None
    raise last_exc


def _supervise_background_loop(
    name: str,
    target: Callable[[threading.Event], None],
    stop_event: threading.Event,
) -> None:
    restart_delay_sec = max(5.0, float(os.getenv("BACKGROUND_JOB_RESTART_DELAY_SEC", "15") or "15"))
    while not stop_event.is_set():
        try:
            logger.info("Embedded background loop starting name=%s", name)
            target(stop_event)
            if not stop_event.is_set():
                logger.warning("Embedded background loop exited unexpectedly name=%s", name)
        except Exception:
            logger.exception("Embedded background loop crashed name=%s; restarting in %.1fs", name, restart_delay_sec)
        stop_event.wait(restart_delay_sec)


def start_background_jobs() -> threading.Event | None:
    global _background_jobs_started
    settings = get_backend_settings()
    if not settings.jobs_enabled:
        logger.info("Embedded jobs are disabled by JOBS_ENABLED=false")
        return None

    with _background_jobs_lock:
        if _background_jobs_started:
            logger.info("Embedded jobs are already started in this process")
            return None
        _background_jobs_started = True

    stop_event = threading.Event()
    worker_threads = max(1, min(8, _env_int("JOB_WORKER_THREADS", 1)))
    background_targets: list[tuple[str, Callable[[threading.Event], None]]] = [
        ("autorecruiter-scheduler", _scheduler_loop),
        *[(f"autorecruiter-worker-{index + 1}", _worker_loop) for index in range(worker_threads)],
    ]
    for name, target in background_targets:
        thread = threading.Thread(
            target=_supervise_background_loop,
            args=(name, target, stop_event),
            name=name,
            daemon=True,
        )
        thread.start()
    return stop_event


@asynccontextmanager
async def lifespan(_: FastAPI):
    stop_background_jobs: threading.Event | None = None
    try:
        _bootstrap_db_with_retry()
>>>>>>> gitlab-backend/master
        engine = get_engine()
        ensure_jobs_table(engine)
        ensure_app_settings_table(engine)
        ensure_audit_log_table(engine)
<<<<<<< HEAD
    except Exception:
        logger.exception("Backend started without database bootstrap. Check DATABASE_URL and Postgres availability.")
    yield
=======
        ensure_auth_tables(engine)
        ensure_default_admin_user(engine)
        ensure_sources_extra_columns(engine)
        ensure_vacancy_extra_columns(engine)
        ensure_specialist_extra_columns(engine)
        ensure_specialty_catalog(engine, load_role_dictionary(engine))
        stop_background_jobs = start_background_jobs()
    except Exception:
        logger.exception("Backend started without database bootstrap. Check DATABASE_URL and Postgres availability.")
    try:
        yield
    finally:
        if stop_background_jobs is not None:
            stop_background_jobs.set()
            global _background_jobs_started
            with _background_jobs_lock:
                _background_jobs_started = False
>>>>>>> gitlab-backend/master


def create_app() -> FastAPI:
    settings = get_backend_settings()

    app = FastAPI(
        title=settings.app_name,
        version=settings.app_version,
        debug=settings.debug,
        docs_url="/docs",
        redoc_url="/redoc",
        lifespan=lifespan,
    )
    app.add_middleware(
        CORSMiddleware,
        allow_origins=get_cors_origins(),
        allow_origin_regex=get_cors_origin_regex(),
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )
    app.include_router(api_router, prefix=settings.api_prefix)
<<<<<<< HEAD
=======
    mount_frontend(app)
>>>>>>> gitlab-backend/master
    return app


app = create_app()
