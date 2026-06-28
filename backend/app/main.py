from contextlib import asynccontextmanager
import os
import logging
from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from app.services.app_settings import ensure_app_settings_table
from app.services.audit_log import ensure_audit_log_table
from app.services.role_catalog import ensure_specialty_catalog, load_role_dictionary
from app.use_cases.jobs import ensure_jobs_table
from backend.app.api.router import api_router
from backend.app.core.config import get_backend_settings
from backend.app.db.session import bootstrap_db, get_engine


logger = logging.getLogger(__name__)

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


@asynccontextmanager
async def lifespan(_: FastAPI):
    try:
        bootstrap_db()
        engine = get_engine()
        ensure_jobs_table(engine)
        ensure_app_settings_table(engine)
        ensure_audit_log_table(engine)
        ensure_specialty_catalog(engine, load_role_dictionary(engine))
    except Exception:
        logger.exception("Backend started without database bootstrap. Check DATABASE_URL and Postgres availability.")
    yield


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
    mount_frontend(app)
    return app


app = create_app()
