<<<<<<< HEAD
from fastapi import APIRouter

from backend.app.api.routes import admin, audit, digest, entities, health, imports, inbox, jobs, logs, manual_run, matches, own_bench, settings, sources, specialists, vacancies

api_router = APIRouter()
api_router.include_router(health.router, tags=["system"])
api_router.include_router(vacancies.router, prefix="/vacancies", tags=["vacancies"])
api_router.include_router(specialists.router, prefix="/specialists", tags=["specialists"])
api_router.include_router(matches.router, prefix="/matches", tags=["matches"])
api_router.include_router(manual_run.router, prefix="/manual-run", tags=["manual-run"])
api_router.include_router(imports.router, prefix="/imports", tags=["imports"])
api_router.include_router(jobs.router, prefix="/jobs", tags=["jobs"])
api_router.include_router(sources.router, prefix="/sources", tags=["sources"])
api_router.include_router(entities.router, prefix="/entities", tags=["entities"])
api_router.include_router(own_bench.router, prefix="/own-bench", tags=["own-bench"])
api_router.include_router(settings.router, prefix="/settings", tags=["settings"])
api_router.include_router(audit.router, prefix="/audit", tags=["audit"])
api_router.include_router(digest.router, prefix="/digest", tags=["digest"])
api_router.include_router(inbox.router, prefix="/inbox", tags=["inbox"])
api_router.include_router(logs.router, prefix="/logs", tags=["logs"])
api_router.include_router(admin.router, prefix="/admin", tags=["admin"])
=======
from fastapi import APIRouter, Depends

from app.services.auth import require_current_user
from backend.app.api.routes import admin, audit, auth, digest, entities, health, imports, inbox, jobs, logs, manual_run, matches, own_bench, settings, sources, specialists, vacancies

api_router = APIRouter()
api_router.include_router(health.router, tags=["system"])
api_router.include_router(auth.router, prefix="/auth", tags=["auth"])
protected_dependencies = [Depends(require_current_user)]
api_router.include_router(vacancies.router, prefix="/vacancies", tags=["vacancies"], dependencies=protected_dependencies)
api_router.include_router(specialists.router, prefix="/specialists", tags=["specialists"], dependencies=protected_dependencies)
api_router.include_router(matches.router, prefix="/matches", tags=["matches"], dependencies=protected_dependencies)
api_router.include_router(manual_run.router, prefix="/manual-run", tags=["manual-run"], dependencies=protected_dependencies)
api_router.include_router(imports.router, prefix="/imports", tags=["imports"], dependencies=protected_dependencies)
api_router.include_router(jobs.router, prefix="/jobs", tags=["jobs"], dependencies=protected_dependencies)
api_router.include_router(sources.router, prefix="/sources", tags=["sources"], dependencies=protected_dependencies)
api_router.include_router(entities.router, prefix="/entities", tags=["entities"], dependencies=protected_dependencies)
api_router.include_router(own_bench.router, prefix="/own-bench", tags=["own-bench"], dependencies=protected_dependencies)
api_router.include_router(settings.router, prefix="/settings", tags=["settings"], dependencies=protected_dependencies)
api_router.include_router(audit.router, prefix="/audit", tags=["audit"], dependencies=protected_dependencies)
api_router.include_router(digest.router, prefix="/digest", tags=["digest"], dependencies=protected_dependencies)
api_router.include_router(inbox.router, prefix="/inbox", tags=["inbox"], dependencies=protected_dependencies)
api_router.include_router(logs.router, prefix="/logs", tags=["logs"], dependencies=protected_dependencies)
api_router.include_router(admin.router, prefix="/admin", tags=["admin"], dependencies=protected_dependencies)
>>>>>>> gitlab-backend/master
