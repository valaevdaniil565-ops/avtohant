@echo off
setlocal

set "ROOT=C:\elm\autohant"
set "RUN_LOCAL=%ROOT%\run-local"
set "PG_CTL=C:\pgsql\bin\pg_ctl.exe"
set "PG_ISREADY=C:\pgsql\bin\pg_isready.exe"
set "PG_DATA=C:\pgsql\data"
set "PG_LOG=C:\tmp\autohunt_postgres.log"
set "PG_HOST=127.0.0.1"
set "PG_PORT=5432"
set "PG_DB=hunting_utf8"
set "PG_USER=hunting"

echo [autohunt] starting core stack...

if exist "%PG_CTL%" (
  "%PG_CTL%" status -D "%PG_DATA%" >nul 2>&1
  if errorlevel 1 (
    echo [autohunt] starting postgresql...
    start "autohunt-postgres" cmd /c ""%PG_CTL%" -D "%PG_DATA%" -l "%PG_LOG%" start"
    timeout /t 3 >nul
  ) else (
    echo [autohunt] postgresql already running.
  )
) else (
  echo [autohunt] pg_ctl not found at %PG_CTL%
)

if exist "%PG_ISREADY%" (
  echo [autohunt] waiting for postgresql to accept connections...
  set "PG_WAIT_OK="
  for /L %%I in (1,1,60) do (
    "%PG_ISREADY%" -h %PG_HOST% -p %PG_PORT% -d %PG_DB% -U %PG_USER% >nul 2>&1
    if not errorlevel 1 (
      set "PG_WAIT_OK=1"
      goto :postgres_ready
    )
    timeout /t 1 >nul
  )
  :postgres_ready
  if not defined PG_WAIT_OK (
    echo [autohunt] postgresql is still not ready after 60 seconds.
    echo [autohunt] backend startup skipped to avoid immediate crash.
    echo [autohunt] check C:\pgsql\data\server.log and run backend.cmd after db is ready.
    goto :start_frontend_only
  )
  echo [autohunt] postgresql is ready.
) else (
  echo [autohunt] pg_isready not found at %PG_ISREADY%
  echo [autohunt] continuing without readiness check.
)

echo [autohunt] starting backend...
start "autohunt-backend" cmd /k call "%RUN_LOCAL%\backend.cmd"

:start_frontend_only
echo [autohunt] starting frontend...
start "autohunt-frontend" cmd /k call "%RUN_LOCAL%\frontend.cmd"

echo [autohunt] core stack started.
echo backend:  http://127.0.0.1:8000
echo frontend: http://127.0.0.1:5173

endlocal
