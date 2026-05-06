@echo off
setlocal

set "ROOT=C:\elm\autohant"
set "RUN_LOCAL=%ROOT%\run-local"

call "%RUN_LOCAL%\start-core.cmd"

echo [autohunt] starting worker...
start "autohunt-worker" cmd /k call "%RUN_LOCAL%\worker.cmd"

echo [autohunt] starting scheduler...
start "autohunt-scheduler" cmd /k call "%RUN_LOCAL%\scheduler.cmd"

echo [autohunt] starting telegram bot...
start "autohunt-bot" cmd /k call "%RUN_LOCAL%\bot.cmd"

echo [autohunt] starting telegram collector...
start "autohunt-collector" cmd /k call "%RUN_LOCAL%\collector.cmd"

echo [autohunt] full stack started.
echo services: backend, frontend, worker, scheduler, bot, collector, postgresql

endlocal
