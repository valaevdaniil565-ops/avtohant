@echo off
set PYTHONPATH=C:\elm\autohant\autohunt-backend\hunting-mvp;C:\elm\autohant\autohunt-backend\hunting-mvp\.venv-win\Lib\site-packages
cd /d C:\elm\autohant\autohunt-backend\hunting-mvp
"C:\Users\valae\AppData\Local\Programs\Python\Python312\python.exe" -m app.collectors.tg_collector
