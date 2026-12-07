@echo off
cd /d "%~dp0"
set PYTHONIOENCODING=utf-8
set PYTHONUNBUFFERED=1
echo Starting Watt Waterfall Enrichment at http://127.0.0.1:8787
python -u -B watt_app.py
pause
