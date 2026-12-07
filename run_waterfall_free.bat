@echo off
cd /d "%~dp0"
echo Free waterfall: website -> deep crawl -> pattern guess (MX verify)
echo Optional: add --verify-smtp for slow SMTP probes, or --use-mailaccess
echo.
python -u -B enrich_alt_contacts_waterfall_free.py --input "..\katherine_batch_20261201_55000.csv" --limit 200 --workers 12 --stop-at 3 --out alt_contacts_waterfall_200.csv
pause
