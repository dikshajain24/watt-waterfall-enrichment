FROM python:3.12-slim

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY enrich_alt_contacts_free.py enrich_alt_contacts_waterfall_free.py watt_app.py ./
COPY watt_static ./watt_static

ENV HOST=0.0.0.0
ENV PORT=8787
EXPOSE 8787

CMD ["python", "-u", "-B", "watt_app.py"]
