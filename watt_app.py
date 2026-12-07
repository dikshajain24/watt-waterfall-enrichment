"""
Watt Waterfall Enrichment — local web UI for the free alt-contact waterfall.

Run:
  cd C:\\Users\\diksha.jain\\Downloads\\katherine_alt_contacts
  python -u -B watt_app.py
Then open http://127.0.0.1:8787
"""
from __future__ import annotations

import hashlib
import json
import threading
import time
import uuid
from pathlib import Path
from queue import Empty, Queue
from typing import Any

from fastapi import FastAPI, File, Form, HTTPException, UploadFile
from fastapi.responses import FileResponse, HTMLResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles

from enrich_alt_contacts_waterfall_free import run_waterfall

ROOT = Path(__file__).resolve().parent
STATIC = ROOT / "watt_static"
UPLOADS = ROOT / "watt_jobs"
UPLOADS.mkdir(parents=True, exist_ok=True)

app = FastAPI(title="Watt Waterfall Enrichment")
app.mount("/static", StaticFiles(directory=str(STATIC)), name="static")

_jobs: dict[str, dict[str, Any]] = {}
_jobs_lock = threading.Lock()


@app.get("/", response_class=HTMLResponse)
def home() -> HTMLResponse:
    return HTMLResponse((STATIC / "index.html").read_text(encoding="utf-8"))


@app.post("/api/jobs")
async def create_job(
    file: UploadFile = File(...),
    limit: int = Form(200),
    workers: int = Form(8),
    stop_at: int = Form(3),
    resume: str = Form("0"),
) -> dict:
    if not file.filename or not file.filename.lower().endswith(".csv"):
        raise HTTPException(400, "Upload a .csv file")

    raw = await file.read()
    # Same CSV bytes → same batch folder, so Resume + higher limit continues
    file_key = hashlib.sha1(raw).hexdigest()[:16]
    batch_dir = UPLOADS / f"batch_{file_key}"
    batch_dir.mkdir(parents=True, exist_ok=True)
    in_path = batch_dir / "input.csv"
    out_path = batch_dir / "output.csv"
    in_path.write_bytes(raw)

    do_resume = resume in ("1", "true", "yes", "on")
    job_id = uuid.uuid4().hex[:12]
    q: Queue = Queue()
    state = {
        "id": job_id,
        "file_key": file_key,
        "status": "queued",
        "queue": q,
        "out_path": out_path,
        "in_path": in_path,
        "created": time.time(),
        "summary": None,
        "error": None,
        "resume": do_resume,
        "limit": int(limit or 0),
    }
    with _jobs_lock:
        _jobs[job_id] = state

    def worker() -> None:
        state["status"] = "running"

        def on_event(ev: dict) -> None:
            q.put(ev)
            if ev.get("type") == "done":
                state["summary"] = ev
                state["status"] = "done"

        try:
            run_waterfall(
                input_path=in_path,
                out_path=out_path,
                limit=int(limit or 0),
                workers=max(1, min(int(workers or 8), 12)),
                stop_at=max(1, int(stop_at or 3)),
                resume=do_resume,
                use_mailaccess=False,
                verify_mode="mx",
                on_event=on_event,
            )
        except Exception as exc:
            state["status"] = "error"
            state["error"] = str(exc)
            q.put({"type": "error", "message": str(exc)})
        finally:
            q.put({"type": "_end"})

    threading.Thread(target=worker, daemon=True).start()
    return {
        "job_id": job_id,
        "file_key": file_key,
        "resume": do_resume,
        "limit": int(limit or 0),
    }


@app.get("/api/jobs/{job_id}/events")
def job_events(job_id: str) -> StreamingResponse:
    with _jobs_lock:
        job = _jobs.get(job_id)
    if not job:
        raise HTTPException(404, "Unknown job")

    def gen():
        q: Queue = job["queue"]
        while True:
            try:
                ev = q.get(timeout=15)
            except Empty:
                yield f"data: {json.dumps({'type': 'ping'})}\n\n"
                continue
            if ev.get("type") == "_end":
                break
            yield f"data: {json.dumps(ev)}\n\n"
            if ev.get("type") in ("done", "error"):
                break

    return StreamingResponse(gen(), media_type="text/event-stream")


@app.get("/api/jobs/{job_id}/download")
def job_download(job_id: str) -> FileResponse:
    with _jobs_lock:
        job = _jobs.get(job_id)
    if not job:
        raise HTTPException(404, "Unknown job")
    out = Path(job["out_path"])
    if not out.exists():
        raise HTTPException(404, "Output not ready")
    return FileResponse(
        out,
        filename="watt_waterfall_enriched.csv",
        media_type="text/csv",
    )


@app.get("/api/jobs/{job_id}")
def job_status(job_id: str) -> dict:
    with _jobs_lock:
        job = _jobs.get(job_id)
    if not job:
        raise HTTPException(404, "Unknown job")
    return {
        "id": job_id,
        "status": job["status"],
        "summary": job.get("summary"),
        "error": job.get("error"),
    }


def main() -> None:
    import os
    import uvicorn
    port = int(os.environ.get("PORT", "8787"))
    # Cloud hosts set PORT; bind all interfaces there. Local default stays loopback.
    default_host = "0.0.0.0" if "PORT" in os.environ else "127.0.0.1"
    host = os.environ.get("HOST", default_host)
    print("Watt Waterfall Enrichment")
    print(f"Listening on http://{host}:{port}")
    uvicorn.run(app, host=host, port=port, log_level="info")


if __name__ == "__main__":
    main()
