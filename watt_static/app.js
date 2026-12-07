(() => {
  const drop = document.getElementById("dropzone");
  const fileInput = document.getElementById("file");
  const fileName = document.getElementById("fileName");
  const startBtn = document.getElementById("startBtn");
  const consoleEl = document.getElementById("console");
  const jobStatus = document.getElementById("jobStatus");
  const stats = document.getElementById("stats");
  const outro = document.getElementById("outro");
  const doneMsg = document.getElementById("doneMsg");
  const downloadBtn = document.getElementById("downloadBtn");
  const cascade = document.getElementById("cascade");

  let selectedFile = null;
  let es = null;
  let tickTimer = null;
  let startedAt = 0;

  function log(line, cls) {
    const span = document.createElement("span");
    if (cls) span.className = cls;
    span.textContent = line + "\n";
    consoleEl.appendChild(span);
    consoleEl.scrollTop = consoleEl.scrollHeight;
  }

  function setCascade(stage, state) {
    cascade.querySelectorAll(".cascade-step").forEach((el) => {
      const s = Number(el.dataset.stage);
      if (state === "reset") {
        el.classList.remove("active", "done");
        return;
      }
      if (s === stage) {
        el.classList.toggle("active", state === "active");
        el.classList.toggle("done", state === "done");
      }
    });
  }

  function setFile(file) {
    if (!file) return;
    if (!file.name.toLowerCase().endsWith(".csv")) {
      log("Please choose a .csv file", "miss");
      return;
    }
    selectedFile = file;
    fileName.textContent = file.name;
    startBtn.disabled = false;
  }

  drop.addEventListener("click", () => fileInput.click());
  fileInput.addEventListener("change", () => setFile(fileInput.files?.[0]));
  drop.addEventListener("dragover", (e) => {
    e.preventDefault();
    drop.classList.add("drag");
  });
  drop.addEventListener("dragleave", () => drop.classList.remove("drag"));
  drop.addEventListener("drop", (e) => {
    e.preventDefault();
    drop.classList.remove("drag");
    setFile(e.dataTransfer.files?.[0]);
  });

  function formatElapsed(ms) {
    const s = Math.floor(ms / 1000);
    const m = Math.floor(s / 60);
    const r = s % 60;
    return m ? `${m}m ${r}s` : `${r}s`;
  }

  function startClock() {
    startedAt = Date.now();
    clearInterval(tickTimer);
    tickTimer = setInterval(() => {
      document.getElementById("statTime").textContent = formatElapsed(Date.now() - startedAt);
    }, 1000);
  }

  async function startJob() {
    if (!selectedFile) return;
    startBtn.disabled = true;
    outro.hidden = true;
    stats.hidden = false;
    consoleEl.textContent = "";
    setCascade(0, "reset");
    jobStatus.textContent = "starting";
    log("Uploading CSV…", "meta");

    const fd = new FormData();
    fd.append("file", selectedFile);
    fd.append("limit", document.getElementById("limit").value || "0");
    fd.append("workers", document.getElementById("workers").value || "12");
    fd.append("stop_at", document.getElementById("stopAt").value || "3");
    fd.append("resume", document.getElementById("resume").checked ? "1" : "0");

    let jobId;
    try {
      const res = await fetch("/api/jobs", { method: "POST", body: fd });
      const data = await res.json();
      if (!res.ok) throw new Error(data.detail || "Failed to start job");
      jobId = data.job_id;
    } catch (err) {
      log(String(err.message || err), "miss");
      startBtn.disabled = false;
      jobStatus.textContent = "error";
      return;
    }

    jobStatus.textContent = "running";
    startClock();
    log(`Job ${jobId} started`, "meta");

    if (es) es.close();
    es = new EventSource(`/api/jobs/${jobId}/events`);
    es.onmessage = (ev) => {
      let data;
      try {
        data = JSON.parse(ev.data);
      } catch {
        return;
      }
      handleEvent(data, jobId);
    };
    es.onerror = () => {
      // browser reconnects; ignore transient errors while running
    };
  }

  function handleEvent(ev, jobId) {
    const t = ev.type;
    if (t === "start") {
      log(`Verify: ${ev.verify_mode} · workers: ${ev.workers} · mailaccess: ${ev.mailaccess ? "ON" : "OFF"}`, "meta");
      return;
    }
    if (t === "plan") {
      const skip = ev.done > 0 ? ` · skipping ${ev.done} already done` : "";
      log(`Limit pool: ${ev.domains} | todo now: ${ev.todo}${skip}`, "meta");
      document.getElementById("statProgress").textContent = `0 / ${ev.todo}`;
      return;
    }
    if (t === "domain") {
      const cls = ev.hit ? "hit" : "miss";
      log(ev.message, cls);
      document.getElementById("statProgress").textContent = `${ev.i} / ${ev.total}`;
      document.getElementById("statHit").textContent = `${ev.hit_rate}%`;
      document.getElementById("statHM").textContent = `${ev.hits} / ${ev.misses}`;
      const stages = ev.stages || [];
      setCascade(0, "reset");
      [1, 2, 3, 4].forEach((s) => {
        if (stages.includes(s)) setCascade(s, "done");
      });
      if (stages.length) setCascade(Math.max(...stages), "active");
      else setCascade(3, "active");
      return;
    }
    if (t === "checkpoint") {
      log(`  .. saved ${ev.rows} rows | stage_counts=${JSON.stringify(ev.stage_counts)}`, "meta");
      return;
    }
    if (t === "done") {
      clearInterval(tickTimer);
      document.getElementById("statTime").textContent = formatElapsed((ev.elapsed_sec || 0) * 1000);
      document.getElementById("statHit").textContent = `${ev.hit_rate}%`;
      document.getElementById("statHM").textContent = `${ev.hits} / ${ev.misses}`;
      jobStatus.textContent = "done";
      log("", null);
      log(`=== DONE ===  ${ev.hit_rate}% hit rate · ${ev.output_rows} rows · ${ev.elapsed_sec}s`, "meta");
      doneMsg.textContent = `Finished in ${ev.elapsed_sec}s · ${ev.hit_rate}% domain hit rate · ${ev.output_rows} output rows`;
      downloadBtn.href = `/api/jobs/${jobId}/download`;
      downloadBtn.download = "watt_waterfall_enriched.csv";
      outro.hidden = false;
      startBtn.disabled = false;
      if (es) {
        es.close();
        es = null;
      }
      [1, 2, 3].forEach((s) => setCascade(s, "done"));
      return;
    }
    if (t === "error") {
      log(ev.message || "Job failed", "miss");
      jobStatus.textContent = "error";
      startBtn.disabled = false;
      clearInterval(tickTimer);
      if (es) {
        es.close();
        es = null;
      }
    }
  }

  startBtn.addEventListener("click", startJob);
})();
