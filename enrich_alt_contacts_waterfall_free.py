"""
Free WATERFALL enricher for Katherine leads.

PSC is NOT used here (keep for later).

Flow:
  1) Scrape company website for emails + names
  2) Deeper crawl if needed
  3) If still not enough emails: GUESS emails from names scraped in steps 1–2
     (domain = domain of the original email). Guesses checked with MX (fast) by default.

Optional: --use-mailaccess / --verify-smtp for heavier stages.

Usage (PowerShell):
  cd C:\\Users\\diksha.jain\\Downloads\\katherine_alt_contacts
  python -u -B enrich_alt_contacts_waterfall_free.py --input "..\\katherine_batch_20261201_55000.csv" --limit 200 --out alt_contacts_waterfall_200.csv
"""
from __future__ import annotations

import argparse
import json
import re
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Callable
from urllib.parse import urljoin, urlparse

import pandas as pd

from enrich_alt_contacts_free import (
    SESSION,
    domain_of,
    guess_name_from_local,
    harvest_domain,
    is_generic,
    is_personlike,
    load_leads,
    local_of,
)

ROOT = Path(__file__).resolve().parent

TITLE_WORDS = {"mr", "mrs", "ms", "miss", "dr", "sir", "lord", "lady", "prof"}
COMPANYISH = re.compile(
    r"(?i)\b(ltd|limited|llp|plc|cic|group|company|services|holdings|trust|council|"
    r"school|college|church|clinic|dental|homes|housing|properties|estate|associates)\b"
)
EMAIL_PATTERNS = [
    "{first}.{last}@{domain}",
    "{f}{last}@{domain}",
    "{first}{last}@{domain}",
    "{first}_{last}@{domain}",
    "{first}@{domain}",
]

_mx_cache: dict[str, list[str] | None] = {}
_mx_lock = threading.Lock()

ProgressCb = Callable[[dict], None]


def clean_person_name(name: str) -> tuple[str, str] | None:
    if not name:
        return None
    name = re.sub(r"\([^)]*\)", " ", name)
    name = re.sub(r"[^A-Za-z\s\-']", " ", name)
    parts = [p for p in name.split() if p]
    parts = [p for p in parts if p.lower().strip(".") not in TITLE_WORDS]
    if len(parts) < 2 or COMPANYISH.search(" ".join(parts)):
        return None
    first, last = parts[0], parts[-1]
    if len(first) < 2 or len(last) < 2:
        return None
    return first.lower(), last.lower()


def pattern_emails(first: str, last: str, domain: str) -> list[str]:
    f = re.sub(r"[^a-z]", "", first.lower())
    l = re.sub(r"[^a-z]", "", last.lower())
    if not f or not l:
        return []
    out = []
    for tmpl in EMAIL_PATTERNS:
        out.append(tmpl.format(first=f, last=l, f=f[0], domain=domain))
    seen, uniq = set(), []
    for e in out:
        if e not in seen:
            seen.add(e)
            uniq.append(e)
    try:
        import emailpattern  # type: ignore
        found = emailpattern.find(f"{first} {last}", domain)
        em = getattr(found, "email", None) or (found.get("email") if isinstance(found, dict) else None)
        if em and em.lower() not in seen:
            uniq.insert(0, em.lower())
    except Exception:
        pass
    return uniq


def fetch(url: str, timeout: float = 6) -> str:
    try:
        r = SESSION.get(url, timeout=timeout, allow_redirects=True)
        if r.status_code >= 400:
            return ""
        ctype = (r.headers.get("content-type") or "").lower()
        if "html" not in ctype and "text" not in ctype:
            return ""
        return r.text
    except Exception:
        return ""


def stage1_website(domain: str) -> list[dict]:
    emails, _pages = harvest_domain(domain, timeout=6.0, path_workers=8)
    rows = []
    for em, name in emails.items():
        if is_generic(em):
            continue
        if not name:
            name = guess_name_from_local(local_of(em))
        rows.append({
            "alt_email": em,
            "alt_contact_name": name,
            "alt_personlike": "yes" if is_personlike(em) else "maybe",
            "alt_source": "website",
            "alt_stage": 1,
        })
    return rows


def stage2_deeper_crawl(domain: str, already: set[str]) -> list[dict]:
    seed = fetch(f"https://{domain}/") or fetch(f"http://{domain}/")
    if not seed:
        return []
    hrefs = re.findall(r'href=["\']([^"\']+)["\']', seed, flags=re.I)
    interesting = []
    for h in hrefs:
        hl = h.lower()
        if any(k in hl for k in ("team", "people", "staff", "about", "contact", "director", "leadership", "who-we")):
            full = urljoin(f"https://{domain}/", h)
            host = urlparse(full).netloc.lower().replace("www.", "")
            if host == domain or host.endswith("." + domain):
                interesting.append(full.split("#")[0])
    interesting = list(dict.fromkeys(interesting))[:6]

    found: dict[str, str] = {}
    email_re = re.compile(r"[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}")
    name_email = re.compile(
        r"([A-Z][a-z]{1,20}(?:\s+[A-Z][a-z]{1,20}){1,2}).{0,80}?"
        r"([A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,})",
        re.S,
    )

    def parse_html(html: str) -> None:
        if not html:
            return
        for em in email_re.findall(html):
            em = em.lower().rstrip(".")
            if domain_of(em) == domain and em not in already and not is_generic(em):
                found.setdefault(em, "")
        for m in name_email.finditer(html):
            name, em = m.group(1).strip(), m.group(2).lower()
            if domain_of(em) == domain and not is_generic(em):
                found[em] = name

    if interesting:
        with ThreadPoolExecutor(max_workers=min(6, len(interesting))) as ex:
            for html in ex.map(lambda u: fetch(u, 6), interesting):
                parse_html(html)

    rows = []
    for em, name in found.items():
        if not name:
            name = guess_name_from_local(local_of(em))
        rows.append({
            "alt_email": em,
            "alt_contact_name": name,
            "alt_personlike": "yes" if is_personlike(em) else "maybe",
            "alt_source": "website_deep",
            "alt_stage": 2,
        })
    return rows


def resolve_mx(domain: str) -> list[str] | None:
    """Cached MX hosts for domain. None = no usable mail path."""
    with _mx_lock:
        if domain in _mx_cache:
            return _mx_cache[domain]
    mx_hosts: list[str] | None
    try:
        import dns.resolver  # type: ignore
        answers = dns.resolver.resolve(domain, "MX")
        ranked = sorted(
            [(r.preference, str(r.exchange).rstrip(".")) for r in answers],
            key=lambda x: x[0],
        )
        mx_hosts = [h for _, h in ranked] or None
    except Exception:
        try:
            import dns.resolver  # type: ignore
            dns.resolver.resolve(domain, "A")
            mx_hosts = [domain]
        except Exception:
            mx_hosts = None
    with _mx_lock:
        _mx_cache[domain] = mx_hosts
    return mx_hosts


def verify_guessed_email(email: str, mode: str = "mx") -> str:
    """mode: off | mx | smtp. Returns ok / mx_only / invalid / unverified."""
    if mode == "off":
        return "unverified"
    domain = domain_of(email)
    if not domain:
        return "invalid"
    mx_hosts = resolve_mx(domain)
    if not mx_hosts:
        return "invalid"
    if mode == "mx":
        return "mx_only"

    import smtplib
    from email.utils import parseaddr
    _, addr = parseaddr(email)
    for host in mx_hosts[:1]:
        try:
            with smtplib.SMTP(timeout=3) as smtp:
                smtp.connect(host, 25)
                smtp.helo("verify.local")
                smtp.mail("probe@verify.local")
                code, _msg = smtp.rcpt(addr)
                smtp.quit()
                if code in (250, 251):
                    return "ok"
                if code in (550, 551, 552, 553, 554):
                    return "invalid"
        except Exception:
            continue
    return "mx_only"


def stage3_pattern_guess(
    domain: str,
    names: list[str],
    already: set[str],
    verify_mode: str = "mx",
    max_names: int = 4,
) -> list[dict]:
    """Guess emails from scraped names + original-email domain; MX-check by default."""
    rows = []
    seen_names = set()
    used = 0
    # Pre-check domain MX once — skip all guesses if domain can't receive mail
    if verify_mode != "off" and resolve_mx(domain) is None:
        return []

    for raw in names:
        if used >= max_names:
            break
        pair = clean_person_name(raw)
        if not pair:
            continue
        first, last = pair
        key = f"{first}|{last}"
        if key in seen_names:
            continue
        seen_names.add(key)
        used += 1
        display = f"{first.capitalize()} {last.capitalize()}"
        kept_for_person = 0
        patterns = pattern_emails(first, last, domain)
        # Fast path: only top 2 patterns when not doing full SMTP
        if verify_mode != "smtp":
            patterns = patterns[:2]
        for em in patterns:
            if em in already or is_generic(em):
                continue
            status = verify_guessed_email(em, mode=verify_mode)
            if status == "invalid":
                continue
            rows.append({
                "alt_email": em,
                "alt_contact_name": display,
                "alt_personlike": "yes",
                "alt_source": "pattern_guess",
                "alt_stage": 3,
                "alt_verify": status,
            })
            already.add(em)
            kept_for_person += 1
            if verify_mode == "smtp" and status == "ok":
                break
            if kept_for_person >= 2:
                break
    return rows


def _mailaccess_exe() -> str | None:
    candidates = [
        Path.home() / "AppData/Local/Packages/PythonSoftwareFoundation.Python.3.12_qbz5n2kfra8p0/LocalCache/local-packages/Python312/Scripts/mailaccess.exe",
        Path.home() / "AppData/Roaming/Python/Python312/Scripts/mailaccess.exe",
    ]
    for c in candidates:
        if c.exists():
            return str(c)
    return "mailaccess"


def stage4_mailaccess(domain: str, already: set[str], timeout_sec: int = 180) -> list[dict]:
    exe = _mailaccess_exe()
    out_json = ROOT / "results_mailaccess" / f"{domain}.json"
    out_json.parent.mkdir(parents=True, exist_ok=True)
    cmd = [
        exe, "--local-only", "--no-banner",
        "harvest-emails", "-d", domain,
        "--no-verify", "--lite", "--on-domain-only",
        "--mode", "public-business-contact",
        "--export", str(out_json),
    ]
    try:
        subprocess.run(cmd, capture_output=True, text=True, timeout=timeout_sec, check=False)
    except Exception:
        return []
    if not out_json.exists():
        home_results = Path.home() / ".mailaccess" / "results"
        matches = sorted(home_results.glob(f"{domain}_*.json"), key=lambda p: p.stat().st_mtime, reverse=True)
        if not matches:
            return []
        out_json = matches[0]
    try:
        data = json.loads(out_json.read_text(encoding="utf-8"))
    except Exception:
        return []

    rows = []
    for e in data.get("emails") or []:
        if isinstance(e, str):
            em, name = e.lower(), ""
        else:
            em = (e.get("email") or e.get("value") or e.get("address") or "").lower()
            name = e.get("name") or e.get("full_name") or ""
        if not em or is_generic(em) or em in already:
            continue
        if domain_of(em) != domain:
            continue
        if not name:
            name = guess_name_from_local(local_of(em))
        rows.append({
            "alt_email": em,
            "alt_contact_name": name,
            "alt_personlike": "yes" if is_personlike(em) else "maybe",
            "alt_source": "mailaccess",
            "alt_stage": 4,
        })
    return rows


def personlike_count(rows: list[dict]) -> int:
    return sum(1 for r in rows if r.get("alt_personlike") == "yes")


def waterfall_one(
    domain: str,
    business_name: str,
    orig_contact: str,
    stop_at: int,
    use_mailaccess: bool,
    verify_mode: str = "mx",
    on_stage: ProgressCb | None = None,
) -> list[dict]:
    rows: list[dict] = []
    already: set[str] = set()
    scraped_names: list[str] = []

    def emit(stage: int, status: str, detail: str = "") -> None:
        if on_stage:
            on_stage({
                "type": "stage",
                "domain": domain,
                "stage": stage,
                "status": status,
                "detail": detail,
            })

    emit(1, "start")
    for r in stage1_website(domain):
        if r["alt_email"] not in already:
            rows.append(r)
            already.add(r["alt_email"])
        if r.get("alt_contact_name"):
            scraped_names.append(r["alt_contact_name"])
    emit(1, "done", f"alts={len(rows)}")
    if personlike_count(rows) >= stop_at:
        return rows

    emit(2, "start")
    for r in stage2_deeper_crawl(domain, already):
        if r["alt_email"] not in already:
            rows.append(r)
            already.add(r["alt_email"])
        if r.get("alt_contact_name"):
            scraped_names.append(r["alt_contact_name"])
    emit(2, "done", f"alts={len(rows)}")
    if personlike_count(rows) >= stop_at:
        return rows

    names = list(scraped_names)
    if orig_contact:
        names.append(orig_contact)
    emit(3, "start")
    if names:
        for r in stage3_pattern_guess(domain, names, already, verify_mode=verify_mode):
            rows.append(r)
            already.add(r["alt_email"])
    emit(3, "done", f"alts={len(rows)}")
    if personlike_count(rows) >= stop_at:
        return rows

    if use_mailaccess:
        emit(4, "start")
        for r in stage4_mailaccess(domain, already):
            if r["alt_email"] not in already:
                rows.append(r)
                already.add(r["alt_email"])
        emit(4, "done", f"alts={len(rows)}")

    rows.sort(key=lambda a: (0 if a["alt_personlike"] == "yes" else 1, a["alt_stage"]))
    return rows


def checkpoint_path(out: Path) -> Path:
    return out.with_suffix(out.suffix + ".checkpoint.jsonl")


def load_checkpoint(cp: Path) -> dict[str, list[dict]]:
    data: dict[str, list[dict]] = {}
    if not cp.exists():
        return data
    with cp.open(encoding="utf-8") as f:
        for line in f:
            try:
                obj = json.loads(line)
                data[obj["domain"]] = obj.get("rows") or []
            except Exception:
                pass
    return data


def append_checkpoint(cp: Path, domain: str, rows: list[dict]) -> None:
    with cp.open("a", encoding="utf-8") as f:
        f.write(json.dumps({"domain": domain, "rows": rows}, ensure_ascii=False) + "\n")


def write_output(out_path: Path, leads: pd.DataFrame, alt_by_domain: dict[str, list[dict]]) -> int:
    rows = []
    company = leads[leads["is_company_domain"]]
    for _, lead in company.iterrows():
        domain = lead["company_domain"]
        if domain not in alt_by_domain:
            continue
        alts = [a for a in alt_by_domain[domain] if a["alt_email"] != lead["orig_email"].lower()]
        for a in alts:
            rows.append({**lead.to_dict(), **a})
    cols = [
        "orig_email", "orig_contact_name", "orig_business_name", "orig_job_title",
        "orig_energy_supplier", "orig_mpan", "company_domain", "orig_is_generic",
        "alt_email", "alt_contact_name", "alt_personlike", "alt_source", "alt_stage",
        "alt_verify",
    ]
    df = pd.DataFrame(rows)
    for c in cols:
        if c not in df.columns:
            df[c] = ""
    df[cols].to_csv(out_path, index=False)
    return len(df)


def run_waterfall(
    input_path: Path,
    out_path: Path,
    limit: int = 0,
    workers: int = 12,
    stop_at: int = 3,
    resume: bool = False,
    use_mailaccess: bool = False,
    verify_mode: str = "mx",
    on_event: ProgressCb | None = None,
) -> dict:
    """Run waterfall job. on_event receives progress dicts for UI / logs."""
    def emit(ev: dict) -> None:
        if on_event:
            on_event(ev)

    emit({
        "type": "start",
        "verify_mode": verify_mode,
        "mailaccess": use_mailaccess,
        "workers": workers,
    })

    leads = load_leads(Path(input_path))
    company = leads[leads["is_company_domain"]].copy()
    stats = (
        company.groupby("company_domain")
        .agg(
            leads=("orig_email", "count"),
            generic_orig=("orig_is_generic", "sum"),
            sample_business=("orig_business_name", "first"),
            sample_contact=("orig_contact_name", "first"),
        )
        .reset_index()
        .sort_values(["generic_orig", "leads"], ascending=[False, False])
    )
    if limit and limit > 0:
        stats = stats.head(limit)

    cp = checkpoint_path(out_path)
    alt_by_domain = load_checkpoint(cp) if resume else {}
    if not resume and cp.exists():
        cp.unlink()
    done = set(alt_by_domain)
    todo = [r for r in stats.itertuples(index=False) if r.company_domain not in done]
    total = len(todo)
    emit({"type": "plan", "domains": len(stats), "done": len(done), "todo": total})

    meta = {r.company_domain: r for r in stats.itertuples(index=False)}
    stage_hits = {1: 0, 2: 0, 3: 0, 4: 0}
    hits = 0
    misses = 0
    lock = threading.Lock()
    completed = 0

    def work(domain: str):
        r = meta[domain]
        return domain, waterfall_one(
            domain,
            r.sample_business or "",
            r.sample_contact or "",
            stop_at,
            use_mailaccess,
            verify_mode=verify_mode,
        )

    workers = 2 if use_mailaccess else max(1, workers)
    t0 = time.time()
    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = {ex.submit(work, d): d for d in [r.company_domain for r in todo]}
        for fut in as_completed(futs):
            domain, rows = fut.result()
            append_checkpoint(cp, domain, rows)
            with lock:
                alt_by_domain[domain] = rows
                completed += 1
                i = completed
                for r in rows:
                    st = int(r.get("alt_stage") or 0)
                    stage_hits[st] = stage_hits.get(st, 0) + 1
                if rows:
                    hits += 1
                else:
                    misses += 1
                hit_n, miss_n = hits, misses
            flag = "HIT" if rows else "miss"
            stages = sorted({r["alt_stage"] for r in rows}) if rows else []
            sample = ", ".join(f"{a['alt_email']}(s{a['alt_stage']})" for a in rows[:3])
            msg = f"[{i}/{total}] [{flag}] {domain} alts={len(rows)} stages={stages}"
            if sample:
                msg += f" | {sample}"
            emit({
                "type": "domain",
                "i": i,
                "total": total,
                "domain": domain,
                "hit": bool(rows),
                "alts": len(rows),
                "stages": stages,
                "sample": sample,
                "hits": hit_n,
                "misses": miss_n,
                "hit_rate": round(100 * hit_n / i, 1) if i else 0,
                "message": msg,
                "stage_counts": dict(stage_hits),
            })
            if i % 20 == 0:
                n = write_output(out_path, leads, alt_by_domain)
                emit({"type": "checkpoint", "rows": n, "stage_counts": dict(stage_hits)})

    n = write_output(out_path, leads, alt_by_domain)
    summary = {
        "type": "done",
        "output_rows": n,
        "hits": hits,
        "misses": misses,
        "hit_rate": round(100 * hits / max(1, hits + misses), 1),
        "stage_counts": dict(stage_hits),
        "out_path": str(out_path.resolve()),
        "elapsed_sec": round(time.time() - t0, 1),
    }
    emit(summary)
    return summary


def main() -> None:
    p = argparse.ArgumentParser(description="Free waterfall alt-contact enricher (no CH API)")
    p.add_argument("--input", "-i", required=True)
    p.add_argument("--out", "-o", default="alt_contacts_waterfall_free.csv")
    p.add_argument("--limit", type=int, default=200)
    p.add_argument("--workers", type=int, default=12)
    p.add_argument("--stop-at", type=int, default=3)
    p.add_argument("--resume", action="store_true")
    p.add_argument("--use-mailaccess", action="store_true",
                   help="Also run mailaccess (slower; Common Crawl/GitHub/certs)")
    p.add_argument("--no-verify-guesses", action="store_true",
                   help="Skip MX checks on pattern-guessed emails")
    p.add_argument("--verify-smtp", action="store_true",
                   help="Slow SMTP RCPT probe (default is fast MX-only)")
    args = p.parse_args()

    if args.no_verify_guesses:
        verify_mode = "off"
    elif args.verify_smtp:
        verify_mode = "smtp"
    else:
        verify_mode = "mx"

    print("Waterfall: 1=website -> 2=deep-crawl -> 3=guess from scraped names")
    print("PSC: later | mailaccess:", "ON" if args.use_mailaccess else "OFF")
    print("Verify guesses:", verify_mode)
    print(f"Workers: {args.workers}")

    def on_event(ev: dict) -> None:
        t = ev.get("type")
        if t == "plan":
            print(f"Domains: {ev['domains']} | done: {ev['done']} | todo: {ev['todo']}")
        elif t == "domain":
            print(ev["message"])
        elif t == "checkpoint":
            print(f"  .. saved {ev['rows']} rows | stage_counts={ev['stage_counts']}")
        elif t == "done":
            print("\n=== DONE ===")
            print(f"Output rows: {ev['output_rows']}")
            print(f"Hit rate: {ev['hit_rate']}% ({ev['hits']} hits / {ev['misses']} misses)")
            print(f"Emails by stage: {ev['stage_counts']}")
            print(f"Elapsed: {ev['elapsed_sec']}s")
            print(f"Wrote {ev['out_path']}")

    run_waterfall(
        input_path=Path(args.input),
        out_path=Path(args.out),
        limit=args.limit,
        workers=args.workers,
        stop_at=args.stop_at,
        resume=args.resume,
        use_mailaccess=args.use_mailaccess,
        verify_mode=verify_mode,
        on_event=on_event,
    )


if __name__ == "__main__":
    main()
