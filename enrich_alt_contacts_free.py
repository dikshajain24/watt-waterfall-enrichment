"""
Free alternative-contact enricher for Katherine-style CSVs.

Sources (no API keys):
  - Company website pages (homepage, contact, about, team, people)

Keeps only company-domain emails that are NOT generic.
Saves progress after each domain (resume-safe).

Usage (PowerShell):
  cd C:\\Users\\diksha.jain\\Downloads\\katherine_alt_contacts
  python -B enrich_alt_contacts_free.py --input "..\\katherine_batch_20261201_55000.csv" --limit 1000 --out alt_contacts_free_1000.csv
"""
from __future__ import annotations

import argparse
import json
import random
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from urllib.parse import urlparse

import pandas as pd
import requests

FREE_PROVIDERS = {
    "gmail.com", "googlemail.com", "hotmail.com", "hotmail.co.uk", "outlook.com",
    "outlook.co.uk", "live.com", "live.co.uk", "yahoo.com", "yahoo.co.uk", "ymail.com",
    "icloud.com", "me.com", "mac.com", "aol.com", "msn.com", "sky.com", "btinternet.com",
    "talktalk.net", "virginmedia.com", "ntlworld.com", "blueyonder.co.uk", "mail.com",
    "protonmail.com", "gmx.com", "qq.com", "163.com", "126.com",
}
GENERIC_LOCALS = {
    "info", "admin", "accounts", "account", "accounts.payable", "accountspayable",
    "enquiries", "enquiry", "inquiries", "sales", "office", "mail", "email", "hello",
    "contact", "contactus", "support", "help", "helpdesk", "billing", "invoice",
    "invoices", "finance", "hr", "noreply", "no-reply", "donotreply", "webmaster",
    "reception", "team", "ops", "operations", "marketing", "orders", "booking",
    "bookings", "customerservice", "customer", "service", "services", "general",
    "postmaster", "abuse", "privacy", "legal", "compliance", "procurement",
    "careers", "jobs", "recruitment", "press", "media", "newsletter", "shop",
    "store", "offers", "experience", "webmaster", "secretary", "post",
}
ROLEISH = {
    "north", "south", "east", "west", "london", "wales", "scotland", "england",
    "manchester", "birmingham", "guide", "area", "head", "office", "case",
    "studies", "cyber", "essentials", "green", "award",
}
EMAIL_RE = re.compile(r"[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}")
# "Jane Smith" ... jane.smith@domain OR mailto
NAME_EMAIL_RE = re.compile(
    r"([A-Z][a-z]{1,20}(?:\s+[A-Z][a-z]{1,20}){1,2}).{0,80}?"
    r"([A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,})",
    re.S,
)
MAILTO_NAME_RE = re.compile(
    r"mailto:([A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,})[^>]*>([^<]{2,60})<",
    re.I,
)
PATHS = [
    "", "/", "/contact", "/contact-us", "/contactus", "/about", "/about-us",
    "/team", "/our-team", "/people", "/staff", "/meet-the-team", "/who-we-are",
    "/directors", "/management", "/leadership",
]
SESSION = requests.Session()
SESSION.headers.update({
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml;q=0.9,*/*;q=0.8",
})

# --- polite fetch safety net (shared across workers / team use) ---
_HTTP_SEM = threading.Semaphore(8)          # max in-flight HTTP requests
_RATE_LOCK = threading.Lock()
_NEXT_SLOT = 0.0
_MIN_GAP_SEC = 0.12                         # global spacing between request starts
_HOST_COOLDOWN: dict[str, float] = {}       # host -> epoch when allowed again
_HOST_LOCK = threading.Lock()


def configure_polite_fetch(
    max_in_flight: int = 8,
    min_gap_sec: float = 0.12,
) -> None:
    """Tune scrape politeness (call once at job start if needed)."""
    global _HTTP_SEM, _MIN_GAP_SEC
    _HTTP_SEM = threading.Semaphore(max(1, int(max_in_flight)))
    _MIN_GAP_SEC = max(0.0, float(min_gap_sec))


def _wait_for_slot(host: str) -> bool:
    """Rate-limit + honor host cooldown. False = skip this host for now."""
    global _NEXT_SLOT
    now = time.time()
    with _HOST_LOCK:
        until = _HOST_COOLDOWN.get(host, 0.0)
        if until > now:
            return False
    with _RATE_LOCK:
        now = time.time()
        wait = max(0.0, _NEXT_SLOT - now)
        jitter = random.uniform(0.0, 0.08)
        _NEXT_SLOT = max(now, _NEXT_SLOT) + _MIN_GAP_SEC + jitter
    if wait:
        time.sleep(wait)
    return True


def _cooldown_host(host: str, seconds: float) -> None:
    with _HOST_LOCK:
        _HOST_COOLDOWN[host] = max(_HOST_COOLDOWN.get(host, 0.0), time.time() + seconds)


def domain_of(email: str) -> str:
    email = (email or "").strip().strip("'\"").lower()
    return email.split("@", 1)[1].strip() if "@" in email else ""


def local_of(email: str) -> str:
    email = (email or "").strip().lower()
    return email.split("@", 1)[0] if "@" in email else ""


def is_generic(email: str) -> bool:
    local = local_of(email)
    if not local:
        return True
    parts = re.split(r"[._+\-]", local)
    return local in GENERIC_LOCALS or parts[0] in GENERIC_LOCALS or any(p in ROLEISH for p in parts)


def is_personlike(email: str) -> bool:
    if is_generic(email):
        return False
    local = local_of(email)
    if re.fullmatch(r"[a-z]+[._\-][a-z]+", local):
        return True
    if re.fullmatch(r"[a-z]\.?[a-z]{2,}", local):
        return True
    if re.fullmatch(r"[a-z]{4,20}", local) and re.search(r"[aeiouy]", local):
        return True
    return False


def guess_name_from_local(local: str) -> str:
    local = local.lower()
    if "." in local or "_" in local or "-" in local:
        parts = re.split(r"[._\-]+", local)
        parts = [p for p in parts if p.isalpha() and len(p) > 1]
        if len(parts) >= 2:
            return " ".join(p.capitalize() for p in parts[:3])
    return ""


def fetch(url: str, timeout: float = 6) -> str:
    """Polite GET: global concurrency cap, spacing/jitter, 429/403 host cooldown."""
    host = (urlparse(url).hostname or "").lower()
    if host and not _wait_for_slot(host):
        return ""
    with _HTTP_SEM:
        try:
            r = SESSION.get(url, timeout=timeout, allow_redirects=True)
            if r.status_code in (403, 429, 503):
                retry_after = r.headers.get("Retry-After")
                try:
                    cool = float(retry_after) if retry_after and str(retry_after).isdigit() else 20.0
                except Exception:
                    cool = 20.0
                cool = min(max(cool, 8.0), 60.0)
                if host:
                    _cooldown_host(host, cool)
                return ""
            if r.status_code >= 400:
                return ""
            ctype = (r.headers.get("content-type") or "").lower()
            if "html" not in ctype and "text" not in ctype:
                return ""
            return r.text
        except Exception:
            return ""


def _ingest_html_emails(html: str, domain: str, emails: dict[str, str]) -> None:
    for em in EMAIL_RE.findall(html):
        em = em.lower().rstrip(".")
        if any(em.endswith(x) for x in (".png", ".jpg", ".gif", ".js", ".css")):
            continue
        if domain_of(em) != domain:
            continue
        emails.setdefault(em, "")
    for m in NAME_EMAIL_RE.finditer(html):
        name, em = m.group(1).strip(), m.group(2).lower()
        if domain_of(em) == domain:
            emails[em] = name
    for m in MAILTO_NAME_RE.finditer(html):
        em, label = m.group(1).lower(), re.sub(r"\s+", " ", m.group(2)).strip()
        if domain_of(em) == domain and re.search(r"[A-Za-z]", label):
            if "@" not in label and len(label.split()) <= 4:
                emails[em] = label.title()


def harvest_domain(domain: str, timeout: float = 6.0, path_workers: int = 4) -> tuple[dict[str, str], int]:
    """Return {email: name_or_blank}, pages_ok. Fetches contact/about/team paths in parallel."""
    emails: dict[str, str] = {}
    pages_ok = 0
    urls: list[str] = []
    for path in PATHS:
        urls.append(f"https://{domain}{path}")
    urls.append(f"http://{domain}/")
    urls.append(f"http://{domain}")

    with ThreadPoolExecutor(max_workers=max(2, min(path_workers, 4))) as ex:
        futs = [ex.submit(fetch, url, timeout) for url in urls]
        for fut in as_completed(futs):
            html = fut.result()
            if not html:
                continue
            pages_ok += 1
            _ingest_html_emails(html, domain, emails)
    return emails, pages_ok


def pick_col(df: pd.DataFrame, *names: str) -> str | None:
    lower = {c.lower(): c for c in df.columns}
    for n in names:
        if n.lower() in lower:
            return lower[n.lower()]
    return None


def load_leads(path: Path) -> pd.DataFrame:
    df = pd.read_csv(path, dtype=str, keep_default_na=False)
    email_c = pick_col(df, "Email address", "Email Address", "Email")
    biz_c = pick_col(df, "Business name", "Business Name", "company_name")
    name_c = pick_col(df, "Contact name", "Contact Name")
    title_c = pick_col(df, "Job title", "Job Title")
    supplier_c = pick_col(df, "Energy supplier", "Energy Supplier", "Supplier")
    mpan_c = pick_col(df, "mpan", "mpan 1", "MPAN")
    if not email_c:
        raise SystemExit(f"No email column in {path}")
    out = pd.DataFrame({
        "orig_email": df[email_c].str.strip().str.lstrip("'\""),
        "orig_business_name": df[biz_c].str.strip() if biz_c else "",
        "orig_contact_name": df[name_c].str.strip() if name_c else "",
        "orig_job_title": df[title_c].str.strip() if title_c else "",
        "orig_energy_supplier": df[supplier_c].str.strip() if supplier_c else "",
        "orig_mpan": df[mpan_c].str.strip() if mpan_c else "",
    })
    out["company_domain"] = out["orig_email"].map(domain_of)
    out["is_company_domain"] = out["company_domain"].map(
        lambda d: bool(d) and d not in FREE_PROVIDERS and "." in d
    )
    out["orig_is_generic"] = out["orig_email"].map(is_generic)
    return out


def checkpoint_path(out: Path) -> Path:
    return out.with_suffix(out.suffix + ".checkpoint.jsonl")


def load_checkpoint(cp: Path) -> dict[str, list[dict]]:
    data: dict[str, list[dict]] = {}
    if not cp.exists():
        return data
    with cp.open(encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
                data[obj["domain"]] = obj.get("rows") or []
            except Exception:
                continue
    return data


def append_checkpoint(cp: Path, domain: str, rows: list[dict]) -> None:
    with cp.open("a", encoding="utf-8") as f:
        f.write(json.dumps({"domain": domain, "rows": rows}, ensure_ascii=False) + "\n")


def write_output(out_path: Path, leads: pd.DataFrame, alt_by_domain: dict[str, list[dict]], keep_empty: bool) -> int:
    rows = []
    company = leads[leads["is_company_domain"]]
    for _, lead in company.iterrows():
        domain = lead["company_domain"]
        if domain not in alt_by_domain:
            continue
        alts = [a for a in alt_by_domain[domain] if a["alt_email"] != lead["orig_email"].lower()]
        if not alts:
            if keep_empty:
                rows.append({**lead.to_dict(), "alt_email": "", "alt_contact_name": "",
                             "alt_source": "", "alt_personlike": ""})
            continue
        for a in alts:
            rows.append({**lead.to_dict(), **a})
    cols = [
        "orig_email", "orig_contact_name", "orig_business_name", "orig_job_title",
        "orig_energy_supplier", "orig_mpan", "company_domain", "orig_is_generic",
        "alt_email", "alt_contact_name", "alt_personlike", "alt_source",
    ]
    df = pd.DataFrame(rows)
    for c in cols:
        if c not in df.columns:
            df[c] = ""
    df = df[cols]
    df.to_csv(out_path, index=False)
    return len(df)


def main() -> None:
    p = argparse.ArgumentParser(description="Free website harvest for alt contacts")
    p.add_argument("--input", "-i", required=True)
    p.add_argument("--out", "-o", default="alt_contacts_free.csv")
    p.add_argument("--limit", type=int, default=500, help="Max unique domains (0=all)")
    p.add_argument("--workers", type=int, default=8)
    p.add_argument("--resume", action="store_true")
    p.add_argument("--keep-empty", action="store_true")
    p.add_argument("--generic-only", action="store_true", default=True,
                   help="Prioritise domains where original email is generic (default on)")
    args = p.parse_args()

    inp = Path(args.input)
    out_path = Path(args.out)
    cp = checkpoint_path(out_path)

    leads = load_leads(inp)
    company = leads[leads["is_company_domain"]].copy()
    print(f"Loaded {len(leads)} | company-domain {len(company)} | free-provider skipped {len(leads)-len(company)}")

    stats = (
        company.groupby("company_domain")
        .agg(leads=("orig_email", "count"), generic_orig=("orig_is_generic", "sum"),
             sample_business=("orig_business_name", "first"))
        .reset_index()
        .sort_values(["generic_orig", "leads"], ascending=[False, False])
    )
    if args.limit and args.limit > 0:
        stats = stats.head(args.limit)
    print(f"Domains to harvest: {len(stats)}")

    alt_by_domain = load_checkpoint(cp) if args.resume else {}
    if not args.resume and cp.exists():
        cp.unlink()
    done = set(alt_by_domain)
    print(f"Already done (resume): {len(done)}")

    todo = [r for r in stats.itertuples(index=False) if r.company_domain not in done]
    hits = sum(1 for rows in alt_by_domain.values() if rows)
    person_hits = sum(
        1 for rows in alt_by_domain.values()
        if any(a.get("alt_personlike") for a in rows)
    )

    def work(domain: str) -> tuple[str, list[dict], int]:
        emails, pages = harvest_domain(domain)
        rows = []
        for em, name in emails.items():
            if is_generic(em):
                continue
            personlike = is_personlike(em)
            if not name:
                name = guess_name_from_local(local_of(em))
            rows.append({
                "alt_email": em,
                "alt_contact_name": name,
                "alt_personlike": "yes" if personlike else "maybe",
                "alt_source": "company_website",
            })
        # prefer personlike first
        rows.sort(key=lambda a: 0 if a["alt_personlike"] == "yes" else 1)
        return domain, rows, pages

    t0 = time.time()
    with ThreadPoolExecutor(max_workers=max(1, args.workers)) as ex:
        futs = {ex.submit(work, r.company_domain): r for r in todo}
        for i, fut in enumerate(as_completed(futs), 1):
            domain, rows, pages = fut.result()
            append_checkpoint(cp, domain, rows)
            alt_by_domain[domain] = rows
            if rows:
                hits += 1
                if any(a["alt_personlike"] == "yes" for a in rows):
                    person_hits += 1
            flag = "HIT" if rows else "miss"
            sample = ", ".join(
                f"{a['alt_email']}" + (f" ({a['alt_contact_name']})" if a["alt_contact_name"] else "")
                for a in rows[:3]
            )
            print(f"[{i}/{len(todo)}] [{flag}] {domain} pages={pages} alts={len(rows)}"
                  + (f" | {sample}" if sample else ""))
            if i % 25 == 0:
                n = write_output(out_path, leads, alt_by_domain, args.keep_empty)
                print(f"  .. checkpoint save: {n} output rows | "
                      f"domain_hit_rate={hits}/{len(alt_by_domain)} "
                      f"personlike_domains={person_hits}")

    n = write_output(out_path, leads, alt_by_domain, args.keep_empty)
    elapsed = time.time() - t0
    total_dom = len(alt_by_domain) or 1
    print("\n=== DONE ===")
    print(f"Domains processed: {len(alt_by_domain)}")
    print(f"Domains with any non-generic alt: {hits}/{len(alt_by_domain)} = {hits/total_dom:.1%}")
    print(f"Domains with person-like alt: {person_hits}/{len(alt_by_domain)} = {person_hits/total_dom:.1%}")
    print(f"Output rows: {n}")
    print(f"Wrote {out_path.resolve()}")
    print(f"Elapsed: {elapsed/60:.1f} min")


if __name__ == "__main__":
    main()
