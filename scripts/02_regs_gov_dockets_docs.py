#!/usr/bin/env python3
"""
Phase 2: Regulations.gov Docket & Document Metadata

Downloads docket and document metadata for priority agencies:
USDA, EPA, FDA, FWS, APHIS.

Rate limited to 1,000 requests/hour. Supports resume via state file.
"""

import json
import sys
import time
import logging
import signal
from calendar import monthrange
from datetime import date, timedelta
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# === Configuration ===
API_BASE = "https://api.regulations.gov/v4"
PROJECT_DIR = Path(__file__).resolve().parent.parent
CONFIG_FILE = PROJECT_DIR / "scripts" / "config.json"
DATA_DIR = PROJECT_DIR / "regulations_gov"
LOG_DIR = PROJECT_DIR / "logs"
STATE_FILE = LOG_DIR / "regs_dockets_docs_state.json"
PROGRESS_FILE = LOG_DIR / "progress.txt"

DEFAULT_AGENCIES = ["USDA", "EPA", "FDA", "FWS", "APHIS"]
PAGE_SIZE = 250
MAX_PAGE = 40  # API hard limit: page[number] max is 40 (10,000 results; measured 2026-06-30, was wrongly 20)
MIN_INTERVAL = 3.6  # seconds between requests (1000/hr)
START_YEAR = 1994

# CLI: --agencies DOE,SEC,FAA  and  --api-key-2
_use_key2 = "--api-key-2" in sys.argv
_agency_arg = None
for i, a in enumerate(sys.argv):
    if a == "--agencies" and i + 1 < len(sys.argv):
        _agency_arg = sys.argv[i + 1]
AGENCIES = _agency_arg.split(",") if _agency_arg else DEFAULT_AGENCIES

with open(CONFIG_FILE) as f:
    _cfg = json.load(f)
    API_KEY = _cfg["regulations_gov_api_key_2"] if _use_key2 else _cfg["regulations_gov_api_key"]

# === Logging ===
log = logging.getLogger("regs_dockets_docs")
log.setLevel(logging.INFO)
_fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s")
_fh = logging.FileHandler(LOG_DIR / "regs_gov_dockets_docs.log")
_fh.setFormatter(_fmt)
log.addHandler(_fh)
# Only add stdout handler if stdout is available (not broken pipe under nohup)
try:
    _sh = logging.StreamHandler(sys.stdout)
    _sh.setFormatter(_fmt)
    log.addHandler(_sh)
except Exception:
    pass

# === Graceful shutdown ===
_shutdown = False

def _handle_signal(signum, frame):
    global _shutdown
    log.warning("Shutdown signal received — saving state and exiting")
    _shutdown = True

signal.signal(signal.SIGINT, _handle_signal)
signal.signal(signal.SIGTERM, _handle_signal)

# === Rate limiter ===
class RateLimiter:
    def __init__(self, interval):
        self.interval = interval
        self.last = 0
        self.count = 0

    def wait(self):
        elapsed = time.time() - self.last
        if elapsed < self.interval:
            time.sleep(self.interval - elapsed)
        self.last = time.time()
        self.count += 1

rate = RateLimiter(MIN_INTERVAL)

# === HTTP Session ===
def create_session():
    s = requests.Session()
    s.headers["X-Api-Key"] = API_KEY
    s.headers["User-Agent"] = "Mozilla/5.0 (compatible; DataDawn/1.0; +https://datadawn.org)"  # decisions_log §419 A1
    retry = Retry(
        total=3,
        backoff_factor=5,
        status_forcelist=[500, 502, 503, 504],
        allowed_methods=["GET"],
    )
    s.mount("https://", HTTPAdapter(max_retries=retry))
    return s

# Pre-dedup acquisition counter (followup_queue #92). api_get is the SOLE record
# fetcher in this script (called only inside paginate()), so summing each page's
# records here = total dockets+documents pulled this run, BEFORE the build-step
# INSERT-OR-REPLACE dedup. This is the quantity documents will ARM literal-zero
# on (records pulled == 0 → regs.gov dark), so observe records exactly it — not
# the dedup-confounded net-DB delta. Reset per process (fresh each run).
_run_records = 0

def api_get(session, endpoint, params):
    """Rate-limited GET with 429 handling."""
    rate.wait()
    url = f"{API_BASE}/{endpoint}"
    resp = session.get(url, params=params, timeout=120)

    if resp.status_code == 429:
        retry_after = int(resp.headers.get("Retry-After", 60))
        log.warning(f"Rate limited (429). Sleeping {retry_after}s...")
        time.sleep(retry_after)
        rate.wait()
        resp = session.get(url, params=params, timeout=120)

    if resp.status_code == 403:
        log.error(f"403 Forbidden — check API key. Response: {resp.text[:500]}")
        raise RuntimeError("API key rejected (403)")

    resp.raise_for_status()
    data = resp.json()
    global _run_records
    _run_records += len(data.get("data", []))
    return data

# === State ===
def load_state():
    if STATE_FILE.exists():
        return json.loads(STATE_FILE.read_text())
    return {
        "completed": {},
        "total_dockets": 0,
        "total_documents": 0,
        "api_calls": 0,
        "started_at": None,
    }

def save_state(state):
    state["api_calls"] = rate.count
    tmp = STATE_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, indent=2))
    tmp.rename(STATE_FILE)

def progress(msg):
    with open(PROGRESS_FILE, "a") as f:
        f.write(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] {msg}\n")

# === Download helpers ===
def paginate(session, endpoint, params, output_dir):
    """Download all pages for a query. Returns record count."""
    output_dir.mkdir(parents=True, exist_ok=True)
    p = dict(params)
    p["page[size]"] = PAGE_SIZE
    p["page[number]"] = 1

    data = api_get(session, endpoint, p)
    meta = data.get("meta", {})
    total_elements = meta.get("totalElements", 0)
    total_pages = min(meta.get("totalPages", 1), MAX_PAGE)

    if total_elements == 0:
        return 0

    (output_dir / "page_0001.json").write_text(json.dumps(data))
    saved = len(data.get("data", []))

    for pg in range(2, total_pages + 1):
        if _shutdown:
            break
        p["page[number]"] = pg
        try:
            data = api_get(session, endpoint, p)
            (output_dir / f"page_{pg:04d}.json").write_text(json.dumps(data))
            saved += len(data.get("data", []))
        except Exception as e:
            log.error(f"  Page {pg} failed: {e}")
            break

    if total_elements > MAX_PAGE * PAGE_SIZE:
        log.warning(f"  Query returned {total_elements} results — only {saved} retrieved (pagination limit)")
        return -total_elements  # negative signals need for subdivision

    return saved


def download_dockets(session, agency, state):
    """Download all dockets for an agency."""
    key = f"dockets:{agency}"
    if key in state["completed"]:
        log.info(f"  [{agency}] Dockets: already done ({state['completed'][key]} records)")
        return state["completed"][key]

    log.info(f"  [{agency}] Downloading dockets...")
    out = DATA_DIR / "dockets" / agency
    saved = paginate(session, "dockets", {"filter[agencyId]": agency, "sort": "docketId"}, out)

    if saved < 0:
        log.warning(f"  [{agency}] Dockets exceed pagination limit ({-saved} total). Saved first {MAX_PAGE * PAGE_SIZE}.")
        saved = MAX_PAGE * PAGE_SIZE

    state["completed"][key] = saved
    state["total_dockets"] += saved
    save_state(state)
    log.info(f"  [{agency}] Dockets: {saved} records saved")
    return saved


def refresh_recent_dockets(session, agency, days=120):
    """Re-pull dockets whose lastModifiedDate is within the last N days.

    Runs unconditionally — doesn't consult state["completed"] — so dockets
    that get amended upstream are picked up without operator intervention.
    Pairs with the import_dockets UPSERT (in 05_build_database.py) so the
    re-pulled rows overwrite the stale last_modified on existing IDs.

    Without this refresh, dockets froze in `state["completed"]` after the
    first agency pull and never advanced past whatever last_modified was
    captured then (see incident_log.md 2026-05-16). At ~5 dockets/day per
    major agency, a 120-day window comfortably fits the 5000-record paginate
    cap with headroom for subdivision if a busy agency catches up.
    """
    cutoff_start = (date.today() - timedelta(days=days)).strftime("%Y-%m-%d 00:00:00")
    cutoff_end = date.today().strftime("%Y-%m-%d 23:59:59")
    log.info(f"  [{agency}] Refresh window: dockets modified since {cutoff_start[:10]}")

    out = DATA_DIR / "dockets" / agency / "_recent"
    out.mkdir(parents=True, exist_ok=True)
    # Wipe prior refresh window so stale page_*.json don't accumulate.
    for old in out.glob("page_*.json"):
        old.unlink()

    saved = paginate(session, "dockets", {
        "filter[agencyId]": agency,
        "filter[lastModifiedDate][ge]": cutoff_start,
        "filter[lastModifiedDate][le]": cutoff_end,
        "sort": "-lastModifiedDate",
    }, out)

    if saved < 0:
        # Overflow — subdivide by month within the window.
        log.info(f"  [{agency}] Refresh window exceeds {MAX_PAGE * PAGE_SIZE:,} cap ({-saved} total); subdividing by month")
        saved = 0
        start_month = date.today().replace(day=1) - timedelta(days=days)
        cursor = start_month.replace(day=1)
        today = date.today()
        while cursor <= today:
            last_day = monthrange(cursor.year, cursor.month)[1]
            m_start = cursor.strftime("%Y-%m-%d 00:00:00")
            m_end = f"{cursor.year}-{cursor.month:02d}-{last_day:02d} 23:59:59"
            m_dir = out / f"{cursor.year}_{cursor.month:02d}"
            m_dir.mkdir(parents=True, exist_ok=True)
            for old in m_dir.glob("page_*.json"):
                old.unlink()
            cnt = paginate(session, "dockets", {
                "filter[agencyId]": agency,
                "filter[lastModifiedDate][ge]": m_start,
                "filter[lastModifiedDate][le]": m_end,
                "sort": "-lastModifiedDate",
            }, m_dir)
            if cnt < 0:
                log.warning(f"  [{agency}] {cursor.year}-{cursor.month:02d} exceeds {MAX_PAGE * PAGE_SIZE:,} cap; first {MAX_PAGE * PAGE_SIZE:,} saved")
                cnt = MAX_PAGE * PAGE_SIZE
            saved += cnt
            # Advance one month
            next_month = cursor.month + 1
            next_year = cursor.year + (next_month - 1) // 12
            cursor = date(next_year, ((next_month - 1) % 12) + 1, 1)

    log.info(f"  [{agency}] Refresh: {saved} dockets pulled from last {days}d")
    return saved


def download_documents_range(session, agency, date_ge, date_le, output_dir):
    """Download documents for a date range, subdividing by month if needed."""
    params = {
        "filter[agencyId]": agency,
        "filter[postedDate][ge]": date_ge,
        "filter[postedDate][le]": date_le,
        "sort": "postedDate",
    }
    saved = paginate(session, "documents", params, output_dir)

    if saved >= 0:
        return saved

    # Exceeded pagination limit — subdivide by month
    total_available = -saved
    log.info(f"  [{agency}] Date range {date_ge}..{date_le} has {total_available} docs — subdividing by month")

    # Parse year from date_ge
    year = int(date_ge[:4])
    start_month = int(date_ge[5:7])
    end_month = int(date_le[5:7])
    total = 0

    for m in range(start_month, end_month + 1):
        if _shutdown:
            break
        if date(year, m, 1) > date.today():
            break
        last_day = monthrange(year, m)[1]
        m_ge = f"{year}-{m:02d}-01"
        m_le = f"{year}-{m:02d}-{last_day:02d}"
        m_dir = output_dir / f"{m:02d}"
        cnt = paginate(session, "documents", {
            "filter[agencyId]": agency,
            "filter[postedDate][ge]": m_ge,
            "filter[postedDate][le]": m_le,
            "sort": "postedDate",
        }, m_dir)
        if cnt < 0:
            log.warning(f"  [{agency}] {year}-{m:02d} still exceeds limit — saving what we can")
            cnt = MAX_PAGE * PAGE_SIZE
        total += cnt

    return total


def refresh_recent_documents(session, agency, days=120):
    """Re-pull documents posted in the last N days, bypassing completion cache.

    Pairs with the import_documents UPSERT (in 05_build_database.py). Defaults
    to month-subdivision (EPA + FDA exceed the 5K paginate cap at 120d, per
    rate-limit modeling on 2026-05-16). USDA/FWS/APHIS fit easily but using
    the same path keeps the code simple.
    """
    today = date.today()
    log.info(f"  [{agency}] Refresh window: documents posted in last {days}d (month-subdivided)")
    out_root = DATA_DIR / "documents" / agency / "_recent"
    out_root.mkdir(parents=True, exist_ok=True)

    saved = 0
    # Walk back month-by-month from today; stop at the first month entirely outside the window.
    cutoff = today - timedelta(days=days)
    cursor = date(today.year, today.month, 1)
    while cursor >= date(cutoff.year, cutoff.month, 1):
        last_day = monthrange(cursor.year, cursor.month)[1]
        m_start = f"{cursor.year}-{cursor.month:02d}-01"
        m_end = f"{cursor.year}-{cursor.month:02d}-{last_day:02d}"
        m_dir = out_root / f"{cursor.year}_{cursor.month:02d}"
        m_dir.mkdir(parents=True, exist_ok=True)
        for old in m_dir.glob("page_*.json"):
            old.unlink()
        cnt = paginate(session, "documents", {
            "filter[agencyId]": agency,
            "filter[postedDate][ge]": m_start,
            "filter[postedDate][le]": m_end,
            "sort": "-postedDate",
        }, m_dir)
        if cnt < 0:
            log.warning(f"  [{agency}] {cursor.year}-{cursor.month:02d} exceeds 5K cap; first 5000 saved")
            cnt = MAX_PAGE * PAGE_SIZE
        saved += cnt
        # Step back one month
        if cursor.month == 1:
            cursor = date(cursor.year - 1, 12, 1)
        else:
            cursor = date(cursor.year, cursor.month - 1, 1)

    log.info(f"  [{agency}] Refresh: {saved} documents pulled from last {days}d")
    return saved


def download_documents(session, agency, state):
    """Download all documents for an agency, year by year."""
    log.info(f"  [{agency}] Downloading documents...")
    current_year = date.today().year
    agency_total = 0

    for year in range(START_YEAR, current_year + 1):
        if _shutdown:
            break
        key = f"documents:{agency}:{year}"
        if key in state["completed"]:
            agency_total += state["completed"][key]
            continue

        last_day = monthrange(year, 12)[1]
        date_ge = f"{year}-01-01"
        date_le = f"{year}-12-{last_day:02d}"
        out_dir = DATA_DIR / "documents" / agency / str(year)

        try:
            count = download_documents_range(session, agency, date_ge, date_le, out_dir)
            state["completed"][key] = count
            state["total_documents"] += count
            save_state(state)
            agency_total += count
            if count > 0:
                log.info(f"  [{agency}] {year}: {count} documents")
        except Exception as e:
            log.error(f"  [{agency}] {year} documents FAILED: {e}")

    log.info(f"  [{agency}] Total documents: {agency_total}")
    return agency_total


# === Main ===
def main():
    # Corpus write-lock seam gate (completeness spec §0.12, wave 1): delegated
    # under monthly_update.sh's lock via CORPUS_LOCK_TOKEN_OPENREGS; standalone
    # runs acquire (auto-release at exit); any other holder = hard stop.
    import sys
    sys.path.insert(0, "/mnt/data/datadawn/tools")
    from corpus_lock import gate as _corpus_gate
    _corpus_gate("openregs", intent="02_regs_gov_dockets_docs.py (regs.gov dockets/documents)")

    log.info("=" * 60)
    log.info("REGULATIONS.GOV DOCKETS & DOCUMENTS — Starting")
    log.info(f"Agencies: {', '.join(AGENCIES)}")
    log.info(f"Rate limit: {MIN_INTERVAL}s between requests ({int(3600/MIN_INTERVAL)}/hr)")
    log.info("=" * 60)
    progress("Regs.gov Phase 2: STARTING")

    state = load_state()
    if not state["started_at"]:
        state["started_at"] = time.strftime("%Y-%m-%d %H:%M:%S")
        save_state(state)

    session = create_session()

    for agency in AGENCIES:
        if _shutdown:
            break
        log.info(f"\n{'='*40}")
        log.info(f"Agency: {agency}")
        log.info(f"{'='*40}")
        progress(f"Regs.gov Phase 2: starting {agency}")

        # Always refresh recent dockets first (catches lastModifiedDate updates
        # that the year-bucketed completed-cache below would otherwise miss).
        try:
            refresh_recent_dockets(session, agency)
        except Exception as e:
            log.error(f"[{agency}] Dockets refresh failed: {e}")

        try:
            download_dockets(session, agency, state)
        except Exception as e:
            log.error(f"[{agency}] Dockets failed: {e}")

        # Always refresh recent documents first (catches late-posted documents
        # that the year-bucketed completed-cache below would otherwise miss).
        if not _shutdown:
            try:
                refresh_recent_documents(session, agency)
            except Exception as e:
                log.error(f"[{agency}] Documents refresh failed: {e}")

        if not _shutdown:
            try:
                download_documents(session, agency, state)
            except Exception as e:
                log.error(f"[{agency}] Documents failed: {e}")

        progress(f"Regs.gov Phase 2: {agency} done — dockets={state['total_dockets']}, docs={state['total_documents']}")

    # Summary
    log.info("=" * 60)
    status = "Interrupted" if _shutdown else "Complete"
    log.info(f"REGULATIONS.GOV DOCKETS & DOCUMENTS — {status}")
    log.info(f"Total dockets: {state['total_dockets']}")
    log.info(f"Total documents: {state['total_documents']}")
    log.info(f"API calls made: {rate.count}")
    log.info("=" * 60)

    progress(f"Regs.gov Phase 2: {status.upper()} — {state['total_dockets']} dockets, {state['total_documents']} documents, {rate.count} API calls")

    # Acquisition counter (followup_queue #92, OBSERVE-ONLY). _run_records =
    # pre-dedup dockets+documents pulled this run (accumulated in api_get, the
    # sole fetcher). This IS the arm quantity — observe records exactly what
    # documents will later arm literal-zero on, so the accrued history is usable
    # at arm time, not a different signal.
    # ARM-TIME GATE — do NOT arm on thin history: documents is MONTHLY, so few
    # samples accrue before the arm temptation arrives, and regs.gov has FY-style
    # lumpiness (a genuinely quiet month is plausible). "_run_records never 0 yet"
    # over 2-3 months is NOT sufficient — that's the FR +638-then-0 trap with
    # fewer samples. Require the accrued history to span enough months to have
    # actually OBSERVED a low month, confirming 0 is impossible-when-healthy (the
    # FR-zero resolution applied to documents), THEN flip to literal_zero.
    # Skipped on _shutdown so history holds only complete runs.
    if not _shutdown:
        try:
            from acquisition_floor import record_acquisition
            record_acquisition("regs_dockets_docs", _run_records, mode="observe")
        except ImportError:
            log.error("acquisition_floor module missing — #92 observe counter not recorded")

if __name__ == "__main__":
    main()
