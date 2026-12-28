#!/usr/bin/env python3
"""
Phase 03: Download Regulations.gov comment headers for all tracked agencies.

Replaces the former three-script approach (03 + 04 + 06) with a single script
that handles all agencies and automatically subdivides by year -> month -> day
when any time window exceeds the 10,000-result API retrieval cap (40 pages x
250/page, measured 2026-06-30; a single DAY over 10,000 still truncates -- the
API offers no finer postedDate grain. See queue #536 for that loss class).

Runs in two passes: Pass 1 re-fetches the in-progress year for every agency
(freshness — completed marks are never trusted for the current year), then
Pass 2 resumes the historical backfill with whatever budget remains. Pass 1 runs
one worker per regulations.gov key in PASS1_KEY_NAMES (#708 option B).

Output: regulations_gov/comments/headers/{AGENCY}/{YEAR}/{MM}/page_NNNN.json
        regulations_gov/comments/headers/{AGENCY}/{YEAR}/{MM}/d{DD}/page_NNNN.json

Usage:
    python3 03_regs_gov_comments.py                         # all agencies, all years
    python3 03_regs_gov_comments.py --agencies EPA,FDA      # specific agencies
    python3 03_regs_gov_comments.py --start-year 2020       # from 2020 onward
    python3 03_regs_gov_comments.py --api-key-2             # use secondary API key
    python3 03_regs_gov_comments.py --agency-start DOI:2018 # resume from DOI year 2018
"""

import argparse
import collections
import queue
import threading
import json
import os
import sys
import time
import email.utils
import logging
import signal
from calendar import monthrange
from datetime import date
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# === Paths ===
PROJECT_DIR = Path(__file__).resolve().parent.parent
SCRIPTS_DIR = PROJECT_DIR / "scripts"
DATA_DIR = PROJECT_DIR / "regulations_gov" / "comments" / "headers"

# ── ACQUISITION LEDGER (2026-09-18). Imported by path so this keeps working however 03 is invoked.
import hashlib as _hashlib
import importlib.util as _ilu
_acq_spec = _ilu.spec_from_file_location("_acq", str(Path(__file__).resolve().parent / "acquisition_ledger.py"))
_acq = _ilu.module_from_spec(_acq_spec)
_acq_spec.loader.exec_module(_acq)
# The acquiring code's identity: this corpus was pulled by at least three shapes of 03, and a ledger
# row that cannot say which one is a weaker record than it looks.
_TOOL_VERSION = "03@" + _hashlib.sha256(Path(__file__).resolve().read_bytes()).hexdigest()[:12]
LOG_DIR = PROJECT_DIR / "logs"
CONFIG_FILE = SCRIPTS_DIR / "config.json"
STATE_FILE = LOG_DIR / "regs_comments_state.json"
PROGRESS_FILE = LOG_DIR / "progress.txt"
# #708 completion contract (2026-09-04): touched when Pass 1 (current-year refresh)
# finishes for EVERY agency without a shutdown signal. monthly_update.sh's
# run_script_timed reads its mtime: a SCRAPE_TIMEOUT kill with this marker older
# than the run's start is "the required pass did not complete" → CRITICAL, exit 5,
# never a routine "resume next month". Path is COUPLED to monthly_update.sh's
# TIMED_PASS_MARKER table — change both or the contract silently never fires.
PASS1_MARKER = LOG_DIR / "03_regs_gov_comments.pass1_complete"

# === Constants ===
API_BASE = "https://api.regulations.gov/v4"
PAGE_SIZE = 250
MAX_PAGE = 40           # API hard limit: 40 pages * 250 = 10,000 results
                        # (measured 2026-06-30: page 40 -> 200, page 41 -> 400 "Maximum value is 40";
                        #  was wrongly 20, silently capping every >5K slice at 5,000 — the #246 under-pull)
MAX_RESULTS = MAX_PAGE * PAGE_SIZE  # 10,000
# SORT KEY — the tiebreaker is LOAD-BEARING, not cosmetic (Phase-2 item 5; filing
# queue_inbox/2026-09-21_ingest_pagination_defect_and_premerge_corpus_baseline.md §1).
# `postedDate` alone is DAY-GRANULAR, so a single-day query ties 100% of its rows on the sort
# column and pagination then runs over an UNDEFINED order: pages overlap and drop rows, the
# row COUNT still reconciles against totalElements, and the absences are never noticed because
# import_comments is INSERT OR IGNORE. Measured, repeat-and-hash of the same query, same key:
#   EPA 2026-09-08 ( 3 pages)  postedDate            -> 7 distinct id-set hashes / 10 runs (588/537/486)
#                              postedDate,documentId -> 1 hash, 588 every run
#   DOI 2017-05-12 (14 pages)  postedDate            -> 6 distinct hashes / 6 runs, never 3,256
#                              postedDate,documentId -> 1 hash, 3,256 == totalElements
# `objectId` is NOT accepted (400 "Invalid 'Sort By' fieldName: objectId"); `documentId` IS
# accepted but is ABSENT from the payload, so ingest can sort by it and cannot assert on it.
SORT_KEY = "postedDate,documentId"
# Re-walks allowed when the listing moves under us (item 5b). Two, then flag: the
# signal is a mutating window, and a window that mutates three times running is a
# finding for a human, not something to keep re-fetching.
MAX_REWALKS = 2

# ── WALKER SIGNAL COUNTERS (item 7, 2026-09-22) ────────────────────────────────────────────
# The 2026-09-21 walker fixes (pipeline-scripts bad9170, 16d0aba) added three signals that only
# ever appeared as log WARNINGs. A signal you have to grep a rotating log for is a signal nobody
# reads, and its absence is unfalsifiable: "no UNDERCOUNTED WINDOW warnings" and "nobody looked"
# produce the same evidence. These counters put the numbers in the end-of-run summary that is
# already read.
#
# ⚠ THE SUMMARY PRINTS THEM EVEN WHEN EVERY COUNT IS ZERO, and that is the point rather than
# tidiness. A line that appears only when something fired cannot distinguish "zero this run" from
# "the counter stopped incrementing" — the no-op class, where a success signal that cannot fail
# certifies nothing. Zero is a result, and it has to be OBSERVED.
#
#   hit_cap_windows      page 40 came back FULL, so the window holds >= MAX_RESULTS and is
#                        subdivided on the OBSERVATION rather than on totalElements.
#   undercounted_window  hit_cap while totalElements claimed <= MAX_RESULTS — the source's own
#                        count understated the window. The defect bad9170 fixed; a non-zero here
#                        means it is still happening and the old code would have lost that tail.
#   listing_moved        totalElements changed under the walk; the window was re-walked.
#   unconverged          still moving after MAX_REWALKS. A finding for a human.
WALK_SIGNALS = collections.Counter()
_SIG_LOCK = threading.Lock()


def _sig_add(name):
    """Count a walker signal; Pass 1's workers share the counter, so the add is locked."""
    with _SIG_LOCK:
        WALK_SIGNALS[name] += 1

MIN_INTERVAL = 3.6
      # seconds between requests (1,000 req/hr)
DEFAULT_START_YEAR = 2005

DEFAULT_AGENCIES = [
    "USDA", "EPA", "FDA", "FWS", "APHIS",
    "DOT", "DOE", "HHS", "DOL", "DOI",
    "DHS", "DOJ", "ED", "HUD", "DOD",
]

# === CLI argument parsing ===
def parse_args():
    parser = argparse.ArgumentParser(
        description="Download Regulations.gov comment headers for tracked agencies."
    )
    parser.add_argument(
        "--agencies",
        help="Comma-separated agency list (default: all tracked agencies)",
    )
    parser.add_argument(
        "--api-key-2",
        action="store_true",
        help="Use the secondary API key (regulations_gov_api_key_2)",
    )
    parser.add_argument(
        "--start-year",
        type=int,
        default=DEFAULT_START_YEAR,
        help=f"First year to download (default: {DEFAULT_START_YEAR})",
    )
    parser.add_argument(
        "--agency-start",
        help="Resume from AGENCY:YEAR (e.g. DOI:2018). Skips earlier agencies and years.",
    )
    return parser.parse_args()


args = parse_args()

AGENCIES = args.agencies.split(",") if args.agencies else DEFAULT_AGENCIES
START_YEAR = args.start_year

# Parse --agency-start into (agency, year) tuple or None
RESUME_AGENCY = None
RESUME_YEAR = None
if args.agency_start:
    parts = args.agency_start.split(":")
    if len(parts) == 2:
        RESUME_AGENCY = parts[0]
        RESUME_YEAR = int(parts[1])
    else:
        print(f"ERROR: --agency-start must be AGENCY:YEAR (got '{args.agency_start}')")
        sys.exit(1)

# === Load API key ===
with open(CONFIG_FILE) as f:
    _cfg = json.load(f)
    API_KEY = (
        _cfg["regulations_gov_api_key_2"]
        if args.api_key_2
        else _cfg["regulations_gov_api_key"]
    )

# ── #708 option (B): Pass 1 across several keys (relay datadawn orange #4 item 6, session 3f79bd12; sized by session
# fbf57f8e, its relay #23 item 3). One worker thread per key, never two workers on one key value; each key has its own
# rate limiter (PASS1_INTERVAL: 900/hr, under the 1,000/hr per-key limit) and its own 429 back-off, so a 429 holds only
# that key. Key 2 joined the pool by relay datadawn orange #1 item 2 (R1, orange a1bc41ff): the monthly runs 03 as a
# waited-for child (monthly_update.sh _monthly_run, run_script_timed) and starts 07 on key 2 only after 03 exits; any
# monthly step on key 2 (the walk included) must also come after 03. --api-key-2 keeps the single-key run.
# Volume across keys on the standard API: maintainer's 09-18 two-path ruling (CLAUDE.md; decisions_log §240 A1). Test:
# selftest_03_pass1_keys.py.
PASS1_KEY_NAMES = ("regulations_gov_api_key", "regulations_gov_api_key_2", "regulations_gov_api_key_3",
                   "regulations_gov_api_key_4", "regulations_gov_api_key_5")
PASS1_INTERVAL = 4.0
# A HELD KEY (relay datadawn orange #4 item 1, orange a1bc41ff): on a 429 (a penalty for two processes on one key
# included), a Pass 1 worker puts its agency back on the queue, so another key's worker can take it, and takes nothing
# until the hold ends. An agency held PASS1_MAX_HOLDS times is logged FAILED (a hold that never ends must not loop the
# pass). Retry-After: whole or decimal seconds or an HTTP date; missing or unreadable waits RETRY_AFTER_DEFAULT_S (the
# old missing-header default). Test: selftest_03_pass1_keys.py legs P11-P16.
PASS1_MAX_HOLDS = 5
RETRY_AFTER_DEFAULT_S = 60.0
PASS1_KEYS = []
if not args.api_key_2:
    for _n in PASS1_KEY_NAMES:
        _v = _cfg.get(_n)
        if _v and _v not in [v for _, v in PASS1_KEYS]:
            PASS1_KEYS.append((_n, _v))
if not PASS1_KEYS:
    PASS1_KEYS = [("the selected key", API_KEY)]

# === Logging ===
LOG_DIR.mkdir(parents=True, exist_ok=True)

log = logging.getLogger("regs_comments")
log.setLevel(logging.INFO)
_fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s")
_fh = logging.FileHandler(LOG_DIR / "regs_gov_comments.log")
_fh.setFormatter(_fmt)
_sh = logging.StreamHandler(sys.stdout)
_sh.setFormatter(_fmt)
log.addHandler(_fh)
log.addHandler(_sh)

# === Graceful shutdown ===
_shutdown = False


def _handle_signal(signum, frame):
    global _shutdown
    log.warning("Shutdown signal received -- saving state and exiting")
    _shutdown = True


signal.signal(signal.SIGINT, _handle_signal)
signal.signal(signal.SIGTERM, _handle_signal)


# === Rate limiter ===
class RateLimiter:
    """Enforce a minimum interval between API calls."""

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
# Pass 1's workers each carry their own limiter (thread-local); everything else uses `rate`. One lock guards the state
# dict and the state file, which the workers share.
_tl = threading.local()
_LIMITERS = [rate]
_STATE_LOCK = threading.RLock()


def _rate():
    return getattr(_tl, "rate", rate)


# === HTTP Session ===
def create_session(key=None):
    """Create a requests session with retry logic and API key header (API_KEY unless a Pass 1 worker passes its own)."""
    s = requests.Session()
    s.headers["X-Api-Key"] = key or API_KEY
    s.headers["User-Agent"] = "Mozilla/5.0 (compatible; DataDawn/1.0; +https://datadawn.org)"  # decisions_log §419 A1
    retry = Retry(
        total=3,
        backoff_factor=5,
        status_forcelist=[500, 502, 503, 504],
        allowed_methods=["GET"],
    )
    s.mount("https://", HTTPAdapter(max_retries=retry))
    return s


class KeyHeld(Exception):
    """A 429 on a Pass 1 worker's key: the worker requeues its agency and waits wait_s before taking another."""

    def __init__(self, wait_s):
        super().__init__(f"key held {wait_s:.0f}s (429)")
        self.wait_s = wait_s


def _retry_after_seconds(value):
    """Retry-After as seconds: whole or decimal seconds, or an HTTP date (RFC 9110). Missing, negative, not a number or
    an unreadable date: RETRY_AFTER_DEFAULT_S, never an exception (a bad header must not fail the agency)."""
    if value is None:
        return RETRY_AFTER_DEFAULT_S
    s = str(value).strip()
    try:
        f = float(s)
        if f >= 0 and f != float("inf"):
            return f
        return RETRY_AFTER_DEFAULT_S
    except ValueError:
        pass
    try:
        when = email.utils.parsedate_to_datetime(s)
        if when is None or when.tzinfo is None:
            return RETRY_AFTER_DEFAULT_S
        return max(0.0, when.timestamp() - time.time())
    except (TypeError, ValueError, IndexError, OverflowError):
        return RETRY_AFTER_DEFAULT_S


def api_get(session, params):
    """Rate-limited GET to the /comments endpoint with 429/403 handling. The limiter is the calling worker's own."""
    _rate().wait()
    url = f"{API_BASE}/comments"
    resp = session.get(url, params=params, timeout=120)

    if resp.status_code == 429:
        retry_after = _retry_after_seconds(resp.headers.get("Retry-After"))
        if getattr(_tl, "pool", False):
            log.warning(f"Rate limited (429): this key is held {retry_after:.1f}s; its agency goes back on the queue")
            raise KeyHeld(retry_after)
        log.warning(f"Rate limited (429). Sleeping {retry_after}s...")
        time.sleep(retry_after)
        _rate().wait()
        resp = session.get(url, params=params, timeout=120)

    if resp.status_code == 403:
        log.error(f"403 Forbidden -- check API key. Body: {resp.text[:500]}")
        raise RuntimeError("API key rejected (403)")

    resp.raise_for_status()
    return resp.json()


# === State management ===
def load_state():
    """Load or initialize the state file for resume support."""
    if STATE_FILE.exists():
        state = json.loads(STATE_FILE.read_text())
        # Older state files predate the refresh-stamp dict.
        state.setdefault("refreshed", {})
        return state
    return {
        "completed": {},       # {"comments:AGENCY:YEAR": count}
        "refreshed": {},       # {"comments:AGENCY:YEAR": "YYYY-MM-DD HH:MM:SS" of last fetch}
        "total_comments": 0,
        "api_calls": 0,
        "started_at": None,
    }


def save_state(state):
    """Atomically write state to disk. fsync before rename so ENOSPC or a
    power loss leaves either the old state or the new one — never a partial
    write that corrupts resume progress."""
    with _STATE_LOCK:
        state["api_calls"] = sum(r.count for r in _LIMITERS)
        tmp = STATE_FILE.with_suffix(".tmp")
        with open(tmp, "w") as f:
            f.write(json.dumps(state, indent=2))
            f.flush()
            os.fsync(f.fileno())
        tmp.rename(STATE_FILE)


def progress(msg):
    """Append a timestamped line to the shared progress file."""
    with open(PROGRESS_FILE, "a") as f:
        f.write(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] {msg}\n")


# === Download functions ===

def paginate_comments(session, params, output_dir):
    """
    Download all pages for a comments query and save as JSON files.

    Returns:
        Positive int: number of comments saved (query fit within pagination).
        Negative int: -totalElements when results exceed the 5,000 cap,
                      signaling the caller to subdivide the time window.
        Zero: no results.
    """
    output_dir.mkdir(parents=True, exist_ok=True)
    p = dict(params)
    p["page[size]"] = PAGE_SIZE
    p["page[number]"] = 1

    data = api_get(session, p)
    meta = data.get("meta") or {}
    if "totalElements" not in meta:
        # A malformed/absent meta must be an ERROR, not an empty window — the
        # old default-0 read made it indistinguishable from "no comments", the
        # recon's documented false-green class (maintainer ruling 2026-08-29). The
        # raise lands in the caller's per-year try/except: logged FAILED, year
        # left incomplete, retried next run.
        raise RuntimeError(f"malformed response meta (no totalElements) for {p}")
    total_elements = meta["totalElements"]

    if total_elements == 0:
        return 0

    if "totalPages" not in meta:
        # Same family: a missing totalPages with a nonzero total would silently
        # fetch one page and read as complete.
        raise RuntimeError(f"malformed response meta (no totalPages) for {p}")
    # NOTE: `meta.totalPages` is VALIDATED ABOVE but deliberately NOT USED as the
    # walk bound any more. It is capped at MAX_PAGE by the API and, below the cap,
    # is exactly ceil(totalElements / page[size]) — so it inherits every error in
    # totalElements, which is measured to run low. _walk() stops on an observed
    # short or empty page instead. The presence check stays: a response missing
    # totalPages is still malformed and must raise rather than read as complete.

    # ── the walk, and the MID-WALK MUTATION CHECK (Phase 2 item 5b) ──────────
    # WHY A DELTA AND NOT AN ABSOLUTE. With a total-order sort key (SORT_KEY) the
    # remaining loss mechanism is THE LISTING CHANGING UNDER THE WALK. As a VALUE
    # `totalElements` is unreliable in BOTH directions, measured: it runs LOW
    # (2026-09-21, OMB-2026-0034 reports 164,654 against 167,872 held ids that all
    # resolve HTTP 200 live, attribution confirmed) and it runs HIGH (the 09-21
    # ingest filing: phantom rows counted at every granularity but unreachable by
    # pagination, ~29% of sampled slices). So `distinct == totalElements` is wrong
    # as an assert in both directions. Its CHANGE across one walk is a clean signal
    # though: the same query, minutes apart, disagreeing with ITSELF means the
    # listing moved while we were reading it.
    # KNOWN GAP, accepted: a mutation that nets to zero inside one walk passes
    # undetected. The backstop is the next pull's overlapping window.
    def _walk(tag, start):
        """Walk to a SHORT or EMPTY page — never to a page count derived from
        totalElements. Returns (rows_saved, hit_cap).

        WHY NOT A COMPUTED COUNT (measured 2026-09-21): the API's own
        `meta.totalPages` is itself CAPPED AT 40 — it reports 40 for a
        164,654-row docket — so below the cap it is exactly
        ceil(totalElements / page[size]). totalElements is NOT trustworthy as a
        value: it runs LOW (OMB-2026-0034 reports 164,654 against 167,872 held
        ids that all resolve 200-live). An undercounted window therefore yields
        a proportionally SHORT page count and the walk stops early, dropping
        the tail, at ANY window size. A short page is observed; a page count is
        inferred from a number we have measured to be wrong.

        `hit_cap` means page MAX_PAGE came back FULL, i.e. the window holds AT
        LEAST MAX_RESULTS rows whatever totalElements claims. That is the
        must-subdivide signal, and it is observed rather than inferred.
        """
        n = 0
        hit_cap = False
        for pg in range(start, MAX_PAGE + 1):
            if _shutdown:
                break
            p["page[number]"] = pg
            p["page[size]"] = PAGE_SIZE
            try:
                d = api_get(session, p)
            except KeyHeld:
                raise   # a held key: the Pass 1 worker requeues the agency (never a silent short page)
            except Exception as e:
                log.error(f"    Page {pg} failed: {e}")
                break
            rows = d.get("data", [])
            if not rows:
                break                       # empty page = end of the window
            (output_dir / f"page_{tag}{pg:04d}.json").write_text(json.dumps(d))
            n += len(rows)
            if len(rows) < PAGE_SIZE:
                break                       # short page = end of the window
            if pg == MAX_PAGE:
                hit_cap = True
        return n, hit_cap

    def _probe_total():
        # Cheap re-read of the SAME query. page[size] is irrelevant to totalElements.
        q = dict(p); q["page[number]"] = 1; q["page[size]"] = 5
        m = (api_get(session, q).get("meta") or {})
        if "totalElements" not in m:
            raise RuntimeError(f"malformed response meta on re-probe for {q}")
        return m["totalElements"]

    # Save first page (already fetched above), then walk the rest.
    first_rows = data.get("data", [])
    (output_dir / "page_0001.json").write_text(json.dumps(data))
    saved = len(first_rows)
    hit_cap = False
    if len(first_rows) >= PAGE_SIZE:
        n, hit_cap = _walk("", 2)
        saved += n

    # EVERY walk's pages are RETAINED and match the importer's `page_*.json` glob,
    # so a re-walk UNIONS with its predecessor under INSERT OR IGNORE rather than
    # replacing it. That is deliberate: a shrinking listing must not cost us ids we
    # already hold.
    if not _shutdown:
        for attempt in range(1, MAX_REWALKS + 1):
            after = _probe_total()
            if after == total_elements:
                break
            _sig_add("listing_moved")
            log.warning(f"    LISTING MOVED under the walk: totalElements "
                        f"{total_elements:,} -> {after:,} for {output_dir} "
                        f"— re-walk {attempt}/{MAX_REWALKS}")
            total_elements = after
            n, cap2 = _walk(f"w{attempt}_", 1)
            saved += n
            hit_cap = hit_cap or cap2
        else:
            _sig_add("unconverged")
            log.error(f"    UNCONVERGED after {MAX_REWALKS} re-walks: {output_dir} "
                      f"totalElements still moving (last {total_elements:,}). All "
                      f"walks' pages are retained and unioned on import.")

    # Subdivide when the window is over the cap — by OBSERVATION (a full 40th
    # page) as well as by totalElements. A window reporting just under
    # MAX_RESULTS but holding more fills all 40 pages and, on the old
    # totalElements-only test, was NEVER subdivided and silently lost its tail.
    if hit_cap:
        _sig_add("hit_cap_windows")
    if hit_cap and total_elements <= MAX_RESULTS:
        _sig_add("undercounted_window")
        log.warning(f"    UNDERCOUNTED WINDOW: {output_dir} reports totalElements "
                    f"{total_elements:,} (<= {MAX_RESULTS:,}) but page {MAX_PAGE} came "
                    f"back FULL, so it holds at least {MAX_RESULTS:,}. Subdividing on "
                    f"the observation, not the count.")
    if hit_cap or total_elements > MAX_RESULTS:
        # At least MAX_RESULTS — never understate it just because the count did.
        return -max(total_elements, MAX_RESULTS)

    return saved



def download_comments_day(session, agency, year, month, day):
    """Download comments for a single day. Returns saved count (negative if still truncated)."""
    params = {
        "filter[agencyId]": agency,
        "filter[postedDate][ge]": f"{year}-{month:02d}-{day:02d}",
        "filter[postedDate][le]": f"{year}-{month:02d}-{day:02d}",
        "sort": SORT_KEY,
    }
    out_dir = DATA_DIR / agency / str(year) / f"{month:02d}" / f"d{day:02d}"
    return paginate_comments(session, params, out_dir)


def download_comments_month(session, agency, year, month):
    """
    Download comments for a single month.

    If the month exceeds the 5,000 result cap, automatically subdivides
    into daily queries. Logs a warning if even a single day exceeds the cap.
    """
    last_day = monthrange(year, month)[1]
    params = {
        "filter[agencyId]": agency,
        "filter[postedDate][ge]": f"{year}-{month:02d}-01",
        "filter[postedDate][le]": f"{year}-{month:02d}-{last_day:02d}",
        "sort": SORT_KEY,
    }
    out_dir = DATA_DIR / agency / str(year) / f"{month:02d}"
    saved = paginate_comments(session, params, out_dir)

    if saved >= 0:
        return saved

    # Month exceeds pagination cap -- subdivide by day
    total_avail = -saved
    log.warning(
        f"    [{agency}] {year}-{month:02d}: {total_avail:,} comments "
        f"exceed {MAX_RESULTS:,} limit, subdividing by day"
    )
    saved = 0
    for day in range(1, last_day + 1):
        if _shutdown:
            break
        cnt = download_comments_day(session, agency, year, month, day)
        if cnt < 0:
            # Even a single day exceeds the cap -- save what we can
            log.warning(
                f"    [{agency}] {year}-{month:02d}-{day:02d}: "
                f"{-cnt:,} comments in single day, saved max {MAX_RESULTS:,}"
            )
            saved += MAX_RESULTS
        elif cnt > 0:
            saved += cnt

    log.info(f"    [{agency}] {year}-{month:02d}: {saved:,} comments (daily subdivision)")
    return saved


def download_comments_year(session, agency, year, state):
    """
    Download all comments for an agency in a given year.

    Tries the full year first. If results exceed the pagination cap,
    subdivides by month (which further subdivides by day if needed).

    Marks the agency-year as complete in the state file on success.
    """
    key = f"comments:{agency}:{year}"
    # A completed mark is authoritative only for CLOSED years. Trusting it for
    # the in-progress year froze each agency's acquisition at the date the mark
    # was written (10 agencies frozen Mar-Aug 2026; queue #681 / #245-WSC).
    if key in state["completed"] and year < date.today().year:
        return state["completed"][key]

    # Try the whole year in one query
    last_day = monthrange(year, 12)[1]
    params = {
        "filter[agencyId]": agency,
        "filter[postedDate][ge]": f"{year}-01-01",
        "filter[postedDate][le]": f"{year}-12-{last_day:02d}",
        "sort": SORT_KEY,
    }
    out_dir = DATA_DIR / agency / str(year)

    # ── ACQUISITION LEDGER (2026-09-18) ────────────────────────────────────────────────────────
    # THE ROW IS WRITTEN HERE, BEFORE THE PULL, not after it succeeds. `state["completed"]` below
    # records a RESULT and only when `not _shutdown`, which is why a timed-out pass leaves no trace
    # that it was ever attempted — and an absent record is indistinguishable from never having tried.
    # That is the gap that left 1,126 of 1,373 windows unrecorded. `safe_attempt` degrades to a
    # no-op if the ledger is unavailable: acquisition is the job, the ledger is bookkeeping.
    with _acq.safe_attempt(source="03", agency=agency, window_year=year,
                           written_to=str(out_dir), tool_version=_TOOL_VERSION) as _att:
        saved = paginate_comments(session, params, out_dir)

        if saved < 0:
            # Year exceeds cap -- subdivide by month
            total_avail = -saved
            log.info(
                f"  [{agency}] {year}: {total_avail:,} comments -- subdividing by month"
            )
            saved = 0
            for m in range(1, 13):
                if _shutdown:
                    break
                # Skip future months
                if date(year, m, 1) > date.today():
                    break
                cnt = download_comments_month(session, agency, year, m)
                saved += cnt
                if cnt > 0:
                    log.info(f"    [{agency}] {year}-{m:02d}: {cnt:,} comments")

        # Record completion (only if not interrupted). The current year is
        # re-fetched every run (see the guard above), so subtract the prior count
        # to keep total_comments from double-counting refreshes.
        if not _shutdown:
            with _STATE_LOCK:
                state["total_comments"] += saved - state["completed"].get(key, 0)
                state["completed"][key] = saved
                state["refreshed"][key] = time.strftime("%Y-%m-%d %H:%M:%S")
                save_state(state)

        # The outcome, which is the field the whole ledger turns on. A SIGTERM mid-pass finalises
        # `timed_out` rather than leaving the window looking never-attempted — the #708 shape.
        if _shutdown:
            _att.timed_out(rows_returned=saved)
        elif saved == 0:
            _att.empty(rows_returned=0)
        else:
            _att.complete(rows_returned=saved)

    return saved


def download_agency_comments(session, agency, state, start_from_year=None,
                             year_end=None):
    """
    Download all comment headers for an agency, year by year.

    Args:
        start_from_year: If set, skip years before this (for --agency-start resume).
        year_end: If set, stop after this year (the main loop passes
            current_year - 1 so the current year is handled only by Pass 1).
    """
    log.info(f"  [{agency}] Downloading comment headers...")
    current_year = date.today().year
    agency_total = 0
    effective_start = start_from_year if start_from_year else START_YEAR
    last_year = year_end if year_end is not None else current_year

    for year in range(effective_start, last_year + 1):
        if _shutdown:
            break
        try:
            count = download_comments_year(session, agency, year, state)
            if count > 0:
                log.info(f"  [{agency}] {year}: {count:,} comments")
            agency_total += count
        except Exception as e:
            log.error(f"  [{agency}] {year} comments FAILED: {e}")

        progress(
            f"Comment headers: {agency} {year} done -- "
            f"{agency_total:,} agency total, {state['total_comments']:,} grand total"
        )

    log.info(f"  [{agency}] Total comment headers: {agency_total:,}")
    return agency_total


def _pass1_agency(session, agency, current_year, state, tag=""):
    """One agency's current-year refresh. A failure is logged and the pass goes on, as before #708 (B)."""
    try:
        # Jan/Feb grace: comments posted between the December run's
        # fetch date and Dec 31 carry a prior-year postedDate the
        # closed-year mark would otherwise hide; re-pull that December.
        if date.today().month <= 2:
            download_comments_month(session, agency, current_year - 1, 12)
        count = download_comments_year(session, agency, current_year, state)
        if count > 0:
            log.info(f"  [{agency}] {current_year}: {count:,} comments (refresh){tag}")
    except KeyHeld:
        raise   # the worker puts the agency back on the queue and waits out the hold
    except Exception as e:
        log.error(f"  [{agency}] {current_year} refresh FAILED: {e}")


def _pass1_parallel(order, current_year, state):
    """Pass 1 across PASS1_KEYS: one worker thread per key takes the next stalest agency from one queue. Each worker owns
    its key's session and limiter, so a 429 sleeps that worker alone. Returns how many agencies finished with no shutdown
    (the caller touches the #708 marker only when that is all of them)."""
    q = queue.Queue()
    for a in order:
        q.put(a)
    done, done_lock = [], threading.Lock()
    holds = {}   # agency -> holds so far (PASS1_MAX_HOLDS bounds them)

    def _wait_out(seconds):
        end = time.monotonic() + seconds
        while not _shutdown and time.monotonic() < end:
            time.sleep(min(0.25, max(0.0, end - time.monotonic())))

    def worker(name, key):
        _tl.rate = RateLimiter(PASS1_INTERVAL)
        with done_lock:
            _LIMITERS.append(_tl.rate)
        session = create_session(key)
        _tl.pool = True   # api_get raises KeyHeld on a 429 instead of sleeping in place
        while not _shutdown:
            try:
                agency = q.get_nowait()
            except queue.Empty:
                return
            try:
                _pass1_agency(session, agency, current_year, state, f" [{name}]")
            except KeyHeld as h:
                with done_lock:
                    holds[agency] = n = holds.get(agency, 0) + 1
                if n >= PASS1_MAX_HOLDS:
                    log.error(f"  [{agency}] {current_year} refresh FAILED: held {n} times (429) [{name}]")
                    with done_lock:
                        done.append(agency)
                else:
                    q.put(agency)
                    log.info(f"    [{name}] key held {h.wait_s:.1f}s: [{agency}] back on the queue (hold {n})")
                _wait_out(h.wait_s)
                continue
            if not _shutdown:
                with done_lock:
                    done.append(agency)

    log.info(f"    workers: {len(PASS1_KEYS)} ({', '.join(n for n, _ in PASS1_KEYS)}), {PASS1_INTERVAL}s per key")
    threads = [threading.Thread(target=worker, args=(n, k), name=f"pass1-{n}", daemon=True) for n, k in PASS1_KEYS]
    for t in threads:
        t.start()
    for t in threads:
        while t.is_alive():
            t.join(timeout=1.0)   # a timed join, so the main thread still takes SIGTERM and sets _shutdown
    return len(done)


# === Main ===
def main():
    # Corpus write-lock seam gate (completeness spec §0.12, wave 1): delegated
    # under monthly_update.sh's lock via CORPUS_LOCK_TOKEN_OPENREGS; standalone
    # runs acquire (auto-release at exit); any other holder = hard stop.
    import sys
    sys.path.insert(0, "/mnt/data/datadawn/tools")
    from corpus_lock import gate as _corpus_gate
    _corpus_gate("openregs", intent="03_regs_gov_comments.py (regs.gov comment headers)")

    log.info("=" * 60)
    log.info("REGULATIONS.GOV COMMENT HEADERS -- Starting")
    log.info(f"Agencies: {', '.join(AGENCIES)}")
    log.info(f"Year range: {START_YEAR}-{date.today().year}")
    log.info(f"Rate limit: {MIN_INTERVAL}s between requests ({int(3600 / MIN_INTERVAL)}/hr)")
    if RESUME_AGENCY:
        log.info(f"Resuming from: {RESUME_AGENCY}:{RESUME_YEAR}")
    log.info(f"Auto-subdivision: year -> month -> day when results exceed {MAX_RESULTS:,}")
    log.info("=" * 60)
    progress("Comment headers: STARTING")

    state = load_state()
    if not state["started_at"]:
        state["started_at"] = time.strftime("%Y-%m-%d %H:%M:%S")
        save_state(state)

    session = create_session()

    current_year = date.today().year

    # Pass 1 -- freshness: re-fetch the in-progress year for every agency
    # BEFORE any backfill work, so the monthly SCRAPE_TIMEOUT budget cannot
    # starve current-year coverage behind the historical frontier (#681).
    # Skipped under --agency-start (that flag means a targeted backfill resume).
    if not RESUME_AGENCY:
        log.info("")
        log.info(f"--- Pass 1: current-year refresh ({current_year}, all agencies) ---")
        # Staleness order (maintainer ruling 2026-08-29): least-recently-refreshed
        # current-year key first, never-refreshed first of all. A no-op when
        # Pass 1 fits the budget; a rotation guarantee when it doesn't — a
        # fixed order would starve the same tail agencies every month.
        refreshed = state.get("refreshed", {})
        pass1_order = sorted(
            AGENCIES,
            key=lambda a: refreshed.get(f"comments:{a}:{current_year}", ""),
        )
        log.info(f"    order (stalest first): {', '.join(pass1_order)}")
        pass1_done = _pass1_parallel(pass1_order, current_year, state)
        if not _shutdown and pass1_done == len(pass1_order):
            # #708: Pass 1 reached the end of the agency list under its own power.
            # Touch the marker (mtime is the signal) and stamp the state file.
            state["pass1_completed_at"] = time.strftime("%Y-%m-%d %H:%M:%S")
            save_state(state)
            PASS1_MARKER.touch()
            log.info(f"Pass 1 COMPLETE for all {len(pass1_order)} agencies -- marker touched ({PASS1_MARKER.name})")
        else:
            log.warning("Pass 1 INTERRUPTED before every agency was refreshed -- marker NOT touched (#708)")
        progress(
            f"Comment headers: current-year refresh done -- "
            f"{state['total_comments']:,} total"
        )
        log.info("")
        log.info(f"--- Pass 2: historical backfill ({START_YEAR}-{current_year - 1}) ---")

    # Determine which agencies to process (handle --agency-start skip logic)
    skip_until_agency = RESUME_AGENCY is not None
    grand_total = 0
    # Under --agency-start the old single-pass behavior (through current_year)
    # is preserved; otherwise Pass 1 owns the current year.
    backfill_year_end = None if RESUME_AGENCY else current_year - 1

    for agency in AGENCIES:
        if _shutdown:
            break

        # Skip agencies before the resume point
        if skip_until_agency:
            if agency != RESUME_AGENCY:
                log.info(f"  [{agency}] Skipping (before --agency-start {RESUME_AGENCY})")
                continue
            else:
                skip_until_agency = False

        log.info(f"\n{'=' * 40}")
        log.info(f"Agency: {agency}")
        log.info(f"{'=' * 40}")
        progress(f"Comment headers: starting {agency}")

        # For the resume agency, start from the specified year
        start_from_year = None
        if agency == RESUME_AGENCY and RESUME_YEAR:
            start_from_year = RESUME_YEAR

        try:
            count = download_agency_comments(session, agency, state, start_from_year,
                                             year_end=backfill_year_end)
            grand_total += count
        except Exception as e:
            log.error(f"[{agency}] Comments failed entirely: {e}")

        progress(
            f"Comment headers: {agency} done -- "
            f"{state['total_comments']:,} total comments so far"
        )

    # Summary
    status = "Interrupted" if _shutdown else "Complete"
    log.info("=" * 60)
    log.info(f"REGULATIONS.GOV COMMENT HEADERS -- {status}")
    log.info(f"Total comment headers: {state['total_comments']:,}")
    log.info(f"Completed agency-years: {len(state['completed'])}")
    log.info(f"API calls this session: {sum(r.count for r in _LIMITERS)}")
    # Item 7 (2026-09-22): the walker's own signals, ALWAYS printed, zeros included.
    _sig = (f"hit_cap={WALK_SIGNALS['hit_cap_windows']:,} "
            f"undercounted_window={WALK_SIGNALS['undercounted_window']:,} "
            f"listing_moved={WALK_SIGNALS['listing_moved']:,} "
            f"unconverged={WALK_SIGNALS['unconverged']:,}")
    log.info(f"Walker signals: {_sig}")
    # The orchestrator's own summary reads this file. A count that lives only in THIS script's
    # log is a count somebody has to go and grep for, which is the state item 7 exists to end.
    # `written` is what lets the caller tell a fresh receipt from a stale one — see
    # monthly_update.sh's final summary, which refuses to report numbers older than its own
    # PIPELINE_START rather than printing last month's as though they were this run's.
    try:
        (LOG_DIR / "walk_signals_last.json").write_text(json.dumps({
            "written": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "written_epoch": int(time.time()),
            "status": status,
            "signals": {k: WALK_SIGNALS[k] for k in
                        ("hit_cap_windows", "undercounted_window", "listing_moved", "unconverged")},
        }, indent=1) + "\n")
    except OSError as e:
        log.warning(f"  could not write walk_signals_last.json ({e}) — the orchestrator summary "
                    f"will report the signals as UNAVAILABLE rather than as zero")
    if WALK_SIGNALS["unconverged"]:
        log.warning(f"  ^ {WALK_SIGNALS['unconverged']:,} window(s) never converged — their "
                    f"pages are retained and unioned on import, but the listing was still moving "
                    f"when we stopped. That is a finding for a human, not a retry.")
    log.info("=" * 60)

    progress(
        f"Comment headers: {status.upper()} -- "
        f"{state['total_comments']:,} total, "
        f"{len(state['completed'])} agency-years, "
        f"{sum(r.count for r in _LIMITERS)} API calls, "
        f"{_sig}"
    )


if __name__ == "__main__":
    main()
