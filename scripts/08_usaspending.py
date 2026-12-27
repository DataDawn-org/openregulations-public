#!/usr/bin/env python3
"""
Phase 8: Download federal spending data from USAspending.gov.

Downloads grants and contracts for 20 federal agencies (toptier departments
and key regulatory subtier agencies) using the public API (no auth needed).
Data covers FY2017-present.

Stores results as JSON batches in usaspending/awards/ and builds
SQLite tables via 05_build_database.py.

Usage:
    python3 08_usaspending.py                   # all agencies, FY2017-present
    python3 08_usaspending.py --fy 2024 2025    # specific fiscal years
    python3 08_usaspending.py --agency EPA       # single agency
    python3 08_usaspending.py --agency DOE --agency NASA  # multiple agencies
    python3 08_usaspending.py --action-date-from 2016-10-01  # the re-pull: every stream by action date (relay
                                                      # datadawn red #7 item 1); the weekly cursors untouched
"""

import argparse
import json
import logging
import os
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# === Configuration ===
API_BASE = "https://api.usaspending.gov/api/v2"
# DataDawn's declared agent, the standard crawler form (decisions_log §419 A1, the owner's 166; every source but the SEC keeps
# it, §419 A3). Every request below goes through make_session()'s session, so every request sends it
# (selftest_loader_agents.py checks both). If USAspending refuses it, the run stops and the case goes to the agency
# through the owner, never to a browser string (§419's term; the owner's July words, §1050).
USER_AGENT = "Mozilla/5.0 (compatible; DataDawn/1.0; +https://datadawn.org)"
PROJECT_DIR = Path(__file__).resolve().parent.parent
OUTPUT_DIR = PROJECT_DIR / "usaspending"
LOG_DIR = PROJECT_DIR / "logs"
STATE_FILE = LOG_DIR / "usaspending_state.json"
PROGRESS_FILE = LOG_DIR / "progress.txt"

PAGE_SIZE = 100
SHRINK_SIZES = (50, 25)  # relay datadawn red #19 item 1: a page that fails every try at PAGE_SIZE is fetched again from
                         # the same cursor at 50, then 25, until that page's awards are in, then back to PAGE_SIZE.
                         # Measured 12-20 (red a324f257, PREREG part 3, governance f273f43f): HUD grants FY2023's page
                         # at call 179 (837,131 B at 100) was cut off 15 times of 15 over three runs; from its cursor
                         # 50 per page arrived 2 of 2 and 25 per page 4 of 4. Every shrink is logged (PAGE SHRUNK) and
                         # counted in the run's summary and in drain.verdict, so a cut-off that grows shows up.
MIN_INTERVAL = 0.5  # seconds between requests (no documented rate limit)

# --- B part-2 (2026-06-23): keyset incremental drain by last_modified ---
CHUNK_SIZE = 5000                          # awards per incremental chunk file
INCREMENTAL_SUBDIR = "awards_incremental"  # write here, NEVER frozen awards/ — keeps the 471-file
                                           # baseline (manifest fdb8af10…) byte-intact = A-fallback
REPULL_SUBDIR = "awards_repull_held"       # the re-pull's chunks (relay datadawn red #9 item 1): 05 imports only
                                           # awards/ and awards_incremental/, so these stay out of every build
                                           # until a recorded release moves them, names unchanged, into
                                           # awards_incremental/
REPULL_DONE_SUBDIR = ".windows_done"       # inside it: one flag per (stream, FY window) drained to its end, so
                                           # a stopped re-pull resumes at the first window without one
FREEZE_DATE = "2026-04-19"                 # USAspending one-way done-list froze here (state mtime)
OVERLAP_DAYS = 7                           # re-pull window: boundary ties + imprecise freeze cursor
ACTION_LOOKBACK_DAYS = 35                  # P4: the weekly's tagged action-date drain starts this many days before
                                           # its last complete run, so an action reported up to about a month late
                                           # is still drained and tagged

# Agency definitions: (tier, api_name)
# Toptier = whole department, subtier = specific bureau/agency within a department
AGENCIES = {
    # --- Original 4 (environment / health / agriculture) ---
    "EPA":   ("toptier", "Environmental Protection Agency"),
    "APHIS": ("subtier", "Animal and Plant Health Inspection Service"),
    "FDA":   ("subtier", "Food and Drug Administration"),
    "FWS":   ("subtier", "U.S. Fish and Wildlife Service"),
    # --- Major departments (toptier) ---
    "DOE":   ("toptier", "Department of Energy"),
    "HUD":   ("toptier", "Department of Housing and Urban Development"),
    "DOJ":   ("toptier", "Department of Justice"),
    "ED":    ("toptier", "Department of Education"),
    "VA":    ("toptier", "Department of Veterans Affairs"),
    "NASA":  ("toptier", "National Aeronautics and Space Administration"),
    "SBA":   ("toptier", "Small Business Administration"),
    "DOT":   ("toptier", "Department of Transportation"),
    "DOL":   ("toptier", "Department of Labor"),
    "DOC":   ("toptier", "Department of Commerce"),
    "DHS":   ("toptier", "Department of Homeland Security"),
    # --- Key regulatory subtier agencies ---
    "NOAA":  ("subtier", "National Oceanic and Atmospheric Administration"),
    "OSHA":  ("subtier", "Occupational Safety and Health Administration"),
    "FAA":   ("subtier", "Federal Aviation Administration"),
    "NHTSA": ("subtier", "National Highway Traffic Safety Administration"),
    "FEMA":  ("subtier", "Federal Emergency Management Agency"),
}

GRANT_CODES = ["02", "03", "04", "05", "F001", "F002"]  # USAspending's "grants" group (/api/v2/references/award_types/); new grants come as F001 Grant / F002 Cooperative Agreement since October 2026
CONTRACT_CODES = ["A", "B", "C", "D"]
# The two alarms (relay datadawn red #7 item 3, wired as relay #10 item 2 settled; maintainer's 265, decisions_log §1094; purple
# 9237bd32's C1-C5 and 9348959a's C6-C8). The loader holds no check address: it writes each alarm's verdict to a file in
# the folder this environment name gives, and the prefetch wrapper sends each check its pings, loading the check's
# address for that ping alone (run_usaspending_prefetch.sh, "THE TWO ALARMS' NOTICES").
ALARM_VERDICT_DIR_ENV = "USASPENDING_ALARM_VERDICT_DIR"  # (A) zero.verdict: a whole award kind drained 0 in a full run
# drain.verdict (relay datadawn red #19 item 2, N20): ok only when every stream (weekly) or every FY window (re-pull) this run
# started drained to its end; else stalled, naming them. The wrapper reports clean and pings only on ok.
AWARD_TYPES_URL = "https://api.usaspending.gov/api/v2/references/award_types/"  # (B) codes.verdict: a code we don't ask for

GRANT_FIELDS = [
    "Award ID", "Recipient Name", "Recipient UEI", "Recipient DUNS",
    "recipient_id",
    "Award Amount", "Total Outlays",
    "Description", "Award Type", "Start Date", "End Date",
    "Awarding Agency", "Awarding Sub Agency",
    "Funding Agency", "Funding Sub Agency",
    "Recipient Location",              # an object; only its state_code is kept (_keep_recipient_state)
    "Place of Performance State Code", "Place of Performance Zip5",
    "CFDA Number", "Last Modified Date", "generated_internal_id",
]

CONTRACT_FIELDS = [
    "Award ID", "Recipient Name", "Recipient UEI", "Recipient DUNS",
    "recipient_id",
    "Award Amount", "Total Outlays",
    "Description", "Contract Award Type", "Award Type",
    "Start Date", "End Date",
    "Awarding Agency", "Awarding Sub Agency",
    "Funding Agency", "Funding Sub Agency",
    "Recipient Location",              # an object; only its state_code is kept (_keep_recipient_state)
    "Place of Performance State Code",
    "NAICS Code", "NAICS Description", "Last Modified Date",
    "generated_internal_id",
]


def _keep_recipient_state(rec):
    """Store the recipient's state under the flat key 05_build_database.py reads ("Recipient Location State Code",
    05:6823), and drop the rest of the "Recipient Location" object.

    spending_by_award returns the flat field "Recipient Location State Code" as null (0 of 2,284,437 stored rows carry
    it); the state comes inside the "Recipient Location" object as state_code (measured 2026-11-17, receipts
    working-docs/receipts/2026-11-17_red_1e9b12f1_recipient_location_state/). The object also holds the recipient's
    street address, ZIP+4 and county, which DataDawn doesn't serve, so they are dropped before anything is written
    (relay datadawn red #31 item 3). A foreign recipient has no state_code: the key is stored as null."""
    loc = rec.pop("Recipient Location", None)
    rec["Recipient Location State Code"] = loc.get("state_code") if isinstance(loc, dict) else None
    return rec

# === Logging ===
LOG_DIR.mkdir(parents=True, exist_ok=True)
log = logging.getLogger("usaspending")
log.setLevel(logging.INFO)
_fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s")
_fh = logging.FileHandler(LOG_DIR / "usaspending.log")
_fh.setFormatter(_fmt)
_sh = logging.StreamHandler(sys.stdout)
_sh.setFormatter(_fmt)
log.addHandler(_fh)
log.addHandler(_sh)


# === HTTP session ===
def make_session():
    s = requests.Session()
    retry = Retry(total=3, backoff_factor=5, status_forcelist=[500, 502, 503, 504])
    s.mount("https://", HTTPAdapter(max_retries=retry))
    s.headers.update({"User-Agent": USER_AGENT})
    return s


def progress(msg):
    with open(PROGRESS_FILE, "a") as f:
        f.write(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] {msg}\n")


# === State management ===
def load_state():
    s = json.loads(STATE_FILE.read_text()) if STATE_FILE.exists() else {}
    s.setdefault("stream_cursors", {})  # B part-2: stream_key -> last_modified watermark.
    return s                            # legacy "completed_streams" is ignored (kept for the record).


def save_state(state):
    tmp = STATE_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, indent=2))
    tmp.rename(STATE_FILE)


# === Agency overview (quick summary data) ===
def fetch_agency_overview(session, toptier_code, fiscal_year):
    """Get obligations breakdown for a top-tier agency."""
    url = f"{API_BASE}/agency/{toptier_code}/obligations_by_award_category/"
    resp = session.get(url, params={"fiscal_year": fiscal_year}, timeout=60)
    resp.raise_for_status()
    return resp.json()


# === Spending over time ===
def fetch_spending_over_time(session, agency_name, tier, start_fy, end_fy):
    """Get annual spending totals for an agency."""
    url = f"{API_BASE}/search/spending_over_time/"
    payload = {
        "group": "fiscal_year",
        "filters": {
            "agencies": [{"type": "awarding", "tier": tier, "name": agency_name}],
            "time_period": [{
                "start_date": f"{start_fy - 1}-10-01",
                "end_date": f"{end_fy}-09-30",
            }],
        },
    }
    resp = session.post(url, json=payload, timeout=60)
    resp.raise_for_status()
    return resp.json()


# === Individual awards — keyset drain by last_modified (B part-2, 2026-06-23) ===
# WHY keyset, not page-number: the page-number path's `hasNext` LIES at depth — measured 2026-06-23,
# it returned False at page 100 on a 183,812-record window while page 101 still served rows, and it
# 422s past page 500 (50,000). So page-number silently truncates >10K windows. Keyset pagination
# (last_record_sort_value + last_record_unique_id) is the ONLY complete drain, and the API's own 422
# prescribes it. Measured end-to-end (probe v1/v2/v3c): (sort_value, unique_id) is a TOTAL order —
# tie-safe, monotonic, drains a 63,154-record window 26% past the wall with zero dups, and terminates
# HONESTLY (hasNext=False == the true end; ascending-max == descending-newest). Drain is by
# date_type=last_modified_date so back-dated mods to old-FY awards are caught (a FY2019 award modified
# in 2026 lands in a recent last_modified window — the exact loss the freeze caused).


class DrainStalled(Exception):
    """Keyset cursor failed to advance while more remained, or a batch arrived out of order. Loud
    bail — partial progress is already durably written and the watermark holds; the observe-only
    action_date sweep flags the un-pulled remainder. This NEVER silently truncates (the bug we fix)."""


def _post_with_retry(session, payload, label, attempt_log, max_retries=5):
    """POST spending_by_award with bounded retry. Returns the JSON dict, or None after exhaustion."""
    retries = 0
    while retries < max_retries:
        try:
            resp = session.post(f"{API_BASE}/search/spending_by_award/", json=payload, timeout=120)
            resp.raise_for_status()
            return resp.json()
        except Exception as e:
            retries += 1
            wait = min(30 * retries, 120)
            log.error(f"Error on {label} {attempt_log} (attempt {retries}/{max_retries}): {e}")
            if retries < max_retries:
                log.info(f"  Waiting {wait}s before retry...")
                time.sleep(wait)
    return None


def keyset_drain(fetch, tier, agency_name, type_codes, fields, start_date, end_date,
                 stream_key, max_calls=20000, date_type="last_modified_date", stats=None):
    """Yield every award whose `date_type` date is in [start_date, end_date] (last_modified_date: the weekly
    drain; action_date: the re-pull, relay datadawn red #7 item 1), draining via keyset
    pagination. `fetch(payload) -> data dict | None` is injected (production: a retrying HTTP fetch;
    tests: a fixture API). Enforces the measured invariants and raises DrainStalled on a stall or an
    out-of-order batch — it does not silently stop short.
    A page that fails every try (fetch returns None) is fetched again from the same cursor at each of SHRINK_SIZES in
    turn, until that page's awards are in, then the drain goes back to PAGE_SIZE (relay datadawn red #19 item 1). Each
    shrink logs PAGE SHRUNK and adds 1 to stats["shrunk"] when stats is a dict. A page that fails at the smallest size
    still raises DrainStalled."""
    cursor = None     # (last_record_sort_value, last_record_unique_id); None == first page
    last_sv = None    # tail sort_value of the previous batch — monotonic guard
    calls = 0
    limit = PAGE_SIZE
    span_left = 0     # awards of a page cut at a larger size still to fetch at the smaller one; 0 = at PAGE_SIZE
    while calls < max_calls:
        payload = {
            "filters": {
                "agencies": [{"type": "awarding", "tier": tier, "name": agency_name}],
                "award_type_codes": type_codes,
                "time_period": [{
                    "start_date": start_date,
                    "end_date": end_date,
                    "date_type": date_type,
                }],
            },
            "fields": fields,
            "limit": limit,
            "sort": "Last Modified Date",
            "order": "asc",
        }
        if cursor is not None:
            payload["last_record_sort_value"] = cursor[0]
            payload["last_record_unique_id"] = cursor[1]

        data = fetch(payload)
        calls += 1
        if data is None:
            smaller = [n for n in SHRINK_SIZES if n < limit]
            if not smaller:
                raise DrainStalled(f"{stream_key}: API failed after retries at call {calls} (at limit {limit}"
                                   + (f", after the larger page sizes" if limit != PAGE_SIZE else "") + ")")
            if not span_left:
                span_left = limit
            log.warning(f"  PAGE SHRUNK {stream_key}: call {calls}: {limit} per page failed after retries at cursor "
                        f"{cursor}; fetching the same {span_left} award(s) again at {smaller[0]} per page")
            if stats is not None:
                stats["shrunk"] = stats.get("shrunk", 0) + 1
            limit = smaller[0]
            continue

        results = data.get("results", [])
        if not results:
            return                                  # empty window or clean end

        first_sv = results[0].get("Last Modified Date")
        if last_sv is not None and first_sv is not None and first_sv < last_sv:
            raise DrainStalled(
                f"{stream_key}: non-monotonic batch ({first_sv} < prior tail {last_sv}) at call {calls}")
        for r in results:
            yield r
        last_sv = results[-1].get("Last Modified Date")
        if span_left:                               # a cut page's awards, fetched smaller: back to PAGE_SIZE once all in
            span_left -= len(results)
            if span_left <= 0:
                span_left, limit = 0, PAGE_SIZE

        pm = data.get("page_metadata", {})
        if not pm.get("hasNext"):
            return                                  # honest termination (measured: == true end)
        nxt = (pm.get("last_record_sort_value"), pm.get("last_record_unique_id"))
        if nxt[0] is None or nxt == cursor:
            raise DrainStalled(f"{stream_key}: cursor failed to advance at call {calls}")
        cursor = nxt
    raise DrainStalled(f"{stream_key}: exceeded max_calls={max_calls} — undrained remainder")


def _save_chunk_incremental(results, out_dir, stream_key, run_stamp, seq):
    """Atomically write one chunk to out_dir (awards_incremental/, or the re-pull's held folder) with a
    collision-proof, run-stamped name.
    NEVER reuses the frozen `{stream}_{NNNN}.json` names in awards/, so the 471-file baseline
    (manifest fdb8af10…) stays byte-for-byte intact = the A-fallback. temp+rename so a crash
    mid-write can't leave a half-file the build would choke on."""
    fname = f"{stream_key}_inc_{run_stamp}_{seq:04d}.json"
    final = out_dir / fname
    tmp = out_dir / (fname + ".tmp")
    tmp.write_text(json.dumps(results))
    tmp.rename(final)
    log.info(f"  Saved {len(results):,} awards to {out_dir.name}/{fname}")


def _overlap_start(watermark):
    """start_date for a stream's drain = (watermark or FREEZE_DATE) minus OVERLAP_DAYS, day-granular.
    The day-granular inclusive filter re-pulls the boundary day; the order-independent upsert dedups;
    the 7-day overlap covers boundary ties and the imprecise freeze cursor."""
    base = (watermark or FREEZE_DATE)[:10]
    try:
        d = datetime.strptime(base, "%Y-%m-%d").date() - timedelta(days=OVERLAP_DAYS)
    except ValueError:
        d = datetime.strptime(FREEZE_DATE, "%Y-%m-%d").date() - timedelta(days=OVERLAP_DAYS)
    return d.isoformat()


def _fy_windows(start_date, end_date):
    """The re-pull's FY windows (relay datadawn red #9 item 1, P1): (fy, start, end) for every federal FY from
    start_date's to end_date's, newest first. FY N runs (N-1)-10-01 to N-09-30, cut at start_date and end_date."""
    def fy(d):
        return d.year + 1 if d.month >= 10 else d.year
    s = datetime.strptime(start_date, "%Y-%m-%d").date()
    e = datetime.strptime(end_date, "%Y-%m-%d").date()
    out = []
    for n in range(fy(e), fy(s) - 1, -1):
        ws = max(s, datetime(n - 1, 10, 1).date())
        we = min(e, datetime(n, 9, 30).date())
        if ws <= we:
            out.append((n, ws.isoformat(), we.isoformat()))
    return out


def fetch_stream_incremental(session, agency_label, tier, agency_name, award_type, type_codes,
                             fields, start_date, end_date, out_dir, state, run_stamp,
                             date_type="last_modified_date", fiscal_year=None, stats=None):
    """Keyset-drain one stream over [start_date, end_date]; write chunks to out_dir;
    advance the per-stream watermark ONLY after each chunk is durably written (advance-after-durable-
    write). Returns (count, ok). On DrainStalled, persists partial progress and returns ok=False.
    With date_type="action_date" (the re-pull, relay datadawn red #7 item 1) the weekly's cursor is neither
    read nor moved and the state file is not written, so the weekly last-modified drains go on as they were.
    fiscal_year: the re-pull's window FY (relay datadawn red #9 item 1, P1), set on every record; None on the weekly.
    stats: passed to keyset_drain, which counts each page it fetches again smaller (relay datadawn red #19 item 1)."""
    stream_key = f"{agency_label}_{award_type}"
    buf, seq, total = [], 0, 0
    watermark = state["stream_cursors"].get(stream_key)   # never regress below this

    def flush():
        nonlocal seq, buf, watermark
        if not buf:
            return
        seq += 1
        _save_chunk_incremental(buf, out_dir, stream_key, run_stamp, seq)
        chunk_max = max((r.get("Last Modified Date") for r in buf if r.get("Last Modified Date")),
                        default=None)
        if date_type == "last_modified_date":             # the re-pull (action_date) never moves the weekly cursor
            if chunk_max and (watermark is None or chunk_max > watermark):
                watermark = chunk_max
            state["stream_cursors"][stream_key] = watermark
            save_state(state)                             # persist watermark AFTER the chunk is on disk
        buf = []

    def fetch(payload):
        time.sleep(MIN_INTERVAL)
        return _post_with_retry(session, payload, stream_key, "keyset")

    try:
        for rec in keyset_drain(fetch, tier, agency_name, type_codes, fields,
                                start_date, end_date, stream_key, date_type=date_type, stats=stats):
            rec["_agency"] = agency_label
            rec["_award_category"] = award_type
            # No FY on the keyset path. The authoritative fiscal_year is the ACTION_DATE FY (what the
            # frozen full-pull bucketed by), and spending_by_award exposes no action_date here (not a
            # field, not sortable). MEASURED 2026-06-23: FY derived from Start Date is 46% wrong and
            # from Base Obligation Date 45% wrong vs the action_date FY (both track the BASE award, not
            # the latest action). So we carry NO FY opinion: 05_build's COALESCE preserves the
            # authoritative frozen value on updates; a keyset-only NEW award INSERTs with NULL FY
            # (honest gap — followup: FY-backfill via a bounded action_date pull).
            # The re-pull (relay datadawn red #9 item 1, P1) is that pull: it drains one action-date FY window at a
            # time, and each award comes back in one window only, its latest action's (measured, r7_fy/README.md
            # §4.1), which is the served rule's FY. So it passes the window's FY; the weekly passes None.
            rec["_fiscal_year"] = fiscal_year
            _keep_recipient_state(rec)                    # state only; the address never reaches disk
            buf.append(rec)
            total += 1
            if len(buf) >= CHUNK_SIZE:
                flush()
        flush()                                           # final partial chunk
    except DrainStalled as e:
        flush()                                           # keep whatever drained before the stall
        log.error(f"  DRAIN STALLED {stream_key}: {e} — watermark held at {watermark}; "
                  f"action_date sweep will flag the remainder. Continuing to next stream.")
        progress(f"USAspending: {stream_key} STALLED at {watermark} ({total:,} pulled)")
        return total, False

    # Clean, complete drain to the honest end. On the weekly path (last_modified_date) everything modified through
    # end_date is captured, so the resume floor can move to end_date (next run re-pulls only [end_date - overlap,
    # now]). The re-pull (action_date) leaves the weekly's cursor where it was.
    if date_type == "last_modified_date":
        state["stream_cursors"][stream_key] = end_date
        save_state(state)
    log.info(f"  {stream_key}: {total:,} awards, {date_type} [{start_date}..{end_date}]")
    progress(f"USAspending: {stream_key} done — {total:,} awards through {end_date}")
    return total, True


# === Main ===
def _write_verdict(name, label, verdict, body=""):
    """One alarm's verdict, for the prefetch wrapper to send to the alarm's own check: <folder>/<name>.verdict. Its first
    line is ok (the alarm ran with nothing to report: one success ping), fired (then the body naming the condition:
    success, fail with the body, success, §194 A3's pattern, so the check sends its down notice and is ready to fire
    again) or none (not checked this run: no ping). Written whole or not at all (temp, then rename). Never raises and
    holds no address; returns True if written."""
    folder = os.environ.get(ALARM_VERDICT_DIR_ENV, "").strip()
    if not folder:
        log.warning(f"  ALARM {label}: no verdict folder ({ALARM_VERDICT_DIR_ENV} is not set); notice not sent")
        return False
    try:
        p = Path(folder) / f"{name}.verdict"
        tmp = p.with_name(p.name + ".tmp")
        tmp.write_text(verdict + "\n" + body)
        tmp.rename(p)
        return True
    except Exception as e:                                   # a failed notice never fails the fetch (C3)
        log.warning(f"  ALARM {label}: could not write its verdict ({type(e).__name__}); the run goes on")
        return False


def _zero_floor_findings(counts, agencies_run):
    """(A) counts = {stream_key: awards drained by last-modified date this run}. A finding for each award kind whose
    every stream drained 0. One stream at 0 is ordinary (10-09: 8 of 20 grants streams); a whole kind is not.
    None when the run covered fewer than all agencies: then it is not checked."""
    if set(agencies_run) != set(AGENCIES):
        return None
    out = []
    for kind in ("grants", "contracts"):
        ks = sorted(k for k in counts if k.endswith("_" + kind))
        if ks and all(counts[k] == 0 for k in ks):
            out.append(f"CATEGORY_ZERO {kind} 0/{len(ks)} streams")
    return out


def _code_findings(reference):
    """(B) reference = USAspending's /references/award_types/ answer (a dict of groups, each a dict of code: name), or an
    Exception if it couldn't be read. Returns the findings: a code in the grants or contracts group that GRANT_CODES or
    CONTRACT_CODES lacks, or the reference being unreadable (C4: that is reported, never a plain success)."""
    if isinstance(reference, Exception):
        return [f"AWARD_TYPE_REFERENCE_UNREADABLE {type(reference).__name__}"]
    out = []
    for group, ours in (("grants", GRANT_CODES), ("contracts", CONTRACT_CODES)):
        theirs = reference.get(group) if isinstance(reference, dict) else None
        if not isinstance(theirs, dict) or not theirs:
            return [f"AWARD_TYPE_REFERENCE_UNREADABLE no '{group}' group"]
        new = sorted(set(theirs) - set(ours))
        if new:
            out.append(f"AWARD_TYPE_CODES_CHANGED {group} " + " ".join("+" + c for c in new))
    return out


def _read_award_types(session):
    try:
        r = session.get(AWARD_TYPES_URL, timeout=60)
        r.raise_for_status()
        return r.json()
    except Exception as e:
        return e


def run_alarms(session, counts, agencies_run, reference=None):
    """Both alarms, after the weekly's drains. Each prints its ALERT lines and writes its verdict for its own check; a run
    with nothing to report writes ok for each. Never raises: the loader's exit status is left alone (C3).
    reference: the award-types answer, read here when None."""
    try:
        zero = _zero_floor_findings(counts, agencies_run)
        if zero is None:
            log.info("  ALARM zero-floor: not checked (the run covered fewer than all agencies)")
            _write_verdict("zero", "zero-floor", "none")
        else:
            for f in zero:
                log.warning(f"ALERT: {f}")
            _write_verdict("zero", "zero-floor", "fired" if zero else "ok", "; ".join(zero) + "\n" if zero else "")
        codes = _code_findings(_read_award_types(session) if reference is None else reference)
        for f in codes:
            log.warning(f"ALERT: {f}")
        _write_verdict("codes", "award-type codes", "fired" if codes else "ok", "; ".join(codes) + "\n" if codes else "")
    except Exception as e:                                   # never fail the fetch on the alarms' own fault
        log.warning(f"  ALARMS: could not run ({type(e).__name__}); the fetch's result stands")


def main():
    parser = argparse.ArgumentParser(description="Download USAspending.gov data")
    parser.add_argument("--agency", action="append",
                        help="Agency to target: EPA, APHIS, FDA, FWS (can repeat)")
    parser.add_argument("--fy", type=int, nargs="+",
                        help="Fiscal years to download (default: 2017-2025)")
    parser.add_argument("--action-date-from", metavar="YYYY-MM-DD",
                        help="the re-pull (relay datadawn red #7 item 1): drain every stream by action date from "
                             "this date to today; the weekly cursors are neither read nor moved")
    parser.add_argument("--skip-overview", action="store_true",
                        help="Skip agency overview/trend data")
    args = parser.parse_args()
    if args.action_date_from:
        try:
            datetime.strptime(args.action_date_from, "%Y-%m-%d")
        except ValueError:
            parser.error(f"--action-date-from must be YYYY-MM-DD, got {args.action_date_from!r}")

    agencies = [a.upper() for a in args.agency] if args.agency else list(AGENCIES.keys())
    fiscal_years = args.fy or list(range(2017, 2027))

    log.info("=" * 60)
    log.info("USASPENDING.GOV — Starting download")
    log.info(f"  Agencies: {', '.join(agencies)}")
    log.info(f"  Fiscal years: {fiscal_years[0]}-{fiscal_years[-1]}")
    log.info("=" * 60)

    session = make_session()
    state = load_state()

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    overview_dir = OUTPUT_DIR / "overview"
    overview_dir.mkdir(exist_ok=True)

    total_awards = 0
    start_time = time.time()

    # Top-tier agency codes for overview endpoint
    TOPTIER_CODES = {
        "EPA": "068", "USDA": "012", "HHS": "075", "DOI": "014",
        "DOE": "089", "HUD": "086", "DOJ": "015", "ED": "091",
        "VA": "036", "NASA": "080", "SBA": "073", "DOT": "069",
        "DOL": "1601", "DOC": "013", "DHS": "070",
    }

    # Map subtier agencies to their parent department
    SUBTIER_TO_TOPTIER = {
        "APHIS": ("USDA", "012"), "FDA": ("HHS", "075"), "FWS": ("DOI", "014"),
        "NOAA": ("DOC", "013"), "OSHA": ("DOL", "1601"),
        "FAA": ("DOT", "069"), "NHTSA": ("DOT", "069"), "FEMA": ("DHS", "070"),
    }

    # === Agency overviews & spending trends ===
    if not args.skip_overview:
        log.info("--- Agency overviews & spending trends ---")

        # Map agencies to their toptier parent for overview
        overview_agencies = set()
        for a in agencies:
            if a in SUBTIER_TO_TOPTIER:
                name, code = SUBTIER_TO_TOPTIER[a]
                overview_agencies.add((name, code))
            elif a in TOPTIER_CODES:
                overview_agencies.add((a, TOPTIER_CODES[a]))

        for name, code in overview_agencies:
            # Obligations by category for recent FYs
            for fy in fiscal_years[-3:]:
                try:
                    time.sleep(MIN_INTERVAL)
                    data = fetch_agency_overview(session, code, fy)
                    outfile = overview_dir / f"{name}_FY{fy}_overview.json"
                    outfile.write_text(json.dumps(data, indent=2))
                    total_amt = data.get("total_aggregated_amount", 0)
                    log.info(f"  {name} FY{fy}: ${total_amt:,.0f} total obligations")
                except Exception as e:
                    log.error(f"  Error fetching {name} FY{fy} overview: {e}")

            # Spending over time for all FYs
            # Map toptier label to full API name for the spending_over_time endpoint
            TOPTIER_API_NAMES = {
                "USDA": "Department of Agriculture",
                "HHS": "Department of Health and Human Services",
                "DOI": "Department of the Interior",
                "DOE": "Department of Energy",
                "HUD": "Department of Housing and Urban Development",
                "DOJ": "Department of Justice",
                "ED": "Department of Education",
                "VA": "Department of Veterans Affairs",
                "NASA": "National Aeronautics and Space Administration",
                "SBA": "Small Business Administration",
                "DOT": "Department of Transportation",
                "DOL": "Department of Labor",
                "DOC": "Department of Commerce",
                "DHS": "Department of Homeland Security",
            }
            tier, api_name = AGENCIES.get(name, ("toptier", name))
            if name not in AGENCIES:
                api_name = TOPTIER_API_NAMES.get(name, name)
                tier = "toptier"
            try:
                time.sleep(MIN_INTERVAL)
                data = fetch_spending_over_time(
                    session, api_name, tier, fiscal_years[0], fiscal_years[-1]
                )
                outfile = overview_dir / f"{name}_spending_over_time.json"
                outfile.write_text(json.dumps(data, indent=2))
                log.info(f"  {name} spending over time: {len(data.get('results', []))} years")
            except Exception as e:
                log.error(f"  Error fetching {name} spending over time: {e}")

    # === Individual awards — keyset incremental drain by last_modified (B part-2) ===
    date_type = "action_date" if args.action_date_from else "last_modified_date"
    if args.action_date_from:
        log.info(f"--- Individual awards (keyset re-pull by action_date from {args.action_date_from}; "
                 f"the weekly cursors untouched) ---")
    else:
        log.info("--- Individual awards (keyset incremental by last_modified) ---")
    run_stamp = time.strftime("%Y%m%dT%H%M%S")
    end_date = datetime.now().date().isoformat()
    if args.action_date_from:
        # The re-pull (relay datadawn red #9 item 1, P1): its chunks go to the held folder, which 05 doesn't import, one
        # FY window at a time by action date, newest first, each record tagged with its window's FY. A window drained
        # to its end gets a done flag, so a stopped run resumes at the first window without one.
        out_dir = OUTPUT_DIR / REPULL_SUBDIR
        done_dir = out_dir / REPULL_DONE_SUBDIR
        windows = _fy_windows(args.action_date_from, end_date)
        if not windows:
            raise SystemExit(f"--action-date-from {args.action_date_from} is after today ({end_date})")
        done_dir.mkdir(parents=True, exist_ok=True)
        log.info(f"  re-pull: held in {REPULL_SUBDIR}/ (05 imports none of it until it is released); "
                 f"{len(windows)} FY windows, FY{windows[0][0]} down to FY{windows[-1][0]}")
    else:
        out_dir = OUTPUT_DIR / INCREMENTAL_SUBDIR
        out_dir.mkdir(exist_ok=True)

    lm_counts = {}                                   # the alarms' input: awards per stream, last-modified drain
    run_stats = {"shrunk": 0}                        # pages fetched again smaller (relay datadawn red #19 item 1)
    undrained = []                                   # streams (weekly) or FY windows (re-pull) started and not drained (N20)
    windows_started = 0
    for agency_label in agencies:
        if agency_label not in AGENCIES:
            log.warning(f"Unknown agency: {agency_label}, skipping")
            continue
        tier, api_name = AGENCIES[agency_label]
        for award_type, type_codes, fields in (
            ("grants", GRANT_CODES, GRANT_FIELDS),
            ("contracts", CONTRACT_CODES, CONTRACT_FIELDS),
        ):
            stream_key = f"{agency_label}_{award_type}"
            if not args.action_date_from:
                start_date = _overlap_start(state["stream_cursors"].get(stream_key))
                log.info(f"  {stream_key}: keyset drain {date_type} [{start_date} .. {end_date}]")
                count, ok = fetch_stream_incremental(
                    session, agency_label, tier, api_name, award_type, type_codes, fields,
                    start_date, end_date, out_dir, state, run_stamp, date_type=date_type, stats=run_stats,
                )
                total_awards += count
                lm_counts[stream_key] = count
                windows_started += 1
                if not ok:
                    undrained.append(stream_key)
                    log.warning(f"  {stream_key} did not fully drain — see DRAIN STALLED above")
                # P4 (relay datadawn red #9 item 2; r7_fy/README.md §4.2): the awards whose latest action is new since
                # the last run, drained by action date one FY window at a time and tagged with the window's FY, so a
                # new award carries an FY from its first build. The API answers an action-date filter by each award's
                # latest action (r7_fy §4.1), so an award comes back in one window only. Own cursor:
                # state["action_cursors"][stream_key], from the current FY's 10-01 when absent (the re-pull covers
                # everything before it), moved to end_date only after every window drained to its end. The
                # last-modified drain above, its cursor and its chunks are unchanged.
                a_cursors = state.setdefault("action_cursors", {})
                a_cur = a_cursors.get(stream_key)
                if a_cur:   # ACTION_LOOKBACK_DAYS before the last complete run: actions reported late still get a tag
                    a_start = (datetime.strptime(a_cur[:10], "%Y-%m-%d").date()
                               - timedelta(days=ACTION_LOOKBACK_DAYS)).isoformat()
                else:       # first run: the current FY from its 10-01 (the re-pull covers everything before it)
                    a_start = f"{_fy_windows(end_date, end_date)[0][0] - 1}-10-01"
                a_ok = True
                for fy, w_start, w_end in _fy_windows(a_start, end_date):
                    log.info(f"  {stream_key} FY{fy}: keyset drain action_date [{w_start} .. {w_end}] "
                             f"(newest actions, tagged)")
                    count, ok = fetch_stream_incremental(
                        session, agency_label, tier, api_name, award_type, type_codes, fields,
                        w_start, w_end, out_dir, state, f"{run_stamp}_A_FY{fy}", date_type="action_date",
                        fiscal_year=fy, stats=run_stats,
                    )
                    total_awards += count
                    windows_started += 1          # relay #20 item 2: the tagged drain joins #19's drain verdict (N20)
                    if not ok:
                        undrained.append(f"{stream_key}_A_FY{fy}")
                    a_ok = a_ok and ok
                if a_ok:
                    a_cursors[stream_key] = end_date
                    save_state(state)
                else:
                    log.warning(f"  {stream_key}: an action-date window did not fully drain; its action cursor "
                                f"stays at {a_cur}, so the next run drains it again")
                continue
            for fy, w_start, w_end in windows:
                flag = done_dir / f"{stream_key}_FY{fy}_{w_start}"
                windows_started += 1
                if flag.exists():
                    log.info(f"  {stream_key} FY{fy}: drained to its end in an earlier run ({flag.name}); skipped")
                    continue
                log.info(f"  {stream_key} FY{fy}: keyset drain {date_type} [{w_start} .. {w_end}]")
                count, ok = fetch_stream_incremental(
                    session, agency_label, tier, api_name, award_type, type_codes, fields,
                    w_start, w_end, out_dir, state, f"{run_stamp}_FY{fy}", date_type=date_type,
                    fiscal_year=fy, stats=run_stats,
                )
                total_awards += count
                if ok:
                    tmp_flag = flag.with_name(flag.name + ".tmp")
                    tmp_flag.write_text(json.dumps({"awards": count, "end": w_end, "run": run_stamp}))
                    tmp_flag.rename(flag)
                else:
                    log.warning(f"  {stream_key} FY{fy} did not fully drain — see DRAIN STALLED above; "
                                f"no done flag, so the next run drains this window again")

    # N20 (relay datadawn red #19 item 2): drain.verdict says whether every stream or FY window this run started drained to
    # its end. In the re-pull it is read from the done flags themselves, so a window counts only once its flag is on disk.
    if args.action_date_from:
        undrained = [f"{s}_FY{fy}_{ws}" for s in sorted({f"{a}_{t}" for a in agencies if a in AGENCIES
                                                          for t in ("grants", "contracts")})
                     for fy, ws, _ in windows if not (done_dir / f"{s}_FY{fy}_{ws}").exists()]

    # === Summary ===
    elapsed = time.time() - start_time
    log.info("=" * 60)
    log.info("USASPENDING.GOV — Complete")
    log.info(f"  Total awards downloaded: {total_awards:,}")
    log.info(f"  Elapsed: {elapsed/60:.1f} minutes")
    log.info(f"  Streams with cursors: {len(state['stream_cursors'])}")
    log.info(f"  Pages fetched again smaller (PAGE SHRUNK): {run_stats['shrunk']:,}")
    log.info(f"  Not drained to the end: {len(undrained)} of {windows_started} "
             f"{'FY windows' if args.action_date_from else 'streams'}")
    log.info("=" * 60)
    progress(f"USAspending: Complete — {total_awards:,} awards in {elapsed/60:.1f} minutes")

    summary = f"shrunk={run_stats['shrunk']} undrained={len(undrained)} started={windows_started}"
    _write_verdict("drain", "drain", "stalled" if undrained else "ok",
                   summary + "\n" + "".join(f"{u}\n" for u in undrained))

    # The two alarms (relay datadawn red #7 item 3): the weekly path only; the re-pull drains windows, not the week.
    if args.action_date_from:
        log.info("  ALARMS: not checked (the re-pull, --action-date-from)")
        _write_verdict("zero", "zero-floor", "none")
        _write_verdict("codes", "award-type codes", "none")
    else:
        run_alarms(session, lm_counts, [a for a in agencies if a in AGENCIES])

    # Acquisition counter (followup_queue #92, OBSERVE-ONLY). total_awards =
    # Σ fetch_awards_stream() returns = pre-dedup award records pulled this run
    # (08:232). Observation only — never breaches. ARM-TIME TODO: confirm this
    # is the exact pre-dedup layer (USAspending re-fetches full FY windows, so a
    # 0 here means dark, not quiet) before flipping to literal_zero.
    try:
        from acquisition_floor import record_acquisition
        record_acquisition("usaspending", total_awards, mode="observe")
    except ImportError:
        log.error("acquisition_floor module missing — #92 observe counter not recorded")


if __name__ == "__main__":
    main()
