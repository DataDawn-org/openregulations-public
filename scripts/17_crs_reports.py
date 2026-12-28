#!/usr/bin/env python3
"""
Phase 17: Download CRS (Congressional Research Service) reports from Congress.gov API.

Downloads structured metadata for all ~13,600 CRS reports including:
  - Report ID, title, publish date, status, content type
  - Authors
  - Topics/subjects
  - Related legislation (bill references)
  - Summary text

Source: Congress.gov API (api.congress.gov/v3/crsreport)
Auth: Congress.gov API key (in config.json)

Usage:
    python3 17_crs_reports.py                    # what we don't hold, or CRS has revised since
    python3 17_crs_reports.py --full             # every report again, whatever its date
    python3 17_crs_reports.py --limit 100        # at most 100 reports (default 1,000; the rest next time)
    python3 17_crs_reports.py --again 5000       # also the 5,000 copies read longest ago (default 400)
    python3 17_crs_reports.py --minutes 300      # at most 300 minutes for the reports (default 60)
    python3 17_crs_reports.py --dry-run          # list reports without downloading details

Exit 1: the whole list couldn't be read, Congress.gov stopped answering, or the time was over. What it got by then
is stored, and the next run asks for the rest.
"""

import argparse
import json
import logging
import os
import sys
import time
from datetime import datetime
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

USER_AGENT = "Mozilla/5.0 (compatible; DataDawn/1.0; +https://datadawn.org)"  # §419 A1's string; copied, no shared module holds it (relay datadawn blue #33)

# === Configuration ===
CONGRESS_API = "https://api.congress.gov/v3"
PROJECT_DIR = Path(__file__).resolve().parent.parent
CONFIG_FILE = PROJECT_DIR / "scripts" / "config.json"

_config = json.loads(CONFIG_FILE.read_text())
API_KEY = _config.get("congress_gov_api_key", "")
OUTPUT_DIR = PROJECT_DIR / "crs_reports"
LOG_DIR = PROJECT_DIR / "logs"
STATE_FILE = LOG_DIR / "crs_state.json"

PAGE_SIZE = 250  # max per Congress.gov API page
PAGE_STEPS = (200, 125)  # how far apart the pages of the list start: they overlap (fetch_report_list)
REQUEST_DELAY = 0.5  # seconds between API calls
MOST = 1000  # reports fetched in one run; the log names what's left
AGAIN = 400  # copies read longest ago that a run reads again: the list's date misses new versions, PDFs and authors
LIST_LIMIT = 1200  # seconds for the whole list; Congress.gov takes half a minute for some pages on some days
LIST_SHORT = 0.98  # a list with fewer than this share of the reports we hold isn't the whole one
MINUTES = 60  # for the reports of one run
SILENT = 5  # reports in a row without an answer (each asked for several times): Congress.gov is down
REPLACED_DIR = PROJECT_DIR / "crs_reports_replaced"  # our copy of a report before CRS revised it

# === Logging ===
LOG_DIR.mkdir(parents=True, exist_ok=True)
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

log = logging.getLogger("crs")
log.setLevel(logging.INFO)
_fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s")
_fh = logging.FileHandler(LOG_DIR / "crs_reports.log")
_fh.setFormatter(_fmt)
log.addHandler(_fh)
try:
    _sh = logging.StreamHandler(sys.stdout)
    _sh.setFormatter(_fmt)
    log.addHandler(_sh)
except Exception:
    pass


# === HTTP Session ===
def create_session():
    session = requests.Session()
    retries = Retry(
        total=5, read=1, backoff_factor=2,  # read=1: a time-out is repeated once here, then by ask(), which says so
        status_forcelist=[429, 500, 502, 503, 504],
        respect_retry_after_header=True,
    )
    session.mount("https://", HTTPAdapter(max_retries=retries, pool_maxsize=4))
    session.headers.update({"User-Agent": USER_AGENT, "X-Api-Key": API_KEY})  # the key never in an address: errors log those
    return session


def ask(session, url, params, waits=(15, 60)):
    """One answer from Congress.gov; after a time-out it asks again, once for each wait."""
    for wait in (*waits, None):
        try:
            resp = session.get(url, params=params, timeout=30)
            resp.raise_for_status()
            return resp.json()
        except (requests.exceptions.ConnectionError, requests.exceptions.Timeout) as e:
            if wait is None:
                raise
            log.warning(f"  no answer ({type(e).__name__}); asking again in {wait}s")
            time.sleep(wait)


# === State Management ===
def load_state():
    if STATE_FILE.exists():
        return json.loads(STATE_FILE.read_text())
    return {"last_update": "1900-01-01T00:00:00Z", "reports_downloaded": 0}


def save_state(state):
    STATE_FILE.write_text(json.dumps(state, indent=2))


# === API Functions ===
class BadList(requests.exceptions.RequestException):
    """An answer came, but it can't be the list."""


def fetch_report_list(session, since=None):
    """Congress.gov's list of CRS reports: {id: the day it was last changed}; with `since`, only what changed after it.

    A run reads the whole list (about 75 pages): asking only for what changed since the last run lost every
    report that failed once, because the next run started after it. The pages don't fit together: where one
    ends and the next begins the list can repeat one entry and leave another out. So they overlap, and what
    came in is held against the count the list gives (as in 18_nominations_treaties.py).
    """
    log.info(f"Fetching CRS report list{f' (changed since {since})' if since else ''}...")
    listed, count, end, told = {}, None, time.monotonic() + LIST_LIMIT, time.monotonic()
    for step in PAGE_STEPS:
        offset = 0
        while True:
            params = {"limit": PAGE_SIZE, "offset": offset, "format": "json"}
            if since:
                params["fromDateTime"] = since
            try:
                if time.monotonic() > end:
                    raise requests.exceptions.Timeout(f"the list took longer than {LIST_LIMIT} s")
                data = ask(session, f"{CONGRESS_API}/crsreport", params)
                said = (data.get("pagination") or {}).get("count") if isinstance(data, dict) else None
                if not isinstance(said, int) or (said == 0 and not since):
                    raise BadList(f"a page of the list gives {said!r} as its count")
            except requests.exceptions.RequestException:
                if step == PAGE_STEPS[0]:
                    raise
                break  # the first pass is whole: what it brought is used
            count = said
            items = data.get("CRSReports", data.get("crsReports", []))
            for item in items:
                if item.get("id"):
                    listed[item["id"]] = item.get("updateDate") or ""
            if time.monotonic() - told > 60:
                told = time.monotonic()
                log.info(f"  {len(listed)} of {count} listed so far")
            offset += step
            time.sleep(REQUEST_DELAY)
            if not items or not data.get("pagination", {}).get("next"):
                break
        if len(listed) >= count:
            break
    else:
        log.warning(f"  the list says it has {count} reports, but only {len(listed)} came in")
    log.info(f"Found {len(listed)} CRS reports")
    return listed


def held_reports():
    """What we hold: {id: the day our copy was last changed}. A file that can't be read counts as not held."""
    held = {}
    for f in OUTPUT_DIR.glob("*.json"):
        try:
            held[f.stem] = json.loads(f.read_text()).get("updateDate") or ""
        except (ValueError, OSError, AttributeError):
            log.warning(f"  {f.name} can't be read; it's fetched again")
    return held


def store_report(rid, detail):
    """Write one report, whole or not at all; our older copy, if it differs, goes to REPLACED_DIR first."""
    out_file = OUTPUT_DIR / f"{rid}.json"
    text = json.dumps(detail, indent=2, ensure_ascii=False)
    if out_file.exists():
        old = out_file.read_bytes()
        if old == text.encode():
            os.utime(out_file)  # read again today: its turn is over
            return
        try:
            ours = json.loads(old)
            day = (ours.get("updateDate") or "undated")[:10]
        except (ValueError, AttributeError):
            ours, day = {}, "unreadable"
        gone = [k for k in ("summary", "pdf_url", "relatedBills") if ours.get(k) and not detail.get(k)]
        if gone and (detail.get("updateDate") or "") <= (ours.get("updateDate") or ""):
            log.warning(f"  {rid}: no newer date, but nothing under {', '.join(gone)} any more; ours stays")
            os.utime(out_file)
            return
        kept = REPLACED_DIR / rid
        kept.mkdir(parents=True, exist_ok=True)
        n = 1
        while (kept / f"{day}.{n}.json").exists():
            n += 1
        (kept / f"{day}.{n}.json").write_bytes(old)
    part = OUTPUT_DIR / f".{rid}.part"
    try:
        part.write_text(text)
        os.replace(part, out_file)
    finally:
        part.unlink(missing_ok=True)


def download_report_detail(session, report_id):
    """Download full detail for a single CRS report."""
    data = ask(session, f"{CONGRESS_API}/crsreport/{report_id}", {"format": "json"}, waits=(15,))

    report = data.get("CRSReport", data.get("crsReport", data))
    if report.get("id") != report_id or not report.get("title"):
        raise ValueError("the answer isn't this report")

    # Extract structured fields
    result = {
        "id": report_id,
        "title": report.get("title", ""),
        "publishDate": report.get("publishDate", ""),
        "updateDate": report.get("updateDate", ""),
        "status": report.get("status", ""),
        "contentType": report.get("contentType", ""),
        "version": report.get("version"),
    }

    # Authors
    authors = report.get("authors", [])
    result["authors"] = [a.get("author", a) if isinstance(a, dict) else str(a) for a in authors]

    # Topics
    topics = report.get("topics", [])
    result["topics"] = [t.get("topic", t) if isinstance(t, dict) else str(t) for t in topics]

    # Summary
    result["summary"] = report.get("summary", "")

    # Related materials (legislation references)
    related = report.get("relatedMaterials", [])
    bill_refs = []
    for item in related:
        if isinstance(item, dict):
            bill_refs.append({
                "title": item.get("title", ""),
                "url": item.get("url", ""),
                "congress": item.get("congress"),
                "type": item.get("type", ""),
                "number": item.get("number"),
            })
    result["relatedBills"] = bill_refs

    # Format URLs
    formats = report.get("formats", [])
    for fmt in formats:
        if isinstance(fmt, dict):
            if "pdf" in fmt.get("type", "").lower() or "pdf" in fmt.get("url", "").lower():
                result["pdf_url"] = fmt.get("url", "")
            elif "html" in fmt.get("type", "").lower() or "html" in fmt.get("url", "").lower():
                result["html_url"] = fmt.get("url", "")

    return result


# === Main ===
def main():
    parser = argparse.ArgumentParser(description="Download CRS reports from Congress.gov")
    parser.add_argument("--full", action="store_true", help="Read every report again, whatever its date")
    parser.add_argument("--limit", type=int, help=f"Fetch at most N reports (default {MOST})")
    parser.add_argument("--again", type=int, default=AGAIN, help=f"Read the N copies again that were read longest ago (default {AGAIN})")
    parser.add_argument("--minutes", type=int, default=MINUTES, help=f"Stop fetching reports after N minutes (default {MINUTES})")
    parser.add_argument("--dry-run", action="store_true", help="List reports without downloading details")
    args = parser.parse_args()

    if not API_KEY:
        log.error("No congress_gov_api_key in config.json")
        sys.exit(1)

    state = load_state()
    session = create_session()
    held = held_reports()
    whole = True  # the whole list was read
    stopped = None  # why the run ended before its last report

    log.info(f"=== CRS Reports Download{' (every report again)' if args.full else ''} ===")
    try:
        listed = fetch_report_list(session)
        if len(listed) < LIST_SHORT * len(held):
            whole = False
            log.warning(f"  the list has only {len(listed)} reports, we hold {len(held)}: it can't be the whole one")
    except requests.exceptions.RequestException as e:
        whole = False
        log.warning(f"  the whole list couldn't be read ({type(e).__name__}: {e}); this time only what changed since {state['last_update']}")
        listed = fetch_report_list(session, since=state["last_update"])
    off = sorted(set(held).difference(listed)) if whole else []
    if off:
        log.info(f"  {len(off)} of ours aren't on the list any more: {', '.join(off[:20])}")
    missing = [i for i in listed if i not in held]
    again = [i for i in listed if i in held and (args.full or listed[i] > held[i])]
    log.info(f"Already have {len(held)} reports; not here: {len(missing)}, {'to read again' if args.full else 'revised since our copy'}: {len(again)}")
    if args.dry_run:
        sys.exit(0 if whole else 1)

    # What we don't hold comes first, then the newest revisions, then the copies read longest ago
    todo = missing + sorted(again, key=lambda i: listed[i], reverse=True)
    due = set(todo)
    rest = sorted(set(held).intersection(listed).difference(todo), key=lambda i: ((OUTPUT_DIR / f"{i}.json").stat().st_mtime, i))
    todo += rest[:max(args.again, 0)]
    most = args.limit or (len(todo) if args.full else MOST)
    downloaded = 0
    errors = 0
    silent = 0  # reports in a row without an answer
    end = time.monotonic() + args.minutes * 60
    for rid in todo[:most]:
        if time.monotonic() > end:
            stopped = f"the {args.minutes} minutes are over"
            break
        try:
            detail = download_report_detail(session, rid)
            silent = 0
            if (detail["updateDate"] or "") < held.get(rid, ""):
                raise ValueError("the answer is older than our copy")
            store_report(rid, detail)
            downloaded += 1
            due.discard(rid)
            if downloaded % 100 == 0:
                log.info(f"  Progress: {downloaded}/{len(todo[:most])} downloaded, {errors} errors")
        except requests.exceptions.HTTPError as e:
            code = e.response.status_code if e.response is not None else None
            log.error(f"  {rid}: HTTP {code or 'error'}")
            errors += 1
            silent = 0 if code and code < 500 else silent + 1
        except Exception as e:
            log.error(f"  {rid}: {type(e).__name__}: {e}")
            errors += 1
            silent = silent + 1 if isinstance(e, requests.exceptions.RequestException) else 0
        if silent >= SILENT:
            stopped = f"no answer for {silent} reports in a row"
            break
        time.sleep(REQUEST_DELAY)
    if stopped:
        log.warning(f"  stopped: {stopped}")
    if due:
        log.warning(f"  {len(due)} left; the next run asks for them again")

    # Final state
    total = len(list(OUTPUT_DIR.glob("*.json")))
    if whole:
        state["last_update"] = max(listed.values(), default=state["last_update"])
    state["reports_downloaded"] = total
    save_state(state)

    log.info(f"=== Complete ===")
    log.info(f"Downloaded: {downloaded}")
    log.info(f"Errors: {errors}")
    log.info(f"Total on disk: {total}")
    if stopped or not whole:
        sys.exit(1)


if __name__ == "__main__":
    main()
