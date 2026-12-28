#!/usr/bin/env python3
"""
Phase 22: Download OIRA EO 12866 meeting and regulatory review data from reginfo.gov.

Collects three types of data:
1. EO 12866 regulatory reviews (XML bulk, 1981-present, ~25K records)
2. OIRA meetings with outside parties (XML bulk for 2024, scrape for historical)
3. Meeting attendee details (scraped from individual meeting pages)

Data sources (no API key needed — all public):
  - reginfo.gov XML reports: EO review data + 2024 meeting summaries
  - reginfo.gov search interface: historical meetings (2001-present)
  - reginfo.gov detail pages: full attendee lists per meeting

Output: JSON files in openregs/oira_meetings/
  - reviews/       — EO 12866 review records (by year)
  - meetings/      — Meeting summary records
  - attendees/     — Attendee details per meeting

Usage:
    python3 22_oira_meetings.py                    # full run: reviews + meetings + attendees
    python3 22_oira_meetings.py --reviews-only     # just EO review XMLs
    python3 22_oira_meetings.py --meetings-only    # just meeting summaries (XML + scrape)
    python3 22_oira_meetings.py --attendees-only   # just scrape attendee detail pages
    python3 22_oira_meetings.py --year 2024        # specific year only
"""

import argparse
import calendar
import html as _html
import json
import logging
import re
import signal
import sys
import time
import xml.etree.ElementTree as ET
from datetime import date, datetime
from pathlib import Path

import requests
from bs4 import BeautifulSoup
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# === Configuration ===
PROJECT_DIR = Path(__file__).resolve().parent.parent
OUTPUT_DIR = PROJECT_DIR / "oira_meetings"
REVIEWS_DIR = OUTPUT_DIR / "reviews"
MEETINGS_DIR = OUTPUT_DIR / "meetings"
ATTENDEES_DIR = OUTPUT_DIR / "attendees"
LOG_DIR = PROJECT_DIR / "logs"
STATE_FILE = LOG_DIR / "oira_state.json"
REQUEST_DELAY = 2.0  # Polite delay between scrape requests

# reginfo.gov URLs
XML_BASE = "https://www.reginfo.gov/public/do/XMLViewFileAction?f="
MEETING_SEARCH_URL = "https://www.reginfo.gov/public/do/eom12866Search"
MEETING_SEARCH_RESULTS_URL = "https://www.reginfo.gov/public/do/eom12866SearchResults"
MEETING_DETAIL_URL = "https://www.reginfo.gov/public/do/viewEO12866Meeting"

# Meeting XML bulk files. reginfo.gov publishes H1/H2 XMLs per year, lagging
# 6-18 months. We attempt current + last 3 years prospectively — missing files
# return empty and the [EMPTY] path is non-destructive. Search-scrape covers
# what bulk XML hasn't shipped yet.
def _meeting_xml_files():
    files = {}
    for year in range(date.today().year, date.today().year - 4, -1):
        files[f"{year}_H1"] = f"EO_12866_Meeting_Data_First_Half_{year}.xml"
        files[f"{year}_H2"] = f"EO_12866_Meeting_Data_Second_Half_{year}.xml"
    return files

MEETING_XML_FILES = _meeting_xml_files()

# EO review XML files: EO_RULE_COMPLETED_YYYY.xml, 1981 through the current year
# Plus special files for current/recent reviews
REVIEW_SPECIAL_FILES = [
    "EO_RULES_UNDER_REVIEW.xml",
    "EO_RULE_COMPLETED_YTD.xml",
]
REVIEW_FIRST_YEAR = 1981
REVIEW_YTD_JSON = "EO_RULE_COMPLETED_YTD.json"


def _review_years():
    """1981 through the current year, read from today's date when the reviews phase starts.

    This was a fixed range(1981, 2027): from 2028 on, 2027's completed-reviews file would never have been requested,
    and once the year-to-date file rolled over those reviews would have dropped out (relay datadawn blue #1 item 5(b);
    selftest_22_oira_refetch.py B1, B2).
    """
    return range(REVIEW_FIRST_YEAR, date.today().year + 1)

# === Logging ===
LOG_DIR.mkdir(parents=True, exist_ok=True)
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
REVIEWS_DIR.mkdir(parents=True, exist_ok=True)
MEETINGS_DIR.mkdir(parents=True, exist_ok=True)
ATTENDEES_DIR.mkdir(parents=True, exist_ok=True)

log = logging.getLogger("oira_meetings")
log.setLevel(logging.INFO)
_fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s")
_fh = logging.FileHandler(LOG_DIR / "oira_meetings.log")
_fh.setFormatter(_fmt)
log.addHandler(_fh)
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
    log.warning("Shutdown signal received — finishing current operation")
    _shutdown = True


signal.signal(signal.SIGINT, _handle_signal)
signal.signal(signal.SIGTERM, _handle_signal)


# === State Management ===
def load_state():
    if STATE_FILE.exists():
        return json.loads(STATE_FILE.read_text())
    return {
        "reviews_complete": False,
        "review_years_done": [],
        "meetings_xml_done": False,
        "meeting_scrape_year": None,
        "meeting_scrape_month": None,
        "meetings_scrape_complete": False,
        "attendees_index": 0,
        "attendees_complete": False,
    }


def save_state(state):
    STATE_FILE.write_text(json.dumps(state, indent=2))


# === HTTP Session ===
def create_session():
    session = requests.Session()
    retries = Retry(
        total=5, backoff_factor=3,
        status_forcelist=[429, 500, 502, 503, 504],
        respect_retry_after_header=True,
    )
    session.mount("https://", HTTPAdapter(max_retries=retries, pool_maxsize=2))
    # A declared DataDawn agent (maintainer 2026-10-11, "ok yes on honest agents", decisions_log §419 R1;
    # owner queue 345), sent with the two lines §419's 10-11 evidence sent with it
    # (working-docs/receipts/2026-10-11_purple16/honest_ua_probe.py). Accept and Accept-Language say
    # what format the reader takes; they don't claim to be a browser (relay datadawn blue #1 item 3).
    # Since maintainer's 166 (2026-11-22, "166 -- ok", decisions_log §419 A1) the agent takes the standard
    # crawler form: it names DataDawn and its address and only starts the way search engines' crawlers do.
    # Checked by selftest_loader_agents.py. If reginfo.gov refuses it, the next step is asking the site's
    # operator, through maintainer; never a browser string (§419).
    session.headers.update({
        "User-Agent": "Mozilla/5.0 (compatible; DataDawn/1.0; +https://datadawn.org)",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.5",
    })
    return session


# ── Phase 1: EO 12866 Regulatory Reviews (XML bulk) ─────────────────────────

def download_review_xml(session, xml_filename):
    """Download and parse an EO review XML file. Returns list of review dicts."""
    url = f"{XML_BASE}{xml_filename}"

    try:
        resp = session.get(url, timeout=120)
        resp.raise_for_status()
        # Check we got XML, not an HTML error page
        ct = resp.headers.get("content-type", "")
        if "html" in ct.lower():
            return []
    except Exception as e:
        log.error(f"  Failed to download {xml_filename}: {e}")
        return []

    reviews = []
    try:
        root = ET.fromstring(resp.content)
        # Root is OIRA_DATA, children are REGACT
        for row in root:
            if row.tag != "REGACT":
                continue
            review = {}
            for child in row:
                tag = child.tag.strip()
                text = (child.text or "").strip()
                if text:
                    review[tag] = text
            if review.get("RIN") or review.get("AGENCY_CODE"):
                reviews.append(review)

    except ET.ParseError as e:
        log.error(f"  XML parse error for {xml_filename}: {e}")

    return reviews


def _review_file(year):
    """The file of a year's own completed-reviews XML."""
    return REVIEWS_DIR / f"EO_RULE_COMPLETED_{year}.json"


def _kept_file(year):
    """A closed year's reviews saved from the year-to-date file, used until the year's own file has come."""
    return REVIEWS_DIR / f"EO_RULE_COMPLETED_{year}_KEPT.json"


def _reviews_in(path):
    return json.loads(path.read_text()) if path.exists() else []


def _by_closed_year(reviews):
    """{year: its reviews} for the years before this one, by the day the review was completed."""
    years = {}
    for r in reviews:
        y = (r.get("DATE_COMPLETED") or "")[:4]
        if y.isdigit() and int(y) < date.today().year:
            years.setdefault(y, []).append(r)
    return years


def _held(year):
    """How many of a closed year's reviews we have outside its own file: in the kept file or the year-to-date file."""
    ytd = _by_closed_year(_reviews_in(REVIEWS_DIR / REVIEW_YTD_JSON))
    return max(len(_reviews_in(_kept_file(year))), len(ytd.get(year, [])))


def _is_whole(year, reviews):
    """Whether `reviews`, from a year's own file, can stand for the year: at least 99 for every 100 we have already.

    A file that came short would hide the reviews we have, and a closed year's file on disk isn't asked for again
    (selftest_22_oira_refetch.py R11-R15). One in 100 leaves room for a review withdrawn or put right.
    """
    return 100 * len(_by_closed_year(reviews).get(year, [])) >= 99 * _held(year)


def _own_reviews(year):
    """The reviews of a year's own file, or none while it hasn't come or is short."""
    reviews = _reviews_in(_review_file(year))
    return reviews if _is_whole(year, reviews) else []


def keep_closed_years(new):
    """Before the year-to-date file is replaced by `new`: save every closed year's reviews that would go with it.

    A year's reviews sit only in the year-to-date file until reginfo publishes that year's own file. The first run
    after New Year replaced the file, so the closed year's reviews (911 of 2026's on 2026-12-16) would have left the
    database until then (relay datadawn blue #2 item 3; selftest_22_oira_refetch.py R1-R16).
    """
    def key(r):
        return tuple(r.get(k) for k in ("RIN", "AGENCY_CODE", "STAGE", "DATE_RECEIVED", "DATE_COMPLETED"))

    old_years, new_years = _by_closed_year(_reviews_in(REVIEWS_DIR / REVIEW_YTD_JSON)), _by_closed_year(new)
    for y in sorted(set(old_years) | set(new_years)):
        if _own_reviews(y):
            continue  # the year's own file has come
        kept, merged = _reviews_in(_kept_file(y)), []
        if not kept and len(new_years.get(y, [])) >= len(old_years.get(y, [])):
            continue  # the new file still holds them all
        for reviews in (new_years.get(y, []), old_years.get(y, []), kept):  # the newest copy of a review counts
            have = {key(r) for r in merged}
            merged += [r for r in reviews if key(r) not in have]
        if merged != kept:
            tmp = _kept_file(y).with_name(_kept_file(y).name + ".tmp")
            tmp.write_text(json.dumps(merged, indent=2))
            tmp.replace(_kept_file(y))
            log.info(f"  [KEPT] {len(merged)} reviews completed in {y}, until EO_RULE_COMPLETED_{y}.xml comes")


def reviews_to_load():
    """(file, its reviews) for the database. A closed year's reviews come from one file only: the year's own, or else
    the kept one, or else the year-to-date file."""
    for f in sorted(REVIEWS_DIR.glob("*.json")):
        reviews = json.loads(f.read_text())
        if f.name.endswith("_KEPT.json"):
            own = _own_reviews(f.name[len("EO_RULE_COMPLETED_"):-len("_KEPT.json")])
            if own:
                log.info(f"  [SKIP] {f.name}: the year's own file has come ({len(own)} reviews, {len(reviews)} kept)")
                continue
        elif f.name == REVIEW_YTD_JSON:
            elsewhere = {y for y in _by_closed_year(reviews) if _own_reviews(y) or _kept_file(y).exists()}
            reviews = [r for r in reviews if (r.get("DATE_COMPLETED") or "")[:4] not in elsewhere]
        elif not _is_whole(f.stem[-4:], reviews):
            log.warning(f"  [SHORT] {f.name}: left out, {len(reviews)} reviews where we have {_held(f.stem[-4:])}")
            continue
        yield f, reviews


def fetch_reviews(session, state):
    """Phase 1: Download all EO 12866 review XMLs (1981-present).

    YTD, UNDER_REVIEW, and the current-year completed XML are always
    re-downloaded — they're live files that keep accumulating reviews.
    Prior-year XMLs are static once the year closes, so a local copy is
    fine. Without the always-refresh carve-out, `oira_reviews` froze at
    whatever was in YTD on first fetch (see incident_log.md 2026-05-16).
    """
    log.info("=== Phase 1: EO 12866 Regulatory Reviews ===")

    # Build file list: annual files + special files
    xml_files = []
    for year in _review_years():
        xml_files.append(f"EO_RULE_COMPLETED_{year}.xml")
    xml_files.extend(REVIEW_SPECIAL_FILES)

    current_year_file = f"EO_RULE_COMPLETED_{date.today().year}.xml"
    always_refresh = set(REVIEW_SPECIAL_FILES) | {current_year_file}

    total_reviews = 0
    for xml_file in xml_files:
        if _shutdown:
            break

        out_file = REVIEWS_DIR / f"{xml_file.replace('.xml', '.json')}"
        year = out_file.stem[-4:]  # "_YTD" and "VIEW" for the special files, which hold no closed year to compare
        if out_file.exists() and xml_file not in always_refresh and _is_whole(year, _reviews_in(out_file)):
            existing = json.loads(out_file.read_text())
            total_reviews += len(existing)
            log.info(f"  [SKIP] {xml_file}: {len(existing)} reviews on disk")
            continue

        action = "Refreshing" if out_file.exists() else "Downloading"
        log.info(f"  {action} {xml_file}...")
        reviews = download_review_xml(session, xml_file)
        if reviews and not _is_whole(year, reviews):
            total_reviews += _held(year)
            log.warning(f"  [SHORT] {xml_file}: {len(reviews)} reviews where we have {_held(year)}: "
                        "not taken, asked for again next run")
        elif reviews:
            if out_file.name == REVIEW_YTD_JSON:
                keep_closed_years(reviews)
            out_file.write_text(json.dumps(reviews, indent=2))
            total_reviews += len(reviews)
            log.info(f"  [OK] {xml_file}: {len(reviews)} reviews")
        elif out_file.exists():
            # Refresh returned empty — keep the prior copy rather than zero it.
            existing = json.loads(out_file.read_text())
            total_reviews += len(existing)
            log.info(f"  [EMPTY-REFRESH] {xml_file}: keeping {len(existing)} prior reviews on disk")
        else:
            log.info(f"  [EMPTY] {xml_file}: no reviews")
        time.sleep(0.5)

    log.info(f"  Total EO reviews: {total_reviews:,}")
    state["reviews_complete"] = True
    save_state(state)
    return total_reviews


# ── Phase 2: Meeting Summaries (XML bulk + scrape) ──────────────────────────

def parse_meeting_xml(xml_content):
    """Parse meeting XML content into list of meeting dicts.

    Returns None when the content is not well-formed XML, so the caller can tell a failed answer from a real empty one.
    """
    meetings = []
    try:
        root = ET.fromstring(xml_content)
        # Root is RESULTS, children are ROW
        for row in root:
            if row.tag != "ROW":
                continue
            meeting = {}
            for child in row:
                tag = child.tag.strip()
                text = (child.text or "").strip()
                if text:
                    meeting[tag] = text

            # Generate a stable meeting_id if not present (H1 2024 lacks MEETING_ID)
            if not meeting.get("MEETING_ID") and meeting.get("RIN"):
                # Hash from RIN + date + requestor for uniqueness
                import hashlib
                key = f"{meeting.get('RIN', '')}|{meeting.get('MEETINGDATETIME', '')}|{meeting.get('REQUESTOR', '')}"
                meeting["MEETING_ID"] = f"gen_{hashlib.md5(key.encode()).hexdigest()[:12]}"

            if meeting.get("RIN") or meeting.get("MEETING_ID"):
                meetings.append(meeting)

    except ET.ParseError as e:
        log.error(f"  Meeting XML parse error: {e}")
        return None

    return meetings


def fetch_meeting_xmls(session, state):
    """Download bulk meeting XML files for recent years (reginfo.gov lag aware)."""
    log.info(f"Downloading meeting XML files ({len(MEETING_XML_FILES)} half-year files)...")
    total = 0

    for label, xml_file in MEETING_XML_FILES.items():
        out_file = MEETINGS_DIR / f"xml_{label}.json"
        if out_file.exists():
            existing = json.loads(out_file.read_text())
            if existing:
                total += len(existing)
                log.info(f"  [SKIP] {label}: {len(existing)} meetings already saved")
                continue
            # A half-year saved as [] counts as not fetched, so it is asked for again each run (relay datadawn blue #2
            # item 1; selftest_22_oira_refetch.py X5-X7). Only well-formed XML below replaces the file.
            log.info(f"  [RETRY] {label}: saved with no meetings; asking again")

        url = f"{XML_BASE}{xml_file}"
        log.info(f"  Downloading {xml_file}...")

        try:
            resp = session.get(url, timeout=120)
            resp.raise_for_status()
        except Exception as e:
            log.error(f"  Failed to download {xml_file}: {e}")
            time.sleep(1.0)
            continue

        # An answer that isn't XML (an HTML page, or a body that doesn't parse) writes nothing, so a later run asks
        # again. Saving [] here marked the half-year as done with no meetings, for good: six files were written that
        # way on 2026-06-06, each after the same parse error (relay datadawn blue #1 item 5(c);
        # selftest_22_oira_refetch.py X1-X4). Only well-formed XML, even with no rows, is written.
        is_html = "html" in resp.headers.get("content-type", "").lower()
        meetings = None if is_html else parse_meeting_xml(resp.content)
        if meetings is None:
            log.warning(f"  [NOT-XML] {label}: {xml_file} answered with "
                        f"{'HTML' if is_html else 'a body that is not well-formed XML'}; nothing written, "
                        f"will retry next run")
        else:
            out_file.write_text(json.dumps(meetings, indent=2))
            total += len(meetings)
            log.info(f"  [OK] {label}: {len(meetings)} meetings")

        time.sleep(1.0)

    state["meetings_xml_done"] = True
    save_state(state)
    return total


def get_csrf_token(session):
    """Load the search page to get a fresh CSRF token."""
    resp = session.get(MEETING_SEARCH_URL, timeout=60)
    resp.raise_for_status()
    soup = BeautifulSoup(resp.text, "html.parser")
    csrf_input = soup.find("input", {"name": "csrf_token"})
    return csrf_input["value"] if csrf_input else ""


SEARCH_FILL_FROM = (2014, 4)  # the first month any meeting is dated (see scrape_meeting_search)


def scrape_meeting_search(session, state):
    """
    Scrape historical meetings from the reginfo.gov search interface.
    Iterates by month to stay under the 1000-result limit per query.
    """
    log.info("=== Scraping historical OIRA meetings ===")

    # Get CSRF token (refresh periodically)
    try:
        csrf_token = get_csrf_token(session)
        log.info(f"  Got CSRF token: {csrf_token[:16]}...")
    except Exception as e:
        log.error(f"Failed to get CSRF token: {e}")
        return 0

    total_meetings = 0
    start_year = state.get("meeting_scrape_year") or 2001
    start_month = state.get("meeting_scrape_month") or 1
    last_csrf_refresh = time.time()
    csrf_failures_in_row = 0
    csrf_just_refreshed = True  # initial token from line 306 is fresh

    # Rolling refresh window (current + 2 prior months) is always re-scraped —
    # the current month accumulates meetings continuously, and meetings land in
    # recently-closed months after the fact (scheduled ahead, posted late, or
    # edited). Freezing these on first fetch leaves prod stale. Mirrors the YTD
    # carve-out in fetch_reviews() (incident_log 2026-05-16) and the FR
    # current+prior re-pull (incident_log 2026-04-25).
    today = date.today()
    current_year, current_month = today.year, today.month
    win_year, win_month = current_year, current_month - 2
    if win_month < 1:
        win_year, win_month = win_year - 1, win_month + 12

    # Clamp a resume pointer that overshot the present. The Mar 2026 backfill
    # iterated future months (writing [] for each) and parked the pointer at
    # 2026-12, so every later run resumed past the current month and the old
    # single-month always-refresh carve-out was unreachable — oira_meetings
    # froze at 2026-04-14 while reginfo kept publishing (incident_log 2026-06-06).
    if (start_year, start_month) > (win_year, win_month):
        start_year, start_month = win_year, win_month
    # Ask again for any month from 2014-04 on that has no file (R1: relay datadawn blue #7 item 2, the drafting chat's
    # call on report datadawn blue #2; selftest_22_oira_refetch.py F1-F3). Such a month was asked again only if the
    # resume pointer or the refresh window reached it. Walking from 2014-04 reads each month's file on disk (no
    # request) and asks only for months without one, so it costs nothing while every month has a file (all 312 did on
    # 2026-11-22). Months before 2014-04 are left alone: the lowest meeting id, 3, is dated 2014-04-01, and the 157
    # files before it hold [] (report datadawn blue #2). A fresh state (pointer at 2001-01) walks from 2001 as before.
    # The pointer can stop at a month before the window if a run ends early; the next run starts at 2014-04 either way.
    if (start_year, start_month) > SEARCH_FILL_FROM:
        start_year, start_month = SEARCH_FILL_FROM

    ask_missed_leap_days(session, csrf_token, (win_year, win_month))

    for year in range(start_year, current_year + 1):
        if _shutdown:
            break

        for month in range(1 if year > start_year else start_month, 13):
            if _shutdown:
                break
            if (year, month) > (current_year, current_month):
                # Never query the future: empty [] results for not-yet-occurred
                # months are what poisoned the resume pointer above.
                break

            out_file = MEETINGS_DIR / f"search_{year}_{month:02d}.json"
            in_refresh_window = (year, month) >= (win_year, win_month)
            if out_file.exists() and not in_refresh_window:
                existing = json.loads(out_file.read_text())
                total_meetings += len(existing)
                continue

            # Refresh CSRF token every 20 minutes. If refresh fails, do NOT proceed
            # to scrape with a stale token (that path silently writes [] to the state
            # file, marking the month complete forever — the 2026-04-25 FR-staleness
            # incident class). Skip this month and retry next run; bail after 3 in a row.
            if time.time() - last_csrf_refresh > 1200:
                try:
                    csrf_token = get_csrf_token(session)
                    last_csrf_refresh = time.time()
                    csrf_failures_in_row = 0
                    csrf_just_refreshed = True
                    log.info(f"  Refreshed CSRF token")
                except Exception as e:
                    csrf_failures_in_row += 1
                    log.warning(f"  CSRF refresh failed ({csrf_failures_in_row}x in a row): {e}")
                    if csrf_failures_in_row >= 3:
                        log.error(f"  CSRF refresh failed 3 times — aborting to avoid silent month-loss")
                        raise SystemExit(2)
                    log.warning(f"  Skipping {year}-{month:02d} this run; will retry next invocation")
                    time.sleep(REQUEST_DELAY)
                    continue

            start_date = f"{month:02d}/01/{year}"
            end_date = f"{month:02d}/{calendar.monthrange(year, month)[1]}/{year}"

            log.info(f"  Searching {year}-{month:02d} ({start_date} - {end_date})...")

            meetings = scrape_date_range(session, csrf_token, start_date, end_date)

            if meetings is None:
                # A refused or failed search, or one over the 1,000-result limit: write nothing and leave the resume
                # pointer where it is. Writing [] here marked the month as having no meetings, and a month refused
                # after its first page was saved with that page only (relay datadawn blue #1 item 5(c);
                # selftest_22_oira_refetch.py S1-S3). A later run asks again: every run reaches each month from
                # 2014-04 that has no file (R1, above), and the refresh window (current and two prior months).
                log.warning(f"  {year}-{month:02d}: search refused or failed; nothing written (will retry)")
                time.sleep(REQUEST_DELAY)
                continue

            if meetings:
                out_file.write_text(json.dumps(meetings, indent=2))
                total_meetings += len(meetings)
                log.info(f"  {year}-{month:02d}: {len(meetings)} meetings")
            elif csrf_just_refreshed:
                # Empty result with confirmed-fresh token = trust this is genuinely zero meetings,
                # UNLESS we're refreshing an existing file (refresh-window re-pull) — never zero out
                # a file that already had meetings. Same [EMPTY-REFRESH] pattern as fetch_reviews().
                if out_file.exists():
                    existing = json.loads(out_file.read_text())
                    total_meetings += len(existing)
                    log.info(f"  {year}-{month:02d}: [EMPTY-REFRESH] keeping {len(existing)} prior meetings on disk")
                elif (year, month) >= (current_year, current_month):
                    # The month has not ended, so an empty answer is not "no meetings" yet: write nothing (relay
                    # datadawn blue #7 item 2; selftest_22_oira_refetch.py N1-N4). search_2026_12.json was saved as []
                    # on 2026-03-27, when the backfill searched months ahead of time.
                    log.info(f"  {year}-{month:02d}: no meetings yet; the month has not ended, nothing written")
                else:
                    out_file.write_text("[]")
                    log.info(f"  {year}-{month:02d}: no meetings")
            else:
                # Empty result with stale token (>20 min since last refresh and we're past
                # the refresh window) — could be silent token expiry. Don't write [].
                log.warning(f"  {year}-{month:02d}: empty result with unconfirmed-fresh token; skipping (will retry)")
                time.sleep(REQUEST_DELAY)
                continue

            csrf_just_refreshed = False  # next iteration's token is no longer "just-refreshed"
            state["meeting_scrape_year"] = year
            state["meeting_scrape_month"] = month
            save_state(state)
            time.sleep(REQUEST_DELAY)

    state["meetings_scrape_complete"] = True
    save_state(state)
    log.info(f"  Total scraped meetings: {total_meetings:,}")
    return total_meetings


def ask_missed_leap_days(session, csrf_token, window):
    """Ask once for each 29 February before the refresh window. Every February was searched to the 28th until 2026-12, so the meetings of
    2016-02-29, 2020-02-29 and 2024-02-29 were never fetched; the bulk file for 2024 holds twelve of them. The answer has a file of its own,
    read with the months' files. A refused or failed search writes nothing, so the next run asks again (selftest_22_oira_facts.py L1-L6)."""
    for year in range(SEARCH_FILL_FROM[0], window[0] + 1):
        kept, out_file = MEETINGS_DIR / f"search_{year}_02.json", MEETINGS_DIR / f"search_{year}_02_29.json"
        if _shutdown or not calendar.isleap(year) or (year, 2) >= window or out_file.exists() or not kept.exists():
            continue
        day = f"02/29/{year}"
        if any((m.get("meeting_date") or "").startswith(day) for m in json.loads(kept.read_text())):
            continue
        meetings = scrape_date_range(session, csrf_token, day, day)
        if meetings is None:
            log.warning(f"  {year}-02-29: search refused or failed; nothing written (will retry)")
        else:
            out_file.write_text(json.dumps(meetings, indent=2))
            log.info(f"  {year}-02-29: {len(meetings)} meetings")
        time.sleep(REQUEST_DELAY)


SEARCH_PAGE_SIZE = 10  # meetings on one page of reginfo's meeting search


def scrape_date_range(session, csrf_token, start_date, end_date):
    """
    Scrape all meetings in a date range, handling pagination (SEARCH_PAGE_SIZE per page).
    Uses POST for page 1, then POST with ?view=yes&pagenum=N for subsequent pages.

    Returns None when any page's request failed or was refused (403, 406, 429 or any other error), or the answer was
    over the 1,000-result limit: the caller then writes nothing, so a later run can ask again. [] means a real answer
    with no meetings (relay datadawn blue #1 item 5(c)).
    """
    all_meetings = []
    seen_ids = set()

    # Page 1: POST with search parameters
    form_data = {
        "csrf_token": csrf_token,
        "rin": "",
        "eomRuleStageList": "",
        "searchStartDate": start_date,
        "searchEndDate": end_date,
        "agencyCodes": "",
        "subAgencyCodes": "",
        "meetingType": "",
        "resultCount": "1",
        "sortCol": "",
        "sortOrder": "DESC",
    }

    try:
        resp = session.post(
            MEETING_SEARCH_RESULTS_URL,
            data=form_data,
            headers={
                "Referer": MEETING_SEARCH_URL,
                "Content-Type": "application/x-www-form-urlencoded",
            },
            timeout=60,
        )
        resp.raise_for_status()
    except Exception as e:
        log.error(f"  Search failed ({start_date}-{end_date}): {e}")
        return None

    # Check for "too many results" error (>1000)
    if "allowed maximum" in resp.text:
        log.warning(f"  Too many results for {start_date}-{end_date}")
        return None

    page_meetings = parse_search_results(resp.text)
    for m in page_meetings:
        mid = m.get("meeting_id", "")
        if mid and mid not in seen_ids:
            seen_ids.add(mid)
            all_meetings.append(m)

    if not page_meetings:
        return all_meetings

    # A first page holding fewer than a full page is the only page. reginfo answers a request for a page past the end
    # with a 500: every month with 1 to 9 meetings in the 2026-03-27 run got one, and none of the 133 longer months
    # did. Asking would turn a complete month into a failed one, which writes nothing (relay datadawn blue #2 item 1;
    # selftest_22_oira_refetch.py S6-S8).
    if len(page_meetings) < SEARCH_PAGE_SIZE:
        return all_meetings

    # Check for pagination — look for doPagination links
    has_next = "doPagination" in resp.text

    # Paginate through remaining pages
    page = 1
    while has_next and not _shutdown:
        time.sleep(1.0)  # Be polite between pages

        try:
            # Subsequent pages: POST with same form + pagenum query param
            resp = session.post(
                f"{MEETING_SEARCH_RESULTS_URL}?view=yes&pagenum={page}",
                data=form_data,
                headers={
                    "Referer": MEETING_SEARCH_RESULTS_URL,
                    "Content-Type": "application/x-www-form-urlencoded",
                },
                timeout=60,
            )
            resp.raise_for_status()
        except Exception as e:
            # A refused later page used to end the month with only the pages before it, saved as if complete.
            log.error(f"  Pagination failed (page {page + 1}): {e}; the month is not written")
            return None

        page_meetings = parse_search_results(resp.text)
        new_count = 0
        for m in page_meetings:
            mid = m.get("meeting_id", "")
            if mid and mid not in seen_ids:
                seen_ids.add(mid)
                all_meetings.append(m)
                new_count += 1

        if new_count == 0:
            break  # No new results, done

        # Check if there are more pages
        has_next = f"doPagination({page + 1})" in resp.text
        page += 1

    return all_meetings


def parse_search_results(html):
    """Parse meeting search results HTML into list of meeting dicts."""
    meetings = []

    # Extract all meeting detail links with regex (more reliable than table parsing)
    links = re.findall(
        r'viewEO12866Meeting\?viewRule=false&rin=([^&]+)&meetingId=(\d+)&acronym=([^"\'&\s]+)',
        html
    )

    if not links:
        return meetings

    # Parse the HTML table for additional columns
    soup = BeautifulSoup(html, "html.parser")

    # Find all rows that contain meeting links
    for a_tag in soup.find_all("a", href=re.compile(r"viewEO12866Meeting")):
        href = a_tag.get("href", "")
        mid_match = re.search(r'meetingId=(\d+)', href)
        rin_match = re.search(r'rin=([^&]+)', href)
        acr_match = re.search(r'acronym=([^&"\']+)', href)

        if not mid_match:
            continue

        meeting = {
            "meeting_id": mid_match.group(1),
            "rin": rin_match.group(1) if rin_match else "",
            "agency_acronym": acr_match.group(1) if acr_match else "",
        }

        # Get parent row for additional data
        row = a_tag.find_parent("tr")
        if row:
            cells = [td.get_text(strip=True) for td in row.find_all("td")]
            # Typical column order: Date, RIN, Agency, Title, Stage, Status
            if len(cells) >= 6:
                meeting["meeting_date"] = cells[0]
                meeting["title"] = cells[3]
                meeting["rule_stage"] = cells[4]
                meeting["meeting_type"] = cells[5]

        meetings.append(meeting)

    return meetings


# ── Phase 3: Meeting Attendee Details ────────────────────────────────────────

def collect_all_meeting_ids():
    """Gather all meeting IDs from saved search results and XML data."""
    meeting_ids = {}  # meeting_id -> {rin, acronym}

    # From search results
    for f in sorted(MEETINGS_DIR.glob("search_*.json")):
        meetings = json.loads(f.read_text())
        for m in meetings:
            mid = m.get("meeting_id")
            if mid:
                meeting_ids[mid] = {
                    "rin": m.get("rin_from_url", m.get("rin", "")),
                    "acronym": m.get("agency_acronym", ""),
                }

    # From XML data
    for f in sorted(MEETINGS_DIR.glob("xml_*.json")):
        meetings = json.loads(f.read_text())
        for m in meetings:
            mid = m.get("MEETING_ID")
            if mid:
                rin = m.get("RIN", "")
                acr = m.get("AGENCYSUBAGENCYACRONYM", "")
                # Acronym format: "0581-USDA/AMS" -> extract just the agency part
                meeting_ids[mid] = {
                    "rin": rin,
                    "acronym": acr.split("-", 1)[0] if "-" in acr else acr,
                }

    return meeting_ids


NO_SUCH_MEETING = object()  # scrape_meeting_detail's answer for HTTP 404 or 410


def scrape_meeting_detail(session, meeting_id, rin, acronym):
    """Scrape a single meeting detail page for attendee information.

    Returns the parsed record; NO_SUCH_MEETING for HTTP 404 or 410, the only answer that may write the error marker;
    or None for a refusal (403, 406, 429) or any other failure, which writes nothing (relay datadawn blue #1
    item 5(c); selftest_22_oira_refetch.py A1-A3).
    """
    params = {
        "viewRule": "false",
        "rin": rin,
        "meetingId": meeting_id,
        "acronym": acronym,
    }

    try:
        resp = session.get(MEETING_DETAIL_URL, params=params, timeout=60)
        resp.raise_for_status()
    except requests.HTTPError as e:
        status = getattr(e.response, "status_code", None)
        if status in (404, 410):
            log.warning(f"  Meeting {meeting_id}: HTTP {status}, no such meeting")
            return NO_SUCH_MEETING
        log.error(f"  Failed to fetch meeting {meeting_id}: {e}")
        return None
    except Exception as e:
        log.error(f"  Failed to fetch meeting {meeting_id}: {e}")
        return None

    return parse_meeting_detail(resp.text, meeting_id)


def parse_meeting_detail(html, meeting_id):
    """Parse meeting detail page for attendee list and metadata.

    Page structure:
      - Metadata: <label class="generalTxt"> followed by text in same <p>
      - Attendees: <tr> rows with 3 <td>: bullet, "Name - Org", participation type
      - Documents: <table class="datatable"> with document links
    """
    soup = BeautifulSoup(html, "html.parser")

    detail = {
        "meeting_id": meeting_id,
        "attendees": [],
        "documents": [],
    }

    # --- Metadata from <label class="generalTxt"> elements ---
    field_map = {
        "rin": "rin",
        "title": "rule_title",
        "agency": "agency",
        "stage of rulemaking": "rule_stage",
        "meeting date": "meeting_date",
    }

    for label in soup.find_all("label", class_="generalTxt"):
        label_text = label.get_text(strip=True).rstrip(":").lower()

        # Special handling: Requestor and Requestor's Name share one <p>
        if "requestor" in label_text and "name" not in label_text:
            # Collect text nodes between this label and the next label
            org_parts = []
            for sib in label.next_siblings:
                if hasattr(sib, "name") and sib.name == "label":
                    break  # stop at the "Requestor's Name:" label
                text = sib.string if hasattr(sib, "string") else str(sib)
                text = text.strip().strip("\xa0")
                if text:
                    org_parts.append(text)
            detail["requestor_org"] = " ".join(org_parts).strip()
            continue

        if "requestor" in label_text and "name" in label_text:
            # Collect text after this label
            name_parts = []
            for sib in label.next_siblings:
                if hasattr(sib, "name") and sib.name == "label":
                    break
                text = sib.string if hasattr(sib, "string") else str(sib)
                text = text.strip().strip("\xa0")
                if text:
                    name_parts.append(text)
            detail["requestor_name"] = " ".join(name_parts).strip()
            continue

        # The value follows the label in the same <p> element
        p = label.find_parent("p")
        if not p:
            continue

        # Get text immediately after the label (skip the label itself)
        value_parts = []
        for sib in label.next_siblings:
            if hasattr(sib, "name") and sib.name == "label":
                break
            if hasattr(sib, "name") and sib.name == "a":
                value_parts.append(sib.get_text(strip=True))
            else:
                text = sib.string if hasattr(sib, "string") else str(sib)
                text = text.strip().strip("\xa0")
                if text:
                    value_parts.append(text)
        value = " ".join(value_parts).strip()

        if not value:
            continue

        for key, field in field_map.items():
            if key in label_text:
                detail[field] = value
                break

    # --- Attendees: rows with bullet + "Name - Org" + participation type ---
    for row in soup.find_all("tr"):
        cells = row.find_all("td")
        if len(cells) < 3:
            continue

        # Check for bullet in first cell (&#8226; = •)
        first_text = cells[0].get_text(strip=True)
        if first_text not in ("•", "\u2022", ""):
            continue

        # Second cell: "Name - Organization"
        name_org = cells[1].get_text(strip=True)
        if not name_org or "-" not in name_org:
            continue

        # Third cell: participation type
        participation = cells[2].get_text(strip=True)
        if participation not in ("Teleconference", "In Person", ""):
            continue

        # Parse "Mr./Ms./Dr. Name - Organization"
        # Split on " - " (with spaces around dash)
        parts = re.split(r'\s+-\s+', name_org, maxsplit=1)
        name = parts[0].strip()
        org = parts[1].strip() if len(parts) > 1 else ""

        # Strip honorifics
        name = re.sub(r'^(Mr\.|Ms\.|Mrs\.|Dr\.|Prof\.)\s*', '', name).strip()

        if name:
            detail["attendees"].append({
                "name": name,
                "organization": org,
                "participation": participation,
            })

    # --- Documents ---
    for link in soup.find_all("a", href=True):
        href = link["href"]
        if "eoDownloadDocument" in href:
            doc_id_match = re.search(r'documentID=(\d+)', href)
            detail["documents"].append({
                "title": link.get_text(strip=True),
                "document_id": doc_id_match.group(1) if doc_id_match else None,
                "url": href if href.startswith("http") else f"https://www.reginfo.gov{href}",
            })

    return detail


def fetch_attendees(session, state):
    """Phase 3: Scrape meeting detail pages for attendee lists."""
    log.info("=== Phase 3: Meeting Attendee Details ===")

    meeting_ids = collect_all_meeting_ids()
    all_ids = sorted(meeting_ids.keys())
    log.info(f"  {len(all_ids)} meetings to fetch attendees for")

    # Every run starts at the first meeting; a meeting whose file is on disk is skipped without a request. Resuming at
    # the saved attendees_index missed every meeting whose id sorts (as text) before it: on 2026-11-22, 106 meetings of
    # June-November 2026 sat before index 2234 and were never asked for (relay datadawn blue #2 item 1;
    # selftest_22_oira_refetch.py P1-P2). attendees_index is still written, as this run's progress only.
    fetched = 0
    skipped = 0

    for i, mid in enumerate(all_ids):
        if _shutdown:
            break

        out_file = ATTENDEES_DIR / f"{mid}.json"
        if out_file.exists():
            skipped += 1
            continue

        info = meeting_ids[mid]
        detail = scrape_meeting_detail(session, mid, info["rin"], info["acronym"])

        if detail is NO_SUCH_MEETING:
            # Save error marker: only a real "no such meeting" (HTTP 404 or 410) writes it
            out_file.write_text(json.dumps({"meeting_id": mid, "error": True}))
        elif detail:
            out_file.write_text(json.dumps(detail, indent=2))
            attendee_count = len(detail.get("attendees", []))
            fetched += 1
            if fetched % 50 == 0:
                log.info(f"  Progress: {i + 1}/{len(all_ids)} ({fetched} fetched, {skipped} skipped)")
        else:
            # Refused or failed: write nothing, so the next run asks again. The error marker written here stopped that
            # meeting being fetched again (relay datadawn blue #1 item 5(c)).
            log.warning(f"  Meeting {mid}: not fetched (refused or failed); nothing written")

        state["attendees_index"] = i + 1
        if fetched % 25 == 0:
            save_state(state)

        time.sleep(REQUEST_DELAY)

    state["attendees_complete"] = True
    save_state(state)
    log.info(f"  Attendee details: {fetched} fetched, {skipped} already on disk")
    return fetched


# ── The government flag, and second copies ───────────────────────────────────

# Names reviewed against the attendee lists of 2026-12-22 (12,268 different texts). is_government is 1 for these and blank (not known) for the
# rest, never 0. Left out because here they are someone else: ACE (American Council on Education), RMA (Rubber Manufacturers Association),
# NEA (National Education Association). GOV_NOT: whole texts a rule below would take for ours.
GOV_NOT = {"state department (dominican republic)"}
GOV_SHORT = set("""
eop omb oira ofpp offm nec cea ostp ceq dpc nsc cpo ipec ondcp ustr ovp who whco whc whgc wh oncd usds
epa oar olem oecc ow ocspp
dol osha msha ebsa whd ofccp eta vets olms
hhs fda cms cciio cmmi cdc nih hrsa samhsa acf acl ahrq ihs onc aspe aspr
doi fws usfws blm nps bsee boem bia bie osmre onrr usgs reclamation usbr
dot faa nhtsa phmsa fmcsa fra fta fhwa marad nhtsa
usda aphis ams fsis fns nrcs fsa usfs obpa ers
doc noaa nmfs uspto nist ntia bis census
doe eere ferc nnsa
dhs uscis cbp fema tsa uscg cisa
doj dea atf bop eoir fbi
ed doed ust irs ttb occ fincen treas
dod usace dars
va hud ssa sba gsa opm nasa nrc eeoc nlrb pbgc cfpb ftc fcc sec fdic cpsc achp usaid usps far nara cncs imls nsf ncua mspb ofac
""".split())
GOV_WORDS = {"education", "treasury", "commerce", "interior", "labor", "state", "justice", "army", "navy", "air force", "agriculture", "defense", "advocacy"}
GOV_FULL = {"council on environmental quality", "council of economic advisers", "council of economic advisors", "domestic policy council", "national economic council",
            "national security council", "office of management and budget", "office of information and regulatory affairs", "office of science and technology policy",
            "executive office of the president", "white house", "white house counsel", "white house counsels office", "white house office", "climate policy office",
            "environmental protection agency", "food and drug administration", "centers for medicare and medicaid services", "small business administration",
            "sba office of advocacy", "office of advocacy", "office of personnel management", "general services administration", "social security administration",
            "federal aviation administration", "fish and wildlife service", "national park service", "bureau of land management", "army corps of engineers",
            "internal revenue service", "patent and trademark office", "trade representative", "nuclear regulatory commission", "coast guard", "forest service",
            "national oceanic and atmospheric administration", "occupational safety and health administration", "customs and border protection",
            "citizenship and immigration services", "bureau of reclamation", "office of the comptroller of the currency", "wh domestic policy council",
            "small business administration office of advocacy", "education department", "dept of ed", "omboira", "oira omb", "advisory council on historic preservation", "office of national drug control policy"}
GOV_DEPT = re.compile(r"(?:department|dept) of (?:the )?(?:agriculture|commerce|defense|education|energy|health and human services|homeland security|"
                      r"housing and urban development|interior|justice|labor|state|transportation|treasury|veterans affairs)|treasury (?:department|dept)|state (?:department|dept)")
GOV_UNIT = set("office oira hd rmo eiml ogc branch division region advocacy health labor ag agriculture education housing headquarters hq interior environment treasury ofpp".split())


def is_government(org):
    """1 when the organization, or what comes before its first separator, is a reviewed government name as a whole; else None: not known, never no."""
    t = re.sub(r"\s+", " ", re.sub(r"[.'’]", "", _html.unescape(org or ""))).strip().lower().replace(" & ", " and ")
    first = re.split(r"\s*[/|\\,;:(]\s*|\s[-–—]\s", t)[0].strip()
    first = re.sub(r"^(?:the )?(?:us|united states) (?=\w)", "", first)
    if t in GOV_NOT:
        return None
    if first in GOV_SHORT or first in GOV_WORDS or first in GOV_FULL or GOV_DEPT.fullmatch(first):
        return 1
    part = re.split(r"[-–—]", first)[0]
    if part != first and part in GOV_SHORT:   # DOL-EBSA, OMB-HD
        return 1
    words = first.split(" ")
    return 1 if len(words) > 1 and words[0] in GOV_SHORT and words[1] in GOV_UNIT else None


def _plain(text):
    return re.sub(r"[^a-z0-9]+", "", _html.unescape(text or "").lower())


def _day(text):
    """The day of '27-JUN-24' (the bulk file) or '06/27/2024 11:30 AM' (the search list); the text itself when it is neither."""
    for form, part in (("%d-%b-%y", text or ""), ("%m/%d/%Y", (text or "")[:10])):
        try:
            return datetime.strptime(part, form).date().isoformat()
        except ValueError:
            pass
    return text or ""


def fold_copies(conn):
    """A bulk file without meeting IDs (the first half of 2024) gives its rows IDs of our own, 'gen_…': second copies of meetings the search list has
    under their real IDs. One goes only where a real meeting's row carries every one of its facts, one for one; any other copy stays
    (selftest_22_oira_facts.py C1-C11)."""
    facts = "SELECT meeting_id, rin, meeting_date, title, rule_stage, meeting_type, agency_acronym, requestor_org, requestor_name, type_cd FROM oira_meetings"
    key = lambda r: (r[1], _day(r[2])) + tuple(_plain(x) for x in r[3:9])
    real, gone, kept = {}, [], 0
    for r in conn.execute(facts + " WHERE meeting_id NOT LIKE 'gen\\_%' ESCAPE '\\' ORDER BY meeting_id"):
        real.setdefault(key(r), []).append(r[0])
    with_people = {r[0] for r in conn.execute("SELECT DISTINCT meeting_id FROM oira_meeting_attendees")}
    for r in conn.execute(facts + " WHERE meeting_id LIKE 'gen\\_%' ESCAPE '\\' ORDER BY meeting_id").fetchall():
        if real.get(key(r)) and r[0] not in with_people:
            gone.append((r[9] or "", real[key(r)].pop(0), r[0]))
        else:
            kept += 1
    conn.executemany("UPDATE oira_meetings SET type_cd = COALESCE(NULLIF(type_cd, ''), ?) WHERE meeting_id = ?", [g[:2] for g in gone])
    conn.executemany("DELETE FROM oira_meetings WHERE meeting_id = ?", [(g[2],) for g in gone])
    conn.commit()
    log.info(f"  Second copies: {len(gone):,} dropped, each with a real meeting carrying all its facts; {kept:,} stay")
    return len(gone), kept


# ── Build OIRA Database ──────────────────────────────────────────────────────

def build_oira_db():
    """
    Build a small oira.db from all collected JSON data.
    This gets imported into openregs.db by the build script.
    """
    import sqlite3

    db_path = OUTPUT_DIR / "oira.db"
    log.info(f"=== Building OIRA database: {db_path} ===")

    if db_path.exists():
        db_path.unlink()
    # Side files go with the database (relay datadawn white #12 item 3, WAL search row #25): a reader still
    # holding the old oira.db open leaves its -wal/-shm behind, and the new file's first statement then fails
    # with "disk I/O error" (measured 2026-11-05, SQLite 3.45.1).
    for _side in ("-wal", "-shm", "-journal"):
        db_path.with_name(db_path.name + _side).unlink(missing_ok=True)

    conn = sqlite3.connect(str(db_path))
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")

    conn.executescript("""
        CREATE TABLE oira_reviews (
            rin TEXT,
            agency_code TEXT,
            title TEXT,
            stage TEXT,
            economically_significant TEXT,
            date_received TEXT,
            date_completed TEXT,
            decision TEXT,
            date_published TEXT,
            major TEXT,
            legal_deadline TEXT,
            legal_deadline_date TEXT,
            homeland_security TEXT,
            regulatory_flexibility TEXT,
            small_entities TEXT,
            unfunded_mandates TEXT,
            federalism TEXT,
            international_impacts TEXT,
            source_file TEXT
        );

        CREATE TABLE oira_meetings (
            meeting_id TEXT PRIMARY KEY,
            rin TEXT,
            title TEXT,
            agency_acronym TEXT,
            rule_stage TEXT,
            meeting_date TEXT,
            requestor_org TEXT,
            requestor_name TEXT,
            meeting_type TEXT,
            type_cd TEXT,
            source TEXT
        );

        CREATE TABLE oira_meeting_attendees (
            meeting_id TEXT REFERENCES oira_meetings(meeting_id),
            attendee_name TEXT,
            attendee_org TEXT,
            participation_type TEXT,
            is_government INTEGER DEFAULT 0
        );

        CREATE INDEX idx_oira_reviews_rin ON oira_reviews(rin);
        CREATE INDEX idx_oira_reviews_agency ON oira_reviews(agency_code);
        CREATE INDEX idx_oira_reviews_date ON oira_reviews(date_received);
        CREATE INDEX idx_oira_reviews_decision ON oira_reviews(decision);
        CREATE INDEX idx_oira_meetings_rin ON oira_meetings(rin);
        CREATE INDEX idx_oira_meetings_date ON oira_meetings(meeting_date);
        CREATE INDEX idx_oira_meetings_org ON oira_meetings(requestor_org);
        CREATE INDEX idx_oira_attendees_mid ON oira_meeting_attendees(meeting_id);
        CREATE INDEX idx_oira_attendees_org ON oira_meeting_attendees(attendee_org);
    """)

    # Load reviews
    review_count = 0
    for f, reviews in reviews_to_load():
        for r in reviews:
            conn.execute("""
                INSERT INTO oira_reviews
                (rin, agency_code, title, stage, economically_significant,
                 date_received, date_completed, decision, date_published, major,
                 legal_deadline, legal_deadline_date, homeland_security,
                 regulatory_flexibility, small_entities, unfunded_mandates,
                 federalism, international_impacts, source_file)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                r.get("RIN"), r.get("AGENCY_CODE"), r.get("TITLE"),
                r.get("STAGE"), r.get("ECONOMICALLY_SIGNIFICANT"),
                r.get("DATE_RECEIVED"), r.get("DATE_COMPLETED"),
                r.get("DECISION"), r.get("DATE_PUBLISHED"),
                r.get("MAJOR"), r.get("LEGAL_DEADLINE"),
                r.get("LEGAL_DEADLINE_DATE"), r.get("HOMELAND_SECURITY"),
                r.get("REGULATORY_FLEXIBILITY_ANALYSIS") or r.get("REGULATORY_FLEXIBILITY"),
                r.get("SMALL_ENTITIES_AFFECTED") or r.get("SMALL_ENTITIES"),
                r.get("UNFUNDED_MANDATES"),
                r.get("FEDERALISM_IMPLICATIONS") or r.get("FEDERALISM"),
                r.get("INTERNATIONAL_IMPACTS") or r.get("INTERNATIONAL_TRADE_IMPACTS"),
                f.name,
            ))
            review_count += 1
    conn.commit()
    log.info(f"  Reviews: {review_count:,}")

    # Load meetings from XML
    meeting_count = 0
    for f in sorted(MEETINGS_DIR.glob("xml_*.json")):
        meetings = json.loads(f.read_text())
        for m in meetings:
            mid = m.get("MEETING_ID")
            if not mid:
                continue
            conn.execute("""
                INSERT OR IGNORE INTO oira_meetings
                (meeting_id, rin, title, agency_acronym, rule_stage,
                 meeting_date, requestor_org, requestor_name, meeting_type,
                 type_cd, source)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                mid, m.get("RIN"), _html.unescape(m.get("TITLE") or ""),
                m.get("AGENCYSUBAGENCYACRONYM"), m.get("RULE_STAGE_DESC"),
                m.get("MEETINGDATETIME"), _html.unescape(m.get("REQUESTOR") or ""),
                _html.unescape(m.get("REQUESTOR_NAME") or ""), m.get("MEETING_TYPE"),
                m.get("TYPE_CD"), "xml",
            ))
            meeting_count += 1

    # Load meetings from search scrape.
    # scrape_meeting_search() writes underscore-cased keys (meeting_date,
    # rule_stage, meeting_type, agency_acronym). The prior version of this
    # block read space-cased keys ("meeting date", "rule stage", ...) and
    # silently inserted empty strings for every search-sourced row. That's
    # why oira_meetings was stuck at 2024-12-20 — all 7.4K scrape rows had
    # blank meeting_date even though the JSON files held the data
    # (incident_log.md 2026-05-16).
    for f in sorted(MEETINGS_DIR.glob("search_*.json")):
        meetings = json.loads(f.read_text())
        for m in meetings:
            mid = m.get("meeting_id")
            if not mid:
                continue
            conn.execute("""
                INSERT OR IGNORE INTO oira_meetings
                (meeting_id, rin, title, agency_acronym, rule_stage,
                 meeting_date, requestor_org, requestor_name, meeting_type,
                 type_cd, source)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                mid,
                m.get("rin", ""),
                m.get("title", ""),
                m.get("agency_acronym", ""),
                m.get("rule_stage", ""),
                m.get("meeting_date", ""),
                m.get("requestor", ""),
                m.get("requestor_name", ""),
                m.get("meeting_type", ""),
                m.get("type_cd", ""),
                "scrape",
            ))
            meeting_count += 1
    conn.commit()
    log.info(f"  Meetings: {meeting_count:,}")

    # Load attendees
    attendee_count = 0
    for f in sorted(ATTENDEES_DIR.glob("*.json")):
        detail = json.loads(f.read_text())
        if detail.get("error"):
            continue
        mid = detail.get("meeting_id")
        if not mid:
            continue

        # Update meeting record with scraped metadata if richer
        if detail.get("rule_title"):
            conn.execute("""
                UPDATE oira_meetings SET title = COALESCE(NULLIF(title, ''), ?)
                WHERE meeting_id = ?
            """, (detail["rule_title"], mid))

        # Who asked: the search list has no such column, the meeting's page does. The bulk file's own value stays: it is the asker's organization,
        # where the page can name the one the asker came for (93 of the 358 meetings with both, 2026-12-22).
        conn.execute("""
            UPDATE oira_meetings SET requestor_org = COALESCE(NULLIF(requestor_org, ''), ?),
                                     requestor_name = COALESCE(NULLIF(requestor_name, ''), ?)
            WHERE meeting_id = ?
        """, (detail.get("requestor_org") or "", detail.get("requestor_name") or "", mid))

        for att in detail.get("attendees", []):
            name = att.get("name", "")
            org = att.get("organization", att.get("affiliation", ""))
            participation = att.get("participation", att.get("participation type", ""))

            conn.execute("""
                INSERT INTO oira_meeting_attendees
                (meeting_id, attendee_name, attendee_org, participation_type, is_government)
                VALUES (?, ?, ?, ?, ?)
            """, (mid, name, org, participation, is_government(org)))
            attendee_count += 1

    conn.commit()
    log.info(f"  Attendees: {attendee_count:,}")
    fold_copies(conn)

    # Summary
    for table in ["oira_reviews", "oira_meetings", "oira_meeting_attendees"]:
        count = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
        log.info(f"  {table}: {count:,}")

    conn.close()
    size_mb = db_path.stat().st_size / (1024 * 1024)
    log.info(f"  Database size: {size_mb:.1f} MB")
    return db_path


# ── Main ─────────────────────────────────────────────────────────────────────

def main():
    # Corpus write-lock seam gate (completeness spec §0.12, wave 1): delegated
    # under monthly_update.sh's lock via CORPUS_LOCK_TOKEN_OPENREGS; standalone
    # runs acquire (auto-release at exit); any other holder = hard stop.
    import sys
    sys.path.insert(0, "/mnt/data/datadawn/tools")
    from corpus_lock import gate as _corpus_gate
    _corpus_gate("openregs", intent="22_oira_meetings.py (OIRA reviews/meetings)")

    parser = argparse.ArgumentParser(
        description="Download OIRA EO 12866 meeting and review data from reginfo.gov"
    )
    parser.add_argument("--reviews-only", action="store_true",
                        help="Only download EO review XMLs")
    parser.add_argument("--meetings-only", action="store_true",
                        help="Only download meeting summaries")
    parser.add_argument("--attendees-only", action="store_true",
                        help="Only scrape attendee detail pages")
    parser.add_argument("--build-only", action="store_true",
                        help="Only build oira.db from existing JSON")
    parser.add_argument("--year", type=int, default=None,
                        help="Limit to a specific year")
    args = parser.parse_args()

    session = create_session()
    state = load_state()
    t_start = time.time()

    if args.build_only:
        build_oira_db()
    elif args.reviews_only:
        fetch_reviews(session, state)
        build_oira_db()
    elif args.meetings_only:
        fetch_meeting_xmls(session, state)
        if not _shutdown:
            scrape_meeting_search(session, state)
        if not _shutdown:
            build_oira_db()
    elif args.attendees_only:
        fetch_attendees(session, state)
        if not _shutdown:
            build_oira_db()
    else:
        # Full run
        log.info("=== OIRA Data Collection: Full Run ===")

        # Phase 1: EO reviews
        fetch_reviews(session, state)

        # Phase 2: Meeting summaries
        if not _shutdown:
            fetch_meeting_xmls(session, state)
        if not _shutdown:
            scrape_meeting_search(session, state)

        # Phase 3: Attendee details
        if not _shutdown:
            fetch_attendees(session, state)

        # Build database
        if not _shutdown:
            build_oira_db()

    elapsed = time.time() - t_start
    hours = int(elapsed // 3600)
    minutes = int((elapsed % 3600) // 60)
    log.info(f"\n=== Done in {hours}h {minutes}m ===")


if __name__ == "__main__":
    main()
