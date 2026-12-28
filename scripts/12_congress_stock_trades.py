#!/usr/bin/env python3
"""
Phase 12: Download congressional stock trade disclosures from all sources.

Consolidates the former three-script approach (12 + 13 + 14) into a single
script with subcommands. Downloads member data, Senate eFD official filings,
House PTR PDFs, and legacy third-party Senate data.

Data sources:
  - Congress members: unitedstates/congress-legislators GitHub (no auth); House members who left, clerk.house.gov (no auth)
  - Senate trades: efdsearch.senate.gov (CSRF auth, official, preferred)
  - Senate legacy: senate-stock-watcher-data GitHub (no auth, third-party, no license). Not a government
    source: fetched only when --senate is asked for, never in a full run, and the build never reads it
    (relay datadawn orange #5 item 1 and #6 item 7; bestpractices/data_sourcing_policy.md)
  - House indexes: disclosures-clerk.house.gov XML (no auth)
  - House PTR PDFs: disclosures-clerk.house.gov PDFs (no auth, pdftotext required)

Output:
  congress_members/members_lookup.json
  stock_trades/senate_efd/all_transactions.json
  stock_trades/senate_trades.json (legacy)
  stock_trades/house/{year}{type}.json
  stock_trades/house_ptrs/all_transactions.json

Usage:
    python3 12_congress_stock_trades.py                # full run (every phase but the third-party aggregate)
    python3 12_congress_stock_trades.py --members      # just member data
    python3 12_congress_stock_trades.py --senate-efd   # official Senate eFD trades
    python3 12_congress_stock_trades.py --house-ptr    # House PTR PDF parsing
    python3 12_congress_stock_trades.py --senate       # legacy third-party Senate aggregate (only when asked)
    python3 12_congress_stock_trades.py --house-index  # House FD/PTR XML indexes
"""

import argparse
import io
import json
import os
import logging
import re
import shutil
import signal
import subprocess
import sys
import time
import urllib.request
import xml.etree.ElementTree as ET
import zipfile
from datetime import date, datetime
from pathlib import Path

USER_AGENT = "Mozilla/5.0 (compatible; DataDawn/1.0; +https://datadawn.org)"  # §419 A1's string; copied, no shared module holds it (relay datadawn blue #33)


def _clamp_future_date(s):
    """Blank transaction dates in the future — filer typos (e.g. a PTR keyed as
    2026-12-26). Keeps the trade but drops the impossible date so it can't sort
    to the top of a member's Trades tab as the 'most recent' trade; we blank it
    rather than fabricate a real date. (member-hub data audit 2026-05-25 §D)
    """
    if not s:
        return s
    today = date.today()
    for fmt in ("%Y-%m-%d", "%m/%d/%Y", "%m/%d/%y"):
        try:
            d = datetime.strptime(s.strip(), fmt).date()
        except ValueError:
            continue
        if d > today:
            log.warning(f"  Clamped future-dated trade date {s!r} -> blank (filer typo)")
            return ""
        return s
    return s

import requests
from bs4 import BeautifulSoup
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


# === Configuration ===
PROJECT_DIR = Path(__file__).resolve().parent.parent
OUTPUT_DIR = PROJECT_DIR / "congress_members"
STOCK_DIR = PROJECT_DIR / "stock_trades"
LOG_DIR = PROJECT_DIR / "logs"

# Data sources — members
LEGISLATORS_CURRENT = "https://raw.githubusercontent.com/unitedstates/congress-legislators/gh-pages/legislators-current.json"
LEGISLATORS_HISTORICAL = "https://raw.githubusercontent.com/unitedstates/congress-legislators/gh-pages/legislators-historical.json"

# The House Clerk's own list: who sits, and who left which seat on which day
CLERK_MEMBERS = "https://clerk.house.gov/xml/lists/MemberData.xml"
CLERK_COPY_DAYS = 14    # an older saved copy is named in the weekly's summary (weekly_update.sh reads the CLERK_LIST_STALE line)

# Data sources — Senate legacy (third-party)
SENATE_STOCK_DATA = "https://raw.githubusercontent.com/timothycarambat/senate-stock-watcher-data/master/aggregate/all_transactions.json"

# Data sources — House indexes
HOUSE_FD_ZIP_BASE = "https://disclosures-clerk.house.gov/public_disc/financial-pdfs"
HOUSE_FD_YEARS = list(range(2008, 2027))  # STOCK Act was 2012, but data goes back further

# Data sources — Senate eFD (official)
EFD_ROOT = "https://efdsearch.senate.gov"
EFD_LANDING_URL = f"{EFD_ROOT}/search/home/"
EFD_SEARCH_URL = f"{EFD_ROOT}/search/"
EFD_REPORTS_URL = f"{EFD_ROOT}/search/report/data/"
EFD_BATCH_SIZE = 100
EFD_REPORT_TYPE_PTR = "[11]"  # Report type 11 = Periodic Transaction Report
# Re-authentication cap (relay datadawn orange #9 item 1, decisions_log §551 A): on 2026-10-24 a 403 on every search
# re-logged in 975 times in 4 minutes with no delay, until RecursionError. Was at most 3 per run (30/60/120 s).
# Relay datadawn blue #1 item 2 (session f3e0deb8; orange 15e80665's #21 option (b), tightened; the owner's July words
# "we stop period", input in §1050 that no section applies to this step, decisions_log :47874): the eFD phase stops
# at the first refusal. A plain 403 (a
# session may simply have expired) gets ONE re-login per run, after 30 s; a 403 after it ends the phase. Akamai's block
# page ends it with no re-login; a 429 ends it; 5 requests in a row unavailable end it. Tests:
# selftest_efd_reauth_cap.py and selftest_efd_block_paths.py.
EFD_MAX_REAUTH = 1
EFD_REAUTH_BACKOFF = (30,)
EFD_TIMEOUT = 60                 # seconds; every eFD request carries one, so a hang counts as unavailable
EFD_UNAVAILABLE_IN_A_ROW = 5     # a 5xx, a timeout or a refused connection, this many in a row, ends the phase
                                 # (as green's APHIS stop, round 3); any other answer resets the count
# Akamai's refusal (decisions_log §813, measured 11-01: `Server: AkamaiGHost`, an `X-Reference-Error` header, an
# "Access Denied" page with an errors.edgesuite.net reference). Answered by Akamai = a block page at any status; the
# page markers are read only at 4xx/5xx (the markers orange 15e80665's 12-19 probe greps for).
EFD_BLOCK_BODY_MARKERS = ("edgesuite", "access denied", "reference #", "akamai")

# Data sources — House PTR PDFs
PTR_PDF_URL = "https://disclosures-clerk.house.gov/public_disc/ptr-pdfs/{year}/{doc_id}.pdf"

# Rate limiting
RATE_LIMIT = 1.0  # seconds between requests for eFD and House PDFs
CHECKPOINT_INTERVAL = 50

# House PTR amount range normalization
AMOUNT_RANGES = [
    "$1 - $1,000",
    "$1,001 - $15,000",
    "$15,001 - $50,000",
    "$50,001 - $100,000",
    "$100,001 - $250,000",
    "$250,001 - $500,000",
    "$500,001 - $1,000,000",
    "$1,000,001 - $5,000,000",
    "$5,000,001 - $25,000,000",
    "$25,000,001 - $50,000,000",
    "$50,000,001+",
]

# House PTR owner codes
OWNER_CODES = {"SP": "Spouse", "JT": "Joint", "DC": "Dependent Child"}


# === Logging ===
LOG_DIR.mkdir(parents=True, exist_ok=True)
log = logging.getLogger("congress_stocks")
log.setLevel(logging.INFO)
_fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s")
_fh = logging.FileHandler(LOG_DIR / "congress_stocks.log")
_fh.setFormatter(_fmt)
log.addHandler(_fh)
try:
    _sh = logging.StreamHandler(sys.stdout)
    _sh.setFormatter(_fmt)
    log.addHandler(_sh)
except Exception:
    pass


# === Signal handling ===
_shutdown = False


def _handle_signal(signum, frame):
    global _shutdown
    log.warning("Shutdown signal received, finishing current item...")
    _shutdown = True


signal.signal(signal.SIGINT, _handle_signal)
signal.signal(signal.SIGTERM, _handle_signal)


# === Shared session ===

def create_session():
    """Create requests session with retry logic."""
    session = requests.Session()
    retries = Retry(total=3, backoff_factor=2, status_forcelist=[500, 502, 503, 504])
    session.mount("https://", HTTPAdapter(max_retries=retries))
    session.headers.update({"User-Agent": USER_AGENT})
    return session


# ═══════════════════════════════════════════════════════════════════════════════
# Phase: Members
# ═══════════════════════════════════════════════════════════════════════════════

def read_clerk_list(data):
    """(IDs of sitting members, {ID of a member who left: ISO date}) from the Clerk's MemberData.xml. Raises ValueError if it can't be the whole list."""
    root = ET.fromstring(data)
    sitting = {(b.text or "").strip() for b in root.findall("members/member/member-info/bioguideID")} - {""}
    if len(sitting) < 400:
        raise ValueError(f"only {len(sitting)} sitting members")
    left = {}
    for p in root.findall("members/member/predecessor-info"):
        day = p.find("pred-vacate-date")
        try:
            left[(p.findtext("pred-memindex") or "").strip()] = datetime.strptime(day.get("date"), "%Y%m%d").strftime("%Y-%m-%d")
        except (AttributeError, TypeError, ValueError):
            continue
    return sitting, {b: d for b, d in left.items() if b and b not in sitting}


def mark_house_departures(session, members, term_start):
    """congress-legislators can list a member for weeks after they leave. Where the House Clerk says a House member left during the present term,
    the member becomes not current, last_served the day the seat fell vacant. If the Clerk's list can't be had, the last good copy is used;
    without a readable one, members stay as the source has them. Never raises for the list or its copy."""
    kept = OUTPUT_DIR / "clerk_member_data.xml"
    try:
        resp = session.get(CLERK_MEMBERS, timeout=60)
        resp.raise_for_status()
        sitting, left = read_clerk_list(resp.content)
    except (requests.RequestException, ET.ParseError, ValueError) as e:
        why = f"House Clerk's member list not read ({type(e).__name__}: {e})"
        try:
            sitting, left = read_clerk_list(kept.read_bytes())
            saved = date.fromtimestamp(kept.stat().st_mtime)
            log.warning(f"  {why}; using the copy saved {saved}")
            if (date.today() - saved).days > CLERK_COPY_DAYS:
                log.warning(f"  CLERK_LIST_STALE: House Clerk's member list last read {saved}, over {CLERK_COPY_DAYS} days ago; members who left since then may show as current")
        except (OSError, ET.ParseError, ValueError) as e2:
            log.warning(f"  {why}, and no readable copy ({type(e2).__name__}); members who left are not checked")
            log.warning("  CLERK_LIST_STALE: House Clerk's member list not read and no readable copy kept; members who left may show as current")
            return
    else:
        try:
            new = kept.with_suffix(".tmp")
            new.write_bytes(resp.content)
            os.replace(new, kept)
        except OSError as e:
            log.warning(f"  House Clerk's member list read, but its copy wasn't saved ({type(e).__name__})")
    house = [m for m in members if m["is_current"] and m["chamber"] == "House"]
    for m in house:
        day = left.get(m["bioguide_id"])
        if day and term_start[m["bioguide_id"]] <= day <= m["last_served"]:
            m["is_current"], m["last_served"] = False, day
            log.info(f"  Left the House, says the Clerk: {m['bioguide_id']} on {day}")
    unknown = sorted(m["bioguide_id"] for m in house if m["is_current"] and m["bioguide_id"] not in sitting)
    if unknown:
        log.warning(f"  {len(unknown)} current House members aren't on the Clerk's list, which gives no departure for them: {', '.join(unknown[:10])}")


def save_senate_ids(current, historical):
    """lis_crosswalk.json: the Senate's own ID for a senator -> bioguide ID. 05 links Senate votes to members with it, so it is brought up to
    date from each week's lists. An ID they no longer carry stays. Never raises for this file."""
    kept, new, notes = OUTPUT_DIR / "lis_crosswalk.json", {}, []
    try:
        old = json.loads(kept.read_text())
        old = old if isinstance(old, dict) else {}
    except (OSError, ValueError):
        old = {}
    for leg in current + historical:
        ids = leg.get("id", {})
        lis, bio = ids.get("lis"), ids.get("bioguide")
        if lis and bio and new.setdefault(lis, bio) != bio:
            notes.append(f"{lis} is on two people, {new[lis]} and {bio}; {new[lis]} has it")
    notes += [f"{i} is no longer on the lists, kept for {old[i]}" for i in sorted(old.keys() - new.keys())]
    notes += [f"{i} was {old[i]}, now {new[i]}" for i in sorted(old.keys() & new.keys()) if old[i] != new[i]]
    notes += [f"{leg['id']['bioguide']} sits in the Senate without one, so their votes link to nobody" for leg in current
              if leg.get("id", {}).get("bioguide") and not leg["id"].get("lis") and (leg.get("terms") or [{}])[-1].get("type") == "sen"]
    out = {**old, **new}
    if out != old:
        try:
            tmp = kept.with_suffix(".tmp")
            tmp.write_text(json.dumps(out, indent=2, sort_keys=True))
            os.replace(tmp, kept)
            log.info(f"  Senate IDs: {len(out)}, {len(out.keys() - old.keys())} new")
        except OSError as e:
            tmp.unlink(missing_ok=True)
            notes.append(f"the list wasn't saved ({type(e).__name__})")
    if notes:
        log.warning(f"  {len(notes)} Senate ID note(s): " + "; ".join(notes[:10]))


def phase_members(session):
    """Download congress-legislators data and build unified member lookup."""
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    log.info("─" * 50)
    log.info("PHASE: Congress Members")
    log.info("─" * 50)
    log.info("Downloading congress-legislators data...")
    all_members = []
    term_start = {}
    lists = {}

    for url, label in [(LEGISLATORS_CURRENT, "current"), (LEGISLATORS_HISTORICAL, "historical")]:
        log.info(f"  Fetching {label} legislators...")
        resp = session.get(url, timeout=60)
        resp.raise_for_status()
        legislators = resp.json()
        log.info(f"  {label}: {len(legislators)} members")
        lists[label] = legislators

        # Save raw
        raw_file = OUTPUT_DIR / f"legislators-{label}.json"
        with open(raw_file, "w") as f:
            json.dump(legislators, f)

        for leg in legislators:
            bio_id = leg.get("id", {}).get("bioguide", "")
            if not bio_id:
                continue

            # Get name info
            name = leg.get("name", {})
            first = name.get("first", "")
            last = name.get("last", "")
            official_full = name.get("official_full", "")
            nickname = name.get("nickname", "")

            # Get ID mappings
            ids = leg.get("id", {})

            # Get most recent term info
            terms = leg.get("terms", [])
            latest_term = terms[-1] if terms else {}
            first_term = terms[0] if terms else {}
            if label == "current":
                term_start[bio_id] = latest_term.get("start", "")

            # Build all name variants for matching
            name_variants = set()
            name_variants.add(f"{first} {last}")
            if official_full:
                name_variants.add(official_full)
            if nickname:
                name_variants.add(f"{nickname} {last}")
            # Add middle name variant
            middle = name.get("middle", "")
            if middle:
                name_variants.add(f"{first} {middle} {last}")
                name_variants.add(f"{first} {middle[0]}. {last}")
            # Add suffix
            suffix = name.get("suffix", "")
            if suffix:
                name_variants.add(f"{first} {last} {suffix}")
                name_variants.add(f"{first} {last}, {suffix}")

            member = {
                "bioguide_id": bio_id,
                "first_name": first,
                "last_name": last,
                "full_name": official_full or f"{first} {last}",
                "nickname": nickname,
                "party": latest_term.get("party", ""),
                "state": latest_term.get("state", ""),
                "chamber": "Senate" if latest_term.get("type") == "sen" else "House",
                "district": latest_term.get("district"),
                "first_served": first_term.get("start", ""),
                "last_served": latest_term.get("end", ""),
                "is_current": label == "current",
                # ID mappings — only federal-source IDs (FEC, LoC THOMAS, LIS)
                # retained per bestpractices/data_sourcing_policy.md. NGO and
                # encyclopedic crosswalks (OpenSecrets, GovTrack, Vote Smart,
                # Ballotpedia, Wikipedia) are not propagated.
                "fec_ids": json.dumps(ids.get("fec", [])),
                "thomas_id": ids.get("thomas", ""),
                # Name variants for fuzzy matching
                "name_variants": json.dumps(sorted(name_variants)),
                # Birthday for disambiguation
                "birthday": leg.get("bio", {}).get("birthday", ""),
                "gender": leg.get("bio", {}).get("gender", ""),
            }
            all_members.append(member)

    # Deduplicate by bioguide_id (current takes priority)
    seen = {}
    for m in all_members:
        bid = m["bioguide_id"]
        if bid not in seen or m["is_current"]:
            seen[bid] = m
    members = list(seen.values())
    mark_house_departures(session, members, term_start)
    save_senate_ids(lists["current"], lists["historical"])

    # Save processed
    output_file = OUTPUT_DIR / "members_lookup.json"
    with open(output_file, "w") as f:
        json.dump(members, f)

    current_count = sum(1 for m in members if m["is_current"])
    log.info(f"  Total unique members: {len(members)} ({current_count} current)")
    log.info(f"  Saved: {output_file}")

    return members


# ═══════════════════════════════════════════════════════════════════════════════
# Phase: Senate eFD (official source, preferred)
# ═══════════════════════════════════════════════════════════════════════════════

class EFDGiveUp(RuntimeError):
    """The eFD phase gives up this run: the site still answers 403 after EFD_MAX_REAUTH re-authentications, or more
    than 20 report pages failed (relay datadawn blue #28 item 1). main() handles any other exception raised inside
    the phase the same way: the phase stops, the other phases run, exit 1 at the end."""


class EFDAgreementRefused(EFDGiveUp):
    """The usage-agreement POST was refused (HTTP 4xx/5xx), so the session is not authenticated. A subclass of
    EFDGiveUp, so the run handles it the same way: the eFD phase stops, the other phases run, exit 1 at the end
    (relay datadawn orange #4 item 2, session 5117a9c2; test: selftest_efd_reauth_cap.py's agree403 leg)."""


class EFDLandingRefused(EFDGiveUp):
    """The eFD landing page answered HTTP 4xx/5xx, at the start or at a re-login, so the session cannot authenticate.
    A subclass of EFDGiveUp, so the run handles it the same way: the eFD phase stops at once (the page is not asked
    again this run), the House phases still run, exit 1 at the end. Before, the refusal raised an HTTPError main()
    does not catch, and the House phases did not run (relay datadawn blue #27 item 2, measured by relay datadawn
    orange #38; test: selftest_efd_block_paths.py's landing403, landing503 and search403 legs)."""


class EFDBlocked(EFDGiveUp):
    """Akamai answered (its block page), or the site answered 401 or 429: the eFD phase stops at once, with no re-login
    (relay datadawn blue #1 item 2, session f3e0deb8; test: selftest_efd_block_paths.py's searchblock, pageblock and
    pages429 legs)."""


class EFDUnavailable(EFDGiveUp):
    """EFD_UNAVAILABLE_IN_A_ROW requests in a row were unavailable (a 5xx, a timeout, a refused connection): the eFD
    phase stops (relay datadawn blue #1 item 2; test: selftest_efd_block_paths.py's pages500, pages500reset and
    pagetimeout legs)."""


def efd_block_page(r):
    """True when Akamai answered: its server or reference header at any status, or its page markers at 4xx/5xx."""
    h = {str(k).lower(): str(v) for k, v in (getattr(r, "headers", None) or {}).items()}
    if "akamaighost" in h.get("server", "").lower() or "x-reference-error" in h:
        return True
    if r.status_code >= 400:
        body = (getattr(r, "text", "") or "")[:65536].lower()
        return any(m in body for m in EFD_BLOCK_BODY_MARKERS)
    return False


class EFDSession:
    """Manages authenticated session with efdsearch.senate.gov."""

    def __init__(self):
        self.session = requests.Session()
        self.session.headers.update({
            "User-Agent": USER_AGENT
        })
        self.csrf_token = None
        self.reauth_count = 0
        self.unavailable = 0          # requests in a row unavailable (EFD_UNAVAILABLE_IN_A_ROW)
        self._authenticate()

    def _note_unavailable(self, where, why):
        self.unavailable += 1
        if self.unavailable >= EFD_UNAVAILABLE_IN_A_ROW:
            raise EFDUnavailable(f"Senate eFD gave up: {self.unavailable} requests in a row unavailable "
                                 f"(last: {where}, {why})")

    def _send(self, method, url, where, **kw):
        """Every eFD request goes through here: a timeout on each; Akamai's block page or a 429 ends the phase at once
        (EFDBlocked); a 5xx, a timeout or a refused connection counts toward EFD_UNAVAILABLE_IN_A_ROW (EFDUnavailable
        at the limit; below it the answer, or the error, goes back to the caller as before); any other answer resets
        the count. A 403 is left to the caller (one re-login per run)."""
        kw.setdefault("timeout", EFD_TIMEOUT)
        try:
            r = getattr(self.session, method)(url, **kw)
        except (requests.exceptions.ConnectionError, requests.exceptions.Timeout) as e:
            self._note_unavailable(where, type(e).__name__)
            raise
        if efd_block_page(r):
            raise EFDBlocked(f"Senate eFD gave up: {where} answered a block page (HTTP {r.status_code}); "
                             f"no re-login, the phase stops at the first refusal")
        if r.status_code in (401, 429):
            raise EFDBlocked(f"Senate eFD gave up: {where} answered HTTP {r.status_code}; the phase stops at the first "
                             f"refusal")
        if r.status_code >= 500:
            self._note_unavailable(where, f"HTTP {r.status_code}")
        else:
            self.unavailable = 0
        return r

    def _reauthenticate(self, where):
        """Re-authenticate after a plain 403, at most EFD_MAX_REAUTH times per run (once), after its wait; then raise
        EFDGiveUp."""
        if self.reauth_count >= EFD_MAX_REAUTH:
            raise EFDGiveUp(f"Senate eFD gave up: {where} answered 403 after the run's "
                            f"{EFD_MAX_REAUTH} re-login; the phase stops")
        delay = EFD_REAUTH_BACKOFF[self.reauth_count]
        self.reauth_count += 1
        log.warning(f"Session expired ({where}), re-authenticating "
                    f"{self.reauth_count}/{EFD_MAX_REAUTH} after {delay} s...")
        time.sleep(delay)
        self._authenticate()

    def _authenticate(self):
        """Accept the usage agreement and get CSRF token."""
        # Step 1: Get landing page
        r = self._send("get", EFD_LANDING_URL, "landing page")
        if r.status_code >= 400:
            raise EFDLandingRefused(f"Senate eFD refused the landing page: HTTP {r.status_code}")

        # Step 2: Extract form CSRF token
        m = re.search(r'csrfmiddlewaretoken" value="([^"]+)', r.text)
        if not m:
            raise RuntimeError("Could not find CSRF token on landing page")
        form_csrf = m.group(1)

        # Step 3: Accept agreement. Its answer is checked: the landing page alone can set the CSRF cookie that
        # step 4 reads, so a refused agreement used to log "Authenticated" anyway.
        agreed = self._send(
            "post", EFD_LANDING_URL, "usage agreement",
            data={
                "csrfmiddlewaretoken": form_csrf,
                "prohibition_agreement": "1",
            },
            headers={"Referer": EFD_LANDING_URL},
        )
        if agreed.status_code >= 400:
            raise EFDAgreementRefused(f"Senate eFD refused the usage agreement: HTTP {agreed.status_code}")

        # Step 4: Get cookie-based CSRF token for API calls
        self.csrf_token = self.session.cookies.get(
            "csrftoken", self.session.cookies.get("csrf")
        )
        if not self.csrf_token:
            raise RuntimeError("Could not get CSRF cookie after agreement")

        log.info("Authenticated with efdsearch.senate.gov")

    def search_reports(self, start=0, length=EFD_BATCH_SIZE, start_date="01/01/2012 00:00:00"):
        """Search for PTR filings. Returns (total_count, list_of_reports)."""
        while True:
            r = self._send(
                "post", EFD_REPORTS_URL, "report search",
                data={
                    "start": str(start),
                    "length": str(length),
                    "report_types": EFD_REPORT_TYPE_PTR,
                    "filer_types": "[]",
                    "submitted_start_date": start_date,
                    "submitted_end_date": "",
                    "candidate_state": "",
                    "senator_state": "",
                    "office_id": "",
                    "first_name": "",
                    "last_name": "",
                    "csrfmiddlewaretoken": self.csrf_token,
                },
                headers={"Referer": EFD_SEARCH_URL},
            )
            if r.status_code != 403:
                break
            self._reauthenticate("report search")

        r.raise_for_status()
        data = r.json()
        return data["recordsTotal"], data["data"]

    def fetch_report(self, report_url):
        """Fetch and parse a single PTR report page. Returns list of transactions."""
        full_url = f"{EFD_ROOT}{report_url}" if report_url.startswith("/") else report_url

        r = self._send("get", full_url, "report page")
        if r.status_code == 403 or r.url == EFD_LANDING_URL:
            self._reauthenticate("report page")
            r = self._send("get", full_url, "report page (after the re-login)")
            if r.status_code == 403 or r.url == EFD_LANDING_URL:
                raise EFDGiveUp("Senate eFD gave up: a report page still answers 403 after the run's one re-login; "
                                "the phase stops")

        r.raise_for_status()

        soup = BeautifulSoup(r.text, "html.parser")
        table = soup.find("table")
        if not table:
            return []

        transactions = []
        headers = [th.get_text(strip=True).lower() for th in table.find_all("th")]

        for row in table.find_all("tr")[1:]:  # Skip header row
            cells = [td.get_text(strip=True) for td in row.find_all("td")]
            if len(cells) < 7:
                continue

            tx = {}
            for i, h in enumerate(headers):
                if i < len(cells):
                    val = cells[i]
                    if val == "--":
                        val = ""
                    tx[h] = val

            transactions.append({
                "transaction_date": _clamp_future_date(tx.get("transaction date", "")),
                "owner": tx.get("owner", ""),
                "ticker": tx.get("ticker", ""),
                "asset_name": tx.get("asset name", ""),
                "asset_type": tx.get("asset type", ""),
                "transaction_type": tx.get("type", ""),
                "amount": tx.get("amount", ""),
                "comment": tx.get("comment", ""),
            })

        return transactions


def _parse_efd_report_listing(row):
    """Parse a single row from the Senate eFD search results.

    Row format: [first_name, last_name, filer_name, report_link_html, date_filed]
    """
    first_name = row[0]
    last_name = row[1]
    filer_name = row[2]  # e.g., "Hagerty, Bill (Senator)"
    link_html = row[3]
    date_filed = row[4]

    # Extract URL from the <a> tag
    m = re.search(r'href="([^"]+)"', link_html)
    report_url = m.group(1) if m else ""

    # Extract report title
    m2 = re.search(r'>([^<]+)<', link_html)
    report_title = m2.group(1) if m2 else ""

    # Extract UUID from URL
    uuid_match = re.search(r'ptr/([0-9a-f-]+)/', report_url)
    report_id = uuid_match.group(1) if uuid_match else ""

    return {
        "report_id": report_id,
        "first_name": first_name,
        "last_name": last_name,
        "filer_name": filer_name,
        "report_url": report_url,
        "report_title": report_title,
        "date_filed": date_filed,
    }


def _load_efd_state():
    """Load Senate eFD download state (completed report IDs)."""
    state_file = STOCK_DIR / "senate_efd" / "state.json"
    if state_file.exists():
        with open(state_file) as f:
            return json.load(f)
    return {"completed_reports": [], "transactions": []}


def _save_efd_state(state):
    """Save Senate eFD download state."""
    state_file = STOCK_DIR / "senate_efd" / "state.json"
    state_file.parent.mkdir(parents=True, exist_ok=True)
    # Atomic (queue #403): plain "w" truncates in place, so a crash mid-write
    # leaves partial JSON and the unguarded json.load() above then raises on
    # EVERY subsequent run -- the script dies, and per the pipeline contract a
    # download-script failure logs without aborting, so this source silently
    # stops updating. That is the decisions_log §23 staleness shape. tmp+replace
    # matches the pattern already used by 03_regs_gov_comments and the 990
    # backfills; this file was simply inconsistent with it.
    _tmp = str(state_file) + ".tmp"
    with open(_tmp, "w") as f:
        json.dump(state, f)
        f.flush()
        os.fsync(f.fileno())
    os.replace(_tmp, state_file)


def phase_senate_efd():
    """Download Senate eFD Periodic Transaction Reports (official source).

    Authenticates via CSRF token, fetches report listings in batches,
    then downloads individual report pages and extracts transaction rows.
    Rate limited to 1s between requests. Re-authenticates once per run on a plain 403; stops at the first refusal.
    """
    efd_dir = STOCK_DIR / "senate_efd"
    efd_dir.mkdir(parents=True, exist_ok=True)

    log.info("─" * 50)
    log.info("PHASE: Senate eFD (official source)")
    log.info("─" * 50)

    efd = EFDSession()

    # Step 1: Get all PTR report listings
    log.info("Fetching PTR report listings...")
    total, first_batch = efd.search_reports(start=0)
    log.info(f"  Total PTR filings: {total}")

    all_reports = []
    for row in first_batch:
        all_reports.append(_parse_efd_report_listing(row))

    offset = EFD_BATCH_SIZE
    while offset < total:
        if _shutdown:
            log.warning("Shutdown during listing fetch, saving progress...")
            break
        time.sleep(RATE_LIMIT)
        _, batch = efd.search_reports(start=offset)
        if not batch:
            break
        for row in batch:
            all_reports.append(_parse_efd_report_listing(row))
        offset += EFD_BATCH_SIZE
        if offset % 500 == 0:
            log.info(f"  Fetched {offset}/{total} listings...")

    log.info(f"  Got {len(all_reports)} report listings")

    # Save report index
    index_file = efd_dir / "report_index.json"
    with open(index_file, "w") as f:
        json.dump(all_reports, f, indent=2)

    # Step 2: Load state and download individual reports
    state = _load_efd_state()
    completed = set(state["completed_reports"])
    all_transactions = state.get("transactions", [])

    pending = [r for r in all_reports if r["report_id"] and r["report_id"] not in completed]
    log.info(f"Downloading {len(pending)} reports ({len(completed)} already done)...")

    errors = 0
    gave_up = None
    for i, report in enumerate(pending):
        if _shutdown:
            log.warning("Shutdown signal, saving state...")
            break

        try:
            time.sleep(RATE_LIMIT)
            txs = efd.fetch_report(report["report_url"])

            # Enrich transactions with senator info
            for tx in txs:
                tx["senator_first_name"] = report["first_name"]
                tx["senator_last_name"] = report["last_name"]
                tx["senator_filer_name"] = report["filer_name"]
                tx["report_id"] = report["report_id"]
                tx["date_filed"] = report["date_filed"]
                tx["source_url"] = f"{EFD_ROOT}{report['report_url']}"

            all_transactions.extend(txs)
            completed.add(report["report_id"])

            if (i + 1) % 50 == 0:
                log.info(f"  {i + 1}/{len(pending)} reports downloaded "
                         f"({len(all_transactions)} transactions so far)")
                # Save checkpoint
                state["completed_reports"] = list(completed)
                state["transactions"] = all_transactions
                _save_efd_state(state)

        except EFDGiveUp as e:
            gave_up = e  # save what we have, then let main() report it
            break
        except Exception as e:
            errors += 1
            log.warning(f"  Error on {report['report_id']}: {e}")
            if errors > 20:
                log.error("Too many errors, stopping")
                # The error cap ends the phase, so it is a give-up too: exit 1 at the end, where it used to exit 0
                # (relay datadawn blue #28 item 1; test: selftest_efd_block_paths.py's pages500 leg).
                gave_up = EFDGiveUp(f"Senate eFD gave up: {errors} report pages failed this run (last: {e})")
                break

    # Final save
    state["completed_reports"] = list(completed)
    state["transactions"] = all_transactions
    _save_efd_state(state)

    # Also save transactions as a clean JSON file
    output_file = efd_dir / "all_transactions.json"
    with open(output_file, "w") as f:
        json.dump(all_transactions, f, indent=2)

    log.info(f"  Done: {len(completed)} reports, {len(all_transactions)} transactions")
    log.info(f"  Errors: {errors}")
    log.info(f"  Output: {output_file}")

    # Summary stats
    senators = set()
    for tx in all_transactions:
        name = f"{tx.get('senator_first_name', '')} {tx.get('senator_last_name', '')}".strip()
        if name:
            senators.add(name)
    log.info(f"  Unique senators: {len(senators)}")

    # Date range
    dates = [tx["transaction_date"] for tx in all_transactions if tx.get("transaction_date")]
    if dates:
        log.info(f"  Date range: {min(dates)} to {max(dates)}")

    if gave_up is not None:
        raise gave_up


# ═══════════════════════════════════════════════════════════════════════════════
# Phase: House FD/PTR XML Indexes
# ═══════════════════════════════════════════════════════════════════════════════

def phase_house_index(session):
    """Download House financial disclosure XML indexes (annual ZIPs)."""
    STOCK_DIR.mkdir(parents=True, exist_ok=True)
    house_dir = STOCK_DIR / "house"
    house_dir.mkdir(exist_ok=True)

    log.info("─" * 50)
    log.info("PHASE: House FD/PTR XML Indexes")
    log.info("─" * 50)
    log.info("Downloading House financial disclosure indexes...")
    total_filings = 0

    for year in HOUSE_FD_YEARS:
        if _shutdown:
            log.warning("Shutdown signal, stopping index download...")
            break

        # Try FD (annual) and PTR (periodic transaction) files
        for suffix in ["FD", "PTR"]:
            url = f"{HOUSE_FD_ZIP_BASE}/{year}{suffix}.zip"
            try:
                resp = session.get(url, timeout=60)
                if resp.status_code == 404:
                    continue
                resp.raise_for_status()
            except requests.exceptions.RequestException:
                continue

            try:
                zf = zipfile.ZipFile(io.BytesIO(resp.content))
            except zipfile.BadZipFile:
                log.warning(f"  Bad ZIP for {year}{suffix}")
                continue

            # Find the XML file
            xml_files = [n for n in zf.namelist() if n.endswith(".xml")]
            if not xml_files:
                continue

            xml_data = zf.read(xml_files[0]).decode("utf-8", errors="replace")

            # Parse XML
            try:
                root = ET.fromstring(xml_data)
            except ET.ParseError:
                log.warning(f"  Parse error for {year}{suffix}")
                continue

            filings = []
            for member in root.findall(".//Member"):
                filing = {
                    "first_name": (member.findtext("First") or "").strip(),
                    "last_name": (member.findtext("Last") or "").strip(),
                    "prefix": (member.findtext("Prefix") or "").strip(),
                    "suffix": (member.findtext("Suffix") or "").strip(),
                    "filing_type": (member.findtext("FilingType") or "").strip(),
                    "state_district": (member.findtext("StateDst") or "").strip(),
                    "year": year,
                    "filing_date": (member.findtext("FilingDate") or "").strip(),
                    "doc_id": (member.findtext("DocID") or "").strip(),
                }
                # Build PDF URL for PTR filings
                if filing["doc_id"]:
                    filing["pdf_url"] = f"https://disclosures-clerk.house.gov/public_disc/ptr-pdfs/{year}/{filing['doc_id']}.pdf"
                    filing["member_name"] = f"{filing['first_name']} {filing['last_name']}".strip()
                    filing["chamber"] = "House"
                filings.append(filing)

            if filings:
                out_file = house_dir / f"{year}{suffix}.json"
                with open(out_file, "w") as f:
                    json.dump(filings, f)
                total_filings += len(filings)
                log.info(f"  {year}{suffix}: {len(filings)} filings")

    log.info(f"  Total House filings indexed: {total_filings:,}")
    return total_filings


# ═══════════════════════════════════════════════════════════════════════════════
# Phase: House PTR PDF Parsing
# ═══════════════════════════════════════════════════════════════════════════════

def _get_all_ptrs():
    """Load all PTR filing records from the House FD index files."""
    house_dir = STOCK_DIR / "house"
    ptrs = []
    for fd_file in sorted(house_dir.glob("*.json")):
        try:
            with open(fd_file) as f:
                filings = json.load(f)
        except (json.JSONDecodeError, OSError):
            continue

        year = fd_file.stem.replace("FD", "")
        for filing in filings:
            if filing.get("filing_type") != "P":
                continue
            doc_id = str(filing.get("doc_id", ""))
            if not doc_id:
                continue
            ptrs.append({
                "doc_id": doc_id,
                "year": int(year) if year.isdigit() else 0,
                "first_name": filing.get("first_name", ""),
                "last_name": filing.get("last_name", ""),
                "member_name": filing.get("member_name", ""),
                "state_district": filing.get("state_district", ""),
                "filing_date": filing.get("filing_date", ""),
            })
    return ptrs


def _download_pdf(doc_id, year, pdf_dir):
    """Download a PTR PDF. Returns path or None."""
    pdf_path = pdf_dir / f"{doc_id}.pdf"
    if pdf_path.exists() and pdf_path.stat().st_size > 2000:
        return pdf_path

    url = PTR_PDF_URL.format(year=year, doc_id=doc_id)
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": USER_AGENT})) as resp, open(pdf_path, "wb") as fh:
            fh.write(resp.read())
        if pdf_path.stat().st_size < 2000:
            pdf_path.unlink(missing_ok=True)
            return None
        return pdf_path
    except Exception:
        return None


def _is_scanned_pdf(pdf_path):
    """Check if a PDF is scanned (image-only, no extractable text)."""
    result = subprocess.run(
        ["pdftotext", str(pdf_path), "-"],
        capture_output=True, text=True, timeout=30,
    )
    # Scanned PDFs produce empty or near-empty text
    return len(result.stdout.strip()) < 50


def _extract_text(pdf_path):
    """Extract text from PDF using pdftotext -layout."""
    result = subprocess.run(
        ["pdftotext", "-layout", str(pdf_path), "-"],
        capture_output=True, text=True, timeout=30,
    )
    return result.stdout


def _normalize_amount(raw):
    """Normalize dollar amount to standard range format."""
    raw = raw.strip()
    if not raw:
        return ""
    # Remove extra spaces
    raw = re.sub(r"\s+", " ", raw)
    # Handle "Over $X" format
    if raw.lower().startswith("over "):
        return raw
    # Extract the two dollar values
    vals = re.findall(r"\$[\d,]+", raw)
    if not vals:
        return raw
    if len(vals) == 1 and raw.endswith("+"):
        return vals[0] + "+"
    if len(vals) >= 2:
        return f"{vals[0]} - {vals[1]}"
    # Single value — try to find matching standard range by lower bound
    lower = vals[0]
    for std in AMOUNT_RANGES:
        if std.startswith(lower + " "):
            return std
    return raw


def _clean_text(s):
    """Remove null bytes and other PDF artifacts from text."""
    # Replace null bytes and control chars (except newline/tab)
    return re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", s)


def _is_comment_line(s):
    """A transaction's Comments line ("Comments: ..." or the null-garbled "C : ..."): the filer's own words, kept as the
    comment and NEVER part of the asset (an asset or ticker read out of a comment is the Torres 20034224 / Rouzer
    20033759 defect; relay datadawn blue #9 item 2, decisions 145 and 146, decisions_log §1001)."""
    cleaned = _clean_text(s)
    return bool(re.match(r"^\s*(?:C\s+|Comments?\s*):\s", cleaned, re.IGNORECASE)) and not re.match(r"^\s*C\s+S\b", cleaned)


def _extract_comment(s):
    m = re.match(r"^\s*(?:C\s+|Comments?\s*):\s*(.*)$", _clean_text(s), re.IGNORECASE)
    return m.group(1).strip() if m else ""


def _extract_filing_status(s):
    """The transaction's Filing Status ("New" / "Amended") from its metadata line, or "" when the line isn't one."""
    cleaned = _clean_text(s)
    m = re.search(r"(?:FILING|Filing|FILINg|FIlINg)\s*(?:STATUS|STATuS|Status|sTaTus)\s*:\s*([A-Za-z]+)", cleaned, re.IGNORECASE)
    if not m:
        m = re.match(r"^\s*F\s+S\s+:\s*([A-Za-z]+)", cleaned)
    return m.group(1).capitalize() if m else ""


def _is_metadata_line(s):
    """Check if a line is filing metadata (Filing Status, Subholding, Description)."""
    cleaned = _clean_text(s)
    # Filing Status: New / Amended
    if re.search(r"(?:FILING|Filing|FILINg|FIlINg)\s*(?:STATUS|STATuS|Status|sTaTus)", cleaned, re.IGNORECASE):
        return True
    # Subholding Of: ...
    if re.search(r"(?:SUBHOLDING|SUbHoLDINg|Subholding)\s*(?:OF|oF|Of)", cleaned, re.IGNORECASE):
        return True
    # Description: ... (CUSIP)
    if re.search(r"(?:DESCRIPTION|Description|D\w+tion)\s*:", cleaned, re.IGNORECASE):
        return True
    # Also match the garbled null-byte versions: "F S : New", "S O : ..."
    # These have null bytes between letters in the original
    if re.match(r"^\s*F\s+S\s+:\s*\w", cleaned):
        return True
    if re.match(r"^\s*S\s+O\s*:\s", cleaned):
        return True
    if re.match(r"^\s*D\s+:\s", cleaned):
        return True
    return False


def _extract_subholding(s):
    """Extract subholding value from a metadata line."""
    cleaned = _clean_text(s)
    m = re.search(r"(?:SUBHOLDING|SUbHoLDINg|Subholding)\s*(?:OF|oF|Of)\s*:\s*(.+)", cleaned, re.IGNORECASE)
    if m:
        return m.group(1).strip()
    m = re.search(r"S\s+O\s*:\s*(.+)", cleaned)
    if m:
        return m.group(1).strip()
    return ""


def _extract_description(s):
    """Extract description/CUSIP from a metadata line."""
    cleaned = _clean_text(s)
    m = re.search(r"(?:DESCRIPTION|Description|D\w+tion)\s*:\s*(.+)", cleaned, re.IGNORECASE)
    if m:
        return m.group(1).strip()
    m = re.search(r"D\s+:\s*(.+)", cleaned)
    if m:
        return m.group(1).strip()
    return ""


def _find_tx_type(line, dates, tx_types):
    """Find transaction type before the given date pair. Returns (tx_type, position)."""
    first_date_pos = line.find(dates[0])
    pre_date = line[:first_date_pos]

    for tt in tx_types:
        pattern = re.escape(tt)
        m = re.search(r"(?:^|\s)" + pattern + r"\s*$", pre_date)
        if m:
            return tt, m.start()

    # Try case-insensitive for older PDFs with rendering quirks
    for tt in tx_types:
        pattern = re.escape(tt)
        m = re.search(r"(?:^|\s)" + pattern + r"\s*$", pre_date, re.IGNORECASE)
        if m:
            return tt[0].upper() + tt[1:], m.start()

    return "", -1


def _parse_transactions(text):
    """Parse pdftotext -layout output to extract transactions.

    Strategy: Each transaction starts on a line containing a transaction type
    (P, S, E, or their partial variants) followed by two dates (MM/DD/YYYY).
    The asset description is to the left of the transaction type.
    The amount is to the right of the dates, possibly continuing on the next line.
    """
    if not text or len(text.strip()) < 50:
        return None  # Scanned PDF

    # Clean null bytes throughout
    text = _clean_text(text)
    lines = text.split("\n")
    transactions = []

    # Extract filer info
    filer_name = ""
    state_district = ""
    for line in lines[:25]:
        m = re.search(r"[Nn]ame:\s+(?:Hon\.\s+)?(.+?)$", line)
        if m:
            filer_name = m.group(1).strip()
        m = re.search(r"State/District:\s*(\S+)", line, re.IGNORECASE)
        if m:
            state_district = m.group(1).strip()

    date_re = r"(\d{1,2}/\d{1,2}/\d{4})"
    # Transaction type patterns — check longer patterns first
    tx_types = ["S (partial)", "E (partial)", "P (partial)", "P", "S", "E"]

    i = 0
    while i < len(lines):
        line = lines[i]

        # Skip header/footer/boilerplate lines
        if re.match(
            r"\s*(ID\s+Owner|Filing ID|Clerk of|"
            r"F\s+I$|[Nn]ame:|[Ss]tatus:|State/|"
            r"[PT]$|"
            r"\* For the|A\s+C\s+D|I\s+P\s+O|"
            r"[CI]\s+[SV]\s*$|I CERTIFY|Digitally Signed|"
            r"I\s+V\s+D|"
            r"[Cc]ertification|[Ii]nitial [Pp]ublic|[Aa]sset [Cc]lass|"
            r"Yes\s+No|"
            r"P\s+T\s+R|"  # Header "Periodic Transaction Report"
            r"P\s+erioDic)",
            line, re.IGNORECASE
        ):
            i += 1
            continue

        # Skip metadata lines that appear between transactions
        if _is_metadata_line(line):
            i += 1
            continue

        # Find lines with two dates — these are transaction lines
        all_dates = re.findall(date_re, line)
        if len(all_dates) < 2:
            i += 1
            continue

        # Try first-two dates (works for 99% of cases), then fall back
        # to last-two dates if tx type not found (handles dates in asset names,
        # e.g., PUT options with expiration dates).
        dates = all_dates[:2]
        tx_type, tx_type_pos = _find_tx_type(line, dates, tx_types)

        if not tx_type and len(all_dates) > 2:
            # Fallback: try last two dates (asset description contains a date)
            dates = all_dates[-2:]
            tx_type, tx_type_pos = _find_tx_type(line, dates, tx_types)

        # Asset description is everything before the transaction type
        if tx_type_pos > 0:
            asset_line = line[:tx_type_pos].strip()
        else:
            first_date_pos = line.find(dates[0])
            asset_line = line[:first_date_pos].strip()

        # Newer PTRs print a 10-digit transaction ID first (on amended transactions at least). Keep it, and take it off
        # the asset line BEFORE the owner code, which it would otherwise hide (Carol Devine Miller 20033779:
        # "2000134514 SP Pfizer" was served as owner Self; relay datadawn blue #9 item 2, decisions_log §1001).
        transaction_id = ""
        id_m = re.match(r"^(\d{10})\s+", asset_line)
        if id_m:
            transaction_id = id_m.group(1)
            asset_line = asset_line[id_m.end():].strip()

        # Extract owner code from the beginning of asset_line
        owner = "Self"
        owner_m = re.match(r"^(SP|JT|DC)\s+", asset_line)
        if owner_m:
            owner = OWNER_CODES.get(owner_m.group(1), owner_m.group(1))
            asset_line = asset_line[owner_m.end():].strip()

        # Amount — everything after the second (notification) date on this line
        second_date_pos = line.find(dates[1], line.find(dates[0]) + len(dates[0]))
        if second_date_pos < 0:
            second_date_pos = line.rfind(dates[1])
        after_dates = line[second_date_pos + len(dates[1]):]
        # Strip checkbox artifacts (c, d, e, f, g) from end of line
        after_dates_clean = re.sub(r"\s+[cdefg]\s*$", "", after_dates)
        # Check for "Over $X" format (e.g., "Spouse/DC Over $1,000,000")
        over_match = re.search(r"[Oo]ver\s+(\$[\d,]+)", after_dates_clean)
        # "Over" may appear without the dollar amount (split to next line)
        amount_is_over = bool(re.search(r"[Oo]ver\s*$", after_dates_clean.strip()))
        if over_match:
            amount = "Over " + over_match.group(1)
        else:
            amount_match = re.search(r"(\$[\d,]+(?:\s*-\s*\$[\d,]+|\+)?)", after_dates_clean)
            amount = amount_match.group(1).strip() if amount_match else ""
        # Check if amount is split across lines: "$X,XXX -" without "$Y,YYY" after it
        amount_incomplete = bool(
            re.search(r"\$[\d,]+\s*-", after_dates_clean)
            and not re.search(r"\$[\d,]+\s*-\s*\$[\d,]+", after_dates_clean)
        )

        # Collect continuation lines for this transaction
        j = i + 1
        asset_continuation = []
        subholding = ""
        description = ""
        filing_status = ""
        comment = ""
        # Which free-text field a plain line continues: after a Description or Comments line, plain lines until the
        # block ends belong to THAT field, never to the asset (Rose 20035445: the correction's second line carried
        # "(SMCWX)", which became the ticker; relay datadawn blue #9 item 2, decisions_log §1001).
        in_field = ""

        while j < len(lines):
            next_line = lines[j]
            stripped = next_line.strip()

            # Empty line = potential end of transaction block. But when the asset fits on one line, pdftotext puts a
            # blank line between the transaction and its own Filing Status / Subholding / Description / Comments lines,
            # and ending the block there lost them (Taylor 20033918's Kroger, 20033916's AT&T, Home Depot, Kroger, P&G,
            # Visa: no account). Metadata always follows its own transaction, so a blank line followed by a metadata
            # or comment line continues this block.
            if not stripped:
                k = j + 1
                while k < len(lines) and not lines[k].strip():
                    k += 1
                if k < len(lines) and (_is_metadata_line(lines[k]) or _is_comment_line(lines[k])) \
                        and len(re.findall(date_re, lines[k])) < 2:
                    j = k
                    continue
                j = k
                break

            # Comments line: the filer's words, kept as the comment, never the asset.
            if _is_comment_line(next_line):
                comment = _extract_comment(next_line)
                in_field = "comment"
                j += 1
                continue

            # Column header repeated on new page — skip header block
            if re.match(r"\s*ID\s+Owner", stripped, re.IGNORECASE):
                j += 1
                while j < len(lines):
                    s = lines[j].strip()
                    if not s or re.match(r"(Type|Date|\$200|Gains)", s, re.IGNORECASE):
                        j += 1
                    else:
                        break
                continue

            # Metadata lines — extract info but don't add to asset name
            if _is_metadata_line(next_line):
                fs = _extract_filing_status(next_line)
                if fs:
                    filing_status = fs
                sub = _extract_subholding(next_line)
                if sub:
                    subholding = sub
                desc = _extract_description(next_line)
                if desc:
                    description = desc
                in_field = "description" if desc else ""
                j += 1
                continue

            # Check if this is a new transaction (has two dates)
            if len(re.findall(date_re, stripped)) >= 2:
                break

            # Checkbox artifacts (single letters from cap gains column)
            if re.match(r"^[cdefg](\s+[cdefg])*\s*$", stripped):
                j += 1
                continue

            # Footer/boilerplate lines
            if re.match(r"\s*(Yes|No|\*\s*For|I CERTIFY|Digitally|L\s*:\s*US|Owner:)", stripped, re.IGNORECASE):
                j += 1
                continue

            # Dollar amount on its own line — amount continuation
            dollar_only = re.match(r"^\s*(\$[\d,]+)\s*$", stripped)
            if dollar_only:
                if amount_incomplete or (amount and amount.rstrip().endswith("-")):
                    # Complete the split amount
                    amount = amount.rstrip(" -") + " - " + dollar_only.group(1)
                    amount_incomplete = False
                elif amount_is_over:
                    amount = "Over " + dollar_only.group(1)
                    amount_is_over = False
                elif not amount:
                    amount = dollar_only.group(1)
                j += 1
                continue

            # Asset continuation with embedded dollar amount (multi-line split)
            # e.g., "[ST]                                                  $100,000"
            if amount_incomplete:
                em = re.search(r"(\$[\d,]+)", stripped)
                if em:
                    amount = amount.rstrip(" -") + " - " + em.group(1)
                    amount_incomplete = False
                    # Rest of the line is asset continuation
                    rest = stripped.replace(em.group(0), "").strip()
                    if rest and not _is_metadata_line(rest):
                        asset_continuation.append(rest)
                    j += 1
                    continue

            # A wrapped Description or Comments line continues that field, never the asset.
            if in_field == "description":
                description = (description + " " + stripped).strip()
                j += 1
                continue
            if in_field == "comment":
                comment = (comment + " " + stripped).strip()
                j += 1
                continue

            # Asset name continuation (e.g., "[ST]" on next line, or bond details)
            asset_continuation.append(stripped)
            j += 1

        # Build full asset name from main line + continuation
        full_asset = asset_line
        for cont in asset_continuation:
            full_asset += " " + cont

        # Clean up asset name
        full_asset = re.sub(r"\s+", " ", full_asset).strip()
        # Remove trailing checkbox artifacts
        full_asset = re.sub(r"\s+[cdefg](\s+[cdefg])*\s*$", "", full_asset)

        # Extract ticker from asset name (case-insensitive for older PDFs)
        ticker = ""
        ticker_m = re.search(r"\(([A-Za-z][A-Za-z0-9.]{0,9})\)", full_asset)
        if ticker_m:
            ticker = ticker_m.group(1).upper()

        # Extract asset type code [ST], [CS], [OP], [OT], [GS], etc.
        asset_type = ""
        atype_m = re.search(r"\[([A-Z]{2})\]", full_asset)
        if atype_m:
            asset_type = atype_m.group(1)

        amount = _normalize_amount(amount)

        tx = {
            "asset_name": full_asset,
            "ticker": ticker,
            "asset_type": asset_type,
            "transaction_type": tx_type,
            "transaction_date": _clamp_future_date(dates[0]),
            "notification_date": dates[1],
            "amount": amount,
            "owner": owner,
            "subholding": subholding,
            "description": description,
            "filing_status": filing_status,      # "New" / "Amended" as printed; "" when the PTR prints none
            "transaction_id": transaction_id,    # the 10-digit ID where printed, else ""
            "comment": comment,
            "filer_name": filer_name,
            "state_district": state_district,
        }
        transactions.append(tx)

        i = j

    return transactions


def _load_ptr_state():
    """Load House PTR download/parse state."""
    state_file = STOCK_DIR / "house_ptrs" / "state.json"
    if state_file.exists():
        with open(state_file) as f:
            return json.load(f)
    return {"completed": [], "failed": [], "scanned": []}


def _save_ptr_state(state):
    """Save House PTR state to disk."""
    state_file = STOCK_DIR / "house_ptrs" / "state.json"
    state_file.parent.mkdir(parents=True, exist_ok=True)
    # Atomic (queue #403): plain "w" truncates in place, so a crash mid-write
    # leaves partial JSON and the unguarded json.load() above then raises on
    # EVERY subsequent run -- the script dies, and per the pipeline contract a
    # download-script failure logs without aborting, so this source silently
    # stops updating. That is the decisions_log §23 staleness shape. tmp+replace
    # matches the pattern already used by 03_regs_gov_comments and the 990
    # backfills; this file was simply inconsistent with it.
    _tmp = str(state_file) + ".tmp"
    with open(_tmp, "w") as f:
        json.dump(state, f)
        f.flush()
        os.fsync(f.fileno())
    os.replace(_tmp, state_file)


def phase_house_ptr():
    """Download and parse House PTR PDFs to extract transaction data.

    Reads House PTR index files (from phase_house_index), downloads PDFs,
    extracts text via pdftotext -layout, and parses transaction lines.
    Detects and skips scanned PDFs. Rate limited to 1s between downloads.
    """
    pdf_dir = STOCK_DIR / "house_ptrs"
    pdf_dir.mkdir(parents=True, exist_ok=True)
    output_file = pdf_dir / "all_transactions.json"

    log.info("─" * 50)
    log.info("PHASE: House PTR PDF Parsing")
    log.info("─" * 50)

    # Load all PTR filing records
    all_ptrs = _get_all_ptrs()
    log.info(f"Total PTR filings in index: {len(all_ptrs)}")

    if not all_ptrs:
        log.warning("No PTR filings found — run --house-index first")
        return

    # Load state
    state = _load_ptr_state()
    completed = set(state["completed"])
    failed = set(state.get("failed", []))
    scanned = set(state.get("scanned", []))

    # Filter to pending
    pending = [p for p in all_ptrs if p["doc_id"] not in completed
               and p["doc_id"] not in scanned]
    log.info(f"Already completed: {len(completed)}, scanned (skipped): {len(scanned)}, "
             f"pending: {len(pending)}")

    all_transactions = []
    # Load existing transactions from previous runs
    if output_file.exists():
        try:
            with open(output_file) as f:
                all_transactions = json.load(f)
            log.info(f"Loaded {len(all_transactions)} existing transactions")
        except (json.JSONDecodeError, OSError):
            pass

    errors = 0
    new_tx_count = 0
    new_completed = 0
    new_scanned = 0

    for i, ptr in enumerate(pending):
        if _shutdown:
            log.warning("Shutdown signal, saving state...")
            break

        doc_id = ptr["doc_id"]
        year = ptr["year"]

        try:
            # Download
            time.sleep(RATE_LIMIT)
            pdf_path = _download_pdf(doc_id, year, pdf_dir)

            if not pdf_path:
                failed.add(doc_id)
                errors += 1
                if errors > 50:
                    log.error("Too many download errors, stopping")
                    break
                continue

            # Check if scanned
            if _is_scanned_pdf(pdf_path):
                scanned.add(doc_id)
                new_scanned += 1
                continue

            # Extract and parse
            text = _extract_text(pdf_path)
            txs = _parse_transactions(text)

            if txs is None:
                scanned.add(doc_id)
                new_scanned += 1
                continue

            # Enrich with filing metadata
            member_name = ptr["member_name"]
            if not member_name:
                member_name = f"{ptr['first_name']} {ptr['last_name']}".strip()

            for tx in txs:
                tx["member_name"] = member_name
                tx["doc_id"] = doc_id
                tx["filing_date"] = ptr["filing_date"]
                tx["source_url"] = PTR_PDF_URL.format(year=year, doc_id=doc_id)

            all_transactions.extend(txs)
            completed.add(doc_id)
            new_completed += 1
            new_tx_count += len(txs)

            if (new_completed + new_scanned) % CHECKPOINT_INTERVAL == 0:
                log.info(f"  Progress: {new_completed + new_scanned}/{len(pending)} "
                         f"({new_completed} parsed, {new_scanned} scanned) "
                         f"— {new_tx_count} new transactions")
                state["completed"] = list(completed)
                state["failed"] = list(failed)
                state["scanned"] = list(scanned)
                _save_ptr_state(state)
                with open(output_file, "w") as f:
                    json.dump(all_transactions, f)

        except Exception as e:
            errors += 1
            log.warning(f"  Error on {doc_id}: {e}")
            if errors > 50:
                log.error("Too many errors, stopping")
                break

    # Final save
    state["completed"] = list(completed)
    state["failed"] = list(failed)
    state["scanned"] = list(scanned)
    _save_ptr_state(state)

    with open(output_file, "w") as f:
        json.dump(all_transactions, f, indent=2)

    log.info(f"  Done:")
    log.info(f"  Parsed: {len(completed)} PDFs")
    log.info(f"  Scanned (skipped): {len(scanned)} PDFs")
    log.info(f"  Failed: {len(failed)} PDFs")
    log.info(f"  Total transactions: {len(all_transactions)}")
    log.info(f"  Output: {output_file}")

    # Summary stats
    members = set()
    tickers = set()
    for tx in all_transactions:
        if tx.get("member_name"):
            members.add(tx["member_name"])
        if tx.get("ticker"):
            tickers.add(tx["ticker"])

    log.info(f"  Unique members: {len(members)}")
    log.info(f"  Unique tickers: {len(tickers)}")

    dates = [tx["transaction_date"] for tx in all_transactions
             if tx.get("transaction_date")]
    if dates:
        log.info(f"  Date range: {min(dates)} to {max(dates)}")


# ═══════════════════════════════════════════════════════════════════════════════
# Phase: Senate Legacy (third-party backup)
# ═══════════════════════════════════════════════════════════════════════════════

def phase_senate_legacy(session):
    """Download Senate stock trading data from senate-stock-watcher-data (third-party).

    This is a backup/legacy source. The official Senate eFD (phase_senate_efd)
    is the preferred authoritative source for Senate stock trades.
    """
    STOCK_DIR.mkdir(parents=True, exist_ok=True)

    log.info("─" * 50)
    log.info("PHASE: Senate Legacy (third-party backup)")
    log.info("─" * 50)
    log.info("Downloading Senate stock trading disclosures (third-party aggregate)...")
    resp = session.get(SENATE_STOCK_DATA, timeout=120)
    resp.raise_for_status()
    raw_data = resp.json()

    # Save raw
    raw_file = STOCK_DIR / "senate_raw.json"
    with open(raw_file, "w") as f:
        json.dump(raw_data, f)

    log.info(f"  Raw transactions: {len(raw_data)}")

    # Clean up ticker field (some have HTML links like <a href="...">TICKER</a>)
    ticker_html_re = re.compile(r'<a[^>]*>([^<]+)</a>')

    trades = []
    for tx in raw_data:
        # Clean ticker: strip HTML if present
        ticker = tx.get("ticker", "") or ""
        html_match = ticker_html_re.search(ticker)
        if html_match:
            ticker = html_match.group(1).strip()
        ticker = ticker.strip()
        if ticker == "--":
            ticker = ""

        # Parse senator name
        senator_name = tx.get("senator", "").strip()

        trade = {
            "member_name": senator_name,
            "chamber": "Senate",
            "transaction_date": _clamp_future_date(tx.get("transaction_date", "")),
            "ticker": ticker,
            "asset_description": tx.get("asset_description", ""),
            "asset_type": tx.get("asset_type", ""),
            "transaction_type": tx.get("type", ""),
            "amount_range": tx.get("amount", ""),
            "owner": tx.get("owner", ""),
            "comment": tx.get("comment", ""),
            "source_url": tx.get("ptr_link", ""),
        }
        trades.append(trade)

    # Save processed
    output_file = STOCK_DIR / "senate_trades.json"
    with open(output_file, "w") as f:
        json.dump(trades, f)

    # Stats
    unique_senators = len(set(t["member_name"] for t in trades))
    unique_tickers = len(set(t["ticker"] for t in trades if t["ticker"]))
    log.info(f"  Senate trades: {len(trades):,} transactions")
    log.info(f"  Unique senators: {unique_senators}")
    log.info(f"  Unique tickers: {unique_tickers}")
    dated = [t for t in trades if t["transaction_date"]]
    if dated:
        log.info(f"  Date range: {min(t['transaction_date'] for t in dated)} to "
                 f"{max(t['transaction_date'] for t in dated)}")
    log.info(f"  Saved: {output_file}")

    return trades


# ═══════════════════════════════════════════════════════════════════════════════
# House PTR re-parse — the cached PDFs only, no download (relay datadawn blue #9 item 2: reprocess past filings)
# ═══════════════════════════════════════════════════════════════════════════════

def phase_house_ptr_reparse():
    """Re-parse, from its CACHED PDF, every House PTR that either has rows in all_transactions.json or is marked
    completed in the PTR state (v2, purple da656677's C2: 663 completed PTRs had no stored rows and parse to 4,831
    rows), and rewrite all_transactions.json. No request to any site. A document's filing metadata (member_name,
    filing_date, source_url, state_district) comes from its existing rows, or, when it has none, from the House index
    (_get_all_ptrs). A document whose cached PDF is missing, or which now parses to nothing, keeps its existing rows
    unchanged (counted); one with no rows, no PDF or no index entry adds nothing (counted). The old file is kept as
    all_transactions.pre-reparse-<UTC stamp>.json (rule 16). Self-gates on the openregs corpus lock (CLAUDE.md, corpus
    write-lock): a one-shot that acquires, writes and releases in this one process.
    Why: decisions 145 and 146 (decisions_log §1001): filing status, the transaction ID, the account and the
    comment are kept, and no asset or ticker comes from a correction's or comment's wording."""
    sys.path.insert(0, "/mnt/data/datadawn/tools")
    from corpus_lock import gate as _corpus_gate
    _corpus_gate("openregs", intent="12_congress_stock_trades.py --house-ptr-reparse (re-parse cached House PTR PDFs)")
    pdf_dir = STOCK_DIR / "house_ptrs"
    output_file = pdf_dir / "all_transactions.json"
    with open(output_file) as f:
        old = json.load(f)
    by_doc = {}
    for tx in old:
        by_doc.setdefault(str(tx.get("doc_id", "")), []).append(tx)
    new_rows, kept_missing, kept_empty, reparsed = [], 0, 0, 0
    completed = set(_load_ptr_state().get("completed", []))
    index = {str(p["doc_id"]): p for p in _get_all_ptrs()}
    added_docs, skipped_no_meta = 0, 0
    docs = list(by_doc) + sorted(str(d) for d in completed if str(d) not in by_doc)
    for doc_id in docs:
        rows = by_doc.get(doc_id, [])
        pdf_path = pdf_dir / f"{doc_id}.pdf"
        txs = _parse_transactions(_extract_text(pdf_path)) if doc_id and pdf_path.exists() else None
        if not doc_id or not pdf_path.exists():
            new_rows.extend(rows)
            kept_missing += 1
            continue
        if not txs:
            new_rows.extend(rows)
            kept_empty += 1
            continue
        if rows:
            meta = rows[0]
        elif doc_id in index:
            ip = index[doc_id]
            meta = {"member_name": ip["member_name"] or f"{ip['first_name']} {ip['last_name']}".strip(),
                    "filing_date": ip["filing_date"], "state_district": ip["state_district"],
                    "source_url": PTR_PDF_URL.format(year=ip["year"], doc_id=doc_id)}
            added_docs += 1
        else:
            skipped_no_meta += 1
            continue
        for tx in txs:
            tx["member_name"] = meta.get("member_name", "")
            tx["doc_id"] = doc_id
            tx["filing_date"] = meta.get("filing_date", "")
            tx["source_url"] = meta.get("source_url", "")
            if not tx.get("state_district"):
                tx["state_district"] = meta.get("state_district", "")
        new_rows.extend(txs)
        reparsed += 1
    stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    keep = pdf_dir / f"all_transactions.pre-reparse-{stamp}.json"
    shutil.copy2(output_file, keep)
    tmp = output_file.with_suffix(".json.tmp")
    with open(tmp, "w") as f:
        json.dump(new_rows, f, indent=2)
    os.replace(tmp, output_file)
    log.info(f"House PTR re-parse: {reparsed} documents re-parsed, {kept_missing} kept as they were (no cached PDF), "
             f"{kept_empty} kept as they were (re-parse found no transaction), {added_docs} completed PTRs with no stored rows "
             f"brought in, {skipped_no_meta} with no metadata skipped; rows {len(old):,} -> {len(new_rows):,}; "
             f"the old file kept as {keep.name}")
    return {"reparsed": reparsed, "kept_missing": kept_missing, "kept_empty": kept_empty, "added_docs": added_docs,
            "skipped_no_meta": skipped_no_meta,
            "rows_before": len(old), "rows_after": len(new_rows), "kept_as": keep.name}


# ═══════════════════════════════════════════════════════════════════════════════
# Main — dispatch based on CLI flags
# ═══════════════════════════════════════════════════════════════════════════════

def main():
    parser = argparse.ArgumentParser(
        description="Download congressional stock trade disclosures from all sources"
    )
    parser.add_argument("--members", action="store_true",
                        help="Download congress member data only")
    parser.add_argument("--senate-efd", action="store_true",
                        help="Download official Senate eFD trades only")
    parser.add_argument("--house-index", action="store_true",
                        help="Download House FD/PTR XML indexes only")
    parser.add_argument("--house-ptr", action="store_true",
                        help="Download and parse House PTR PDFs only")
    parser.add_argument("--senate", action="store_true",
                        help="Download the legacy third-party Senate aggregate (not a government source; never "
                             "part of a full run, and the build never reads it)")
    parser.add_argument("--house-ptr-reparse", action="store_true",
                        help="Re-parse every stored or completed House PTR from its cached PDF (no download; never part "
                             "of a full run); takes the openregs corpus lock")
    args = parser.parse_args()

    if args.house_ptr_reparse:
        phase_house_ptr_reparse()
        return

    # If no flags, do every government-source phase in the correct order. The third-party Senate aggregate is
    # not one of them: it runs only when --senate is given (relay datadawn orange #6 item 7).
    do_all = not (args.members or args.senate_efd or args.house_index
                  or args.house_ptr or args.senate)

    session = create_session()
    start_time = time.time()

    log.info("=" * 60)
    log.info("Congressional Stock Trade Disclosures")
    log.info("=" * 60)

    # Full run order: members -> senate-efd -> house-index -> house-ptr (senate-legacy only with --senate)
    # Members first (used by eFD for name matching in build script).
    # House index before house-ptr (PTR parsing reads index files).
    # Senate legacy last, and only when asked for: third-party, never in a full run.

    # Any failure inside the eFD phase stops only that phase: the House and legacy phases still run, and the script
    # exits 1 at the end so the weekly counts it as failed (relay datadawn orange #9 item 1; widened from EFDGiveUp to
    # any exception by relay datadawn blue #28 item 1, test selftest_efd_block_paths.py). The ERROR line names what
    # failed, so the weekly log says why just above its FAIL line.
    efd_gave_up = None

    if do_all or args.members:
        phase_members(session)
        if _shutdown:
            _report_elapsed(start_time, efd_gave_up)
            return

    if do_all or args.senate_efd:
        try:
            phase_senate_efd()
        except Exception as e:  # noqa: BLE001 -- isolates the whole eFD phase (relay datadawn blue #28 item 1)
            efd_gave_up = e
            why = str(e) if isinstance(e, EFDGiveUp) else f"Senate eFD failed: {type(e).__name__}: {e}"
            log.error(f"{why}; Senate eFD phase stopped, the other phases continue, exit 1 at the end",
                      exc_info=not isinstance(e, EFDGiveUp))
        if _shutdown:
            _report_elapsed(start_time, efd_gave_up)
            return

    if do_all or args.house_index:
        phase_house_index(session)
        if _shutdown:
            _report_elapsed(start_time, efd_gave_up)
            return

    if do_all or args.house_ptr:
        phase_house_ptr()
        if _shutdown:
            _report_elapsed(start_time, efd_gave_up)
            return

    if args.senate:
        log.warning("Running the third-party Senate aggregate (--senate): not a government source; "
                    "the build never reads stock_trades/senate_trades.json")
        phase_senate_legacy(session)

    _report_elapsed(start_time, efd_gave_up)


def _report_elapsed(start_time, efd_gave_up=None):
    elapsed = time.time() - start_time
    status = "Interrupted" if _shutdown else "Complete"
    log.info(f"\n{'=' * 60}")
    log.info(f"{status} in {elapsed:.0f} seconds")
    log.info(f"{'=' * 60}")
    if efd_gave_up is not None:
        sys.exit(1)


if __name__ == "__main__":
    main()
