#!/usr/bin/env python3
"""
Phase 9: Download legislation data from Congress.gov + GovInfo BILLSTATUS.

Uses the Congress.gov API (v3) for bill listings, then downloads full bill
data from GovInfo BILLSTATUS bulk XML (no rate limits). Downloads ALL bills
regardless of policy area to support cross-agency regulatory tracking.

BILLSTATUS XML includes: sponsors, cosponsors, actions, committees,
amendments, subjects, policy areas, related bills, summaries, and more.

Requires an API key from https://api.congress.gov/sign-up/
Add to scripts/config.json: "congress_gov_api_key": "YOUR_KEY"

Usage:
    python3 09_congress_gov.py                     # current + previous congress
    python3 09_congress_gov.py --congress 118 119   # specific congresses
    python3 09_congress_gov.py --full               # all congresses (93-119)

Note: If upgrading from the previous version that filtered by policy area,
run with --reset to re-download bills that were previously skipped.
"""

import argparse
import json
import os
import logging
import sys
import time
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

sys.path.insert(0, str(Path(__file__).resolve().parent))
import feed_hc  # noqa: E402  (the bills feed's health check: decisions_log §591, §699)

# === Configuration ===
API_BASE = "https://api.congress.gov/v3"
GOVINFO_BASE = "https://www.govinfo.gov/bulkdata/BILLSTATUS"
# The declared agent: decisions_log §419 A1's string (the owner's 166), on every outside fetch (owner queue 1721; relay
# datadawn green #28). A source that refuses it stops the fetch and goes to the agency through the owner, never back to
# an old or browser string (§419's term; §1050).
USER_AGENT = "Mozilla/5.0 (compatible; DataDawn/1.0; +https://datadawn.org)"
PROJECT_DIR = Path(__file__).resolve().parent.parent
OUTPUT_DIR = PROJECT_DIR / "congress_gov"
LOG_DIR = PROJECT_DIR / "logs"
STATE_FILE = LOG_DIR / "congress_state.json"
CONFIG_FILE = PROJECT_DIR / "scripts" / "config.json"

PAGE_SIZE = 250  # max allowed by Congress.gov API
API_INTERVAL = 0.8  # seconds between API requests (~4,500/hr)
BULK_WORKERS = 8  # parallel downloads from GovInfo (static files)

# Bill types to download (all 8 types including simple resolutions)
BILL_TYPES = ["hr", "s", "hjres", "sjres", "hconres", "sconres", "hres", "sres"]

# Current congress number (119th: 2025-2027)
CURRENT_CONGRESS = 119

# The bills feed's health check tolerates this many COUNTED fetch failures a run: 5, set by the drafting chat with
# the counting below (relay datadawn green #2 item 3, session db103ba4, 2026-12-13; was 25 from relay datadawn green #2
# step 3 of 2026-10, pipeline-scripts c925c05, with no ruling behind it). Under the counting, each of the nine kept runs
# 2026-10-24 to 12-12 counts 0. The risk named with it: a week with more than five real failures turns the check red,
# which is loud, not silent. Two kinds of failure aren't counted (row 🗓 2026-12-17 of
# working-docs/dated_obligations_2026-10-29_green_b51ce1bf.md; relays datadawn green #50, #51 and green #1 item 3):
#   - a reserved number: the listing and the Congress.gov bill record both title it "Reserved for ..." and the record
#     has no text versions. govinfo has no BILLSTATUS file for one, so it fails every run (119-hr-6, 9, 11, 13, 16, 19,
#     read 2026-12-12). Its placeholder record is kept as a detail file (reserved_placeholder()), it is still fetched
#     every run, and its failure still blocks marking the Congress complete (queue #257).
#   - a pending bill: the listing dates its introduction 0 to PENDING_DAYS days before the run. Measured on the nine
#     kept runs 2026-10-24 to 12-12: all 63 new-bill failures were introduced the day before the run, and each from an
#     earlier week was fetched the week after.
# Everything else counts, a missing, malformed or future introduced date included. Test: selftest_09_bill_count.py.
BILLS_ALLOWED_ERRORS = 5
PENDING_DAYS = 7
RESERVED_TITLE = "reserved for"
PLACEHOLDER_KEY = "placeholderSource"   # marks a placeholder detail file; the build reads only the bill's own keys
PLACEHOLDER_NOTE = ("Congress.gov API bill record: a reserved number with no text, for which govinfo has no BILLSTATUS "
                    "file (09_congress_gov.py; queue #257)")

# A Congress.gov listing page that fails is tried again after each of these waits (seconds). One that still fails
# makes the listing incomplete: the saved list is kept, the bills check FAILs naming it, and the run exits 1
# (owner queue 792; decisions_log §827; relay datadawn green #2 item 1). On 2026-10-31 one H.Res. page failed
# ("Response ended prematurely"), the 250 resolutions before it overwrote hres_list.json, the run exited 0, and the
# check stored the short count as its baseline. Test: selftest_09_bill_listing.py.
LIST_RETRY_WAITS = (15, 60)
LISTING_FAILURES = []   # this run's incomplete listings, "<congress> <type>: ..."; read by main()


class ListingIncomplete(Exception):
    """A listing page failed after its retries. Carries the bills listed before it and where it stopped."""

    def __init__(self, bills, offset, total=None):
        if total is None:
            msg = f"listing page at offset {offset} failed after {len(LIST_RETRY_WAITS) + 1} tries"
        else:
            msg = (f"listing ended at {len({b.get('number') for b in bills})} distinct bills, short of Congress.gov's "
                   f"count of {total}")
        super().__init__(msg)
        self.bills = bills
        self.offset = offset

# GovInfo BILLSTATUS XML only available from congress 108+
# Older congresses use Congress.gov API v3 JSON (rate-limited)
MIN_BILLSTATUS_CONGRESS = 108

# === Logging ===
LOG_DIR.mkdir(parents=True, exist_ok=True)
log = logging.getLogger("congress")
log.setLevel(logging.INFO)
_fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s")
_fh = logging.FileHandler(LOG_DIR / "congress.log")
_fh.setFormatter(_fmt)
log.addHandler(_fh)
# Only add stdout handler if stdout is a real terminal/file (not broken pipe)
try:
    _sh = logging.StreamHandler(sys.stdout)
    _sh.setFormatter(_fmt)
    log.addHandler(_sh)
except Exception:
    pass


def load_config():
    """Load API key from config.json."""
    if not CONFIG_FILE.exists():
        log.error(f"Config file not found: {CONFIG_FILE}")
        sys.exit(1)
    with open(CONFIG_FILE) as f:
        config = json.load(f)
    key = config.get("congress_gov_api_key")
    if not key or key == "YOUR_KEY":
        log.error("congress_gov_api_key not set in config.json")
        sys.exit(1)
    return key


def create_api_session(api_key):
    """Create requests session for Congress.gov API (rate-limited)."""
    session = requests.Session()
    retries = Retry(total=5, backoff_factor=2, status_forcelist=[429, 500, 502, 503, 504])
    session.mount("https://", HTTPAdapter(max_retries=retries))
    session.params = {"api_key": api_key, "format": "json"}
    session.headers.update({"Accept": "application/json", "User-Agent": USER_AGENT})
    return session


def create_bulk_session():
    """Create requests session for GovInfo bulk downloads (no rate limit)."""
    session = requests.Session()
    retries = Retry(total=3, backoff_factor=1, status_forcelist=[500, 502, 503, 504])
    session.mount("https://", HTTPAdapter(max_retries=retries, pool_maxsize=BULK_WORKERS + 2))
    session.headers.update({"User-Agent": USER_AGENT})
    return session


def load_state():
    """Load download progress state."""
    if STATE_FILE.exists():
        with open(STATE_FILE) as f:
            return json.load(f)
    return {"completed_congresses": [], "completed_bills": {}}


def save_state(state):
    """Save download progress state."""
    # Atomic (queue #403): plain "w" truncates in place, so a crash mid-write
    # leaves partial JSON and the unguarded json.load() above then raises on
    # EVERY subsequent run -- the script dies, and per the pipeline contract a
    # download-script failure logs without aborting, so this source silently
    # stops updating. That is the decisions_log §23 staleness shape. tmp+replace
    # matches the pattern already used by 03_regs_gov_comments and the 990
    # backfills; this file was simply inconsistent with it.
    _tmp = str(STATE_FILE) + ".tmp"
    with open(_tmp, "w") as f:
        json.dump(state, f, indent=2)
        f.flush()
        os.fsync(f.fileno())
    os.replace(_tmp, STATE_FILE)


def held_update_date(detail_file):
    """updateDate (YYYY-MM-DD) of a bill's detail file on disk; '' if missing or unreadable."""
    try:
        with open(detail_file) as f:
            return (json.load(f).get("updateDate") or "")[:10]
    except (OSError, ValueError):
        return ""


def api_get(session, url, params=None):
    """Make a Congress.gov API request with rate limiting."""
    time.sleep(API_INTERVAL)
    try:
        resp = session.get(url, params=params or {}, timeout=30)
        if resp.status_code == 429:
            retry_after = int(resp.headers.get("Retry-After", 60))
            log.warning(f"Rate limited. Waiting {retry_after}s...")
            time.sleep(retry_after)
            resp = session.get(url, params=params or {}, timeout=30)
        resp.raise_for_status()
        return resp.json()
    except requests.exceptions.RequestException as e:
        log.error(f"API error: {e}")
        return None


# === Phase 1: Get bill number listings from Congress.gov API ===

def download_bills_list(session, congress, bill_type):
    """Download bill number listing for a congress+type from Congress.gov API. Raises ListingIncomplete when a page
    still fails after LIST_RETRY_WAITS, or when the listing ends short of Congress.gov's own count for it (an answered
    page with no bills, or a last page, before the count is reached: purple 56fbf00a's N2, relay datadawn green #3
    item 3). A partial list is never returned as if it were whole."""
    bills = []
    offset = 0
    total = None
    url = f"{API_BASE}/bill/{congress}/{bill_type}"

    def short(data):
        # no answer, or an answer with no bills while the listing's own count says more remain
        if not data:
            return True
        n = data.get("pagination", {}).get("count")
        return not data.get("bills") and isinstance(n, int) and len(bills) < n

    while True:
        params = {"limit": PAGE_SIZE, "offset": offset}
        data = api_get(session, url, params)
        for wait in LIST_RETRY_WAITS:
            if not short(data):
                break
            log.warning(f"{bill_type} list at offset {offset} failed or came back empty short of its count; "
                        f"trying again in {wait}s")
            time.sleep(wait)
            data = api_get(session, url, params)
        if not data:
            log.error(f"Failed to fetch {bill_type} list at offset {offset} after {len(LIST_RETRY_WAITS) + 1} tries")
            raise ListingIncomplete(bills, offset)
        n = data.get("pagination", {}).get("count")
        if isinstance(n, int) and not isinstance(n, bool):
            total = n
        batch = data.get("bills", [])
        if not batch:
            break
        bills.extend(batch)
        offset += PAGE_SIZE
        log.info(f"  {bill_type.upper()} {congress}: {len(bills)}/{total if total is not None else '?'} listed")
        if "next" not in data.get("pagination", {}):
            break
    listed = len({b.get("number") for b in bills})
    if total is not None and listed < total:
        log.error(f"{bill_type} list for Congress {congress} ended at {listed} distinct bills, short of Congress.gov's "
                  f"count of {total}")
        raise ListingIncomplete(bills, offset, total=total)
    return bills


# === Phase 2: Download BILLSTATUS XML from GovInfo ===

def xml_text(elem, path, default=""):
    """Safely get text from an XML path."""
    node = elem.find(path)
    return node.text.strip() if node is not None and node.text else default


def parse_billstatus_xml(xml_text_content):
    """Parse BILLSTATUS XML into a structured dict."""
    root = ET.fromstring(xml_text_content)
    bill = root.find(".//bill")
    if bill is None:
        return None

    result = {
        "number": xml_text(bill, "number"),
        "type": xml_text(bill, "type"),
        "congress": xml_text(bill, "congress"),
        "title": xml_text(bill, "title"),
        "originChamber": xml_text(bill, "originChamber"),
        "introducedDate": xml_text(bill, "introducedDate"),
        "updateDate": xml_text(bill, "updateDate"),
        "constitutionalAuthorityStatement": xml_text(bill, "constitutionalAuthorityStatementText"),
    }

    # Policy area
    pa = bill.find("policyArea/name")
    result["policyArea"] = pa.text.strip() if pa is not None and pa.text else None

    # Sponsors
    sponsors = []
    for sp in bill.findall(".//sponsors/item"):
        sponsors.append({
            "bioguideId": xml_text(sp, "bioguideId"),
            "fullName": xml_text(sp, "fullName"),
            "firstName": xml_text(sp, "firstName"),
            "lastName": xml_text(sp, "lastName"),
            "party": xml_text(sp, "party"),
            "state": xml_text(sp, "state"),
            "district": xml_text(sp, "district"),
        })
    result["sponsors"] = sponsors

    # Cosponsors
    cosponsors = []
    for co in bill.findall(".//cosponsors/item"):
        cosponsors.append({
            "bioguideId": xml_text(co, "bioguideId"),
            "fullName": xml_text(co, "fullName"),
            "firstName": xml_text(co, "firstName"),
            "lastName": xml_text(co, "lastName"),
            "party": xml_text(co, "party"),
            "state": xml_text(co, "state"),
            "district": xml_text(co, "district"),
            "sponsorshipDate": xml_text(co, "sponsorshipDate"),
            "isOriginalCosponsor": xml_text(co, "isOriginalCosponsor"),
        })
    result["cosponsors"] = cosponsors

    # Subjects
    subjects = []
    for subj in bill.findall(".//subjects/legislativeSubjects/item/name"):
        if subj.text:
            subjects.append(subj.text.strip())
    result["subjects"] = subjects

    # Actions
    actions = []
    for act in bill.findall(".//actions/item"):
        action = {
            "actionDate": xml_text(act, "actionDate"),
            "text": xml_text(act, "text"),
            "type": xml_text(act, "type"),
        }
        committee = act.find("committee/name")
        if committee is not None and committee.text:
            action["committee"] = committee.text.strip()
        source = act.find("sourceSystem/name")
        if source is not None and source.text:
            action["source"] = source.text.strip()
        actions.append(action)
    result["actions"] = actions

    # Summaries
    summaries = []
    for summ in bill.findall(".//summaries/summary"):
        summaries.append({
            "versionCode": xml_text(summ, "versionCode"),
            "actionDate": xml_text(summ, "actionDate"),
            "actionDesc": xml_text(summ, "actionDesc"),
            "text": xml_text(summ, "text"),
            "updateDate": xml_text(summ, "updateDate"),
        })
    result["summaries"] = summaries

    # Committees
    committees = []
    for comm in bill.findall(".//committees/item"):
        committees.append({
            "name": xml_text(comm, "name"),
            "chamber": xml_text(comm, "chamber"),
            "type": xml_text(comm, "type"),
        })
    result["committees"] = committees

    # Related bills
    related = []
    for rel in bill.findall(".//relatedBills/item"):
        related.append({
            "number": xml_text(rel, "number"),
            "type": xml_text(rel, "type"),
            "congress": xml_text(rel, "congress"),
            "title": xml_text(rel, "title"),
        })
    result["relatedBills"] = related

    # Latest action
    la = bill.find("latestAction")
    if la is not None:
        result["latestAction"] = {
            "actionDate": xml_text(la, "actionDate"),
            "text": xml_text(la, "text"),
        }

    # CBO cost estimates
    cbo = []
    for est in bill.findall(".//cboCostEstimates/item"):
        cbo.append({
            "pubDate": xml_text(est, "pubDate"),
            "title": xml_text(est, "title"),
            "url": xml_text(est, "url"),
        })
    if cbo:
        result["cboCostEstimates"] = cbo

    return result


def download_single_billstatus(bulk_session, congress, bill_type, number):
    """Download and parse a single BILLSTATUS XML file from GovInfo."""
    url = f"{GOVINFO_BASE}/{congress}/{bill_type}/BILLSTATUS-{congress}{bill_type}{number}.xml"
    try:
        resp = bulk_session.get(url, timeout=30)
        if resp.status_code == 404:
            return None
        resp.raise_for_status()
        # Parse from bytes: govinfo serves text/xml without charset, so
        # resp.text decodes ISO-8859-1 and a BOM'd document mojibakes into
        # ParseError (#253/#256). ET handles BOM + encoding decl on bytes.
        return parse_billstatus_xml(resp.content)
    except Exception as e:
        log.error(f"Failed to download BILLSTATUS-{congress}{bill_type}{number}: {e}")
        return None


def download_bill_via_api(api_session, congress, bill_type, number):
    """Download bill detail from Congress.gov API v3 (for congresses without BILLSTATUS XML).

    Returns a dict in the same format as parse_billstatus_xml for compatibility.
    Requires multiple API calls per bill: base + actions + cosponsors + subjects + summaries.
    """
    base_url = f"{API_BASE}/bill/{congress}/{bill_type}/{number}"

    # Base bill info
    data = api_get(api_session, base_url)
    if not data or "bill" not in data:
        return None
    bill = data["bill"]

    result = {
        "number": str(bill.get("number", "")),
        "type": bill.get("type", "").lower(),
        "congress": str(bill.get("congress", congress)),
        "title": bill.get("title", ""),
        "originChamber": bill.get("originChamber", ""),
        "introducedDate": bill.get("introducedDate", ""),
        "updateDate": bill.get("updateDate", ""),
        "constitutionalAuthorityStatement": bill.get("constitutionalAuthorityStatementText", ""),
    }

    # Policy area
    pa = bill.get("policyArea", {})
    result["policyArea"] = pa.get("name") if pa else None

    # Sponsors (inline in base response)
    sponsors = []
    for sp in bill.get("sponsors", []):
        sponsors.append({
            "bioguideId": sp.get("bioguideId", ""),
            "fullName": sp.get("fullName", sp.get("firstName", "") + " " + sp.get("lastName", "")),
            "firstName": sp.get("firstName", ""),
            "lastName": sp.get("lastName", ""),
            "party": sp.get("party", ""),
            "state": sp.get("state", ""),
            "district": str(sp.get("district", "")),
        })
    result["sponsors"] = sponsors

    # Latest action (inline)
    la = bill.get("latestAction", {})
    if la:
        result["latestAction"] = {
            "actionDate": la.get("actionDate", ""),
            "text": la.get("text", ""),
        }

    # Cosponsors (separate endpoint)
    cosponsors = []
    cos_url = bill.get("cosponsors", {}).get("url")
    if cos_url:
        offset = 0
        while True:
            cos_data = api_get(api_session, cos_url, {"limit": PAGE_SIZE, "offset": offset})
            if not cos_data:
                break
            for co in cos_data.get("cosponsors", []):
                cosponsors.append({
                    "bioguideId": co.get("bioguideId", ""),
                    "fullName": co.get("fullName", ""),
                    "firstName": co.get("firstName", ""),
                    "lastName": co.get("lastName", ""),
                    "party": co.get("party", ""),
                    "state": co.get("state", ""),
                    "district": str(co.get("district", "")),
                    "sponsorshipDate": co.get("sponsorshipDate", ""),
                    "isOriginalCosponsor": str(co.get("isOriginalCosponsor", "")),
                })
            if "next" not in cos_data.get("pagination", {}):
                break
            offset += PAGE_SIZE
    result["cosponsors"] = cosponsors

    # Actions (separate endpoint)
    actions = []
    act_url = bill.get("actions", {}).get("url")
    if act_url:
        offset = 0
        while True:
            act_data = api_get(api_session, act_url, {"limit": PAGE_SIZE, "offset": offset})
            if not act_data:
                break
            for act in act_data.get("actions", []):
                action = {
                    "actionDate": act.get("actionDate", ""),
                    "text": act.get("text", ""),
                    "type": act.get("type", ""),
                }
                comm = act.get("committee", {})
                if comm and comm.get("name"):
                    action["committee"] = comm["name"]
                src = act.get("sourceSystem", {})
                if src and src.get("name"):
                    action["source"] = src["name"]
                actions.append(action)
            if "next" not in act_data.get("pagination", {}):
                break
            offset += PAGE_SIZE
    result["actions"] = actions

    # Subjects (separate endpoint)
    subjects = []
    subj_url = bill.get("subjects", {}).get("url")
    if subj_url:
        subj_data = api_get(api_session, subj_url)
        if subj_data:
            for s in subj_data.get("subjects", {}).get("legislativeSubjects", []):
                name = s.get("name")
                if name:
                    subjects.append(name)
    result["subjects"] = subjects

    # Summaries (separate endpoint)
    summaries = []
    summ_url = bill.get("summaries", {}).get("url")
    if summ_url:
        summ_data = api_get(api_session, summ_url)
        if summ_data:
            for s in summ_data.get("summaries", []):
                summaries.append({
                    "versionCode": s.get("versionCode", ""),
                    "actionDate": s.get("actionDate", ""),
                    "actionDesc": s.get("actionDesc", ""),
                    "text": s.get("text", ""),
                    "updateDate": s.get("updateDate", ""),
                })
    result["summaries"] = summaries

    # Committees (inline in base)
    committees = []
    for comm in bill.get("committees", {}).get("url", []) if isinstance(bill.get("committees"), dict) else []:
        pass  # committees need separate fetch
    # Fetch committees
    comm_url = bill.get("committees", {}).get("url") if isinstance(bill.get("committees"), dict) else None
    if comm_url:
        comm_data = api_get(api_session, comm_url)
        if comm_data:
            for c in comm_data.get("committees", []):
                committees.append({
                    "name": c.get("name", ""),
                    "chamber": c.get("chamber", ""),
                    "type": c.get("type", ""),
                })
    result["committees"] = committees

    # Related bills
    related = []
    rel_url = bill.get("relatedBills", {}).get("url") if isinstance(bill.get("relatedBills"), dict) else None
    if rel_url:
        rel_data = api_get(api_session, rel_url)
        if rel_data:
            for r in rel_data.get("relatedBills", []):
                related.append({
                    "number": str(r.get("number", "")),
                    "type": r.get("type", "").lower(),
                    "congress": str(r.get("congress", "")),
                    "title": r.get("title", ""),
                })
    result["relatedBills"] = related

    return result


# === The bills check's count: reserved numbers and pending bills (BILLS_ALLOWED_ERRORS above) ===

def _today():
    """The run's local date: the clock the pending window reads (a test replaces it)."""
    return date.today()


def _reserved_title(title):
    return isinstance(title, str) and title.strip().lower().startswith(RESERVED_TITLE)


def _age_days(introduced):
    """Days from a listing's introducedDate (YYYY-MM-DD...) to the run's date; None when missing or not a date."""
    if not isinstance(introduced, str) or len(introduced) < 10:
        return None
    try:
        return (_today() - date.fromisoformat(introduced[:10])).days
    except ValueError:
        return None


def reserved_placeholder(rec):
    """A reserved number's placeholder, from its Congress.gov bill record, shaped like a BILLSTATUS detail file (the
    key set of the five reserved numbers DataDawn already serves, e.g. 119-hr-2) plus PLACEHOLDER_KEY. No url: the build
    then links congress.gov's own page, as it does for those five."""
    sponsors = []
    for sp in rec.get("sponsors") or []:
        if not isinstance(sp, dict):
            continue
        district = sp.get("district")
        sponsors.append({"bioguideId": sp.get("bioguideId") or "", "fullName": sp.get("fullName") or "",
                         "firstName": sp.get("firstName") or "", "lastName": sp.get("lastName") or "",
                         "party": sp.get("party") or "", "state": sp.get("state") or "",
                         "district": "" if district is None else str(district)})
    pa = rec.get("policyArea")
    return {"number": str(rec.get("number") or ""), "type": rec.get("type") or "",
            "congress": str(rec.get("congress") or ""), "title": rec.get("title") or "",
            "originChamber": rec.get("originChamber") or "", "introducedDate": rec.get("introducedDate") or "",
            "updateDate": rec.get("updateDate") or "", "constitutionalAuthorityStatement": "",
            "policyArea": pa.get("name") if isinstance(pa, dict) else None, "sponsors": sponsors,
            "cosponsors": [], "subjects": [], "actions": [], "summaries": [], "committees": [], "relatedBills": [],
            PLACEHOLDER_KEY: PLACEHOLDER_NOTE}


def _placeholder_or_absent(detail_file):
    """True when no detail file is held, or the one held is a placeholder. A real BILLSTATUS copy, or a file that can't
    be read, is never replaced by a placeholder."""
    if not detail_file.exists():
        return True
    try:
        with open(detail_file) as f:
            return PLACEHOLDER_KEY in json.load(f)
    except (OSError, ValueError):
        return False


def classify_failures(api_session, congress, failed, listed_by_number, congress_dir):
    """Sort one type's failed fetches for the bills check -> (counted, reserved, pending), and keep each reserved
    number's placeholder. One Congress.gov bill-record request per failure the listing titles "Reserved for ...";
    none for any other failure."""
    counted = reserved = pending = 0
    for bt, num, _bid in failed:
        item = listed_by_number.get(num) or {}
        if _reserved_title(item.get("title")):
            data = api_get(api_session, f"{API_BASE}/bill/{congress}/{bt}/{num}")
            rec = data.get("bill") if isinstance(data, dict) else None
            if isinstance(rec, dict) and _reserved_title(rec.get("title")) and not rec.get("textVersions"):
                reserved += 1
                detail_file = congress_dir / f"{bt}_{num}.json"
                if _placeholder_or_absent(detail_file):
                    tmp = congress_dir / f".{bt}_{num}.json.tmp"
                    with open(tmp, "w") as f:
                        json.dump(reserved_placeholder(rec), f, indent=2)
                    os.replace(tmp, detail_file)
                continue
        age = _age_days(item.get("introducedDate"))
        if age is not None and 0 <= age <= PENDING_DAYS:
            pending += 1
        else:
            counted += 1
    return counted, reserved, pending


# === Phase 3: Orchestrate download ===

def download_congress(api_session, bulk_session, congress, state, facts=None):
    """Download all bills for a congress. FACTS (a dict, current Congress only) collects the run's own counts for
    the bills feed's health check: listed, errors, behind (feed_hc.py; decisions_log §591, §699)."""
    congress_dir = OUTPUT_DIR / f"congress_{congress}"
    congress_dir.mkdir(parents=True, exist_ok=True)

    # Bills are introduced continuously within the current Congress, and
    # BILLSTATUS XML for existing bills back-fills as actions are recorded.
    # Skip at congress-level only for prior Congresses (immutable once the
    # session ends); for the current Congress always re-discover bills —
    # the per-bill completed_bills set still prevents re-downloading data
    # we already have.
    #
    # Bug history: prior to 2026-05-02 the congress-level skip fired for the
    # current Congress as soon as the first run marked it complete, and every
    # subsequent Saturday skipped Congress.gov entirely. Congress 119 got
    # marked complete on March 3 and legislation accumulated 60 days of
    # staleness with zero pulled. Same root cause as the 2026-04-25 FR
    # staleness incident — see bestpractices/incident_log.md.
    is_current_congress = (congress == CURRENT_CONGRESS)

    congress_key = str(congress)
    if congress_key in state.get("completed_congresses", []) and not is_current_congress:
        log.info(f"Congress {congress} already completed, skipping")
        return 0

    if congress_key not in state["completed_bills"]:
        state["completed_bills"][congress_key] = []

    total_relevant = 0
    total_checked = 0
    # Fetch failures this run (any class: 404/5xx/timeout/parse/degenerate).
    # Nonzero blocks the congress-complete marking below — an unmarked bill
    # behind a completed-congress skip would never be retried (#257).
    fetch_failures = 0
    # The failures the bills check counts (current Congress only): fetch_failures less the reserved numbers and the
    # pending bills (classify_failures(); BILLS_ALLOWED_ERRORS). The marking still uses fetch_failures.
    counted_failures = 0
    # A failed listing also blocks the marking (purple 56fbf00a's N1): marked complete, a prior Congress would never
    # be listed again, and the bills its listing missed would never be fetched.
    listing_failed = False
    _congress_start = time.time()

    for bill_type in BILL_TYPES:
        log.info(f"Processing {bill_type.upper()} bills for Congress {congress}...")

        # Phase 1: Get bill listing from Congress.gov API (or use cached).
        # For the current Congress, always refresh the list — new bills are
        # introduced continuously and a stale cached list would silently miss
        # them. For prior Congresses the list is immutable, so reuse the cache.
        list_file = congress_dir / f"{bill_type}_list.json"
        if list_file.exists() and not is_current_congress:
            with open(list_file) as f:
                bills = json.load(f)
            log.info(f"  Loaded cached list: {len(bills)} {bill_type.upper()} bills")
        else:
            try:
                bills = download_bills_list(api_session, congress, bill_type)
                listing_whole = True
            except ListingIncomplete as e:
                # Never save a partial list (owner queue 792): the bills listed before the failed page are still
                # processed below, but the saved list stays as it was and the run fails (main()).
                bills, listing_whole = e.bills, False
                listing_failed = True
                LISTING_FAILURES.append(f"{congress} {bill_type}: {e} ({len(bills)} listed before it)")
                log.error(f"  {bill_type.upper()} {congress}: listing INCOMPLETE ({e}); {list_file.name} kept as it "
                          f"was; this run will exit 1")
            if bills and listing_whole:
                with open(list_file, "w") as f:
                    json.dump(bills, f, indent=2)
            log.info(f"  Listed {len(bills)} {bill_type.upper()} bills from API"
                     + ("" if listing_whole else " (INCOMPLETE)"))
        if facts is not None:
            facts["listed"] = facts.get("listed", 0) + len(bills)

        if not bills:
            continue

        # Phase 2: Download bill details
        # Bills not yet completed, plus (current Congress) completed bills whose Congress.gov
        # list updateDate is newer than the copy held: the re-fetch rule (owner queue 311/328,
        # decisions_log §699). Without it a bill was downloaded once, so its later actions and
        # CBO estimates never arrived (10-27: 1,902 of 19,764 119th bills served stale).
        # bill_update_dates holds each copy's own updateDate, seeded once from the files on
        # disk; a re-fetched copy still older than the list (govinfo's BILLSTATUS lags for
        # some bills) is simply retried next run. Test: selftest_09_bill_refetch.py.
        completed = set(state["completed_bills"][congress_key])
        held_dates = state.setdefault("bill_update_dates", {}).setdefault(congress_key, {})
        listed_dates = {}
        pending = []
        for bill in bills:
            number = bill.get("number")
            bill_id = f"{congress}-{bill_type}-{number}"
            if bill_id not in completed:
                pending.append((bill_type, number, bill_id))
            elif is_current_congress:
                listed = (bill.get("updateDate") or "")[:10]
                if bill_id not in held_dates:
                    held_dates[bill_id] = held_update_date(congress_dir / f"{bill_type}_{number}.json")
                if listed and listed > held_dates[bill_id]:
                    pending.append((bill_type, number, bill_id))
                    listed_dates[bill_id] = listed

        if not pending:
            log.info(f"  All {len(bills)} {bill_type.upper()} bills already processed")
            continue

        listed_by_number = {b.get("number"): b for b in bills}
        failed = []   # this type's failed fetches, (type, number, bill_id), for classify_failures()

        use_api = congress < MIN_BILLSTATUS_CONGRESS
        method = "Congress.gov API" if use_api else "BILLSTATUS XML"
        log.info(f"  Downloading {len(pending)} bills via {method} ({len(bills) - len(pending)} cached; "
                 f"{len(listed_dates)} of them re-fetched as updated on Congress.gov)...")
        still_behind = 0

        type_relevant = 0
        batch_completed = []

        if use_api:
            # Sequential API downloads (rate-limited)
            for i, (bt, num, bid) in enumerate(pending):
                try:
                    parsed = download_bill_via_api(api_session, congress, bt, num)
                except Exception as e:
                    log.error(f"  Error processing {bid}: {e}")
                    fetch_failures += 1
                    failed.append((bt, num, bid))
                    total_checked += 1
                    continue

                # Never mark a bill complete on a failed or degenerate fetch —
                # marked-complete is never retried, so a transient 404 (the
                # govinfo publish lag) or an empty-<bill/> serve would be a
                # permanent silent loss (#257). Storage and marking gate
                # together: a rejected fetch leaves no file.
                if parsed and parsed.get("number"):
                    detail_file = congress_dir / f"{bt}_{num}.json"
                    with open(detail_file, "w") as f:
                        json.dump(parsed, f, indent=2)
                    type_relevant += 1
                    total_relevant += 1
                    held_dates[bid] = (parsed.get("updateDate") or "")[:10]
                    if bid not in completed:
                        batch_completed.append(bid)
                else:
                    fetch_failures += 1
                    failed.append((bt, num, bid))
                    log.warning(f"  {bid}: fetch failed or degenerate — not marked, will retry")
                total_checked += 1

                if (i + 1) % 100 == 0:
                    state["completed_bills"][congress_key].extend(batch_completed)
                    batch_completed = []
                    save_state(state)
                    rate = (i + 1) / max(1, (time.time() - _congress_start) / 3600)
                    remaining = len(pending) - (i + 1)
                    eta_hr = remaining / max(1, rate)
                    log.info(f"  Progress: {i + 1}/{len(pending)}, {type_relevant} saved | ~{rate:.0f}/hr, ~{eta_hr:.1f}hr remaining")
        else:
            # Parallel GovInfo bulk XML downloads
            with ThreadPoolExecutor(max_workers=BULK_WORKERS) as pool:
                futures = {}
                for bt, num, bid in pending:
                    f = pool.submit(download_single_billstatus, bulk_session, congress, bt, num)
                    futures[f] = (bt, num, bid)

                for i, future in enumerate(as_completed(futures)):
                    bt, num, bid = futures[future]
                    try:
                        parsed = future.result()
                    except Exception as e:
                        log.error(f"  Error processing {bid}: {e}")
                        fetch_failures += 1
                        failed.append((bt, num, bid))
                        continue

                    # Same gate as the API path: never mark on a failed or
                    # degenerate fetch; storage and marking gate together (#257).
                    if parsed and parsed.get("number"):
                        detail_file = congress_dir / f"{bt}_{num}.json"
                        with open(detail_file, "w") as f:
                            json.dump(parsed, f, indent=2)
                        type_relevant += 1
                        total_relevant += 1
                        held_dates[bid] = (parsed.get("updateDate") or "")[:10]
                        if held_dates[bid] < listed_dates.get(bid, ""):
                            still_behind += 1
                        if bid not in completed:
                            batch_completed.append(bid)
                    else:
                        fetch_failures += 1
                        failed.append((bt, num, bid))
                        log.warning(f"  {bid}: fetch failed or degenerate — not marked, will retry")
                    total_checked += 1

                    if (i + 1) % 500 == 0:
                        state["completed_bills"][congress_key].extend(batch_completed)
                        batch_completed = []
                        save_state(state)
                        log.info(f"  Progress: {i + 1}/{len(pending)} checked, {type_relevant} saved")

        # Save remaining batch
        state["completed_bills"][congress_key].extend(batch_completed)
        save_state(state)
        log.info(f"  {bill_type.upper()}: {type_relevant} saved out of {len(bills)} total")
        if still_behind:
            log.info(f"  {bill_type.upper()}: {still_behind} re-fetched copies still older than Congress.gov's "
                     f"list (govinfo BILLSTATUS lag); retried next run")
        if facts is not None:
            facts["behind"] = facts.get("behind", 0) + still_behind
            if failed:
                c, rsv, pnd = classify_failures(api_session, congress, failed, listed_by_number, congress_dir)
                counted_failures += c
                facts["reserved"] = facts.get("reserved", 0) + rsv
                facts["pending"] = facts.get("pending", 0) + pnd
                log.info(f"  {bill_type.upper()}: {len(failed)} failed fetch(es): {c} counted by the bills check; "
                         f"not counted: {rsv} reserved number(s) with no text, {pnd} introduced within {PENDING_DAYS} "
                         f"days")

    # Mark congress as completed — only after a failure-free run. An unmarked
    # (failed/pending) bill behind a completed-congress skip would never be
    # retried (#257). Reserved bill numbers keep a congress pending until the
    # end-of-congress adjudication pass (#257 rollover member).
    if fetch_failures == 0 and not listing_failed:
        if congress_key not in state["completed_congresses"]:
            state["completed_congresses"].append(congress_key)
    else:
        log.warning(f"Congress {congress}: {fetch_failures} fetch failure(s)"
                    + (", and a listing that failed part way" if listing_failed else "")
                    + " — NOT marking congress complete")
    save_state(state)

    log.info(f"Congress {congress} complete: {total_relevant} bills saved from {total_checked} checked")
    if facts is not None:
        facts["errors"] = facts.get("errors", 0) + counted_failures
    return total_relevant


def main():
    parser = argparse.ArgumentParser(description="Download Congress.gov legislation data")
    parser.add_argument("--congress", type=int, nargs="+",
                        help="Congress numbers to download (default: current + previous)")
    parser.add_argument("--full", action="store_true",
                        help="Download all available congresses (93-current)")
    parser.add_argument("--reset", action="store_true",
                        help="Reset download state and start fresh")
    args = parser.parse_args()

    api_key = load_config()
    api_session = create_api_session(api_key)
    bulk_session = create_bulk_session()

    if args.reset:
        if STATE_FILE.exists():
            STATE_FILE.unlink()
        log.info("State reset")

    state = load_state()
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    if args.full:
        congresses = list(range(93, CURRENT_CONGRESS + 1))
    elif args.congress:
        congresses = args.congress
    else:
        congresses = [CURRENT_CONGRESS - 1, CURRENT_CONGRESS]

    log.info(f"{'=' * 60}")
    log.info(f"Congress.gov Bill Download (BILLSTATUS bulk XML)")
    log.info(f"Congresses: {congresses}")
    log.info(f"Policy areas: all (no filter)")
    log.info(f"Bill types: {', '.join(t.upper() for t in BILL_TYPES)}")
    log.info(f"Parallel workers: {BULK_WORKERS}")
    log.info(f"{'=' * 60}")

    # The bills feed's health check (feed_hc.py; decisions_log §591, §699): a default or --full run speaks for the
    # feed; a hand run naming --congress does not.
    scheduled = CURRENT_CONGRESS in congresses and not args.congress

    # Test API connection
    test = api_get(api_session, f"{API_BASE}/bill/{CURRENT_CONGRESS}")
    if not test:
        log.error("Failed to connect to Congress.gov API. Check your API key.")
        if scheduled:
            feed_hc.report("bills", {"listed": None, "errors": 1, "note": "the Congress.gov API connection test failed"},
                           log=log.info)
        sys.exit(1)
    log.info("API connection verified")

    # Test GovInfo connection
    test_url = f"{GOVINFO_BASE}/{CURRENT_CONGRESS}/hr/BILLSTATUS-{CURRENT_CONGRESS}hr1.xml"
    try:
        test_resp = bulk_session.get(test_url, timeout=15)
        if test_resp.status_code == 200:
            log.info("GovInfo BILLSTATUS connection verified")
        else:
            log.warning(f"GovInfo returned {test_resp.status_code} — falling back to API-only mode")
    except Exception as e:
        log.warning(f"GovInfo connection failed: {e}")

    grand_total = 0
    start_time = time.time()
    facts = {"listed": 0, "errors": 0}

    for congress in congresses:
        log.info(f"\n--- Congress {congress} ---")
        count = download_congress(api_session, bulk_session, congress, state,
                                  facts=facts if congress == CURRENT_CONGRESS else None)
        grand_total += count

    if scheduled:
        key = str(CURRENT_CONGRESS)
        prev = state.get("bills_listed", {}).get(key)
        if prev:
            facts["min_listed"] = prev          # a Congress's bill list only grows: fewer = a listing failed part way
        facts["allowed_errors"] = BILLS_ALLOWED_ERRORS
        facts["added"] = grand_total
        facts["note"] = (f"{facts.pop('behind', 0)} re-fetched copies still older than Congress.gov's list (govinfo "
                         f"lag, retried next run); not counted: {facts.pop('reserved', 0)} reserved numbers with no "
                         f"text (placeholder kept, fetched again next run), {facts.pop('pending', 0)} pending bills "
                         f"(introduced within {PENDING_DAYS} days, not yet on govinfo); errors allowed: other fetch "
                         f"failures, each retried next run")
        if LISTING_FAILURES:
            facts["incomplete"] = list(LISTING_FAILURES)
        feed_hc.report("bills", facts, log=log.info)
        # The baseline comes only from a full fetch (owner queue 792): a partial count never becomes it, and the next
        # full fetch replaces a short one. It still only grows, so a full fetch below it keeps failing the check.
        if not LISTING_FAILURES and facts["listed"] >= (prev or 0):
            state.setdefault("bills_listed", {})[key] = facts["listed"]
            save_state(state)

    elapsed = time.time() - start_time
    log.info(f"\n{'=' * 60}")
    log.info(f"Download complete")
    log.info(f"  Total bills saved: {grand_total}")
    log.info(f"  Elapsed: {elapsed / 60:.1f} minutes")
    log.info(f"  Output: {OUTPUT_DIR}")
    log.info(f"{'=' * 60}")

    # Acquisition counter (followup_queue #92, OBSERVE-ONLY). grand_total =
    # Σ download_congress() = pre-dedup bills saved this run. SESSION-GATED
    # (recess/new-congress gaps → legitimately low); observe feeds the wave-2
    # staleness primitive. Never breaches.
    try:
        from acquisition_floor import record_acquisition
        record_acquisition("legislation", grand_total, mode="observe")
    except ImportError:
        log.error("acquisition_floor module missing — #92 observe counter not recorded")

    # A listing that failed part way fails the run (owner queue 792): the weekly counts it as a failed download.
    if LISTING_FAILURES:
        log.error(f"{len(LISTING_FAILURES)} listing(s) incomplete: {'; '.join(LISTING_FAILURES)}; exit 1")
        sys.exit(1)


if __name__ == "__main__":
    main()
