#!/usr/bin/env python3
"""
Phase 15: Lobbying Disclosure Data Pull

Downloads ALL lobbying disclosure data from the Senate LDA REST API
(lda.gov/api/v1/) and stores in a separate SQLite database.

Data includes:
- LD-1 registrations and LD-2 activity reports (filings endpoint)
- LD-203 political contributions (contributions endpoint); a report that lists none is one row of
  lobbying_no_contribution_reports (maintainer's decision 119, decisions_log §986)
- Reference constants (filing types, issue codes, government entities)

The old lda.senate.gov API migrated to lda.gov on June 30, 2026.

Expected volume: ~2-3 million filings (1999-present), 8,000-12,000 API pages.
At 2 requests/second: ~1.5-2 hours for the full pull.

Usage:
    python3 15_lobbying_disclosure.py                    # full pull
    python3 15_lobbying_disclosure.py --contributions    # contributions only
    python3 15_lobbying_disclosure.py --constants        # constants only
"""

import datetime
import decimal
import hashlib
import json
import logging
import shutil
import signal
import sqlite3
import sys
import time
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# === Configuration ===
CONFIG_FILE = Path(__file__).parent / "config.json"
with open(CONFIG_FILE) as f:
    CONFIG = json.load(f)

API_KEY = CONFIG["lda_api_key"]
BASE_URL = "https://lda.gov/api/v1"

PROJECT_DIR = Path(__file__).resolve().parent.parent
DB_PATH = PROJECT_DIR / "lobbying.db"
RAW_DIR = PROJECT_DIR / "lobbying_raw"
FILINGS_RAW_DIR = RAW_DIR / "filings"
CONTRIBUTIONS_RAW_DIR = RAW_DIR / "contributions"
# Set-aside copies of earlier pulls' raw pages (relay datadawn cyan #1 item 2e; decisions_log §420 R2). Never read by the
# pipeline: lda_retrieval.py reads only RAW_DIR.
PRESERVED_DIR = PROJECT_DIR / "lobbying_raw_preserved"
# Posted-date pulls (relay datadawn cyan #2 item 1): each run's pages of what LDA.gov posted since the last complete
# pull go in a new folder lobbying_raw/<kind>/posted/<run's UTC date>_posted_after_<date>/, never written into again.
# lda_retrieval.py reads them for the build stamp; its by-year dates read only the digit-named year folders.
POSTED_DIRNAME = "posted"
POSTED_OVERLAP_DAYS = 1   # each pull starts a day before the last complete one began, so nothing posted between falls out
LOG_DIR = PROJECT_DIR / "logs"
PROGRESS_FILE = LOG_DIR / "progress.txt"

PAGE_SIZE = 250
MIN_INTERVAL = 0.5  # 120 requests/minute = 2/sec, stay under with 0.5s gap

# === Logging ===
LOG_DIR.mkdir(parents=True, exist_ok=True)
log = logging.getLogger("lobbying")
log.setLevel(logging.INFO)
_fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s")
_fh = logging.FileHandler(LOG_DIR / "lobbying_pull.log")
_fh.setFormatter(_fmt)
_sh = logging.StreamHandler(sys.stdout)
_sh.setFormatter(_fmt)
log.addHandler(_fh)
log.addHandler(_sh)

# === Graceful shutdown ===
_shutdown = False

# === This run's per-year records (relay datadawn cyan #1 item 2f) ===
# Filings that failed to parse, by kind and filing year (a year fetched without failures is recorded as 0), and the
# years not fetched because their earlier pages could not be kept (item 2e). Written to logs/lda_parse_failures_last.json
# for the OpenRegs monthly's summary, and into the build stamp.
PARSE_FAILURES = {"filings": {}, "contributions": {}}
NOT_FETCHED_PAGES_NOT_KEPT = {"filings": [], "contributions": []}
# This run's posted-date pull per kind: its status ("complete", "incomplete" or "not run"), why, its window and counts.
POSTED = {"filings": {}, "contributions": {}}


def _handle_signal(signum, frame):
    global _shutdown
    log.warning("Shutdown signal received — finishing current request then stopping")
    _shutdown = True


signal.signal(signal.SIGINT, _handle_signal)
signal.signal(signal.SIGTERM, _handle_signal)


# === HTTP session ===
def make_session():
    s = requests.Session()
    s.headers.update({
        "Authorization": f"Token {API_KEY}",
        "Accept": "application/json",
        "User-Agent": "Mozilla/5.0 (compatible; DataDawn/1.0; +https://datadawn.org)",  # decisions_log §419 A1
    })
    retry = Retry(
        total=3,
        backoff_factor=2,
        status_forcelist=[500, 502, 503, 504],
        allowed_methods=["GET"],
    )
    s.mount("https://", HTTPAdapter(max_retries=retry))
    s.mount("http://", HTTPAdapter(max_retries=retry))
    return s


def progress(msg):
    with open(PROGRESS_FILE, "a") as f:
        f.write(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] {msg}\n")


# === Rate-limited request with 429 backoff ===
def api_get(session, url, params=None):
    """Make a GET request with rate limiting and 429 exponential backoff."""
    backoff = 1
    max_backoff = 120

    while True:
        time.sleep(MIN_INTERVAL)
        try:
            resp = session.get(url, params=params, timeout=120)

            if resp.status_code == 429:
                wait = min(backoff * 2, max_backoff)
                log.warning(f"429 rate limited — waiting {wait}s before retry")
                time.sleep(wait)
                backoff = wait
                continue

            if resp.status_code >= 500:
                log.warning(f"Server error {resp.status_code} — waiting 30s before retry")
                time.sleep(30)
                continue

            if resp.status_code == 400:
                log.warning(f"400 Bad Request for {url} params={params} — returning None")
                return None

            resp.raise_for_status()
            return resp.json()

        except requests.exceptions.ConnectionError as e:
            log.warning(f"Connection error: {e} — waiting 30s before retry")
            time.sleep(30)
            continue


# === Database setup ===
def create_database():
    """Create the lobbying database and all tables."""
    conn = sqlite3.connect(str(DB_PATH))
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")

    conn.executescript("""
        -- Reference tables
        CREATE TABLE IF NOT EXISTS lobbying_issue_codes (
            code TEXT PRIMARY KEY,
            description TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS lobbying_gov_entities (
            id INTEGER PRIMARY KEY,
            name TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS lobbying_filing_types (
            id INTEGER PRIMARY KEY,
            name TEXT NOT NULL,
            description TEXT
        );

        -- Raw filing metadata (both LD-1 and LD-2, one row per filing).
        -- income_amount / expense_amount: filing-level, XOR-populated (outside firms
        -- report income from clients; in-house lobbyists report expenses). Both are
        -- nullable; LD-1 registrations and many LD-203 contribution reports have neither.
        -- For "lobbying spending" aggregates filter to LD-2 quarterly activity reports:
        -- filing_type GLOB '[1234Q]*'. See decisions_log §64 (2026-05-22).
        CREATE TABLE IF NOT EXISTS lobbying_filings_raw (
            filing_uuid TEXT PRIMARY KEY,
            filing_type TEXT NOT NULL,
            registrant_id INTEGER,
            registrant_name TEXT,
            registrant_state TEXT,
            registrant_country TEXT,
            registrant_house_id INTEGER,
            client_id INTEGER,
            client_name TEXT,
            client_state TEXT,
            client_ppb_state TEXT,
            client_country TEXT,
            client_ppb_country TEXT,
            client_general_description TEXT,
            client_government_entity INTEGER,
            filing_year INTEGER,
            filing_period TEXT,
            received_date TEXT,
            income_amount REAL,
            expense_amount REAL,
            is_amendment INTEGER DEFAULT 0,
            is_no_activity INTEGER DEFAULT 0,
            is_termination INTEGER DEFAULT 0,
            affiliated_org_count INTEGER,
            raw_json TEXT
        );

        CREATE TABLE IF NOT EXISTS lobbying_affiliated_orgs (
            id INTEGER PRIMARY KEY,
            filing_uuid TEXT NOT NULL,
            org_name TEXT,
            country TEXT,
            country_code TEXT
        );

        -- LD-1 registrations
        CREATE TABLE IF NOT EXISTS lobbying_registrations (
            filing_uuid TEXT PRIMARY KEY,
            filing_type TEXT NOT NULL,
            registrant_id INTEGER,
            registrant_name TEXT NOT NULL,
            registrant_description TEXT,
            registrant_address TEXT,
            registrant_country TEXT,
            registrant_ppb_country TEXT,
            client_id INTEGER,
            client_name TEXT NOT NULL,
            client_description TEXT,
            client_country TEXT,
            client_ppb_country TEXT,
            client_state TEXT,
            effective_date TEXT,
            received_date TEXT,
            general_issue_codes TEXT,
            is_amendment INTEGER DEFAULT 0,
            termination_date TEXT
        );

        -- LD-2 activity reports.
        -- income_amount / expense_amount are NOT on this table: they are filing-level
        -- facts (one value per filing) and live on lobbying_filings_raw. Putting them
        -- here would replicate the same value across N activity rows for a filing with
        -- N activities, inflating any SUM by activity-count. See decisions_log §64.
        CREATE TABLE IF NOT EXISTS lobbying_activities (
            id INTEGER PRIMARY KEY,
            filing_uuid TEXT NOT NULL,
            filing_type TEXT NOT NULL,
            registrant_name TEXT NOT NULL,
            registrant_id INTEGER,
            client_name TEXT NOT NULL,
            filing_year INTEGER NOT NULL,
            filing_period TEXT NOT NULL,
            issue_code TEXT,
            specific_issues TEXT,
            government_entities TEXT,
            is_no_activity INTEGER DEFAULT 0,
            is_termination INTEGER DEFAULT 0,
            received_date TEXT,
            CONSTRAINT fk_activity_filing FOREIGN KEY (filing_uuid)
                REFERENCES lobbying_filings_raw(filing_uuid)
        );

        -- Lobbyists listed on filings
        CREATE TABLE IF NOT EXISTS lobbying_lobbyists (
            id INTEGER PRIMARY KEY,
            filing_uuid TEXT NOT NULL,
            lobbyist_name TEXT NOT NULL,
            covered_position TEXT,
            is_new INTEGER DEFAULT 0,
            CONSTRAINT fk_lobbyist_filing FOREIGN KEY (filing_uuid)
                REFERENCES lobbying_filings_raw(filing_uuid)
        );

        -- LD-203 contributions
        CREATE TABLE IF NOT EXISTS lobbying_contributions (
            id INTEGER PRIMARY KEY,
            filing_uuid TEXT NOT NULL,
            lobbyist_name TEXT,
            contributor_name TEXT,
            payee_name TEXT,
            recipient_name TEXT,
            contribution_type TEXT,
            amount INTEGER,
            contribution_date TEXT,
            filing_year INTEGER,
            filing_period TEXT,
            registrant_name TEXT,
            received_date TEXT
        );

        -- LD-203 reports that list no contributions: one row per report, with the lobbyist who filed it (NULL for an
        -- organization's own report). maintainer's decision 119 (decisions_log §986): until then each was an all-NULL row
        -- in lobbying_contributions, which dropped the name. A report is in exactly one of the two tables.
        CREATE TABLE IF NOT EXISTS lobbying_no_contribution_reports (
            id INTEGER PRIMARY KEY,
            filing_uuid TEXT NOT NULL,
            lobbyist_name TEXT,
            registrant_name TEXT,
            filer_type TEXT,
            no_contributions INTEGER,
            filing_year INTEGER,
            filing_period TEXT,
            received_date TEXT
        );
    """)

    # Create indexes (IF NOT EXISTS is implicit for CREATE INDEX IF NOT EXISTS)
    indexes = [
        "CREATE INDEX IF NOT EXISTS idx_reg_client_name ON lobbying_registrations(client_name COLLATE NOCASE)",
        "CREATE INDEX IF NOT EXISTS idx_reg_registrant_name ON lobbying_registrations(registrant_name COLLATE NOCASE)",
        "CREATE INDEX IF NOT EXISTS idx_act_client_name ON lobbying_activities(client_name COLLATE NOCASE)",
        "CREATE INDEX IF NOT EXISTS idx_act_issue_code ON lobbying_activities(issue_code)",
        "CREATE INDEX IF NOT EXISTS idx_act_filing_year ON lobbying_activities(filing_year)",
        "CREATE INDEX IF NOT EXISTS idx_act_filing_uuid ON lobbying_activities(filing_uuid)",
        "CREATE INDEX IF NOT EXISTS idx_lob_filing_uuid ON lobbying_lobbyists(filing_uuid)",
        "CREATE INDEX IF NOT EXISTS idx_lob_name ON lobbying_lobbyists(lobbyist_name COLLATE NOCASE)",
        "CREATE INDEX IF NOT EXISTS idx_raw_filing_type ON lobbying_filings_raw(filing_type)",
        "CREATE INDEX IF NOT EXISTS idx_raw_client ON lobbying_filings_raw(client_name COLLATE NOCASE)",
        "CREATE INDEX IF NOT EXISTS idx_raw_year ON lobbying_filings_raw(filing_year)",
        "CREATE INDEX IF NOT EXISTS idx_contrib_lobbyist ON lobbying_contributions(lobbyist_name COLLATE NOCASE)",
        "CREATE INDEX IF NOT EXISTS idx_contrib_recipient ON lobbying_contributions(recipient_name COLLATE NOCASE)",
        "CREATE INDEX IF NOT EXISTS idx_contrib_year ON lobbying_contributions(filing_year)",
        # parse_contribution() removes a report's earlier rows by filing_uuid before writing it again (selftest_15_lda_reparse.py R8)
        "CREATE INDEX IF NOT EXISTS idx_contrib_filing_uuid ON lobbying_contributions(filing_uuid)",
        # the same for a report that lists nothing (selftest_lda_no_contribution_reports.py N8)
        "CREATE INDEX IF NOT EXISTS idx_nocontrib_filing_uuid ON lobbying_no_contribution_reports(filing_uuid)",
        "CREATE INDEX IF NOT EXISTS idx_nocontrib_lobbyist ON lobbying_no_contribution_reports(lobbyist_name COLLATE NOCASE)",
        "CREATE INDEX IF NOT EXISTS idx_nocontrib_year ON lobbying_no_contribution_reports(filing_year)",
    ]
    for idx_sql in indexes:
        conn.execute(idx_sql)

    conn.commit()
    conn.close()
    log.info(f"Database ready: {DB_PATH}")


# === Constants pull ===
def _store_filing_types(conn, items):
    """One lobbying_filing_types row per type, matched by name (relay datadawn cyan #3 item 3;
    selftest_15_lda_types_and_stamp.py). LDA.gov's filing types carry a code ("value", e.g. "Q1") and a "name", and no
    "id", so the old INSERT OR REPLACE with id None gave every type a new row on every run (600 rows for 50 types by
    2026-11). Now: insert only the names the table lacks, then remove exact repeats (same name and description),
    keeping each one's lowest id. An answer naming no types changes nothing; a type LDA.gov stops listing keeps its row.
    Returns (names in the answer, rows added, rows removed)."""
    names = {}
    for item in items:
        if isinstance(item, dict):
            n = safe_str(item.get("name"))
            if n and n not in names:
                names[n] = item.get("description")
    if not names:
        log.warning("  Filing types: LDA.gov's answer named no types; the table is left as it was")
        return 0, 0, 0
    have = {r[0] for r in conn.execute("SELECT name FROM lobbying_filing_types")}
    added = 0
    for n, desc in names.items():
        if n not in have:
            conn.execute("INSERT INTO lobbying_filing_types (name, description) VALUES (?, ?)", (n, desc))
            added += 1
    removed = conn.execute("DELETE FROM lobbying_filing_types WHERE id NOT IN "
                           "(SELECT MIN(id) FROM lobbying_filing_types GROUP BY name, description)").rowcount
    left = conn.execute("SELECT COUNT(*) FROM (SELECT name FROM lobbying_filing_types GROUP BY name "
                        "HAVING COUNT(*) > 1)").fetchone()[0]
    if left:
        log.warning(f"  Filing types: {left} name(s) still have more than one row (their descriptions differ)")
    return len(names), added, removed


def pull_constants(session):
    """Pull reference/lookup tables: filing types, issue codes, government entities."""
    conn = sqlite3.connect(str(DB_PATH))

    # Filing types
    log.info("Pulling filing types...")
    data = api_get(session, f"{BASE_URL}/constants/filing/filingtypes/")
    if isinstance(data, list):
        items = data
    else:
        items = data.get("results", data) if isinstance(data, dict) else []
    names, added, removed = _store_filing_types(conn, items)
    conn.commit()
    held = conn.execute("SELECT COUNT(*) FROM lobbying_filing_types").fetchone()[0]
    log.info(f"  Filing types: {names} named by LDA.gov; {added} added, {removed} repeated row(s) removed; "
             f"{held} row(s) held")

    # Issue codes
    log.info("Pulling lobbying activity issue codes...")
    data = api_get(session, f"{BASE_URL}/constants/filing/lobbyingactivityissues/")
    if isinstance(data, list):
        items = data
    else:
        items = data.get("results", data) if isinstance(data, dict) else []
    count = 0
    for item in items:
        if isinstance(item, dict):
            code = item.get("code") or item.get("id") or item.get("value")
            desc = item.get("description") or item.get("name") or ""
            if code:
                conn.execute(
                    "INSERT OR REPLACE INTO lobbying_issue_codes (code, description) VALUES (?, ?)",
                    (str(code), desc),
                )
                count += 1
    conn.commit()
    log.info(f"  Issue codes: {count} records")

    # Government entities
    log.info("Pulling government entities...")
    data = api_get(session, f"{BASE_URL}/constants/filing/governmententities/")
    if isinstance(data, list):
        items = data
    else:
        items = data.get("results", data) if isinstance(data, dict) else []
    count = 0
    for item in items:
        if isinstance(item, dict):
            conn.execute(
                "INSERT OR REPLACE INTO lobbying_gov_entities (id, name) VALUES (?, ?)",
                (item.get("id"), item.get("name", "")),
            )
            count += 1
    conn.commit()
    log.info(f"  Government entities: {count} records")

    conn.close()
    log.info("Constants pull complete")


# === Filing parsing ===
def safe_str(val):
    """Safely convert a value to trimmed string, or None."""
    if val is None:
        return None
    s = str(val).strip()
    return s if s else None


def safe_int(val):
    """Safely convert to integer, or None."""
    if val is None:
        return None
    try:
        return int(float(val))
    except (ValueError, TypeError):
        return None


def safe_float(val):
    """Safely convert to float, or None."""
    if val is None:
        return None
    try:
        return float(val)
    except (ValueError, TypeError):
        return None


def safe_amount(val):
    """A money amount as LDA.gov sends it ("2077.50"), kept to the cent: an integer when whole, otherwise a real value
    (relay datadawn cyan #1 item 3; selftest_15_lda_reparse_saved.py S3, S3b). SQLite's INTEGER affinity stores a whole
    value as an integer and keeps 2077.5 as a real one, so lobbying_contributions.amount keeps its declared type. Until
    this, the amount went through safe_int(), whose int(float()) dropped the cents (2077.50 was stored as 2077)."""
    if val is None:
        return None
    try:
        d = decimal.Decimal(str(val).strip())
    except (decimal.InvalidOperation, ValueError, TypeError):
        return None
    if not d.is_finite():
        return None
    d = d.quantize(decimal.Decimal("0.01"), rounding=decimal.ROUND_HALF_UP)
    return int(d) if d == d.to_integral_value() else float(d)


def extract_nested_id(obj):
    """Extract ID from a nested object like {'id': 123, 'name': 'foo'}."""
    if isinstance(obj, dict):
        return obj.get("id")
    return obj


def extract_nested_name(obj):
    """Extract name from a nested object."""
    if isinstance(obj, dict):
        return safe_str(obj.get("name"))
    return safe_str(obj)


def get_filing_type_name(filing):
    """Get the filing type string (e.g., 'LD-1', 'LD-2') from a filing dict."""
    ft = filing.get("filing_type")
    if isinstance(ft, dict):
        return safe_str(ft.get("name")) or safe_str(ft.get("id"))
    return safe_str(ft)


def _one_version(parse):
    """Make a parse write exactly one copy of a filing's rows, as one unit (cyan ae74aef4, relay datadawn cyan #2 item 1;
    selftest_15_lda_reparse.py). Every run that fetches a filing year again parses its filings again, and the posted-date
    pull overlaps the last one by a day, so a parse must replace the filing's rows, not add to them: each parse function
    removes the filing's earlier child rows before writing. Run inside a savepoint, nested in the page's transaction
    (opened here if none is), so a parse that fails part-way leaves the earlier version's rows exactly as they were, and
    the page's single commit still covers every filing on it."""
    def wrapped(filing, conn):
        if not conn.in_transaction:
            conn.execute("BEGIN")
        conn.execute("SAVEPOINT one_filing")
        try:
            parse(filing, conn)
        except BaseException:
            conn.execute("ROLLBACK TO one_filing")
            conn.execute("RELEASE one_filing")
            raise
        conn.execute("RELEASE one_filing")
    wrapped.__name__, wrapped.__doc__ = parse.__name__, parse.__doc__
    return wrapped


@_one_version
def parse_filing(filing, conn):
    """Parse a single filing JSON object and insert into appropriate tables."""
    filing_uuid = safe_str(filing.get("filing_uuid"))
    if not filing_uuid:
        return

    filing_type = get_filing_type_name(filing)
    if not filing_type:
        filing_type = "UNKNOWN"

    # Registrant info
    registrant = filing.get("registrant", {}) or {}
    registrant_id = extract_nested_id(registrant) or safe_int(registrant.get("id"))
    registrant_name = safe_str(registrant.get("name")) or safe_str(registrant.get("registrant_name")) or ""
    registrant_desc = safe_str(registrant.get("description"))
    # No bare "address" key exists in the registrant object (raw audit 500/500,
    # #316) -- compose from the component fields the API actually sends.
    _addr_parts = [safe_str(registrant.get(k)) for k in
                   ("address_1", "address_2", "address_3", "address_4",
                    "city", "state", "zip", "country")]
    registrant_address = ", ".join(p for p in _addr_parts if p) or None
    registrant_state = safe_str(registrant.get("state"))
    registrant_country = safe_str(registrant.get("country"))
    registrant_ppb_country = safe_str(registrant.get("ppb_country"))
    registrant_house_id = safe_int(registrant.get("house_registrant_id"))

    # Client info
    client = filing.get("client", {}) or {}
    client_id = extract_nested_id(client) or safe_int(client.get("id"))
    client_name = safe_str(client.get("name")) or safe_str(client.get("client_name")) or ""
    client_desc = safe_str(client.get("general_description")) or safe_str(client.get("description"))
    client_country = safe_str(client.get("country"))
    client_ppb_country = safe_str(client.get("ppb_country"))
    client_state = safe_str(client.get("state"))
    client_ppb_state = safe_str(client.get("ppb_state"))
    client_govt_entity_raw = client.get("client_government_entity")
    client_government_entity = 1 if client_govt_entity_raw else (0 if client_govt_entity_raw is False else None)

    # Affiliated organizations (list)
    affiliated = filing.get("affiliated_organizations") or []
    affiliated_count = len(affiliated) if isinstance(affiliated, list) else None

    # Filing metadata
    filing_year = safe_int(filing.get("filing_year"))
    filing_period = safe_str(filing.get("filing_period"))
    received_date = safe_str(filing.get("dt_posted")) or safe_str(filing.get("received_date"))
    effective_date = safe_str(filing.get("effective_date"))
    termination_date = safe_str(filing.get("termination_date"))

    # Amounts: filing-level, XOR-populated (outside firms report income; in-house
    # lobbyists report expenses). Both nullable. See decisions_log §64.
    income_amount = safe_float(filing.get("income"))
    expense_amount = safe_float(filing.get("expenses"))

    # Flags
    is_amendment = 1 if filing_type and "A" in filing_type.upper() and filing_type.upper() != "LD-2" else 0
    # More precise: LD-1A, LD-2A are amendments
    if filing_type and filing_type.upper().endswith("A"):
        is_amendment = 1
    # The LDA API sends no is_no_activity key (0 of 1,050 raw filings, no
    # variant spelling -- #316). The signal is the filing-type code: the
    # Y-suffixed twins are the "(No Activity)" filings, EXCEPT the code YY,
    # which is the Year-End BASE type (its no-activity twin is YYY).
    # Exhaustive (code, display) pass 2026-07-10: exactly 50 codes, and the
    # no-activity set is exactly the 24 Y-suffix codes under this rule.
    _ft = (filing_type or "").upper()
    is_no_activity = 1 if (_ft.endswith("Y") and _ft != "YY") else 0
    is_termination = 1 if filing.get("is_termination") or termination_date else 0

    # Insert into lobbying_filings_raw
    raw_json = json.dumps(filing)
    conn.execute("""
        INSERT OR REPLACE INTO lobbying_filings_raw
        (filing_uuid, filing_type, registrant_id, registrant_name,
         registrant_state, registrant_country, registrant_house_id,
         client_id, client_name,
         client_state, client_ppb_state, client_country, client_ppb_country,
         client_general_description, client_government_entity,
         filing_year, filing_period, received_date,
         income_amount, expense_amount,
         is_amendment, is_no_activity, is_termination,
         affiliated_org_count, raw_json)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """, (
        filing_uuid, filing_type, registrant_id, registrant_name,
        registrant_state, registrant_country, registrant_house_id,
        client_id, client_name,
        client_state, client_ppb_state, client_country, client_ppb_country,
        client_desc, client_government_entity,
        filing_year, filing_period, received_date,
        income_amount, expense_amount,
        is_amendment, is_no_activity, is_termination,
        affiliated_count, raw_json,
    ))

    # Affiliated organizations (one row per)
    conn.execute("DELETE FROM lobbying_affiliated_orgs WHERE filing_uuid=?", (filing_uuid,))
    # The filing's activity and lobbyist rows from an earlier parse go too, so this parse writes the only copy
    # (_one_version above; before this, every re-fetch appended another copy).
    conn.execute("DELETE FROM lobbying_activities WHERE filing_uuid=?", (filing_uuid,))
    conn.execute("DELETE FROM lobbying_lobbyists WHERE filing_uuid=?", (filing_uuid,))
    if isinstance(affiliated, list):
        for a in affiliated:
            if isinstance(a, dict):
                conn.execute("""
                    INSERT INTO lobbying_affiliated_orgs (filing_uuid, org_name, country, country_code)
                    VALUES (?, ?, ?, ?)
                """, (filing_uuid, safe_str(a.get("name")), safe_str(a.get("country")), safe_str(a.get("country_display"))))

    # Determine if this is an LD-1 (registration) or LD-2 (activity report)
    ft_upper = filing_type.upper() if filing_type else ""

    if ft_upper.startswith("LD-1") or ft_upper in ("RR", "RA"):
        # Registration — insert into lobbying_registrations
        # Collect issue area codes
        lobbying_activities = filing.get("lobbying_activities", []) or []
        issue_codes = set()
        for act in lobbying_activities:
            if isinstance(act, dict):
                issue = act.get("general_issue_code")
                if isinstance(issue, dict):
                    code = issue.get("code") or issue.get("value")
                elif issue:
                    code = issue
                else:
                    code = None
                if code:
                    issue_codes.add(str(code))

        general_issue_codes = ",".join(sorted(issue_codes)) if issue_codes else None

        conn.execute("""
            INSERT OR REPLACE INTO lobbying_registrations
            (filing_uuid, filing_type, registrant_id, registrant_name,
             registrant_description, registrant_address, registrant_country,
             registrant_ppb_country, client_id, client_name, client_description,
             client_country, client_ppb_country, client_state, effective_date,
             received_date, general_issue_codes, is_amendment, termination_date)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            filing_uuid, filing_type, registrant_id, registrant_name,
            registrant_desc, registrant_address, registrant_country,
            registrant_ppb_country, client_id, client_name, client_desc,
            client_country, client_ppb_country, client_state, effective_date,
            received_date, general_issue_codes, is_amendment, termination_date,
        ))

    if not (ft_upper.startswith("LD-1") or ft_upper in ("RR", "RA")):
        # Activity report — one row per lobbying activity within the filing
        lobbying_activities = filing.get("lobbying_activities", []) or []

        if not lobbying_activities:
            # Filing with no specific activities (e.g., no-activity report).
            # Filing-level income/expense lives on lobbying_filings_raw, not here.
            conn.execute("""
                INSERT INTO lobbying_activities
                (filing_uuid, filing_type, registrant_name, registrant_id,
                 client_name, filing_year, filing_period, issue_code,
                 specific_issues, government_entities,
                 is_no_activity, is_termination, received_date)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                filing_uuid, filing_type, registrant_name, registrant_id,
                client_name, filing_year, filing_period or "", None,
                None, None, is_no_activity, is_termination, received_date,
            ))
        else:
            for act in lobbying_activities:
                if not isinstance(act, dict):
                    continue

                # Extract issue code
                issue = act.get("general_issue_code")
                if isinstance(issue, dict):
                    issue_code = safe_str(issue.get("code")) or safe_str(issue.get("value"))
                else:
                    issue_code = safe_str(issue)

                specific_issues = safe_str(act.get("description")) or safe_str(act.get("specific_issues"))

                # Government entities contacted
                gov_entities_list = act.get("government_entities", []) or []
                gov_names = []
                for ge in gov_entities_list:
                    if isinstance(ge, dict):
                        name = ge.get("name")
                    else:
                        name = ge
                    if name:
                        gov_names.append(str(name).strip())
                government_entities = ",".join(gov_names) if gov_names else None

                conn.execute("""
                    INSERT INTO lobbying_activities
                    (filing_uuid, filing_type, registrant_name, registrant_id,
                     client_name, filing_year, filing_period, issue_code,
                     specific_issues, government_entities,
                     is_no_activity, is_termination, received_date)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """, (
                    filing_uuid, filing_type, registrant_name, registrant_id,
                    client_name, filing_year, filing_period or "", issue_code,
                    specific_issues, government_entities,
                    is_no_activity, is_termination, received_date,
                ))

    # Lobbyists — nested inside lobbying_activities[].lobbyists[]
    seen_lobbyists = set()
    for act in (filing.get("lobbying_activities", []) or []):
        if not isinstance(act, dict):
            continue
        for lob in (act.get("lobbyists", []) or []):
            if not isinstance(lob, dict):
                continue
            lobbyist = lob.get("lobbyist", lob)
            if isinstance(lobbyist, dict):
                first = safe_str(lobbyist.get("first_name")) or ""
                last = safe_str(lobbyist.get("last_name")) or ""
                name = f"{first} {last}".strip() if (first or last) else safe_str(lobbyist.get("name")) or ""
            else:
                name = safe_str(lobbyist) or ""

            if not name:
                continue

            # Deduplicate within a filing (same lobbyist may appear in multiple activities)
            lob_key = (filing_uuid, name.lower())
            if lob_key in seen_lobbyists:
                continue
            seen_lobbyists.add(lob_key)

            covered = safe_str(lob.get("covered_position")) or safe_str(lob.get("covered_official_position"))
            is_new = 1 if lob.get("is_new") or lob.get("new") else 0

            conn.execute("""
                INSERT INTO lobbying_lobbyists
                (filing_uuid, lobbyist_name, covered_position, is_new)
                VALUES (?, ?, ?, ?)
            """, (filing_uuid, name, covered, is_new))


# === Filings pull ===
def get_resume_date(table, date_column="received_date"):
    """Get the most recent received_date from a table for resume support."""
    conn = sqlite3.connect(str(DB_PATH))
    try:
        row = conn.execute(
            f"SELECT MAX({date_column}) FROM {table}"
        ).fetchone()
        return row[0] if row and row[0] else None
    except sqlite3.OperationalError:
        return None
    finally:
        conn.close()


def _sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _pages(d):
    """The raw page files in a folder, by name; none if it is not a folder."""
    try:
        return sorted(p for p in d.iterdir() if p.is_file() and p.name.endswith(".json"))
    except (FileNotFoundError, NotADirectoryError):
        return []


def preserve_year_pages(kind, year, year_dir):
    """Keep the pages an earlier pull left for this filing year before the run fetches the year again, since fetching
    rewrites them in place (relay datadawn cyan #1 item 2e; maintainer's keep-all-data ruling, decisions_log §420 R2).

    The copy goes to lobbying_raw_preserved/<UTC date of that pull>_pull_of_<year>/<kind>/<year>/, file times kept, and
    counts only once it is checked page for page (same names, same sha256). A copy already there with the same pages is
    reused; a different one at that name is left alone and the copy goes to <name>_2, _3 and so on. It is written under
    a .partial name and renamed once checked, so a half-made copy never looks finished. Real copies, never hard links:
    the fetch rewrites each page file in place, which would change a hard-linked copy too.

    Returns True when the year may be fetched (nothing to keep, or kept). Returns False when its pages could not be
    kept: the caller then skips the year this run, so they are not overwritten, and the year stays open."""
    pages = _pages(year_dir)
    if not pages:
        return True
    try:
        src = {p.name: _sha256(p) for p in pages}
        last = max(p.stat().st_mtime for p in pages)
        day = datetime.datetime.fromtimestamp(last, datetime.timezone.utc).strftime("%Y-%m-%d")
        n = 1
        while True:
            top = PRESERVED_DIR / (f"{day}_pull_of_{year}" + ("" if n == 1 else f"_{n}"))
            dest = top / kind / str(year)
            if not dest.exists():
                break
            if {p.name: _sha256(p) for p in _pages(dest)} == src:
                log.info(f"  {kind} {year}: the {day} pull's {len(pages):,} pages are already kept at {dest}")
                return True
            n += 1
        new_top = not top.exists()
        partial = dest.with_name(dest.name + ".partial")
        if partial.exists():
            shutil.rmtree(partial)
        partial.mkdir(parents=True)
        for p in pages:
            shutil.copy2(p, partial / p.name)
        if {p.name: _sha256(p) for p in _pages(partial)} != src:
            raise OSError(f"the copy at {partial} does not match the pages it copied")
        partial.rename(dest)
        if new_top:
            (top / "README.txt").write_text(
                f"Kept by openregs/scripts/15_lobbying_disclosure.py before it fetched filing year {year} again "
                f"(relay datadawn cyan #1 item 2e, under maintainer's keep-all-data ruling, decisions_log §420 R2).\n"
                f"What: an exact copy, file times kept, of the loader's raw LDA.gov API pages for filing year {year} "
                f"as an earlier pull left them (that pull's last page is dated {day} UTC), one folder per kind.\n"
                f"Checked: the same page names and the same sha256 for every page as the source at the time of the "
                f"copy.\nNot read by any pipeline step; lda_retrieval.py reads only lobbying_raw/<kind>/<year>/.\n")
        log.info(f"  {kind} {year}: kept the {day} pull's {len(pages):,} pages at {dest}")
        return True
    except Exception as e:
        log.error(f"  {kind} {year}: the earlier pages could NOT be kept ({type(e).__name__}: {e}); "
                  f"not fetching {year} this run, so they are not overwritten")
        NOT_FETCHED_PAGES_NOT_KEPT[kind].append(year)
        return False


def _fmt_counts(counts):
    bad = {y: n for y, n in counts.items() if n}
    if not counts:
        return "no years fetched"
    if not bad:
        return f"0 in all {len(counts)} years fetched"
    return ", ".join(f"{y}: {n:,}" for y, n in sorted(bad.items())) + f" (0 in the other {len(counts) - len(bad)})"


def write_run_receipt(start_time):
    """logs/lda_parse_failures_last.json: this run's parse failures by kind and filing year, and the years it did not
    fetch because their earlier pages could not be kept. Rewritten every run, with written_epoch, so the OpenRegs
    monthly's summary prints this run's counts and can tell a stale file from a fresh one (the walker-signals pattern
    in monthly_update.sh). Non-gating: a failed write is logged, never fatal."""
    d = {"written": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "written_epoch": int(time.time()),
         "run_started_epoch": int(start_time), "status": "interrupted" if _shutdown else "complete",
         "filings": PARSE_FAILURES["filings"], "contributions": PARSE_FAILURES["contributions"],
         "not_fetched_pages_not_kept": NOT_FETCHED_PAGES_NOT_KEPT, "posted": POSTED}
    path = LOG_DIR / "lda_parse_failures_last.json"
    try:
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps(d, indent=1, sort_keys=True))
        tmp.rename(path)
    except OSError as e:
        log.warning(f"parse-failure receipt not written ({e})")
    total = sum(PARSE_FAILURES["filings"].values()) + sum(PARSE_FAILURES["contributions"].values())
    (log.error if total else log.info)(
        f"Parse failures this run: filings {_fmt_counts(PARSE_FAILURES['filings'])}; "
        f"LD-203 contributions reports {_fmt_counts(PARSE_FAILURES['contributions'])}")
    for kind in ("filings", "contributions"):
        if NOT_FETCHED_PAGES_NOT_KEPT[kind]:
            log.error(f"Not fetched this run because their earlier pages could not be kept: {kind} "
                      f"{', '.join(str(y) for y in NOT_FETCHED_PAGES_NOT_KEPT[kind])}")
    for kind in ("filings", "contributions"):
        p = POSTED[kind]
        if p and p.get("status") != "complete":
            log.error(f"Posted-date pull of {kind}: {p.get('status')} ({p.get('why', '')}); the next run starts from "
                      f"the same date")


def _utc_date(t):
    return datetime.datetime.fromtimestamp(t, datetime.timezone.utc).date()


def pull_posted(session, kind):
    """Fetch what LDA.gov posted since the last complete posted-date pull, for every filing year (relay datadawn cyan #2
    item 1, the drafting chat's call on cyan ae74aef4's measurement; selftest_15_lda_posted_pull.py). A filing year marked
    complete is not fetched again by year, so this is how late filings, amendments and later reports for any year arrive.

    Start: the day before the last complete pull began (state key posted_complete_through, the UTC date it began). Before
    the first one, the day before the oldest saved page of a complete year (when that year's full pull began); with no
    such page the pull does not run, rather than guess a date. LDA.gov's filter includes the start date itself, and every
    filing is parsed through _one_version, so the overlap writes nothing twice.

    Pages: a new folder per run, lobbying_raw/<kind>/posted/<run's UTC date>_posted_after_<start>/ (_2, _3 if the name is
    taken), never written into again, with pull.json saying what was asked and what came back. If the folder can't be
    made, nothing is fetched (the posted pages are the only copy of what this pull retrieved).

    The start moves only on a complete pull: no page failed, the run wasn't stopped, and the records fetched reached
    LDA.gov's own count for the window. Otherwise the next run asks for the same window again."""
    parse = parse_filing if kind == "filings" else parse_contribution
    kind_dir = RAW_DIR / kind
    state_file = LOG_DIR / f"lobbying_{kind}_state.json"
    state = json.loads(state_file.read_text()) if state_file.exists() else {"completed_years": []}
    through = state.get("posted_complete_through")
    if through:
        start = datetime.date.fromisoformat(through) - datetime.timedelta(days=POSTED_OVERLAP_DAYS)
        start_from = f"the last complete posted-date pull, which began {through}"
    else:
        times = [p.stat().st_mtime for y in state.get("completed_years", []) for p in _pages(kind_dir / str(y))]
        if not times:
            POSTED[kind] = {"status": "not run", "why": "no posted-date pull has completed and no complete filing year "
                                                         "has a saved page to read a start date from"}
            log.error(f"  Posted-date pull of {kind} NOT run: {POSTED[kind]['why']}")
            return
        oldest = _utc_date(min(times))
        start = oldest - datetime.timedelta(days=POSTED_OVERLAP_DAYS)
        start_from = f"the oldest saved page of a complete filing year, {oldest}"
    began = time.time()
    run_day = _utc_date(began).isoformat()
    base_name = f"{run_day}_posted_after_{start.isoformat()}"
    try:
        n = 1
        while True:
            folder = kind_dir / POSTED_DIRNAME / (base_name + ("" if n == 1 else f"_{n}"))
            if not folder.exists():
                break
            n += 1
        folder.mkdir(parents=True)
    except Exception as e:
        POSTED[kind] = {"status": "not run", "posted_after": start.isoformat(),
                        "why": f"its folder could not be made ({type(e).__name__}: {e})"}
        log.error(f"  Posted-date pull of {kind} NOT run: {POSTED[kind]['why']}; nothing fetched, start unchanged")
        return

    log.info(f"  Posted-date pull of {kind}: everything LDA.gov posted after {start} (from {start_from}), "
             f"any filing year, into {folder}")
    conn = sqlite3.connect(str(DB_PATH))
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")
    page, fetched, api_count, failed = 1, 0, None, False
    try:
        while not _shutdown:
            data = api_get(session, f"{BASE_URL}/{kind}/", params={
                "page_size": PAGE_SIZE, "page": page, "filing_dt_posted_after": start.isoformat(),
                "ordering": "dt_posted"})
            if data is None:
                log.error(f"  Posted-date pull of {kind}: page {page} failed, stopping")
                failed = True
                break
            results = data.get("results", []) or []
            if api_count is None:
                api_count = data.get("count", 0)
            (folder / f"page_{page:04d}.json").write_text(json.dumps(data))
            for item in results:
                fy = str(safe_int(item.get("filing_year")) if isinstance(item, dict) else None)
                PARSE_FAILURES[kind].setdefault(fy, 0)
                try:
                    parse(item, conn)
                except Exception as e:
                    PARSE_FAILURES[kind][fy] += 1
                    log.error(f"  Posted-date pull of {kind}: filing year {fy}: "
                              f"{item.get('filing_uuid', '???') if isinstance(item, dict) else '???'} "
                              f"failed to parse and is not in the database: {e}")
            conn.commit()
            fetched += len(results)
            if page % 10 == 0 or page == 1 or not data.get("next"):
                log.info(f"    posted {kind} page {page}: {fetched:,}/{api_count or 0:,}")
            if not data.get("next") or not results:
                break
            page += 1
    finally:
        conn.close()

    complete = not _shutdown and not failed and fetched >= (api_count or 0)
    why = ("" if complete else "stopped" if _shutdown else "a page failed" if failed
           else f"fetched {fetched:,} of LDA.gov's {api_count or 0:,}")
    finished = time.time()
    manifest = {"kind": kind, "posted_after": start.isoformat(), "start_from": start_from,
                "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(began)),
                "finished_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(finished)),
                "status": "complete" if complete else "incomplete", "why": why, "api_count": api_count,
                "fetched": fetched, "pages": len(_pages(folder)),
                "request": f"{BASE_URL}/{kind}/?filing_dt_posted_after={start.isoformat()}&ordering=dt_posted"
                           f"&page_size={PAGE_SIZE}"}
    try:
        (folder / "pull.json").write_text(json.dumps(manifest, indent=1, sort_keys=True))
    except OSError as e:
        log.error(f"  Posted-date pull of {kind}: pull.json not written ({e})")
    POSTED[kind] = {k: manifest[k] for k in ("status", "why", "posted_after", "api_count", "fetched", "pages")}
    POSTED[kind]["folder"] = str(folder.relative_to(PROJECT_DIR))
    if complete:
        state = json.loads(state_file.read_text()) if state_file.exists() else {"completed_years": []}
        state["posted_complete_through"] = run_day
        tmp = state_file.with_suffix(".tmp")
        tmp.write_text(json.dumps(state, indent=2))
        tmp.rename(state_file)
        log.info(f"  Posted-date pull of {kind}: complete, {fetched:,} of LDA.gov's {api_count or 0:,}; the next pull "
                 f"starts {POSTED_OVERLAP_DAYS} day before {run_day}")
    else:
        log.error(f"  Posted-date pull of {kind}: INCOMPLETE ({why}); the start stays at {start}")
    progress(f"Lobbying {kind}: posted-date pull {'complete' if complete else 'INCOMPLETE'} — "
             f"{fetched:,} of {api_count or 0:,} posted after {start}")


def pull_filings(session):
    """Pull all filings with pagination by year (API requires a filter param)."""
    FILINGS_RAW_DIR.mkdir(parents=True, exist_ok=True)

    # Check which years are already complete via state file
    state_file = LOG_DIR / "lobbying_filings_state.json"
    if state_file.exists():
        state = json.loads(state_file.read_text())
    else:
        state = {"completed_years": []}
    completed = set(state.get("completed_years", []))

    conn = sqlite3.connect(str(DB_PATH))
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")

    total_fetched = 0
    total_parsed = 0
    parse_errors = 0
    filing_types_seen = {}
    global_page = 0

    # The API requires at least one filter; iterate by filing_year (1999-present)
    import datetime
    current_year = datetime.date.today().year
    years = list(range(1999, current_year + 1))

    # A year marked complete is not fetched again by filing year: what LDA.gov posts later, for ANY filing year (late
    # filings, amendments, the prior year's Q4 reports landing in January), arrives through the posted-date pull that
    # follows (pull_posted; relay datadawn cyan #2 item 1). Only a year never fetched in full, or left open by a failed
    # or short fetch, is fetched here.
    #
    # History: until 2026-05-02 the current year was skipped once marked complete, so its later filings never arrived
    # (bestpractices/incident_log.md "2026-05-02 deploy hang" entry + the 2026-04-25 FR staleness entry); from then until
    # the posted-date pull, the current year (and the prior year, January to March) was re-fetched in full every run,
    # which still missed what was posted later for older years, and appended a copy of every re-parsed filing's child
    # rows until _one_version.
    for year in years:
        if _shutdown:
            break
        if str(year) in completed:
            log.info(f"  Year {year}: already complete, skipping (later postings arrive by the posted-date pull)")
            continue
        year_dir = FILINGS_RAW_DIR / str(year)
        # Keep the earlier pull's pages first; if they can't be kept, the year waits (relay datadawn cyan #1 item 2e).
        if not preserve_year_pages("filings", year, year_dir):
            continue

        log.info(f"  Pulling filings for year {year}...")
        page = 1
        year_fetched = 0
        year_parse_errors = 0
        year_count = None    # the API's own count for the year, from its first page
        year_failed = False  # a page fetch failed (api_get returned None)
        year_dir.mkdir(parents=True, exist_ok=True)

        while not _shutdown:
            params = {
                "page_size": PAGE_SIZE,
                "page": page,
                "filing_year": year,
                "ordering": "dt_posted",
            }

            data = api_get(session, f"{BASE_URL}/filings/", params=params)
            if data is None:
                log.error(f"Failed to fetch filings year {year} page {page}, stopping")
                year_failed = True
                break

            results = data.get("results", [])
            total_count = data.get("count", 0)
            if year_count is None:
                year_count = total_count
            next_url = data.get("next")

            # Save raw JSON to disk
            raw_file = year_dir / f"page_{page:04d}.json"
            raw_file.write_text(json.dumps(data))
            global_page += 1

            # Parse each filing
            for filing in results:
                try:
                    parse_filing(filing, conn)
                    total_parsed += 1

                    ft = get_filing_type_name(filing) or "UNKNOWN"
                    filing_types_seen[ft] = filing_types_seen.get(ft, 0) + 1

                except Exception as e:
                    parse_errors += 1
                    year_parse_errors += 1
                    filing_uuid = filing.get("filing_uuid", "???")
                    log.error(f"Error parsing filing {filing_uuid}: {e}")

            year_fetched += len(results)
            total_fetched += len(results)

            conn.commit()

            if page % 10 == 0 or page == 1 or not next_url:
                pct = (year_fetched / total_count * 100) if total_count else 0
                log.info(
                    f"    Year {year} page {page}: {year_fetched:,}/{total_count:,} "
                    f"({pct:.1f}%)"
                )

            if not next_url or not results:
                break

            page += 1

        # Mark the year complete only when every page arrived and the API's own count for the year was reached
        # (relay datadawn cyan #9 item 4a; selftest_15_lda_completeness.py). A failed page, or pages that stop short
        # of the count, leave the year open, so the next run fetches it again instead of skipping it for good.
        if not _shutdown and not year_failed and year_fetched >= (year_count or 0):
            completed.add(str(year))
            state["completed_years"] = sorted(completed)
            tmp = state_file.with_suffix(".tmp")
            tmp.write_text(json.dumps(state, indent=2))
            tmp.rename(state_file)
        elif not _shutdown:
            why = "a page failed" if year_failed else f"fetched {year_fetched:,} of the API's {year_count or 0:,}"
            log.error(f"  Year {year}: NOT marked complete ({why}); the next run fetches it again")

        # Parse failures, counted per filing year (relay datadawn cyan #1 item 2f). The completeness rule above is left
        # as it is: fetching the year again would not fix a filing that fails to parse.
        PARSE_FAILURES["filings"][str(year)] = year_parse_errors
        if year_parse_errors:
            log.error(f"  Year {year}: {year_parse_errors:,} filings failed to parse and are not in the database")

        log.info(f"  Year {year}: {year_fetched:,} filings in {page} pages")
        progress(f"Lobbying filings: year {year} done — {year_fetched:,} filings, "
                 f"running total {total_fetched:,}")

    conn.close()

    types_str = ", ".join(f"{k}:{v}" for k, v in sorted(filing_types_seen.items()))
    log.info(f"Filings pull complete: {total_fetched:,} fetched, "
             f"{total_parsed:,} parsed, {parse_errors} errors across {global_page} pages")
    log.info(f"  Filing types: {types_str}")
    progress(f"Lobbying filings: {'INTERRUPTED' if _shutdown else 'COMPLETE'} — "
             f"{total_fetched:,} fetched, {total_parsed:,} parsed")

    return total_fetched, total_parsed, parse_errors


# === Contributions pull ===
@_one_version
def parse_contribution(filing, conn):
    """Parse a single LD-203 contribution filing and insert rows."""
    filing_uuid = safe_str(filing.get("filing_uuid"))
    if not filing_uuid:
        return
    # The report's rows from an earlier parse go first, from both tables, so this parse writes the only copy
    # (_one_version above), and a report that gains or loses its items moves between them.
    conn.execute("DELETE FROM lobbying_contributions WHERE filing_uuid=?", (filing_uuid,))
    conn.execute("DELETE FROM lobbying_no_contribution_reports WHERE filing_uuid=?", (filing_uuid,))

    registrant = filing.get("registrant", {}) or {}
    registrant_name = safe_str(registrant.get("name")) or ""

    filing_year = safe_int(filing.get("filing_year"))
    filing_period = safe_str(filing.get("filing_period"))
    received_date = safe_str(filing.get("dt_posted")) or safe_str(filing.get("received_date"))

    # Each filing may contain multiple contribution items
    contribution_items = filing.get("contribution_items", []) or []
    contributions = filing.get("contributions", contribution_items) or []

    # Lobbyist info lives at the filing level, not per-item
    filing_lobbyist = filing.get("lobbyist", {}) or {}
    if isinstance(filing_lobbyist, dict):
        first = safe_str(filing_lobbyist.get("first_name")) or ""
        last = safe_str(filing_lobbyist.get("last_name")) or ""
        filing_lobbyist_name = f"{first} {last}".strip() if (first or last) else safe_str(filing_lobbyist.get("name"))
    else:
        filing_lobbyist_name = safe_str(filing_lobbyist)

    if not contributions:
        # A report that lists no contributions: one row in lobbying_no_contribution_reports, with the lobbyist who filed it
        # (an organization's own report names none). lobbying_contributions holds contribution items only. Until maintainer's
        # decision 119 (decisions_log §986) this was an all-NULL row there, which dropped the lobbyist's name
        # (selftest_lda_no_contribution_reports.py). no_contributions: 1 if the filer ticked "no contributions", 0 if not.
        nc = filing.get("no_contributions")
        conn.execute("""
            INSERT INTO lobbying_no_contribution_reports
            (filing_uuid, lobbyist_name, registrant_name, filer_type, no_contributions,
             filing_year, filing_period, received_date)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            filing_uuid, filing_lobbyist_name, registrant_name, safe_str(filing.get("filer_type")),
            None if nc is None else int(nc is True or str(nc).strip().lower() in ("true", "1")),
            filing_year, filing_period, received_date,
        ))
        return

    for item in contributions:
        if not isinstance(item, dict):
            continue

        # Per-item lobbyist (rare) falls back to filing-level lobbyist
        lobbyist = item.get("lobbyist", {})
        if isinstance(lobbyist, dict) and lobbyist:
            first = safe_str(lobbyist.get("first_name")) or ""
            last = safe_str(lobbyist.get("last_name")) or ""
            lobbyist_name = f"{first} {last}".strip() if (first or last) else safe_str(lobbyist.get("name"))
        else:
            item_name = safe_str(lobbyist) if lobbyist else None
            lobbyist_name = item_name or filing_lobbyist_name

        contributor_name = safe_str(item.get("contributor_name"))
        payee_name = safe_str(item.get("payee_name"))
        recipient_name = safe_str(item.get("honoree_name")) or safe_str(item.get("recipient_name")) or safe_str(item.get("destination_name"))

        contrib_type = item.get("contribution_type")
        if isinstance(contrib_type, dict):
            contribution_type = safe_str(contrib_type.get("name")) or safe_str(contrib_type.get("code"))
        else:
            # Use display name if available, fall back to raw code
            contribution_type = safe_str(item.get("contribution_type_display")) or safe_str(contrib_type)

        amount = safe_amount(item.get("amount"))   # to the cent (relay datadawn cyan #1 item 3); was safe_int()
        contribution_date = safe_str(item.get("date")) or safe_str(item.get("contribution_date"))

        conn.execute("""
            INSERT INTO lobbying_contributions
            (filing_uuid, lobbyist_name, contributor_name, payee_name,
             recipient_name, contribution_type, amount, contribution_date,
             filing_year, filing_period, registrant_name, received_date)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            filing_uuid, lobbyist_name, contributor_name, payee_name,
            recipient_name, contribution_type, amount, contribution_date,
            filing_year, filing_period, registrant_name, received_date,
        ))


def pull_contributions(session):
    """Pull all LD-203 contribution filings with pagination by year."""
    CONTRIBUTIONS_RAW_DIR.mkdir(parents=True, exist_ok=True)

    # Check which years are already complete via state file
    state_file = LOG_DIR / "lobbying_contributions_state.json"
    if state_file.exists():
        state = json.loads(state_file.read_text())
    else:
        state = {"completed_years": []}
    completed = set(state.get("completed_years", []))

    conn = sqlite3.connect(str(DB_PATH))
    conn.execute("PRAGMA journal_mode=WAL")

    total_fetched = 0
    total_parsed = 0
    parse_errors = 0

    import datetime
    current_year = datetime.date.today().year
    # LD-203 contribution filings started in 2008
    years = list(range(2008, current_year + 1))

    # As in pull_filings: a complete year is not fetched again; later LD-203 postings for any filing year arrive through
    # the posted-date pull (pull_posted; relay datadawn cyan #2 item 1).
    for year in years:
        if _shutdown:
            break
        if str(year) in completed:
            log.info(f"  Contributions year {year}: already complete, skipping (later postings arrive by the posted-date pull)")
            continue
        year_dir = CONTRIBUTIONS_RAW_DIR / str(year)
        # Keep the earlier pull's pages first; if they can't be kept, the year waits (relay datadawn cyan #1 item 2e).
        if not preserve_year_pages("contributions", year, year_dir):
            continue

        log.info(f"  Pulling contributions for year {year}...")
        page = 1
        year_fetched = 0
        year_parse_errors = 0
        year_count = None    # the API's own count for the year, from its first page
        year_failed = False  # a page fetch failed (api_get returned None)
        year_dir.mkdir(parents=True, exist_ok=True)

        while not _shutdown:
            params = {
                "page_size": PAGE_SIZE,
                "page": page,
                "filing_year": year,
                "ordering": "dt_posted",
            }

            data = api_get(session, f"{BASE_URL}/contributions/", params=params)
            if data is None:
                log.error(f"Failed to fetch contributions year {year} page {page}, stopping")
                year_failed = True
                break

            results = data.get("results", [])
            total_count = data.get("count", 0)
            if year_count is None:
                year_count = total_count
            next_url = data.get("next")

            raw_file = year_dir / f"page_{page:04d}.json"
            raw_file.write_text(json.dumps(data))

            for filing in results:
                try:
                    parse_contribution(filing, conn)
                    total_parsed += 1
                except Exception as e:
                    parse_errors += 1
                    year_parse_errors += 1
                    filing_uuid = filing.get("filing_uuid", "???")
                    log.error(f"Error parsing contribution {filing_uuid}: {e}")

            year_fetched += len(results)
            total_fetched += len(results)
            conn.commit()

            if page % 10 == 0 or page == 1 or not next_url:
                pct = (year_fetched / total_count * 100) if total_count else 0
                log.info(
                    f"    Contributions year {year} page {page}: "
                    f"{year_fetched:,}/{total_count:,} ({pct:.1f}%)"
                )

            if not next_url or not results:
                break

            page += 1

        # Complete only when every page arrived and the API's count was reached (relay datadawn cyan #9 item 4a).
        if not _shutdown and not year_failed and year_fetched >= (year_count or 0):
            completed.add(str(year))
            state["completed_years"] = sorted(completed)
            tmp = state_file.with_suffix(".tmp")
            tmp.write_text(json.dumps(state, indent=2))
            tmp.rename(state_file)
        elif not _shutdown:
            why = "a page failed" if year_failed else f"fetched {year_fetched:,} of the API's {year_count or 0:,}"
            log.error(f"  Contributions year {year}: NOT marked complete ({why}); the next run fetches it again")

        # Parse failures per filing year (relay datadawn cyan #1 item 2f); the completeness rule is left as it is.
        PARSE_FAILURES["contributions"][str(year)] = year_parse_errors
        if year_parse_errors:
            log.error(f"  Contributions year {year}: {year_parse_errors:,} LD-203 contributions reports failed to "
                      f"parse and are not in the database")

        log.info(f"  Contributions year {year}: {year_fetched:,} in {page} pages")
        progress(f"Lobbying contributions: year {year} done — {year_fetched:,}, "
                 f"running total {total_fetched:,}")

    conn.close()

    log.info(f"Contributions pull complete: {total_fetched:,} fetched, "
             f"{total_parsed:,} parsed, {parse_errors} errors")
    progress(f"Lobbying contributions: {'INTERRUPTED' if _shutdown else 'COMPLETE'} — "
             f"{total_fetched:,} fetched, {total_parsed:,} parsed")

    return total_fetched, total_parsed, parse_errors


# === One-time clean-up: parse the saved pages again (--reparse-saved) ===
# Relay datadawn cyan #1 item 2 (the drafting chat's call; selftest_15_lda_reparse_saved.py). Before _one_version, every
# re-fetch of a filing year appended another copy of each re-parsed filing's activity, lobbyist and LD-203 item rows, so
# lobbying.db holds copies for every year fetched more than once. Parsing a filing again now replaces its rows, so
# parsing every saved page again through the fixed parser leaves one copy of each, with no request to LDA.gov. A filing
# in the database that is on no saved page is fetched once by its id and saved under lobbying_raw/<kind>/refetched/.
# Not run by the monthly: run once, by hand, outside a monthly, after a dated read-only copy of lobbying.db.
REFETCHED_DIRNAME = "refetched"


def _saved_sources(kind, years):
    """The saved files of this kind to parse again, oldest fetch first, so the version fetched last wins, as it did when
    it was fetched: the year folders, the posted-date pulls' folders and earlier refetches. A folder's time is its oldest
    file's time (when the pull that wrote it began). A year folder outside `years` is left out whole."""
    kind_dir = RAW_DIR / kind
    folders = []
    try:
        entries = list(kind_dir.iterdir())
    except (FileNotFoundError, NotADirectoryError):
        return []
    for d in entries:
        if not d.is_dir():
            continue
        if d.name.isdigit():
            if years is None or int(d.name) in years:
                folders.append(d)
        elif d.name in (POSTED_DIRNAME, REFETCHED_DIRNAME):
            folders.extend(sub for sub in sorted(d.iterdir()) if sub.is_dir())
    timed = []
    for d in folders:
        files = [p for p in _pages(d) if p.name != "pull.json"]
        if files:
            timed.append((min(p.stat().st_mtime for p in files), str(d), files))
    return [(Path(d), files) for _, d, files in sorted(timed)]


def _stamp_reparse(receipt, kinds):
    """Record in build_metadata when the saved pages were last parsed again, and over what (relay datadawn cyan #3 item
    6; selftest_15_lda_types_and_stamp.py). The keys sit outside the lda_ prefix that every monthly run clears, so the
    record stays until the next complete re-parse replaces it. Only a complete run is recorded. Non-gating, like the
    build stamp: a failure is logged and the run goes on."""
    scope = {"kinds": list(kinds), "years": receipt["years"], "refetch": receipt["refetch"],
             "started": receipt["started"]}
    try:
        con = sqlite3.connect(str(DB_PATH))
        try:
            con.execute("CREATE TABLE IF NOT EXISTS build_metadata (key TEXT PRIMARY KEY, value TEXT)")
            con.executemany("INSERT OR REPLACE INTO build_metadata VALUES (?, ?)",
                            [("lobbying_reparse_completed", receipt["finished"]),
                             ("lobbying_reparse_scope", json.dumps(scope, sort_keys=True))])
            con.commit()
        finally:
            con.close()
        log.info(f"Re-parse recorded in build_metadata: lobbying_reparse_completed = {receipt['finished']}")
    except sqlite3.Error as e:
        log.warning(f"re-parse not recorded in build_metadata ({e})")


def reparse_saved(session, kinds, years, refetch):
    """Parse every saved filing of `kinds` again (filing years `years`, or all), then fetch once by id each filing the
    database holds for those years that no saved file carries. Writes logs/lda_reparse_last.json; touches neither the
    monthly's receipt, the year state files nor build_metadata's lda_ keys (a re-parse is not a retrieval). A complete
    run records itself in build_metadata as lobbying_reparse_completed and lobbying_reparse_scope (relay datadawn cyan
    #3 item 6; _stamp_reparse)."""
    started = time.time()
    receipt = {"started": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(started)),
               "years": sorted(years) if years else "all", "refetch": refetch}
    conn = sqlite3.connect(str(DB_PATH))
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")
    try:
        for kind in kinds:
            parse = parse_filing if kind == "filings" else parse_contribution
            per = receipt[kind] = {}
            seen = {}

            def slot(y):
                return per.setdefault(str(y), {"parsed": 0, "parse_failures": 0, "refetched": [], "not_found": []})

            sources = _saved_sources(kind, years)
            log.info(f"Re-parse of saved {kind}: {sum(len(f) for _, f in sources):,} files in {len(sources):,} folders, "
                     f"oldest fetch first")
            for folder, files in sources:
                for path in files:
                    if _shutdown:
                        break
                    try:
                        data = json.loads(path.read_text())
                    except (OSError, ValueError) as e:
                        log.error(f"  {path}: not readable ({e}); its filings keep their rows")
                        continue
                    if isinstance(data, dict) and "results" in data:
                        items = data.get("results") or []
                    elif isinstance(data, dict) and data.get("filing_uuid"):
                        items = [data]
                    else:
                        items = []
                    for item in items:
                        if not isinstance(item, dict):
                            continue
                        y = safe_int(item.get("filing_year"))
                        if years is not None and y not in years:
                            continue
                        uuid = safe_str(item.get("filing_uuid"))
                        seen.setdefault(y, set()).add(uuid)
                        try:
                            parse(item, conn)
                            slot(y)["parsed"] += 1
                        except Exception as e:
                            slot(y)["parse_failures"] += 1
                            log.error(f"  {kind} {uuid} (filing year {y}, {path.name}) failed to parse; its earlier rows "
                                      f"stay: {e}")
                    conn.commit()
            if _shutdown:
                break

            # Filings the database holds that no saved file carries: fetched once by id (relay datadawn cyan #1 item 2).
            if kind == "filings":
                q = "SELECT filing_year, filing_uuid FROM lobbying_filings_raw"
            else:
                # both tables: a report that lists nothing is held in lobbying_no_contribution_reports (decision 119)
                q = ("SELECT filing_year, filing_uuid FROM lobbying_contributions UNION "
                     "SELECT filing_year, filing_uuid FROM lobbying_no_contribution_reports")
            missing = {}
            for y, uuid in conn.execute(q):
                if (years is None or y in years) and uuid not in seen.get(y, ()):
                    missing.setdefault(y, []).append(uuid)
            for y in sorted(missing, key=lambda v: (v is None, v)):
                log.info(f"  {kind} filing year {y}: {len(missing[y]):,} in the database on no saved page"
                         + ("" if refetch else " (not fetched: --no-refetch)"))
            if not refetch or not missing:
                for y, uuids in missing.items():
                    slot(y)["missing_not_fetched"] = len(uuids)
                continue
            folder = None
            for y in sorted(missing, key=lambda v: (v is None, v)):
                for uuid in sorted(missing[y]):
                    if _shutdown:
                        break
                    try:
                        data = api_get(session, f"{BASE_URL}/{kind}/{uuid}/")
                    except Exception as e:   # api_get raises on a 404 (raise_for_status)
                        log.warning(f"  {kind} {uuid}: not fetched ({type(e).__name__}: {e})")
                        data = None
                    if not isinstance(data, dict) or data.get("filing_uuid") != uuid:
                        slot(y)["not_found"].append(uuid)
                        continue
                    if folder is None:
                        base = RAW_DIR / kind / REFETCHED_DIRNAME / f"{_utc_date(time.time()).isoformat()}_reparse"
                        folder, n = base, 1
                        while folder.exists():
                            n += 1
                            folder = base.with_name(f"{base.name}_{n}")
                        folder.mkdir(parents=True)
                    (folder / f"{uuid}.json").write_text(json.dumps(data))
                    try:
                        parse(data, conn)
                        slot(y)["refetched"].append(uuid)
                    except Exception as e:
                        slot(y)["parse_failures"] += 1
                        log.error(f"  {kind} {uuid} (fetched by id) failed to parse; its earlier rows stay: {e}")
                    conn.commit()
    finally:
        conn.close()
    receipt["status"] = "interrupted" if _shutdown else "complete"
    receipt["finished"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    path = LOG_DIR / "lda_reparse_last.json"
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(receipt, indent=1, sort_keys=True, default=str))
    tmp.rename(path)
    if receipt["status"] == "complete":
        _stamp_reparse(receipt, kinds)
    for kind in kinds:
        per = receipt.get(kind) or {}
        log.info(f"Re-parse of saved {kind}: {receipt['status']}; "
                 f"{sum(v['parsed'] for v in per.values()):,} parsed, "
                 f"{sum(v['parse_failures'] for v in per.values()):,} failed, "
                 f"{sum(len(v['refetched']) for v in per.values()):,} fetched by id, "
                 f"{sum(len(v['not_found']) for v in per.values()):,} not found at LDA.gov")
    return receipt


# === Summary tables ===
#
# All summary aggregators source filing-level income/expense from
# lobbying_filings_raw, NOT from lobbying_activities. The activity table doesn't
# carry these columns (see schema comment above). Issue-area and firm-level
# aggregates that need activity attributes JOIN through filing_uuid.
#
# All aggregators filter to LD-2 quarterly activity reports
# (filing_type GLOB '[1234Q]*'). This is the public "lobbying spending"
# concept. LD-1 registrations carry no income; LD-203 contribution reports
# carry contextual income that semantically isn't client→firm lobbying
# payments and would double-count if summed alongside LD-2. To include
# LD-203 in a custom query, remove the filing_type filter.
#
# See decisions_log §64-66 (2026-05-22) and incident_log 2026-05-22.

LD2_FILTER = "filing_type GLOB '[1234Q]*'"


def build_summary_tables():
    """Precompute small aggregate tables so canned queries stay under
    Datasette's sql_time_limit_ms. As of 2026-05-17 lobbying_activities is
    3.86M rows and the full-table COUNT(DISTINCT client_name) + COUNT(DISTINCT
    registrant_name) crossed the 10s limit between weekly cron runs."""
    log.info("=" * 60)
    log.info("Building summary tables for canned queries (LD-2 scope)")
    conn = sqlite3.connect(str(DB_PATH))
    try:
        # ── lobbying_issue_summary ──────────────────────────────────────────
        # Aggregates by issue_code across all LD-2 filings. Filing-level income
        # is joined in from lobbying_filings_raw, then a per-(issue_code,
        # filing_uuid) dedup ensures we count each filing's income once per
        # issue it touched (not once per activity row).
        t0 = time.time()
        conn.execute("DROP TABLE IF EXISTS lobbying_issue_summary")
        conn.execute(f"""
            CREATE TABLE lobbying_issue_summary AS
            WITH per_issue_per_filing AS (
                SELECT DISTINCT
                    la.issue_code,
                    la.filing_uuid,
                    la.client_name,
                    la.registrant_name,
                    f.income_amount
                FROM lobbying_activities la
                JOIN lobbying_filings_raw f ON f.filing_uuid = la.filing_uuid
                WHERE f.{LD2_FILTER}
            )
            SELECT
                p.issue_code,
                COALESCE(lic.description, p.issue_code) AS issue_description,
                COUNT(DISTINCT p.filing_uuid) AS filing_count,
                COUNT(DISTINCT p.client_name) AS unique_clients,
                COUNT(DISTINCT p.registrant_name) AS unique_registrants,
                CAST(SUM(p.income_amount) AS INTEGER) AS total_income
            FROM per_issue_per_filing p
            LEFT JOIN lobbying_issue_codes lic ON p.issue_code = lic.code
            GROUP BY p.issue_code
        """)
        conn.execute("CREATE INDEX idx_lis_filing_count ON lobbying_issue_summary(filing_count DESC)")
        n_issue = conn.execute("SELECT COUNT(*) FROM lobbying_issue_summary").fetchone()[0]
        log.info(f"  lobbying_issue_summary: {n_issue:,} rows ({time.time()-t0:.1f}s)")

        # ── lobbying_client_summary ─────────────────────────────────────────
        # One row per client. filing_count replaces the old "activity_count"
        # (semantically correct: how many filings, not how many activity rows).
        # total_reported is income only (the client→firm payment concept).
        t0 = time.time()
        conn.execute("DROP TABLE IF EXISTS lobbying_client_summary")
        conn.execute(f"""
            CREATE TABLE lobbying_client_summary AS
            WITH client_activity AS (
                SELECT
                    f.client_name,
                    COUNT(DISTINCT la.registrant_name) AS firms_hired,
                    COUNT(DISTINCT la.issue_code) AS issue_areas
                FROM lobbying_filings_raw f
                JOIN lobbying_activities la ON la.filing_uuid = f.filing_uuid
                WHERE f.{LD2_FILTER}
                GROUP BY f.client_name
            )
            SELECT
                f.client_name,
                COUNT(*) AS filing_count,
                COALESCE(ca.firms_hired, 0) AS firms_hired,
                COALESCE(ca.issue_areas, 0) AS issue_areas,
                CAST(SUM(f.income_amount) AS INTEGER) AS total_reported,
                MIN(f.filing_year) AS first_year,
                MAX(f.filing_year) AS last_year
            FROM lobbying_filings_raw f
            LEFT JOIN client_activity ca ON ca.client_name = f.client_name
            WHERE f.{LD2_FILTER} AND f.income_amount > 0
            GROUP BY f.client_name
        """)
        conn.execute("CREATE INDEX idx_lcs_total ON lobbying_client_summary(total_reported DESC)")
        n_client = conn.execute("SELECT COUNT(*) FROM lobbying_client_summary").fetchone()[0]
        log.info(f"  lobbying_client_summary: {n_client:,} rows ({time.time()-t0:.1f}s)")

        # ── lobbying_registrant_summary ─────────────────────────────────────
        # One row per registrant (lobbying firm). total_income from filings.
        t0 = time.time()
        conn.execute("DROP TABLE IF EXISTS lobbying_registrant_summary")
        conn.execute(f"""
            CREATE TABLE lobbying_registrant_summary AS
            WITH registrant_activity AS (
                SELECT
                    f.registrant_name,
                    COUNT(DISTINCT la.client_name) AS unique_clients,
                    COUNT(DISTINCT la.issue_code) AS issue_areas
                FROM lobbying_filings_raw f
                JOIN lobbying_activities la ON la.filing_uuid = f.filing_uuid
                WHERE f.{LD2_FILTER}
                GROUP BY f.registrant_name
            )
            SELECT
                f.registrant_name,
                COUNT(*) AS filing_count,
                COALESCE(ra.unique_clients, 0) AS unique_clients,
                COALESCE(ra.issue_areas, 0) AS issue_areas,
                CAST(SUM(f.income_amount) AS INTEGER) AS total_income,
                MIN(f.filing_year) AS first_year,
                MAX(f.filing_year) AS last_year
            FROM lobbying_filings_raw f
            LEFT JOIN registrant_activity ra ON ra.registrant_name = f.registrant_name
            WHERE f.{LD2_FILTER} AND f.income_amount > 0
            GROUP BY f.registrant_name
        """)
        conn.execute("CREATE INDEX idx_lrs_total ON lobbying_registrant_summary(total_income DESC)")
        n_reg = conn.execute("SELECT COUNT(*) FROM lobbying_registrant_summary").fetchone()[0]
        log.info(f"  lobbying_registrant_summary: {n_reg:,} rows ({time.time()-t0:.1f}s)")

        # ── lobbying_year_summary ───────────────────────────────────────────
        # Per-year totals. total_income and total_expenses are separately
        # populated (XOR per filing, but both may aggregate to non-zero across
        # all filers in a year).
        t0 = time.time()
        conn.execute("DROP TABLE IF EXISTS lobbying_year_summary")
        conn.execute(f"""
            CREATE TABLE lobbying_year_summary AS
            SELECT
                f.filing_year,
                COUNT(*) AS filing_count,
                COUNT(DISTINCT f.client_name) AS unique_clients,
                COUNT(DISTINCT f.registrant_name) AS unique_registrants,
                CAST(SUM(f.income_amount) AS INTEGER) AS total_income,
                CAST(SUM(f.expense_amount) AS INTEGER) AS total_expenses
            FROM lobbying_filings_raw f
            WHERE f.{LD2_FILTER} AND f.filing_year IS NOT NULL
            GROUP BY f.filing_year
        """)
        n_year = conn.execute("SELECT COUNT(*) FROM lobbying_year_summary").fetchone()[0]
        log.info(f"  lobbying_year_summary: {n_year:,} rows ({time.time()-t0:.1f}s)")
        conn.commit()
    finally:
        conn.close()
    log.info("=" * 60)


# === Summary ===
def print_summary():
    """Print database summary counts."""
    conn = sqlite3.connect(str(DB_PATH))

    tables = [
        "lobbying_filings_raw",
        "lobbying_registrations",
        "lobbying_activities",
        "lobbying_lobbyists",
        "lobbying_contributions",
        "lobbying_no_contribution_reports",
        "lobbying_issue_codes",
        "lobbying_gov_entities",
        "lobbying_filing_types",
    ]

    log.info("=" * 60)
    log.info("DATABASE SUMMARY")
    log.info("-" * 40)
    for table in tables:
        try:
            count = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            log.info(f"  {table}: {count:,} rows")
        except sqlite3.OperationalError:
            log.info(f"  {table}: (table not found)")
    log.info("=" * 60)

    conn.close()


# === Main ===
def main():
    # Corpus write-lock seam gate (completeness spec §0.12, wave 1): delegated
    # under monthly_update.sh's lock via CORPUS_LOCK_TOKEN_LOBBYING; standalone
    # runs acquire (auto-release at exit); any other holder = hard stop.
    import sys
    sys.path.insert(0, "/mnt/data/datadawn/tools")
    from corpus_lock import gate as _corpus_gate
    _corpus_gate("lobbying", intent="15_lobbying_disclosure.py (LDA filings)")

    import argparse

    parser = argparse.ArgumentParser(description="Download lobbying disclosure data from Senate LDA API")
    parser.add_argument("--constants", action="store_true", help="Pull constants only")
    parser.add_argument("--contributions", action="store_true", help="Pull contributions only")
    parser.add_argument("--filings", action="store_true", help="Pull filings only")
    parser.add_argument("--summary", action="store_true", help="Print summary only")
    parser.add_argument("--reparse-saved", action="store_true",
                        help="One-time clean-up, not a pull: parse every saved page again through this parser (one copy "
                             "of each filing's rows, amounts to the cent), fetch once by id any filing the database "
                             "holds that no saved page carries, rebuild the summary tables; with --filings or "
                             "--contributions, that kind only (relay datadawn cyan #1 items 2 and 3)")
    parser.add_argument("--years", help="With --reparse-saved: comma-separated filing years (default: every year)")
    parser.add_argument("--no-refetch", action="store_true", help="With --reparse-saved: fetch nothing from LDA.gov")
    args = parser.parse_args()
    if (args.years or args.no_refetch) and not args.reparse_saved:
        parser.error("--years and --no-refetch go with --reparse-saved")

    # If no specific flag, run everything
    run_all = not (args.constants or args.contributions or args.filings or args.summary)

    log.info("=" * 60)
    log.info("LOBBYING DISCLOSURE DATA PULL — Starting")
    log.info(f"  API base: {BASE_URL}")
    log.info(f"  Database: {DB_PATH}")
    log.info(f"  Raw JSON: {RAW_DIR}")
    log.info("=" * 60)
    progress("Lobbying disclosure: STARTING")

    start_time = time.time()

    # Create database and tables
    create_database()

    session = make_session()

    if args.reparse_saved:
        years = None
        if args.years:
            try:
                years = {int(y) for y in args.years.split(",") if y.strip()}
            except ValueError:
                parser.error(f"--years takes comma-separated years, not {args.years!r}")
        kinds = [k for k, on in (("filings", args.filings), ("contributions", args.contributions)) if on] \
            or ["filings", "contributions"]
        log.info(f"--- Re-parse of the saved pages ({', '.join(kinds)}; years "
                 f"{', '.join(str(y) for y in sorted(years)) if years else 'all'}; "
                 f"{'fetching' if not args.no_refetch else 'not fetching'} filings on no saved page) ---")
        reparse_saved(session, kinds, years, refetch=not args.no_refetch)
        if not _shutdown:
            try:
                build_summary_tables()
            except Exception as e:
                log.error(f"Failed to build summary tables: {e}")
        progress(f"Lobbying re-parse of saved pages: {'INTERRUPTED' if _shutdown else 'COMPLETE'}")
        return

    if args.summary:
        print_summary()
        return

    # Step 1: Constants
    if run_all or args.constants:
        log.info("--- Step 1: Pulling constants ---")
        try:
            pull_constants(session)
        except Exception as e:
            log.error(f"Failed to pull constants: {e}")

    # Step 2: Filings
    if (run_all or args.filings) and not _shutdown:
        log.info("--- Step 2: Pulling filings ---")
        filings_fetched, filings_parsed, filings_errors = pull_filings(session)
        if not _shutdown:
            log.info("--- Step 2b: Pulling filings LDA.gov posted since the last complete posted-date pull ---")
            pull_posted(session, "filings")

    # Step 3: Contributions
    if (run_all or args.contributions) and not _shutdown:
        log.info("--- Step 3: Pulling contributions ---")
        contrib_fetched, contrib_parsed, contrib_errors = pull_contributions(session)
        if not _shutdown:
            log.info("--- Step 3b: Pulling LD-203 reports LDA.gov posted since the last complete posted-date pull ---")
            pull_posted(session, "contributions")

    # This run's parse failures by filing year, for the OpenRegs monthly's summary line (relay datadawn cyan #1 item 2f).
    # Written even when the run was interrupted (its status says so), since the counts it has are still this run's.
    if run_all or args.filings or args.contributions:
        write_run_receipt(start_time)

    # Step 4: Summary tables (always rebuild from current state; cheap, idempotent)
    if not _shutdown:
        try:
            build_summary_tables()
        except Exception as e:
            log.error(f"Failed to build summary tables: {e}")

    # Summary
    elapsed = time.time() - start_time
    log.info(f"Elapsed: {elapsed / 60:.1f} minutes")
    print_summary()

    # NEVER stamp an interrupted run: this script can finish INTERRUPTED, and a stamp a
    # partial run could write would lie about the artifact's completeness.
    # In-file build stamp (data-history audit 2026-09-06): a published dump is a bare SQLite
    # file and the R2 manifest does not survive a download, so build_metadata is the only
    # vintage a consumer retains. Shared helper — one implementation, three callers.
    # Non-gating: warns and proceeds. Reached ONLY on a genuinely successful build.
    if not _shutdown:
        sys.path.insert(0, "/mnt/data/datadawn/tools")
        from stamp_db import stamp_build_metadata
        # Decision 74 (decisions_log §916): LDA.gov's terms ask users to cite the date the data were retrieved. The
        # loader saves each API page as it fetches it, so the raw pages' times give each filing year's retrieval dates
        # (lda_retrieval.py); this run's own window is stamped beside them. Non-gating, like the stamp: if the dates
        # can't be read, the stamp goes on without them and says so in the log.
        extras = None
        try:
            import lda_retrieval
            _utc = lambda t: time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t))
            extras = lda_retrieval.stamp_extras(str(RAW_DIR), _utc(start_time), _utc(time.time()))
        except Exception as e:
            log.warning(f"retrieval dates not stamped ({type(e).__name__}: {e})")
        # This run's parse failures by filing year, beside the dates (relay datadawn cyan #1 item 2f); stamped whether or
        # not the dates could be read. Like every lda_ key, they replace the last run's.
        for _kind in ("filings", "contributions"):
            if PARSE_FAILURES[_kind]:
                extras = dict(extras or {})
                extras[f"lda_{_kind}_parse_failures_by_year"] = json.dumps(PARSE_FAILURES[_kind], sort_keys=True)
        # A run's dates replace the last run's: every lda_ key is cleared first, so a failed or partial date read never
        # leaves an older run's dates beside this run's build stamp (stamp_db only inserts or replaces; purple 608824a2's
        # B1-C1). Its own try: a database with no build_metadata yet has nothing to clear.
        try:
            _con = sqlite3.connect(str(DB_PATH))
            try:
                _con.execute("DELETE FROM build_metadata WHERE key LIKE 'lda\\_%' ESCAPE '\\'")
                _con.commit()
            finally:
                _con.close()
        except sqlite3.Error as e:
            log.warning(f"old retrieval dates not cleared ({e})")
        stamp_build_metadata(DB_PATH, extras=extras, log=log.info)

    status = "INTERRUPTED" if _shutdown else "COMPLETE"
    progress(f"Lobbying disclosure: {status} in {elapsed / 60:.1f} minutes")


if __name__ == "__main__":
    main()
