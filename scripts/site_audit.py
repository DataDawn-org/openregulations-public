#!/usr/bin/env python3
"""
site_audit.py -- Weekly synthetic monitoring for DataDawn.

Runs ~290 checks, from our own computer, which the check page, the busy page and the per-minute limits always let past
(so it checks the pages' content, not whether a visitor gets them), against the live public sites (regs.datadawn.org,
data.datadawn.org, forms.datadawn.org, datadawn.org) and the databases
behind them. Designed to catch:

  - Broken external links (govinfo, federalregister.gov, regulations.gov)
  - Stale / missing FTS tables (the class of bug that hit on 2026-04-11)
  - Detail-page template regressions
  - Datasette health (both DBs attached, canned queries non-empty)
  - Silent row-count collapse in ANY canned query (#305 floors sweep: every
    query in deploy/metadata.json asserted against deploy/canned_query_floors.json)
  - Form viewer renders
  - TLS cert expiry (<14 days = warning, <7 days = critical)
  - Static files still served (llms.txt, robots.txt, openapi.json)

Severity:
  CRITICAL -- turns the hc.io check red (a page or its data is broken)
  WARNING  -- logged + in ping body, does NOT turn the check red
  INFO     -- just a passing note

Transient failures (5xx, timeout) retry once before being flagged.

Usage:
    python3 site_audit.py               # full audit
    python3 site_audit.py --quick       # smaller samples (~30 checks, for testing)
    python3 site_audit.py --dry-run     # print planned checks, no HTTP
    python3 site_audit.py --no-color    # disable ANSI colors in stdout

Exit codes:
    0 -- all critical checks passed (warnings allowed)
    1 -- one or more critical checks failed
"""

import argparse
import datetime as dt
import json
import logging
import os
import random
import socket
import sqlite3
import ssl
import sys
import time
import urllib.parse
from collections import defaultdict
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Callable

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# === Configuration ===
PROJECT_DIR = Path(__file__).resolve().parent.parent  # openregs/
LOG_DIR = PROJECT_DIR / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)

OPENREGS_DB = PROJECT_DIR / "openregs.db"
# #305 floors sweep inputs: the canned-query census and its generated row-floor
# sidecar (built by generate_canned_query_floors.py; ratchet-up-only).
METADATA_JSON = PROJECT_DIR / "deploy" / "metadata.json"
FLOORS_SIDECAR = PROJECT_DIR / "deploy" / "canned_query_floors.json"
# Datasette's configured sql_time_limit_ms on the OpenRegs instance. A canned query
# that crosses this errors on the live public page. The tripwire fires at 90% of it
# so a precompute gets scheduled before the surface breaks (#305 residual 5).
SQL_TIME_LIMIT_MS = 10_000
LATENCY_TRIPWIRE_MS = 9_000
# 990 DB lives in a sibling project; override with NINETY_DB env var if your layout differs.
NINETY_DB = Path(os.environ.get("NINETY_DB",
                                str(PROJECT_DIR.parent / "990project" / "990data_public.db")))

OPENREGS_BASE = "https://regs.datadawn.org"
NINETY_BASE = "https://data.datadawn.org"
FORMS_BASE = "https://forms.datadawn.org"
WEBSITE_BASE = "https://datadawn.org"

USER_AGENT = "DataDawn-SiteAudit/1.0 (+https://datadawn.org)"
REQ_TIMEOUT = 15  # seconds per request
FTS_TIMEOUT = 60  # longer timeout for COUNT(*) on large FTS tables (crec_fts has ~900K rows)
DOMAIN_THROTTLE = 1.0  # min seconds between requests to same external domain

# Status codes that show the link is served. A refusal (401, 403, 429) is NOT one of them: it tells us nothing about the
# link, and it means the source refused us (relay datadawn blue #34 item 1, queue 1726; decisions_log §419, §1050).
# Until then 401 and 403 counted as OK, so regulations.gov's 403 (every sample of every weekly run, read in the
# logs from 10-18 to 12-06) passed quietly.
LINK_OK_CODES = {200, 201, 202, 203, 204, 301, 302, 303, 304, 307, 308}
REFUSAL_CODES = {401, 403, 429}
# Outside sites get DataDawn's declared crawler form (decisions_log §419 A1; relay datadawn blue #34 item 1, queue 1726); DataDawn's own sites keep USER_AGENT.
EXTERNAL_USER_AGENT = "Mozilla/5.0 (compatible; DataDawn/1.0; +https://datadawn.org)"
OWN_HOST_SUFFIX = "datadawn.org"
# Form-render backlog thresholds (queue #399). Outside a monthly run the
# renderer should be at parity, so any sustained backlog is a skipped Step 7.
# WARN is set above a single save_interval so an in-flight render cannot red.
RENDER_MISSING_WARN = 500
RENDER_MISSING_CRIT = 5000

TLS_WARN_DAYS = 14
TLS_CRIT_DAYS = 7

SAMPLE_SIZE = 5       # external link samples per source, detail page samples per type
QUICK_SAMPLE_SIZE = 2

# Exit codes
EXIT_OK = 0
EXIT_CRITICAL = 1

# FTS tables (must exist + be non-empty on the LIVE deployment)
OPENREGS_FTS = [
    "federal_register_fts", "dockets_fts", "documents_fts", "comments_fts",
    "cfr_fts", "crec_fts", "lobbying_fts", "spending_awards_fts",
    "legislation_fts", "fara_registrants_fts", "fara_foreign_principals_fts",
    # "fec_employer_fts" — INTENTIONALLY EMPTY as of 2026-07-11 (A7 ruling; 05_build
    # skips its population). Re-add at Gate 2 when the rebuilt 09 ships its filtered
    # (org-confirmed-only) population — §0 step 9 restore checklist,
    # fec_reaggregate_rebuild_spec_2026-07-10.md.
    "hearings_fts", "crs_reports_fts",
    "nominations_fts", "gao_reports_fts", "earmarks_fts",
]

NINETY_FTS = [
    "fts_returns", "fts_grants", "fts_daf",
    "fts_si990", "fts_bmf", "fts_officers",
]

# Explore pages (relative to their Datasette base)
OPENREGS_EXPLORE_PAGES = [
    "index.html", "api.html", "cbo.html", "commenter-lobby.html",
    "committee-donors.html", "committee-trades.html", "contributions.html",
    "entity.html", "fara-hearings.html", "fara.html", "hearings.html",
    "legislation.html", "lobbied-bills.html", "lobbying.html", "member.html",
    "nominations.html", "regulation.html", "research.html",
    "revolving-door.html", "search.html", "speech.html", "speeches-trades.html",
    "trade-conflicts.html", "treaties.html", "witness-lobby.html",
]

NINETY_EXPLORE_PAGES = [
    "990.html", "bmf.html", "daf.html", "grants.html", "results.html",
]

# Canned queries to test, by Datasette DB. Each entry is (db_route, query_name, params).
# Picking ones with no required params or stable test params to keep the check deterministic.
# LEGACY LIST (#305): superseded by the floors sweep (check_canned_query_floors),
# which covers ALL canned queries. While the sidecar's _meta.mode is "observe"
# this list keeps gating unchanged; once mode flips to "gate" (maintainer-ratified)
# check_canned_queries skips itself and this list should be deleted.
CANNED_QUERIES = [
    # OpenRegs core search + activity queries
    ("openregs", "most_commented_dockets", {}),
    ("openregs", "search_federal_register", {"search": "regulation"}),
    ("openregs", "search_comments", {"search": "public"}),
    ("openregs", "search_documents", {"search": "rule"}),
    ("openregs", "search_dockets", {"search": "proposed"}),
    ("openregs", "open_for_comment", {}),
    ("openregs", "recent_rules", {}),
    # APHIS (animal welfare) -- 4 no-param queries
    ("aphis", "facilities_by_state", {}),
    ("aphis", "recent_inspections", {}),
    ("aphis", "critical_violations", {}),
    ("aphis", "worst_violators", {}),
    # Lobbying -- 4 no-param queries, all reading from precomputed summary
    # tables (build_summary_tables() in 15_lobbying_disclosure.py) since the
    # underlying lobbying_activities crossed 3.86M rows and full-table
    # COUNT(DISTINCT ...) starts crossing sql_time_limit_ms.
    ("lobbying", "lobbying_by_issue_area", {}),
    ("lobbying", "top_lobbying_clients_by_spending", {}),
    ("lobbying", "top_lobbying_firms", {}),
    ("lobbying", "lobbying_spending_over_time", {}),
    # Open comments (daily VPS-built DB) -- the only canned query
    ("open_comments", "explore_open_comments", {}),
]

# === Severity / Result model ===

class Severity(Enum):
    INFO = "info"
    WARNING = "warning"
    CRITICAL = "critical"


@dataclass
class Result:
    category: str
    name: str
    passed: bool
    severity: Severity
    detail: str = ""
    elapsed_ms: int = 0


# === Logging setup ===
log = logging.getLogger("site_audit")
log.setLevel(logging.INFO)
_fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s")
_fh = logging.FileHandler(LOG_DIR / "site_audit.log")
_fh.setFormatter(_fmt)
log.addHandler(_fh)
try:
    _sh = logging.StreamHandler(sys.stdout)
    _sh.setFormatter(logging.Formatter("%(message)s"))
    log.addHandler(_sh)
except Exception:
    pass


# === HTTP client with polite throttling + retry-once ===

class PoliteClient:
    """Domain-aware throttled HTTP client with retry-once on transient errors."""

    def __init__(self, dry_run: bool = False):
        self.dry_run = dry_run
        self._last_hit: dict[str, float] = defaultdict(float)
        self._session = requests.Session()
        retry = Retry(
            total=0,  # we do our own single retry on 5xx/timeout
            connect=0, read=0, status=0,
            backoff_factor=0,
        )
        adapter = HTTPAdapter(max_retries=retry, pool_connections=10, pool_maxsize=10)
        self._session.mount("http://", adapter)
        self._session.mount("https://", adapter)
        self._session.headers.update({"User-Agent": USER_AGENT})

    def _throttle(self, url: str):
        host = urllib.parse.urlparse(url).netloc
        now = time.monotonic()
        wait = self._last_hit[host] + DOMAIN_THROTTLE - now
        if wait > 0:
            time.sleep(wait)
        self._last_hit[host] = time.monotonic()

    @staticmethod
    def _agent(url: str, kwargs: dict):
        """Outside hosts get EXTERNAL_USER_AGENT; DataDawn's own hosts keep the session's USER_AGENT."""
        host = (urllib.parse.urlparse(url).hostname or "").lower()
        if not (host == OWN_HOST_SUFFIX or host.endswith("." + OWN_HOST_SUFFIX)):
            kwargs["headers"] = {**(kwargs.get("headers") or {}), "User-Agent": EXTERNAL_USER_AGENT}

    def request(self, method: str, url: str, **kwargs) -> tuple[int, str, int]:
        """Return (status_code, error_or_empty, elapsed_ms). 0 status_code means connection error."""
        if self.dry_run:
            return 200, "", 0
        kwargs.setdefault("timeout", REQ_TIMEOUT)
        kwargs.setdefault("allow_redirects", True)
        self._agent(url, kwargs)
        for attempt in (1, 2):
            self._throttle(url)
            t0 = time.monotonic()
            try:
                resp = self._session.request(method, url, **kwargs)
                elapsed = int((time.monotonic() - t0) * 1000)
                if resp.status_code >= 500 and attempt == 1:
                    time.sleep(2)
                    continue
                return resp.status_code, "", elapsed
            except (requests.Timeout, requests.ConnectionError) as e:
                if attempt == 1:
                    time.sleep(2)
                    continue
                elapsed = int((time.monotonic() - t0) * 1000)
                return 0, f"{type(e).__name__}: {e}", elapsed
            except requests.RequestException as e:
                elapsed = int((time.monotonic() - t0) * 1000)
                return 0, f"{type(e).__name__}: {e}", elapsed
        return 0, "exhausted retries", 0

    def head_or_get(self, url: str) -> tuple[int, str, int]:
        """Try HEAD first (cheap), fall back to GET if HEAD returns 405/501."""
        code, err, ms = self.request("HEAD", url)
        if code in (405, 501, 403):
            # Some sites (govinfo among them) don't support HEAD cleanly
            return self.request("GET", url, stream=True)
        return code, err, ms

    def get(self, url: str, **kwargs) -> tuple[int, str, int, bytes]:
        """GET returning (code, err, elapsed_ms, body_bytes). Body is None on error."""
        if self.dry_run:
            return 200, "", 0, b""
        kwargs.setdefault("timeout", REQ_TIMEOUT)
        self._agent(url, kwargs)
        for attempt in (1, 2):
            self._throttle(url)
            t0 = time.monotonic()
            try:
                resp = self._session.get(url, **kwargs)
                elapsed = int((time.monotonic() - t0) * 1000)
                if resp.status_code >= 500 and attempt == 1:
                    time.sleep(2)
                    continue
                return resp.status_code, "", elapsed, resp.content
            except (requests.Timeout, requests.ConnectionError) as e:
                if attempt == 1:
                    time.sleep(2)
                    continue
                return 0, f"{type(e).__name__}: {e}", 0, b""
            except requests.RequestException as e:
                return 0, f"{type(e).__name__}: {e}", 0, b""
        return 0, "exhausted retries", 0, b""


# === Audit runner ===

class Audit:
    def __init__(self, dry_run: bool = False, quick: bool = False, no_color: bool = False):
        self.client = PoliteClient(dry_run=dry_run)
        self.dry_run = dry_run
        self.quick = quick
        self.no_color = no_color
        self.results: list[Result] = []
        self.started = dt.datetime.now()
        self.sample_size = QUICK_SAMPLE_SIZE if quick else SAMPLE_SIZE
        try:
            self.floors_sidecar = json.loads(FLOORS_SIDECAR.read_text())
        except Exception:
            self.floors_sidecar = None

    def record(self, category: str, name: str, passed: bool, severity: Severity,
               detail: str = "", elapsed_ms: int = 0):
        r = Result(category=category, name=name, passed=passed, severity=severity,
                   detail=detail, elapsed_ms=elapsed_ms)
        self.results.append(r)
        icon = "OK" if passed else ("CRIT" if severity == Severity.CRITICAL else "WARN")
        log.info(f"  [{icon:4}] {category}/{name}  {detail}")

    # ---- Category 1: top-level site health ----
    def check_site_health(self):
        log.info("== Site health ==")
        # forms.datadawn.org has no index page (R2-backed static filings), so we can only
        # verify the host is up via DNS + TLS handshake — that check lives under check_tls_expiry.
        targets = [
            ("regs.datadawn.org", OPENREGS_BASE + "/", Severity.CRITICAL),
            ("data.datadawn.org", NINETY_BASE + "/", Severity.CRITICAL),
            ("datadawn.org", WEBSITE_BASE + "/", Severity.CRITICAL),
        ]
        # Retry on transient timeouts/502s once after 10s delay before declaring CRITICAL.
        # Rationale: on 2026-04-19 09:00 the root / on regs.datadawn.org timed out briefly
        # (slow index page during OpenRegs warmup competing with user traffic) but was fine
        # 30s later — yet the audit fired a CRITICAL hc.io alert. One retry eliminates this
        # class of false positive without hiding real outages (a real outage lasts >10s).
        import time as _time
        for name, url, sev in targets:
            code, err, ms = self.client.head_or_get(url)
            passed = 200 <= code < 400
            if not passed:
                # Retry once with a 10s delay if first attempt timed out or returned 5xx
                transient = (not code) or (500 <= code < 600)
                if transient:
                    _time.sleep(10)
                    code2, err2, ms2 = self.client.head_or_get(url)
                    if 200 <= code2 < 400:
                        code, err, ms = code2, err2, ms + ms2
                        passed = True
            detail = f"HTTP {code}" if code else err
            self.record("site_health", name, passed, sev, detail, ms)

    # ---- Category 2: Datasette internals ----
    def check_datasette_internals(self):
        log.info("== Datasette internals ==")
        for label, base, expected_dbs in [
            ("openregs", OPENREGS_BASE,
             ["openregs", "aphis", "lobbying", "fara", "open_comments"]),
            ("990", NINETY_BASE, ["990data_public"]),
        ]:
            # /-/versions
            code, err, ms = self.client.head_or_get(f"{base}/-/versions")
            self.record("datasette", f"{label}/versions", 200 <= code < 400,
                        Severity.WARNING, f"HTTP {code}" if code else err, ms)
            # /-/databases should include the expected DB name
            code, err, ms, body = self.client.get(f"{base}/-/databases.json")
            if 200 <= code < 400 and body:
                try:
                    dbs = json.loads(body)
                    names = [d.get("name", "") for d in dbs] if isinstance(dbs, list) else []
                    missing = [d for d in expected_dbs if d not in names]
                    ok = not missing
                    self.record("datasette", f"{label}/databases",
                                ok, Severity.CRITICAL,
                                f"found={names}" if ok else f"missing={missing}, got={names}", ms)
                except Exception as e:
                    self.record("datasette", f"{label}/databases", False,
                                Severity.WARNING, f"parse error: {e}", ms)
            else:
                self.record("datasette", f"{label}/databases", False,
                            Severity.CRITICAL, f"HTTP {code} {err}", ms)

    # ---- Category 3: static files ----
    def check_static_files(self):
        log.info("== Static files ==")
        targets = [
            (OPENREGS_BASE + "/llms.txt", "openregs/llms.txt", Severity.WARNING, 500),
            (NINETY_BASE + "/llms.txt", "990/llms.txt", Severity.WARNING, 500),
            (OPENREGS_BASE + "/robots.txt", "openregs/robots.txt", Severity.WARNING, 20),
            (WEBSITE_BASE + "/robots.txt", "website/robots.txt", Severity.WARNING, 20),
            (OPENREGS_BASE + "/api/openapi.json", "openregs/api/openapi.json", Severity.WARNING, 300),
            (NINETY_BASE + "/api/openapi.json", "990/api/openapi.json", Severity.WARNING, 300),
        ]
        for url, name, sev, min_size in targets:
            code, err, ms, body = self.client.get(url)
            size = len(body) if body else 0
            passed = 200 <= code < 400 and size >= min_size
            detail = f"HTTP {code}, {size} bytes (min {min_size})" if code else err
            self.record("static", name, passed, sev, detail, ms)

    # ---- Category 4: explore pages ----
    def check_explore_pages(self):
        log.info("== Explore pages ==")
        for page in OPENREGS_EXPLORE_PAGES:
            code, err, ms = self.client.head_or_get(f"{OPENREGS_BASE}/explore/{page}")
            passed = 200 <= code < 400
            # A single page breaking is a warning; if many break it bubbles up in the summary.
            self.record("explore", f"openregs/{page}", passed, Severity.WARNING,
                        f"HTTP {code}" if code else err, ms)
        for page in NINETY_EXPLORE_PAGES:
            code, err, ms = self.client.head_or_get(f"{NINETY_BASE}/explore/{page}")
            passed = 200 <= code < 400
            self.record("explore", f"990/{page}", passed, Severity.WARNING,
                        f"HTTP {code}" if code else err, ms)

    # ---- Category 4b: datadawn.org human portal (added 2026-05-25) ----
    def check_website_routes(self):
        """Member hubs, interim surfaces, Deep Dive, walkthroughs — the search-first portal.
        These are SPA shells (client-render from the APIs via _redirects rewrites), so a route
        can resolve 200 while serving the wrong/empty shell. We assert 200 AND that the static
        shell marker is in the served HTML, plus that the legacy member deep-link still 301s."""
        log.info("== Website human portal ==")
        page_targets = [
            ("/member/B001288",    "member-hub",          "Member of Congress"),
            # /nonprofits + /company graduated from the "Hub in development"
            # placeholder to the browse.html finder (queue #73; flipped live
            # between the 05-31 and 06-07 audit runs). The browse shell is a
            # SPA — the type-specific content is JS-rendered — so the honest
            # server-side assertion is the static shell title. Deeper render
            # coverage belongs to the Playwright harnesses (queue #12a).
            ("/nonprofits",        "browse-nonprofits",   "Browse — DataDawn"),
            ("/company",           "browse-company",      "Browse — DataDawn"),
            # /regulations has NOT graduated yet — this marker is still true.
            # When it flips to a browse/finder page it will fail exactly like
            # #73 did; update it the same way (verify live first).
            ("/regulations",       "interim-regulations", "Hub in development"),
            ("/deep-dive",         "deep-dive",           "Deep Dive"),
            ("/walkthroughs",      "walkthroughs",        "Walkthroughs"),
        ]
        for path, name, marker in page_targets:
            code, err, ms, body = self.client.get(WEBSITE_BASE + path)
            text = body.decode("utf-8", "replace") if body else ""
            passed = (200 <= code < 400) and (marker in text)
            if not code:
                detail = err
            elif marker not in text:
                detail = f"HTTP {code}, shell marker '{marker}' MISSING (route or content broke)"
            else:
                detail = f"HTTP {code}"
            self.record("website", name, passed, Severity.WARNING, detail, ms)
        # Legacy member deep-link must 301 to the new hub (applied 2026-05-25). Don't follow it.
        code, err, ms = self.client.request(
            "GET", OPENREGS_BASE + "/explore/member.html?id=B001288", allow_redirects=False)
        self.record("website", "legacy-member-301", code == 301, Severity.WARNING,
                    f"HTTP {code} (expect 301)" if code else err, ms)

    # ---- Category 5: canned queries (legacy 16) ----
    def check_canned_queries(self):
        mode = ((self.floors_sidecar or {}).get("_meta") or {}).get("mode", "observe")
        if mode == "gate":
            log.info("== Canned queries (legacy list absorbed by floors sweep, mode=gate; skipped) ==")
            return
        log.info("== Canned queries ==")
        for db, qname, params in CANNED_QUERIES:
            qs = {"_shape": "array", "_size": "1", **params}
            url = f"{OPENREGS_BASE}/{db}/{qname}.json?{urllib.parse.urlencode(qs)}"
            code, err, ms, body = self.client.get(url)
            label = f"{db}/{qname}"
            if not (200 <= code < 400) or not body:
                self.record("canned", label, False, Severity.CRITICAL,
                            f"HTTP {code} {err}", ms)
                continue
            try:
                rows = json.loads(body)
                n = len(rows) if isinstance(rows, list) else 0
                self.record("canned", label, n > 0, Severity.CRITICAL,
                            f"{n} rows", ms)
            except Exception as e:
                self.record("canned", label, False, Severity.WARNING,
                            f"parse error: {e}", ms)

    # ---- Category 5b: canned-query floors sweep (#305) ----
    def check_canned_query_floors(self):
        """Assert EVERY canned query in deploy/metadata.json against its generated
        row-floor (deploy/canned_query_floors.json, built by
        generate_canned_query_floors.py).

        Per-class assertion:
          STABLE   -- row count >= floor. Breach severity follows _meta.mode:
                      "observe" = WARNING (log-only rollout), "gate" = CRITICAL.
          VOLATILE -- date-windowed against 'now'; legitimately shrinks toward 0.
                      Asserts HTTP-200 + array shape only, logs the count.
          ERROR    -- errored at baseline (filed finding); WARNING while it
                      still errors, INFO nudge to rebaseline once it recovers.

        Completeness invariant (what stops the #21 gap regrowing): a metadata
        query with no sidecar entry, or a sidecar entry no longer in metadata,
        is a WARNING regardless of mode.
        """
        log.info("== Canned query floors (#305 sweep) ==")
        sc = self.floors_sidecar
        if sc is None:
            # The sidecar ships with the repo; its absence means the floors
            # system itself was destroyed -- that must be loud, not a downgrade.
            self.record("floors", "_sidecar", False, Severity.CRITICAL,
                        f"floors sidecar missing/unreadable: {FLOORS_SIDECAR}")
            return
        try:
            metadata = json.loads(METADATA_JSON.read_text())
        except Exception as e:
            self.record("floors", "_metadata", False, Severity.CRITICAL,
                        f"cannot read {METADATA_JSON}: {e}")
            return

        mode = (sc.get("_meta") or {}).get("mode", "observe")
        breach_sev = Severity.CRITICAL if mode == "gate" else Severity.WARNING
        entries = sc.get("queries", {})
        meta_keys = [f"{db}/{name}"
                     for db, dbm in metadata.get("databases", {}).items()
                     for name in (dbm.get("queries") or {})]
        self.record("floors", "_mode", True, Severity.INFO,
                    f"mode={mode}: {len(meta_keys)} queries in metadata, {len(entries)} floored")

        # Completeness invariant -- pure set math, runs even in --quick/--dry-run.
        for key in meta_keys:
            if key not in entries:
                self.record("floors", key, False, Severity.WARNING,
                            "UNFLOORED canned query -- run generate_canned_query_floors.py")
        meta_key_set = set(meta_keys)
        for key in entries:
            if key not in meta_key_set:
                self.record("floors", key, False, Severity.WARNING,
                            "floored query no longer in metadata -- stale sidecar, regenerate")

        if self.dry_run:
            self.record("floors", "_sweep", True, Severity.INFO, "dry-run skipped")
            return
        sweep = [k for k in meta_keys if k in entries]
        if self.quick:
            sweep = sweep[:8]  # deterministic head; the Sunday cron runs the full set

        for key in sweep:
            e = entries[key]
            db, qname = e["db"], e["name"]
            params = e.get("params_used") or {}
            cls, floor = e.get("class"), e.get("floor")
            qs = {"_shape": "array", **params}
            url = f"{OPENREGS_BASE}/{db}/{urllib.parse.quote(qname)}.json?{urllib.parse.urlencode(qs)}"
            code, err, ms, body = self.client.get(url)
            rows = None
            if 200 <= code < 400 and body:
                try:
                    parsed = json.loads(body)
                    rows = parsed if isinstance(parsed, list) else None
                except Exception:
                    rows = None
            if rows is None:
                if cls == "ERROR":
                    self.record("floors", key, False, Severity.WARNING,
                                f"still erroring since baseline (HTTP {code}) -- filed finding", ms)
                else:
                    self.record("floors", key, False, breach_sev,
                                f"HTTP {code} {err or 'non-array JSON'} (class {cls})", ms)
                continue
            n = len(rows)
            if cls == "VOLATILE":
                # Volatile in COUNT, not in EXISTENCE. Both VOLATILE entries
                # (openregs/open_for_comment, open_comments/explore_open_comments)
                # carried an n>0 CRITICAL in the legacy CANNED_QUERIES list, and
                # explore_open_comments is the query that actually caught #113 --
                # the only real silent-collapse incident this sweep exists for.
                # mode="gate" switches that legacy list off wholesale, so without
                # this branch the flip would REMOVE the only assertion on the two
                # queries with a proven catch. Count stays unasserted; existence
                # gates at the same severity as a floor breach.
                if n > 0:
                    self.record("floors", key, True, Severity.INFO,
                                f"{n} rows (volatile -- count unasserted, existence gated)", ms)
                else:
                    self.record("floors", key, False, breach_sev,
                                "0 rows (volatile -- existence breach, #113 signature)"
                                + (" [observe]" if mode != "gate" else ""), ms)
            elif cls == "ERROR":
                self.record("floors", key, True, Severity.INFO,
                            f"recovered since baseline ({n} rows) -- rebaseline to set a floor", ms)
            elif floor is None:
                # A STABLE entry must carry a floor; a floorless pass would be
                # false coverage, so surface it instead of skipping.
                self.record("floors", key, False, Severity.WARNING,
                            "STABLE entry has no floor -- regenerate sidecar", ms)
            elif n < floor:
                self.record("floors", key, False, breach_sev,
                            f"{n} rows < floor {floor} (baseline {e.get('count_at_baseline')})"
                            + (" [observe]" if mode != "gate" else ""), ms)
            else:
                self.record("floors", key, True, Severity.INFO,
                            f"{n} rows >= floor {floor}", ms)

            # Latency tripwire (#305 residual 5; maintainer's rule, 2026-07-20).
            # Datasette kills at sql_time_limit_ms=10000; a canned query that
            # crosses it errors on the LIVE PUBLIC page, and the rows-is-None
            # branch above already reds that. This fires EARLIER, at 90% of the
            # kill line, so the precompute is scheduled before the break -- the
            # decision rule is "any single run over 9,000 ms promotes the
            # precompute to the top of the queue", and a rule nobody is
            # measuring is a rule that does not fire. WARNING, not CRITICAL:
            # this is a leading indicator, not a broken surface.
            if ms and ms > LATENCY_TRIPWIRE_MS:
                self.record("floors", f"{key}#latency", False, Severity.WARNING,
                            f"{ms} ms > {LATENCY_TRIPWIRE_MS} ms tripwire "
                            f"({ms * 100 // SQL_TIME_LIMIT_MS}% of the {SQL_TIME_LIMIT_MS} ms kill line) "
                            "-- promote precompute", ms)

    # ---- Category 6: FTS sanity (query LIVE VPS to catch stale deployment) ----
    def check_fts_sanity(self):
        log.info("== FTS sanity (live VPS) ==")
        def fts_nonempty(base: str, db: str, table: str) -> tuple[int, str, int]:
            """Return (row_sentinel, error, ms). row_sentinel is 1 if FTS has >=1 row, 0 if empty, -1 on error.

            Uses SELECT rowid ... LIMIT 1 instead of COUNT(*) -- on large FTS tables like crec_fts
            (~900K rows) COUNT(*) can exceed the 15s request timeout.
            """
            sql = f"SELECT rowid FROM {table} LIMIT 1"
            url = f"{base}/{db}.json?sql={urllib.parse.quote(sql)}&_shape=array"
            code, err, ms, body = self.client.get(url, timeout=FTS_TIMEOUT)
            if not (200 <= code < 400) or not body:
                return -1, f"HTTP {code} {err}", ms
            try:
                rows = json.loads(body)
                return (1 if rows else 0), "", ms
            except Exception as e:
                return -1, f"parse error: {e}", ms

        for table in OPENREGS_FTS:
            n, err, ms = fts_nonempty(OPENREGS_BASE, "openregs", table)
            passed = n == 1
            detail = "non-empty" if n == 1 else ("EMPTY" if n == 0 else err)
            self.record("fts", f"openregs/{table}", passed, Severity.CRITICAL, detail, ms)

        for table in NINETY_FTS:
            n, err, ms = fts_nonempty(NINETY_BASE, "990data_public", table)
            passed = n == 1
            detail = "non-empty" if n == 1 else ("EMPTY" if n == 0 else err)
            self.record("fts", f"990/{table}", passed, Severity.CRITICAL, detail, ms)

    # ---- Category 7: detail pages (render sample rows via Datasette) ----
    def check_detail_pages(self):
        log.info("== Detail pages ==")
        try:
            oc = sqlite3.connect(f"file:{OPENREGS_DB}?mode=ro", uri=True)
        except Exception as e:
            self.record("detail", "openregs-db", False, Severity.CRITICAL,
                        f"cannot open {OPENREGS_DB}: {e}")
            return

        try:
            samples = [
                # (table, pk column, label)
                ("federal_register", "document_number", "federal_register"),
                ("documents", "id", "regs_document"),
                ("dockets", "id", "regs_docket"),
                ("legislation", "bill_id", "legislation"),
                ("congress_members", "bioguide_id", "member"),
                ("gao_reports", "package_id", "gao_report"),
            ]
            for table, pk, label in samples:
                try:
                    rows = oc.execute(
                        f"SELECT {pk} FROM {table} WHERE {pk} IS NOT NULL ORDER BY random() LIMIT ?",
                        (self.sample_size,),
                    ).fetchall()
                except sqlite3.Error as e:
                    self.record("detail", label, False, Severity.WARNING,
                                f"db query failed: {e}")
                    continue
                for (val,) in rows:
                    url = f"{OPENREGS_BASE}/openregs/{table}/{urllib.parse.quote(str(val), safe='')}"
                    code, err, ms, body = self.client.get(url)
                    size = len(body) if body else 0
                    passed = 200 <= code < 400 and size > 2000
                    self.record("detail", f"{label}:{val}", passed, Severity.WARNING,
                                f"HTTP {code}, {size} bytes" if code else err, ms)
        finally:
            oc.close()

    # ---- Category 8: external link sampling ----
    def _external(self, name: str, url: str):
        """One sampled outside link. A refusal is recorded as a failure, never a pass, and stops requests to that host
        for the rest of the run (relay datadawn blue #34 item 1, queue 1726; decisions_log §1050: a refusal goes to the
        agency through the owner, never round it). Severity stays WARNING, as for every outside link."""
        host = urllib.parse.urlparse(url).netloc
        if host in self._refused_hosts:
            self.record("external", name, False, Severity.WARNING,
                        f"not requested: {host} refused earlier in this run ({self._refused_hosts[host]})", 0)
            return
        code, err, ms = self.client.head_or_get(url)
        if code in REFUSAL_CODES:
            self._refused_hosts[host] = f"HTTP {code}"
            self.record("external", name, False, Severity.WARNING,
                        f"REFUSED HTTP {code}: {host} refused the request, so the link's state is unknown; "
                        f"no more requests to {host} this run", ms)
            return
        self.record("external", name, code in LINK_OK_CODES, Severity.WARNING,
                    f"HTTP {code}" if code else err, ms)

    def check_external_links(self):
        log.info("== External links (sampled) ==")
        self._refused_hosts: dict[str, str] = {}
        try:
            oc = sqlite3.connect(f"file:{OPENREGS_DB}?mode=ro", uri=True)
        except Exception as e:
            self.record("external", "openregs-db", False, Severity.CRITICAL,
                        f"cannot open {OPENREGS_DB}: {e}")
            return

        try:
            # CREC → govinfo
            rows = oc.execute(
                "SELECT granule_id, date FROM congressional_record "
                "WHERE date >= date('now', '-180 days') AND granule_id IS NOT NULL "
                "ORDER BY random() LIMIT ?", (self.sample_size,),
            ).fetchall()
            for gid, crec_date in rows:
                package_id = f"CREC-{crec_date}"
                url = f"https://www.govinfo.gov/app/details/{package_id}/{gid}"
                self._external(f"govinfo/{gid}", url)

            # Federal Register
            rows = oc.execute(
                "SELECT document_number FROM federal_register "
                "WHERE publication_date >= date('now', '-180 days') "
                "ORDER BY random() LIMIT ?", (self.sample_size,),
            ).fetchall()
            for (dn,) in rows:
                url = f"https://www.federalregister.gov/d/{dn}"
                self._external(f"federalregister/{dn}", url)

            # Regulations.gov documents
            rows = oc.execute(
                "SELECT id FROM documents "
                "WHERE posted_date >= date('now', '-180 days') "
                "ORDER BY random() LIMIT ?", (self.sample_size,),
            ).fetchall()
            for (doc_id,) in rows:
                url = f"https://www.regulations.gov/document/{doc_id}"
                self._external(f"regulations_document/{doc_id}", url)

            # Regulations.gov dockets
            rows = oc.execute(
                "SELECT id FROM dockets ORDER BY random() LIMIT ?",
                (self.sample_size,),
            ).fetchall()
            for (dk,) in rows:
                url = f"https://www.regulations.gov/docket/{dk}"
                self._external(f"regulations_docket/{dk}", url)
        finally:
            oc.close()

    # ---- Category 9: form viewer (990 filings on R2) ----
    def check_form_viewer(self):
        """Two-pass probe:
          1. Random sample across all batch years (WARNING). Catches sporadic
             render failures or R2 inconsistencies in the historical corpus.
          2. Targeted sample from the newest IRS batch year (CRITICAL).
             Catches systematic gaps — e.g. the 2026-05-17 incident where 19K
             2026-batch forms (~0.36% of corpus) were missing from R2 because
             the renderer was manual-only. A random 5-pick has ~1.8% chance
             of catching that per audit; a deterministic newest-batch probe
             catches it on the first run after the renderer goes silent.
        Object IDs are prefixed with the IRS batch year (first 4 chars).
        """
        log.info("== Form viewer ==")
        try:
            nc = sqlite3.connect(f"file:{NINETY_DB}?mode=ro", uri=True)
        except Exception as e:
            self.record("forms", "990-db", False, Severity.CRITICAL,
                        f"cannot open {NINETY_DB}: {e}")
            return
        try:
            # Pass 1: random sample (WARNING)
            rows = nc.execute(
                "SELECT object_id FROM returns WHERE object_id IS NOT NULL "
                "ORDER BY random() LIMIT ?", (self.sample_size,),
            ).fetchall()
            for (oid,) in rows:
                url = f"{FORMS_BASE}/{oid}.html"
                code, err, ms, body = self.client.get(url)
                size = len(body) if body else 0
                passed = 200 <= code < 400 and size > 5000
                self.record("forms", f"{oid}.html", passed, Severity.WARNING,
                            f"HTTP {code}, {size:,} bytes" if code else err, ms)

            # Pass 2: newest IRS batch year (CRITICAL)
            newest = nc.execute(
                "SELECT MAX(SUBSTR(object_id, 1, 4)) FROM returns "
                "WHERE object_id IS NOT NULL"
            ).fetchone()[0]
            if newest and newest.isdigit() and len(newest) == 4:
                rows = nc.execute(
                    "SELECT object_id FROM returns "
                    "WHERE object_id LIKE ? || '%' "
                    "ORDER BY random() LIMIT ?",
                    (newest, self.sample_size),
                ).fetchall()
                for (oid,) in rows:
                    url = f"{FORMS_BASE}/{oid}.html"
                    code, err, ms, body = self.client.get(url)
                    size = len(body) if body else 0
                    passed = 200 <= code < 400 and size > 5000
                    self.record("forms", f"newest-{newest}/{oid}.html", passed,
                                Severity.CRITICAL,
                                f"HTTP {code}, {size:,} bytes" if code else err, ms)
            else:
                self.record("forms", "newest-batch-probe", False,
                            Severity.WARNING,
                            f"could not derive newest batch year (got {newest!r})")
        finally:
            nc.close()

    # ---- Category 10: REST APIs ----
    def check_rest_apis(self):
        log.info("== REST APIs ==")
        targets = [
            (f"{OPENREGS_BASE}/api/search/members?q=pelosi", "api/members"),
            (f"{OPENREGS_BASE}/api/search/legislation?q=climate", "api/legislation"),
            (f"{OPENREGS_BASE}/api/search/comments?q=regulation", "api/comments"),
        ]
        for url, name in targets:
            code, err, ms, body = self.client.get(url)
            size = len(body) if body else 0
            passed = 200 <= code < 400 and size > 50
            self.record("api", name, passed, Severity.WARNING,
                        f"HTTP {code}, {size} bytes" if code else err, ms)

    # ---- Category 11: TLS expiry ----
    def check_tls_expiry(self):
        log.info("== TLS expiry ==")
        hosts = ["regs.datadawn.org", "data.datadawn.org",
                 "forms.datadawn.org", "datadawn.org"]
        if self.dry_run:
            for h in hosts:
                self.record("tls", h, True, Severity.INFO, "dry-run skipped")
            return
        for host in hosts:
            try:
                ctx = ssl.create_default_context()
                with socket.create_connection((host, 443), timeout=10) as sock:
                    with ctx.wrap_socket(sock, server_hostname=host) as ssock:
                        cert = ssock.getpeercert()
                not_after = dt.datetime.strptime(
                    cert["notAfter"], "%b %d %H:%M:%S %Y %Z").replace(tzinfo=dt.timezone.utc)
                days_left = (not_after - dt.datetime.now(dt.timezone.utc)).days
                if days_left < TLS_CRIT_DAYS:
                    sev, passed = Severity.CRITICAL, False
                elif days_left < TLS_WARN_DAYS:
                    sev, passed = Severity.WARNING, False
                else:
                    sev, passed = Severity.INFO, True
                self.record("tls", host, passed, sev,
                            f"expires {not_after:%Y-%m-%d} ({days_left}d left)")
            except Exception as e:
                self.record("tls", host, False, Severity.WARNING,
                            f"check failed: {type(e).__name__}: {e}")

    # ---- Category 12: data freshness ----
    def check_form_render_completeness(self):
        """R2 form-render completeness (queue #399, added 2026-08-02).

        WHY THIS EXISTS: the Aug-1 990 monthly aborted at update.sh:1719 before
        Step 7 (`Render new forms to R2`), leaving 38,244 deployed 2026-batch
        filings unrendered. The 2026-08-02 audit returned 274/274 / 0 critical
        across that gap, because check_form_viewer samples ~5 random newest-batch
        object_ids and ~12% absence makes a clean pick routine. A sampling probe
        answers "is the renderer broken", never "did the last render finish".

        This is the COMPLETENESS assertion, not an age proxy: it compares the
        deployed corpus against the renderer's own state file, so it reds on the
        real condition (filings served 404) rather than on a stale mtime that
        might be legitimately old. Age is reported alongside as context only.

        Cost ~15-40s (48MB state file + one prefix-scoped object_id query),
        scoped to the newest batch year so it does not walk all 5.6M returns.
        """
        log.info("== Form-render completeness ==")
        state_path = NINETY_DB.parent / "990_viewer" / "render_state.json"
        if not state_path.exists():
            self.record("renders", "render_state", False, Severity.WARNING,
                        f"no render state at {state_path}")
            return
        try:
            age_days = (dt.datetime.now()
                        - dt.datetime.fromtimestamp(state_path.stat().st_mtime)).days
            with open(state_path) as f:
                done = set(json.load(f).get("completed", []))
            nc = sqlite3.connect(f"file:{NINETY_DB}?mode=ro", uri=True)
            newest = nc.execute(
                "SELECT MAX(SUBSTR(object_id,1,4)) FROM returns "
                "WHERE object_id IS NOT NULL").fetchone()[0]
            rows = nc.execute(
                "SELECT object_id FROM returns WHERE object_id LIKE ? || '%'",
                (newest,)).fetchall()
            nc.close()
            missing_oids = [o for (o,) in rows if o not in done]
            # RENDERABILITY CEILING (queue #399, item 6). Completion is defined
            # against the deployed corpus, but a filing with no source XML can
            # NEVER be rendered -- so a naive corpus-vs-state diff would pin this
            # check CRITICAL forever the first time one appears, and a check that
            # can't reach green gets ignored inside a month. That is the same
            # failure this check exists to catch, arriving through the front door.
            #
            # So: the criterion IS the reachable ceiling. Anything with no source
            # XML is excluded from the backlog and ENUMERATED in the detail, so an
            # excluded filing is visible rather than silently forgiven.
            #
            # The scan runs ONLY when something looks missing -- at parity (the
            # normal state, measured 0/353,532 on 2026-08-02) it costs nothing.
            # Source-XML existence, computed WITHOUT importing the renderer:
            # batch_render_upload pulls in render_990 + boto3, and an audit check
            # must not inherit an unrelated import failure (it degrades this check
            # to WARNING while looking like a real result). Layout is stable and
            # trivial: XML_BASE/<batch-year>/**/<object_id>_public.xml.
            unrenderable = 0
            if missing_oids:
                ybase = NINETY_DB.parent / newest
                have_xml = set()
                for dirpath, _, files in os.walk(ybase):
                    for fn in files:
                        if fn.endswith("_public.xml"):
                            have_xml.add(fn[:-len("_public.xml")])
                unrenderable = sum(1 for o in missing_oids if o not in have_xml)
            missing = len(missing_oids) - unrenderable
        except Exception as e:
            self.record("renders", "render_state", False, Severity.WARNING,
                        f"check failed: {e}")
            return

        excl = f"; {unrenderable:,} excluded (no source XML)" if unrenderable else ""
        detail = (f"batch {newest}: {missing:,} of {len(rows):,} deployed filings "
                  f"unrendered{excl}; state {age_days}d old")
        # KNOWN FALSE-POSITIVE PATH — carried in the OUTPUT, not just in a comment,
        # because the person who has to act on this red is reading the ping body,
        # not this file. This check reads render_state.json, which can UNDERSTATE
        # what R2 actually holds if a render run died mid-drain (queue #402: the
        # drain loop did not checkpoint before 2026-08-02). In that case the
        # filings ARE served and re-rendering tens of thousands of them is wasted
        # work. Confirm against R2 before acting. A CRITICAL that fires spuriously
        # and then resolves itself is how a check earns permanent dismissal.
        if missing:
            detail += ("  [before re-rendering: confirm a sample 404s on "
                       "forms.datadawn.org — state can understate R2 after an "
                       "interrupted run, see queue #402]")
        if missing > RENDER_MISSING_CRIT:
            self.record("renders", "form_render_backlog", False, Severity.CRITICAL, detail)
        elif missing > RENDER_MISSING_WARN:
            self.record("renders", "form_render_backlog", False, Severity.WARNING, detail)
        else:
            self.record("renders", "form_render_backlog", True, Severity.INFO, detail)

    def check_freshness(self):
        log.info("== Data freshness ==")
        # Federal Register (local DB; weekly rebuild on Saturday).
        try:
            oc = sqlite3.connect(f"file:{OPENREGS_DB}?mode=ro", uri=True)
            row = oc.execute(
                "SELECT MAX(publication_date) FROM federal_register"
            ).fetchone()
            oc.close()
            latest = row[0] if row else None
            if latest:
                latest_dt = dt.datetime.fromisoformat(latest)
                age_days = (dt.datetime.now() - latest_dt).days
                if age_days > 10:
                    self.record("freshness", "federal_register", False, Severity.WARNING,
                                f"latest FR doc is {age_days} days old ({latest})")
                else:
                    self.record("freshness", "federal_register", True, Severity.INFO,
                                f"latest FR doc {age_days} days old ({latest})")
            else:
                self.record("freshness", "federal_register", False, Severity.CRITICAL,
                            "no FR docs in local DB")
        except Exception as e:
            self.record("freshness", "federal_register", False, Severity.WARNING,
                        f"check failed: {e}")

        # open_comments (built daily on the VPS by 20_daily_open_comments.py).
        # Stored as updated_at in the _metadata table. Stale = silent failure of the daily cron.
        sql = "SELECT value FROM _metadata WHERE key='updated_at'"
        url = f"{OPENREGS_BASE}/open_comments.json?sql={urllib.parse.quote(sql)}&_shape=array"
        code, err, ms, body = self.client.get(url)
        if not (200 <= code < 400) or not body:
            self.record("freshness", "open_comments", False, Severity.WARNING,
                        f"HTTP {code} {err}", ms)
        else:
            try:
                rows = json.loads(body)
                if not rows or not rows[0].get("value"):
                    self.record("freshness", "open_comments", False, Severity.WARNING,
                                "no updated_at in _metadata", ms)
                else:
                    updated_at = rows[0]["value"]
                    updated_dt = dt.datetime.fromisoformat(updated_at.replace(" ", "T"))
                    age_hours = (dt.datetime.now() - updated_dt).total_seconds() / 3600
                    # Daily VPS cron at 06:30 UTC; allow up to 36h to absorb a single missed run.
                    if age_hours > 36:
                        self.record("freshness", "open_comments", False, Severity.CRITICAL,
                                    f"last updated {age_hours:.1f}h ago ({updated_at})", ms)
                    else:
                        self.record("freshness", "open_comments", True, Severity.INFO,
                                    f"last updated {age_hours:.1f}h ago ({updated_at})", ms)
            except Exception as e:
                self.record("freshness", "open_comments", False, Severity.WARNING,
                            f"parse error: {e}", ms)

    # ---- Orchestration ----
    def run(self):
        log.info(f"=== DataDawn Site Audit {self.started:%Y-%m-%d %H:%M:%S} "
                 f"{'(quick)' if self.quick else ''}{'(dry-run)' if self.dry_run else ''} ===")
        checks: list[tuple[str, Callable]] = [
            ("site_health", self.check_site_health),
            ("datasette_internals", self.check_datasette_internals),
            ("static_files", self.check_static_files),
            ("fts_sanity", self.check_fts_sanity),
            ("canned_queries", self.check_canned_queries),
            ("canned_query_floors", self.check_canned_query_floors),
            ("explore_pages", self.check_explore_pages),
            ("website_routes", self.check_website_routes),
            ("detail_pages", self.check_detail_pages),
            ("external_links", self.check_external_links),
            ("form_viewer", self.check_form_viewer),
            # Completeness partner to form_viewer's sampling probe (queue #399):
            # sampling answers "is the renderer broken", this answers "did the
            # last render finish". The 08-01 gap passed the former for 13 days.
            ("form_render_completeness", self.check_form_render_completeness),
            ("rest_apis", self.check_rest_apis),
            ("tls_expiry", self.check_tls_expiry),
            ("freshness", self.check_freshness),
        ]
        for name, fn in checks:
            try:
                fn()
            except Exception as e:
                log.exception(f"Check '{name}' crashed: {e}")
                self.record(name, "_crashed", False, Severity.CRITICAL,
                            f"{type(e).__name__}: {e}")

    # ---- Summary / exit ----
    def summarize(self) -> tuple[str, int]:
        by_cat: dict[str, list[Result]] = defaultdict(list)
        for r in self.results:
            by_cat[r.category].append(r)
        total = len(self.results)
        passed = sum(1 for r in self.results if r.passed)
        crits = [r for r in self.results if not r.passed and r.severity == Severity.CRITICAL]
        warns = [r for r in self.results if not r.passed and r.severity == Severity.WARNING]

        lines = []
        lines.append(f"DataDawn Site Audit — {self.started:%Y-%m-%d %H:%M %Z}")
        lines.append(f"Results: {passed}/{total} passed, "
                     f"{len(crits)} critical, {len(warns)} warnings")
        lines.append("")
        for cat in sorted(by_cat.keys()):
            cat_passed = sum(1 for r in by_cat[cat] if r.passed)
            lines.append(f"  {cat}: {cat_passed}/{len(by_cat[cat])}")
        lines.append("")
        if crits:
            lines.append("CRITICAL FAILURES:")
            for r in crits:
                lines.append(f"  - {r.category}/{r.name}: {r.detail}")
            lines.append("")
        if warns:
            lines.append("WARNINGS:")
            for r in warns[:50]:  # cap at 50 to respect hc.io 10KB body limit
                lines.append(f"  - {r.category}/{r.name}: {r.detail}")
            if len(warns) > 50:
                lines.append(f"  ... and {len(warns) - 50} more warnings (see log)")
            lines.append("")
        elapsed = (dt.datetime.now() - self.started).total_seconds()
        lines.append(f"Elapsed: {elapsed:.1f}s")
        exit_code = EXIT_CRITICAL if crits else EXIT_OK
        lines.append(f"Exit: {exit_code}")

        summary = "\n".join(lines)

        # Also write full JSON for later inspection.
        #
        # History retention (2026-07-20, maintainer): the archive is what makes latency
        # trending possible at all. Before this, ONLY site_audit_latest.json existed
        # and every run overwrote it -- so the series was permanently one deep, and a
        # manual run destroyed the prior point (that is exactly how the 2026-07-19
        # timings were lost during the #305 flip session). Each run now writes a
        # timestamped archive; latest.json is a copy of the newest.
        #
        # --dry-run writes NOTHING: a smoke test that mutates the production record
        # is not dry, and that mutation is what destroyed the 07-19 point.
        if self.dry_run:
            log.info("dry-run: JSON summary NOT written (archive + latest.json untouched)")
            return summary, exit_code

        json_path = LOG_DIR / "site_audit_latest.json"
        archive_dir = LOG_DIR / "site_audit_history"
        payload = {
            "started": self.started.isoformat(),
            "elapsed_seconds": elapsed,
            # Series-interpretability flags (2026-07-20). --quick sweeps only the
            # first 8 floors (deterministic head), so a quick run is NOT comparable
            # to a full Sunday run; trending the archive without checking this would
            # silently mix two different samples. floors_mode is recorded because a
            # breach means different things in observe vs gate.
            "quick": self.quick,
            "floors_mode": ((self.floors_sidecar or {}).get("_meta") or {}).get("mode"),
            "total": total, "passed": passed,
            "critical": len(crits), "warnings": len(warns),
            "results": [
                {
                    "category": r.category, "name": r.name, "passed": r.passed,
                    "severity": r.severity.value, "detail": r.detail,
                    "elapsed_ms": r.elapsed_ms,
                }
                for r in self.results
            ],
        }
        blob = json.dumps(payload, indent=2)
        try:
            archive_dir.mkdir(exist_ok=True)
            stamp = self.started.strftime("%Y%m%dT%H%M%S")
            archive_path = archive_dir / f"site_audit_{stamp}.json"
            archive_path.write_text(blob)
            json_path.write_text(blob)
            log.info(f"JSON summary: {archive_path.name} (+ site_audit_latest.json)")
        except Exception as e:
            log.warning(f"Could not write JSON summary: {e}")

        return summary, exit_code


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--quick", action="store_true", help="Smaller sample sizes for fast local testing")
    p.add_argument("--dry-run", action="store_true", help="Plan checks, skip all HTTP")
    p.add_argument("--no-color", action="store_true", help="Disable ANSI color in output")
    p.add_argument("--seed", type=int, default=None, help="Random seed (for reproducible sampling)")
    args = p.parse_args()

    if args.seed is not None:
        random.seed(args.seed)

    audit = Audit(dry_run=args.dry_run, quick=args.quick, no_color=args.no_color)
    audit.run()
    summary, exit_code = audit.summarize()
    print()
    print(summary)
    sys.exit(exit_code)


if __name__ == "__main__":
    main()
