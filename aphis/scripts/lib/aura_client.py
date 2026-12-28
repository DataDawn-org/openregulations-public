"""
Shared Aura API client for the USDA APHIS Public Search Tool.

Handles:
- fwuid extraction from page HTML
- Aura POST payload construction for any action
- Pagination (index 0→20, 100 rows/page)
- 2,100 result limit detection
- Character-based search subdivision (a→z, 0→9, then aa, ab...)
- Retry with exponential backoff
- Polite rate limiting (~1 req/sec)
- State tracking for resume capability
"""

import hashlib
import json
import logging
import os
import re
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional
from urllib.parse import urlencode, urlsplit

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

logger = logging.getLogger(__name__)

BASE_DIR = Path(__file__).resolve().parent.parent.parent
RAW_DIR = BASE_DIR / "raw"
STATE_DIR = BASE_DIR / "logs"
# The declared agent: decisions_log §419 A1's string (the owner's 166), on every outside fetch (owner queue 1721; relay
# datadawn green #28). A source that refuses it stops the fetch and goes to the agency through the owner, never back to
# an old or browser string (§419's term; §1050).
USER_AGENT = "Mozilla/5.0 (compatible; DataDawn/1.0; +https://datadawn.org)"

# Both domains point to the same Salesforce instance
CANDIDATE_BASES = [
    # 2026-08-27: efile.aphis.usda.gov REFUSES CONNECTIONS (measured: 000 in 0.12s, twice)
    # and its cert fails verification. It was first in this list, so EVERY call burned a
    # failed SSL handshake plus 3 urllib3 retries before falling through. Reordered so the
    # working Salesforce tenant is tried first — fewer wasted requests at their end and ours.
    "https://aphis.my.site.com/PublicSearchTool",
    "https://efile.aphis.usda.gov/PublicSearchTool",
]

ROWS_PER_PAGE = 100
MAX_PAGES = 21  # 21 pages × 100 = 2,100 max results per query
MAX_RESULTS = MAX_PAGES * ROWS_PER_PAGE

# Characters used for search subdivision
SEARCH_CHARS = list("abcdefghijklmnopqrstuvwxyz0123456789")

# Rate limiting
MIN_REQUEST_INTERVAL = 1.0  # seconds between requests

# Retry config
MAX_RETRIES = 10
RETRY_DELAY = 30  # seconds


class TooManyResultsError(Exception):
    """Raised when a query returns more than 2,100 results."""
    def __init__(self, prefix: str, total_count: int):
        self.prefix = prefix
        self.total_count = total_count
        super().__init__(f"Query prefix '{prefix}' returned {total_count} results (max {MAX_RESULTS})")


class BadResponseError(Exception):
    """Raised when the API returns an unparseable or error response."""
    pass



# 2026-08-27: this source throttles with HTTP 200 + a generic HTML error page, NOT 429/503.
# urllib3's Retry is STATUS-based, so a 200 never triggers it — the client would receive an
# unparseable body and treat it as a parse failure. Learned across five days of PDF fetching
# (52 documents were recorded as permanently deleted; all 52 returned real PDFs ~20h later).
THROTTLE_MARKERS = ("Unable to Process Request", "content has been deleted")


def _is_throttle(text: str) -> bool:
    """True for the transient 'content unavailable' page served under load."""
    if not text or len(text) > 4096:
        return False
    return any(m in text for m in THROTTLE_MARKERS)


# ── The refusal stop (the drafting chat's call, relays datadawn green #22-#24, on the owner's July words recorded in
#    decisions_log §1050: "if we get any sense they do anything to stop us we stop period"; the refusal goes to the
#    agency through the owner, §1050). A refusal is HTTP
#    401, 403, 429 or 451, or a short block page: the throttle page above, or an access-denied / rejected-request page.
#    It stops every fetch on the first response, of every process: the session raises SourceRefused (a SystemExit,
#    exit 77, so no fetcher's `except Exception` can swallow it) and writes REFUSAL_MARKER, which every request checks
#    before it is sent, in this run and every later one, until a person moves it aside on the owner's word. A block
#    page counts at any status (relay datadawn green #23 item 2). Every APHIS fetcher sends through this module: 01 and
#    02 through AuraClient, 03 and 04 through guarded_session(), Phase 4b (confirm_aphis_source_state.py) through
#    before_send() and check_answer() (relay #24 item 3). Test: selftest_aphis_refusal_stop.py. ──
REFUSAL_STATUSES = frozenset({401, 403, 429, 451})
# The Aura API never answers "content has been deleted" for a search, so there it is the throttle page (round 1). A
# report's own link does answer it when USDA takes the report down: that is Phase 4b's answer (confirm's
# DELETED_MARKER), so for downloads it is no refusal.
PAGE_BLOCK_MARKERS = ("Unable to Process Request", "Access Denied", "Request Rejected", "requested URL was rejected")
BLOCK_MARKERS = THROTTLE_MARKERS + PAGE_BLOCK_MARKERS[1:]
BLOCK_PAGE_MAX = 4096          # bytes: a block page is short; a body declared or found longer is never read for markers
REFUSED_EXIT = 77
REFUSAL_MARKER = STATE_DIR / "SOURCE_REFUSED.json"

# ── The 5xx bound (relay datadawn green #24 item 1). A 500/502/503/504, a timeout or a reset is no refusal: a GET is
#    retried, at most STATUS_RETRIES times, never sooner than the source's Retry-After and never after a wait over
#    MAX_WAIT. A Retry-After over MAX_WAIT is not waited for: that request, and every request before the time the
#    source asked for, ends "source unavailable" unsent. A POST is never resent here (urllib3 never resent one either);
#    the caller's own retry goes through before_send(), so it too waits for the source's time. A request that ends
#    "source unavailable" raises SourceUnavailableError (a requests.RequestException, so the fetchers' handlers treat it
#    as before); UNAVAILABLE_LIMIT of them in a row, in this process, end the step: SourceUnavailable, exit 75, no
#    marker, and the next run starts as normal. Any other answer resets the count. 02's pool has one worker
#    (02_extract_all.py MAX_WORKERS), so its count runs over every prefix in order; any process's count ends its step.
RETRY_STATUSES = frozenset({500, 502, 503, 504})
STATUS_RETRIES = 3             # as the session's urllib3 Retry(total=3) did
BACKOFF = (0, 2, 4)            # s before each retry with no Retry-After: urllib3's backoff_factor=1
MAX_WAIT = 120                 # s
UNAVAILABLE_LIMIT = 5
UNAVAILABLE_EXIT = 75          # EX_TEMPFAIL
_monotonic = time.monotonic
_sleep = time.sleep
_state_lock = threading.Lock()
_unavailable_run = 0           # requests in a row that ended "source unavailable", in this process
_not_before = 0.0              # _monotonic() before which no request is sent: the source's own Retry-After
_unavailable_stop = None       # set once SourceUnavailable is raised: the rest of this process sends nothing


class SourceStop(SystemExit):
    """A stop no fetcher's `except Exception` can swallow: SourceRefused or SourceUnavailable."""


class SourceRefused(SourceStop):
    """The source refused us. A SystemExit with code REFUSED_EXIT: it passes every `except Exception`, and a process
    that doesn't catch it by name exits 77. Picklable, so a process-pool worker's refusal reaches the parent."""

    def __init__(self, reason: str):
        super().__init__(REFUSED_EXIT)
        self.reason = reason

    def __reduce__(self):
        return (SourceRefused, (self.reason,))

    def __str__(self):
        return f"source refused: {self.reason}"


class SourceUnavailable(SourceStop):
    """UNAVAILABLE_LIMIT requests in a row ended "source unavailable": the step ends, exit 75, with no marker."""

    def __init__(self, reason: str):
        super().__init__(UNAVAILABLE_EXIT)
        self.reason = reason

    def __reduce__(self):
        return (SourceUnavailable, (self.reason,))

    def __str__(self):
        return f"source unavailable: {self.reason}"


class SourceUnavailableError(requests.RequestException):
    """One request ended "source unavailable" (a 5xx after its retries, a Retry-After over MAX_WAIT, a timeout or a
    reset). The fetchers handle it as any failed request; the run bound is counted here."""


def block_in(status: int, body: bytes, markers=BLOCK_MARKERS) -> Optional[str]:
    """What refusal a status and a (short) body carry ('HTTP 403', 'block page: Access Denied'), or None."""
    if status in REFUSAL_STATUSES:
        return f"HTTP {status}"
    if body is not None and len(body) <= BLOCK_PAGE_MAX:
        text = body.decode("utf-8", "replace")
        for m in markers:
            if m in text:
                return f"block page: {m}"
    return None


def _short_body(resp: requests.Response) -> Optional[bytes]:
    """The body, when it can be a block page; None when it is declared longer than BLOCK_PAGE_MAX (never read). A
    streamed body with no length is read whole here; the caller's iter_content then gives the same bytes."""
    cl = (resp.headers.get("Content-Length") or "").strip()
    if cl.isdigit() and int(cl) > BLOCK_PAGE_MAX:
        return None
    return resp.content


def refusal_in(resp: requests.Response, markers=BLOCK_MARKERS) -> Optional[str]:
    """What refusal a response carries, at any status, or None."""
    if resp.status_code in REFUSAL_STATUSES:
        return f"HTTP {resp.status_code}"
    return block_in(resp.status_code, _short_body(resp), markers)


def retry_after_s(headers) -> Optional[float]:
    """The Retry-After a response carries, in seconds (a number or an HTTP date), or None."""
    v = headers.get("Retry-After") if headers is not None else None
    if v is None:
        return None
    v = str(v).strip()
    if re.fullmatch(r"\d+", v):
        return float(v)
    try:
        from email.utils import parsedate_to_datetime
        when = parsedate_to_datetime(v)
        return max(0.0, (when - datetime.now(timezone.utc)).total_seconds())
    except (TypeError, ValueError, IndexError, OverflowError):
        return None


def _where(url: str) -> str:
    p = urlsplit(url)
    return f"{p.scheme}://{p.netloc}{p.path}"          # never the query string


def record_refusal(why: str, method: str, url: str) -> None:
    """Write REFUSAL_MARKER (the first refusal is kept; a later one doesn't overwrite it) and log the stop."""
    rec = {
        "when": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "why": why,
        "request": f"{method} {_where(url)}",
        "program": Path(sys.argv[0]).name if sys.argv and sys.argv[0] else "",
        "pid": os.getpid(),
        "rule": "decisions_log §419: we stop. The refusal goes to the agency through the owner (§1050); no fetch "
                "runs while this file exists. Clear it only on his word, by moving it aside under a dated name.",
    }
    try:
        REFUSAL_MARKER.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(REFUSAL_MARKER, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
        with os.fdopen(fd, "w") as f:
            json.dump(rec, f, indent=2)
            f.write("\n")
    except FileExistsError:
        pass
    logger.critical(f"SOURCE REFUSED ({why} on {method} {_where(url)}): stopping every fetch (decisions_log §419); "
                    f"marker {REFUSAL_MARKER}")


def note_unavailable(method: str, url: str, why: str) -> None:
    """Count one request that ended "source unavailable"; the UNAVAILABLE_LIMIT-th in a row raises SourceUnavailable."""
    global _unavailable_run, _unavailable_stop
    with _state_lock:
        _unavailable_run += 1
        n = _unavailable_run
        if n >= UNAVAILABLE_LIMIT and _unavailable_stop is None:
            _unavailable_stop = f"{n} requests in a row; the last: {why} on {method} {_where(url)}"
    logger.warning(f"SOURCE UNAVAILABLE ({why}) on {method} {_where(url)}: {n} in a row (the step ends at "
                   f"{UNAVAILABLE_LIMIT})")
    if n >= UNAVAILABLE_LIMIT:
        logger.critical(f"SOURCE UNAVAILABLE: {n} requests in a row; this step ends (exit {UNAVAILABLE_EXIT}, no "
                        "marker); the next run starts as normal")
        raise SourceUnavailable(_unavailable_stop)


def _note_answer() -> None:
    global _unavailable_run
    with _state_lock:
        _unavailable_run = 0


def _ask_not_before(seconds: float) -> None:
    global _not_before
    with _state_lock:
        _not_before = max(_not_before, _monotonic() + seconds)


def before_send(method: str, url: str) -> bool:
    """Call before every request. Raises SourceRefused while REFUSAL_MARKER exists. Waits out the source's own
    Retry-After when it ends at most MAX_WAIT from now; when it ends later, the request is not sent: it counts as
    ended "source unavailable" and False is returned (or SourceUnavailable raised at the limit). True: send it."""
    if REFUSAL_MARKER.exists():
        logger.critical(f"SOURCE REFUSED earlier (marker {REFUSAL_MARKER}): not sending {method} {_where(url)}")
        raise SourceRefused(f"marker present: {REFUSAL_MARKER}")
    if _unavailable_stop is not None:
        raise SourceUnavailable(_unavailable_stop)
    with _state_lock:
        wait = _not_before - _monotonic()
    if wait > MAX_WAIT:
        note_unavailable(method, url, f"not sent: the source asked to wait {wait:.0f} s more (Retry-After), over "
                                      f"the {MAX_WAIT} s bound")
        return False
    if wait > 0:
        _sleep(wait)
    return True


def check_answer(method: str, url: str, status: int, headers, body: Optional[bytes], markers=BLOCK_MARKERS) -> str:
    """Judge one answer. A refusal writes the marker and raises SourceRefused. A 5xx returns "unavailable" (its
    Retry-After, if any, is kept for before_send); anything else resets the run count and returns "ok"."""
    why = block_in(status, body, markers)
    if why:
        record_refusal(why, method, url)
        raise SourceRefused(f"{why} on {method} {_where(url)}")
    if status in RETRY_STATUSES:
        ra = retry_after_s(headers)
        if ra is not None:
            _ask_not_before(ra)
        return "unavailable"
    _note_answer()
    return "ok"


class _GuardedSession(requests.Session):
    """A session that refuses to send while REFUSAL_MARKER exists, stops on a refusal (at any status), and bounds 5xx
    retries and the run (the 5xx bound above). block_markers: BLOCK_MARKERS for the Aura API, PAGE_BLOCK_MARKERS for
    downloads (guarded_session)."""

    def __init__(self, block_markers=BLOCK_MARKERS):
        super().__init__()
        self.block_markers = tuple(block_markers)

    def request(self, method, url, *args, **kwargs):
        resend = method.upper() in Retry.DEFAULT_ALLOWED_METHODS        # GET and the other idempotent ones; not POST
        for attempt in range(STATUS_RETRIES + 1):
            if not before_send(method, url):
                raise SourceUnavailableError(f"source unavailable: not sent ({method} {_where(url)}); the source "
                                             f"asked for longer than {MAX_WAIT} s")
            try:
                resp = super().request(method, url, *args, **kwargs)
            except (requests.ConnectionError, requests.Timeout) as e:
                note_unavailable(method, url, type(e).__name__)
                raise
            if resp.status_code in REFUSAL_STATUSES:
                body = None
            else:
                body = _short_body(resp)
            if check_answer(method, url, resp.status_code, resp.headers, body, self.block_markers) == "ok":
                return resp
            resp.close()
            ra = retry_after_s(resp.headers)
            if ra is not None and ra > MAX_WAIT:
                why = f"HTTP {resp.status_code}, Retry-After {ra:.0f} s, over the {MAX_WAIT} s bound: not retried"
            elif not resend:
                why = f"HTTP {resp.status_code} on a {method}, never resent here"
            elif attempt == STATUS_RETRIES:
                why = f"HTTP {resp.status_code} after {STATUS_RETRIES} retries"
            else:
                if ra is None and BACKOFF[attempt]:
                    _sleep(BACKOFF[attempt])            # with a Retry-After, before_send waits for it
                continue
            note_unavailable(method, url, why)
            raise SourceUnavailableError(f"source unavailable: {why} ({method} {_where(url)})")
        raise AssertionError("unreachable")


def _mount(session: requests.Session) -> None:
    # urllib3 retries a failed connection, never a status: the session above judges every answer first (a refusal stops
    # at once, a block page at any status included), then retries a 5xx within its own bound.
    retry = Retry(total=3, backoff_factor=1, status_forcelist=(), respect_retry_after_header=False)
    for prefix in ("https://", "http://"):
        session.mount(prefix, HTTPAdapter(max_retries=retry))


def guarded_session(block_markers=PAGE_BLOCK_MARKERS) -> requests.Session:
    """The session 03 and 04 download through: the declared agent and nothing else in its headers (as their own
    sessions sent), under the refusal stop and the 5xx bound."""
    session = _GuardedSession(block_markers)
    _mount(session)
    session.headers["User-Agent"] = USER_AGENT
    return session


class AuraClient:
    """Client for the APHIS Public Search Tool's Salesforce Aura API."""

    def __init__(self, rate_limit: float = MIN_REQUEST_INTERVAL):
        self.base_url: Optional[str] = None
        self.fwuid: Optional[str] = None
        self.session = self._build_session()
        self.rate_limit = rate_limit
        self._last_request_time = 0.0

    def _build_session(self) -> requests.Session:
        session = _GuardedSession(BLOCK_MARKERS)
        _mount(session)          # a 5xx is retried by the session within the 5xx bound; a refusal never is (the stop)
        session.headers.update({
            "User-Agent": USER_AGENT,
            "Accept": "application/json",
        })
        return session

    def _throttle(self):
        """Enforce minimum delay between requests."""
        elapsed = time.time() - self._last_request_time
        if elapsed < self.rate_limit:
            time.sleep(self.rate_limit - elapsed)
        self._last_request_time = time.time()

    def detect_base_url(self) -> str:
        """Try candidate base URLs and return the first one that responds."""
        if self.base_url:
            return self.base_url

        for base in CANDIDATE_BASES:
            try:
                resp = self.session.get(f"{base}/s/", timeout=15, allow_redirects=True)
                if resp.status_code == 200:
                    self.base_url = base
                    logger.info(f"Using base URL: {base}")
                    return base
            except requests.RequestException as e:
                logger.debug(f"Base URL {base} failed: {e}")
                continue

        raise ConnectionError(f"None of the candidate URLs responded: {CANDIDATE_BASES}")

    def fetch_fwuid(self, max_attempts: int = 3) -> str:
        """Extract the Salesforce framework UID from the page HTML."""
        if self.fwuid:
            return self.fwuid

        base = self.detect_base_url()
        url = f"{base}/s/"

        for attempt in range(max_attempts):
            try:
                self._throttle()
                resp = self.session.get(url, timeout=30)
                resp.raise_for_status()

                # fwuid appears URL-encoded in the HTML
                # Pattern: %22fwuid%22%3A%22<value>%22
                match = re.search(r'%22fwuid%22%3A%22([^%]+)%22', resp.text)
                if match:
                    self.fwuid = match.group(1)
                    logger.info(f"Extracted fwuid: {self.fwuid}")
                    return self.fwuid

                # Also try unencoded JSON pattern
                match = re.search(r'"fwuid"\s*:\s*"([^"]+)"', resp.text)
                if match:
                    self.fwuid = match.group(1)
                    logger.info(f"Extracted fwuid (unencoded): {self.fwuid}")
                    return self.fwuid

                logger.warning(f"fwuid not found in page HTML (attempt {attempt + 1}/{max_attempts})")

            except requests.RequestException as e:
                logger.warning(f"Failed to fetch page for fwuid (attempt {attempt + 1}): {e}")

            if attempt < max_attempts - 1:
                time.sleep(RETRY_DELAY)

        raise BadResponseError("Could not extract fwuid after all attempts")

    def build_aura_context(self) -> str:
        """Build the aura.context JSON string."""
        if not self.fwuid:
            self.fetch_fwuid()

        return json.dumps({
            "mode": "PROD",
            "fwuid": self.fwuid,
            "app": "siteforce:communityApp",
            "loaded": {},
            "dn": [],
            "globals": {},
            "uad": False,
        }, separators=(",", ":"))

    def build_message(self, action_name: str, params: dict) -> str:
        """Build the Aura message JSON for a given action."""
        return json.dumps({
            "actions": [{
                "id": "1",
                "descriptor": f"apex://EFL_PSTController/ACTION${action_name}",
                "callingDescriptor": "UNKNOWN",
                "params": params,
            }]
        }, separators=(",", ":"))

    def call_action(self, action_name: str, params: dict) -> dict:
        """
        Make a single Aura API call and return the parsed response.

        Returns the returnValue from the first action in the response.
        """
        base = self.detect_base_url()
        endpoint = f"{base}/s/sfsites/aura"

        message = self.build_message(action_name, params)
        context = self.build_aura_context()

        payload = urlencode({
            "message": message,
            "aura.context": context,
            "aura.token": "null",
        })

        for attempt in range(MAX_RETRIES):
            try:
                self._throttle()
                resp = self.session.post(
                    endpoint,
                    data=payload,
                    headers={"Content-Type": "application/x-www-form-urlencoded;charset=UTF-8"},
                    timeout=60,
                )

                if resp.status_code != 200:
                    logger.warning(f"HTTP {resp.status_code} on attempt {attempt + 1}")
                    if attempt < MAX_RETRIES - 1:
                        time.sleep(RETRY_DELAY)
                    continue

                # The throttle page (200 + error page) was backed off and retried here; it is a refusal now, and the
                # session has already stopped on it (the refusal stop; _GuardedSession).
                data = resp.json()

                # Check for Aura framework errors
                if "exceptionEvent" in data:
                    error_msg = data.get("exceptionEvent", {}).get("descriptor", "unknown error")
                    # Framework update — refetch fwuid
                    if "clientOutOfSync" in str(data):
                        logger.warning("Framework out of sync, refetching fwuid...")
                        self.fwuid = None
                        self.fetch_fwuid()
                        continue
                    raise BadResponseError(f"Aura exception: {error_msg}")

                actions = data.get("actions", [])
                if not actions:
                    raise BadResponseError("No actions in response")

                action_resp = actions[0]
                state = action_resp.get("state")
                if state == "ERROR":
                    errors = action_resp.get("error", [])
                    error_msg = errors[0].get("message", "unknown") if errors else "unknown"
                    raise BadResponseError(f"Action error: {error_msg}")

                if state != "SUCCESS":
                    raise BadResponseError(f"Unexpected action state: {state}")

                return action_resp.get("returnValue", {})

            except (requests.RequestException, json.JSONDecodeError) as e:
                logger.warning(f"Request failed (attempt {attempt + 1}/{MAX_RETRIES}): {e}")
                if attempt < MAX_RETRIES - 1:
                    time.sleep(RETRY_DELAY)
                else:
                    raise BadResponseError(f"All {MAX_RETRIES} attempts failed: {e}") from e

        raise BadResponseError("Exhausted all retry attempts")

    def search(self, action_name: str, search_criteria: dict, get_count: bool = True) -> dict:
        """
        Perform a search with the given criteria.

        Returns dict with 'totalCount' and 'results' keys.
        """
        params = {
            "searchCriteria": search_criteria,
            "getCount": get_count,
        }
        return self.call_action(action_name, params)

    def fetch_all_pages(self, action_name: str, base_criteria: dict) -> tuple[int, list[dict]]:
        """
        Fetch all pages for a given search query.

        Returns (total_count, all_results).
        Raises TooManyResultsError if totalCount > MAX_RESULTS.
        """
        all_results = []
        total_count = 0

        for page_index in range(MAX_PAGES + 1):
            criteria = {**base_criteria, "index": page_index, "numberOfRows": ROWS_PER_PAGE}
            get_count = (page_index == 0)

            result = self.search(action_name, criteria, get_count=get_count)

            if page_index == 0:
                total_count = result.get("totalCount", 0)
                if total_count > MAX_RESULTS:
                    raise TooManyResultsError(
                        base_criteria.get("customerName", ""),
                        total_count,
                    )

            page_results = result.get("results") or []
            if not page_results:
                break

            all_results.extend(page_results)
            logger.debug(f"  Page {page_index}: {len(page_results)} results (total so far: {len(all_results)})")

            if len(page_results) < ROWS_PER_PAGE:
                break

        return total_count, all_results

    def fetch_by_prefix(
        self,
        action_name: str,
        base_criteria: dict,
        prefix: str = "",
        search_field: str = "customerName",
        max_depth: int = 4,
    ) -> list[dict]:
        """
        Recursively fetch results using character-based subdivision.

        Starts with the given prefix. If a query returns >2,100 results,
        subdivides into longer prefixes (e.g., "a" → "aa", "ab", ...).
        """
        criteria = {**base_criteria, search_field: prefix}

        try:
            total_count, results = self.fetch_all_pages(action_name, criteria)
            logger.info(f"Prefix '{prefix}': {total_count} total, {len(results)} fetched")
            return results

        except TooManyResultsError as e:
            if len(prefix) >= max_depth:
                logger.error(f"Prefix '{prefix}' still has {e.total_count} results at max depth {max_depth}")
                # Fetch what we can
                criteria = {**base_criteria, search_field: prefix}
                _, results = self.fetch_all_pages.__wrapped__(self, action_name, criteria) if hasattr(self.fetch_all_pages, '__wrapped__') else (0, [])
                return results

            logger.info(f"Prefix '{prefix}' has {e.total_count} results, subdividing...")
            all_results = []
            for char in SEARCH_CHARS:
                sub_prefix = prefix + char
                sub_results = self.fetch_by_prefix(
                    action_name, base_criteria, sub_prefix, search_field, max_depth
                )
                all_results.extend(sub_results)

            return all_results

    def fetch_all_letters(
        self,
        action_name: str,
        base_criteria: Optional[dict] = None,
        search_field: str = "customerName",
    ) -> list[dict]:
        """
        Fetch all results by iterating through single-character prefixes.

        This is the main entry point for full extraction of a category.
        """
        if base_criteria is None:
            base_criteria = {}

        all_results = []
        for char in SEARCH_CHARS:
            logger.info(f"Searching prefix '{char}'...")
            results = self.fetch_by_prefix(action_name, base_criteria, char, search_field)
            all_results.extend(results)
            logger.info(f"  Got {len(results)} results for '{char}' (total: {len(all_results)})")

        # Also try empty prefix for records that might not match any letter
        try:
            criteria = {**base_criteria, search_field: ""}
            total_count, empty_results = self.fetch_all_pages(action_name, criteria)
            if empty_results:
                logger.info(f"Empty prefix returned {len(empty_results)} results")
                all_results.extend(empty_results)
        except TooManyResultsError:
            pass  # Expected — empty prefix matches everything

        return all_results


def deduplicate(results: list[dict], key_fields: Optional[list[str]] = None) -> list[dict]:
    """
    Remove duplicate records based on key fields.

    If no key_fields specified, uses all fields for comparison.
    """
    if not results:
        return []

    seen = set()
    unique = []

    for record in results:
        if key_fields:
            key = tuple(record.get(f) for f in key_fields)
        else:
            key = tuple(sorted(record.items()))

        if key not in seen:
            seen.add(key)
            unique.append(record)

    removed = len(results) - len(unique)
    if removed:
        logger.info(f"Deduplicated: {len(results)} → {len(unique)} ({removed} duplicates removed)")

    return unique


def hash_id_from_url(url: str) -> str:
    """Generate a truncated SHA-1 hash from a URL's record ID."""
    # Extract the ID parameter from the URL
    match = re.search(r'[?&]id=([^&]+)', url) or re.search(r'/([a-zA-Z0-9]{15,18})(?:\?|$)', url)
    if match:
        record_id = match.group(1)
    else:
        record_id = url

    return hashlib.sha1(record_id.encode()).hexdigest()[:12]


def add_hash_ids(results: list[dict], url_field: str = "reportUrl") -> list[dict]:
    """Add hash_id field to each result based on a URL field."""
    for record in results:
        url = record.get(url_field, "")
        if url:
            record["hash_id"] = hash_id_from_url(url)
        else:
            # Fallback: hash from all fields
            record["hash_id"] = hashlib.sha1(
                json.dumps(record, sort_keys=True).encode()
            ).hexdigest()[:12]
    return results


class StateTracker:
    """Tracks extraction progress for resume capability."""

    def __init__(self, state_file: Path):
        self.state_file = state_file
        self.state = self._load()

    def _load(self) -> dict:
        if self.state_file.exists():
            with open(self.state_file) as f:
                return json.load(f)
        return {"completed": {}, "counts": {}}

    def save(self):
        self.state_file.parent.mkdir(parents=True, exist_ok=True)
        with open(self.state_file, "w") as f:
            json.dump(self.state, f, indent=2)

    def is_completed(self, category: str, prefix: str = "__all__") -> bool:
        return prefix in self.state.get("completed", {}).get(category, [])

    def mark_completed(self, category: str, prefix: str = "__all__", count: int = 0):
        if category not in self.state["completed"]:
            self.state["completed"][category] = []
        if prefix not in self.state["completed"][category]:
            self.state["completed"][category].append(prefix)
        if count:
            if category not in self.state["counts"]:
                self.state["counts"][category] = {}
            self.state["counts"][category][prefix] = count
        self.save()

    def get_count(self, category: str) -> int:
        return sum(self.state.get("counts", {}).get(category, {}).values())
