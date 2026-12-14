#!/usr/bin/env python3
"""
Phase 16: Backfill stub dockets by fetching each one by ID from the Regulations.gov API.

The database has ~72K stub dockets (id + agency_id only) that were backfilled from
documents/comments referencing dockets not yet downloaded. This script fetches the
full docket record for each stub.

Raw JSON saved to: regulations_gov/dockets_backfill/{docket_id}.json
State tracked in:  logs/docket_backfill_state.json (resumable)

Usage:
  python3 scripts/16_backfill_dockets.py                    # all stubs
  python3 scripts/16_backfill_dockets.py --agency EPA       # EPA stubs only
  python3 scripts/16_backfill_dockets.py --agency FDA       # FDA stubs only
  python3 scripts/16_backfill_dockets.py --api-key-2        # use second API key
  python3 scripts/16_backfill_dockets.py --limit 1000       # stop after N
  python3 scripts/16_backfill_dockets.py --run-id 2026-12   # the monthly's id: temporary failures go fetch-pending

Fetch-pending (decision 175: the operator's ruling, decisions_log §1024; the drafter's reading in relay datadawn
orange #22 item 1): run with --run-id (monthly_update.sh passes the monthly's YYYY-MM to both its 16 calls), a fetch
that fails for a temporary reason (a timeout, a dropped connection, a server error or a 429 after retries, or an
unreadable body) is recorded in the state file's "pending" map, {docket: {reason, first_failed_in}}, besides "errors"
as before. 05 leaves a pending docket unmarked and copies the map into build_metadata, and its real-source check lets
the build go ahead with it. A 400/404, a 403 and anything 16 cannot classify are never pending. An entry holds until a
monthly with a LATER id tries the docket again (every such entry is tried first in the stub mode, outside --limit): if
that try fails for any reason the entry goes (to "pending_expired") and the build refuses the docket until a fetch
succeeds. Both calls in one monthly share the id, so the second is not that retry. A success or a 400/404/403/
unclassified answer removes an entry in any run; without --run-id nothing else changes.
"""

import argparse
import json
import logging
import re
import signal
import sqlite3
import sys
import time
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from urllib3.exceptions import ConnectTimeoutError, ReadTimeoutError

USER_AGENT = "Mozilla/5.0 (compatible; DataDawn/1.0; +https://datadawn.org)"  # §419 A1's string; copied, no shared module holds it (relay datadawn blue #33)

# === Configuration ===
API_BASE = "https://api.regulations.gov/v4"
PROJECT_DIR = Path(__file__).resolve().parent.parent
CONFIG_FILE = PROJECT_DIR / "scripts" / "config.json"
DB_PATH = PROJECT_DIR / "openregs.db"
DATA_DIR = PROJECT_DIR / "regulations_gov" / "dockets_backfill"
LOG_DIR = PROJECT_DIR / "logs"
STATE_FILE = LOG_DIR / "docket_backfill_state.json"

MIN_INTERVAL = 3.6  # seconds between requests (~1,000/hr)

# Decision 175 (decisions_log §1024): the temporary kinds, and the monthly's id
PENDING_REASONS = ("timeout", "connection", "server_error", "rate_limited", "unreadable_body")
RUN_ID_RE = re.compile(r"[0-9]{4}-(0[1-9]|1[0-2])\Z")

with open(CONFIG_FILE) as f:
    _cfg = json.load(f)

# === Logging ===
LOG_DIR.mkdir(parents=True, exist_ok=True)
log = logging.getLogger("docket_backfill")
log.setLevel(logging.INFO)
_fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s")
_fh = logging.FileHandler(LOG_DIR / "docket_backfill.log")
_fh.setFormatter(_fmt)
_sh = logging.StreamHandler(sys.stdout)
_sh.setFormatter(_fmt)
log.addHandler(_fh)
log.addHandler(_sh)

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


# === HTTP Session ===
def create_session(api_key):
    s = requests.Session()
    s.headers["X-Api-Key"] = api_key
    s.headers["User-Agent"] = USER_AGENT
    retry = Retry(
        total=3,
        backoff_factor=5,
        status_forcelist=[500, 502, 503, 504],
        allowed_methods=["GET"],
    )
    s.mount("https://", HTTPAdapter(max_retries=retry))
    return s


# === State ===
def load_state():
    if STATE_FILE.exists():
        state = json.loads(STATE_FILE.read_text())
    else:
        state = {"completed": [], "errors": [], "total_fetched": 0, "started_at": None}
    # Decision 175: only 16 writes these maps, so one of the wrong shape is a damaged file: stop before any fetch.
    for key in ("pending", "pending_expired"):
        v = state.setdefault(key, {})
        if not isinstance(v, dict):
            raise SystemExit(f"{STATE_FILE}: '{key}' is a {type(v).__name__}, not a map; fix the file by hand")
    bad = [d for d, e in state["pending"].items()
           if not (isinstance(e, dict) and set(e) == {"reason", "first_failed_in"} and e["reason"] in PENDING_REASONS
                   and isinstance(e["first_failed_in"], str) and RUN_ID_RE.match(e["first_failed_in"]))]
    if bad:
        raise SystemExit(f"{STATE_FILE}: {len(bad)} 'pending' entr(ies) of the wrong shape, e.g. {bad[:3]}; "
                         f"fix the file by hand")
    return state


def save_state(state):
    tmp = STATE_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, indent=2))
    tmp.rename(STATE_FILE)


# === Decision 175: fetch-pending ===
def classify_failure(exc):
    """The temporary kind of a failed fetch, or None. Temporary (relay datadawn orange #22 item 1 b, the drafter's
    reading of decision 175): a failure that says nothing about whether the docket exists and may clear on retry: a
    timeout, a dropped connection, a server error or a 429 after retries, or an unreadable body. Everything else is
    None and refuses as before: a 400/404 never reaches here (fetch_docket returns None), a 403 is fetch_docket's
    RuntimeError, and any other status, an SSL or proxy failure, or anything else (a blob that cannot be written) is
    None."""
    rx = requests.exceptions
    why = getattr(exc.args[0], "reason", None) if getattr(exc, "args", None) else None
    if isinstance(exc, (rx.SSLError, rx.ProxyError)):
        return None
    if isinstance(exc, rx.Timeout):
        return "timeout"
    if isinstance(exc, rx.RetryError):          # urllib3 gave up on a status_forcelist code (500/502/503/504). A 429
        return "server_error"                   # with Retry-After is retried while total lasts, then RETURNED, so it
                                                # reaches raise_for_status as an HTTPError below (unit -192, mutant m09)
    if isinstance(exc, rx.ConnectionError):     # a read timeout after urllib3's retries arrives as this
        return "timeout" if isinstance(why, (ReadTimeoutError, ConnectTimeoutError)) else "connection"
    if isinstance(exc, rx.HTTPError):
        code = getattr(exc.response, "status_code", None)
        if code == 429:
            return "rate_limited"
        return "server_error" if isinstance(code, int) and 500 <= code <= 599 else None
    if isinstance(exc, (rx.JSONDecodeError, rx.ChunkedEncodingError, rx.ContentDecodingError)):
        return "unreadable_body"
    return None


def settle_pending(state, docket_id, run_id, reason, ok=False):
    """Record one fetch's outcome in the state's pending map (decision 175). reason: classify_failure's kind for a
    temporary failure; None for a success (ok=True), a 400/404, a 403 or a failure 16 cannot classify.
    - None: the docket's entry, if any, goes; a success also clears its expiry record.
    - Temporary, no run id: nothing recorded or removed, as before decision 175.
    - Temporary, under a run id: no entry -> one is made (reason, first_failed_in = the id), unless its entry already
      expired (it stays refused until a fetch succeeds); an entry made under the same id stays (both 16 calls in one
      monthly share the id); an entry made under an EARLIER id goes, recorded in pending_expired (the later monthly's
      try failed, so the build refuses the docket); an entry made under a later id stays (an earlier id is not a later
      monthly).
    Returns a note for the log, or ''."""
    pend, gone = state["pending"], state["pending_expired"]
    entry = pend.get(docket_id)
    if reason is None:
        if ok:
            gone.pop(docket_id, None)
        if entry is None:
            return ""
        del pend[docket_id]
        return f"no longer fetch-pending (since {entry['first_failed_in']})"
    if not run_id:
        return ""
    if entry is None:
        if docket_id in gone:
            return (f"not fetch-pending: its entry expired under {gone[docket_id].get('expired_in')}, so it refuses until "
                    f"a fetch succeeds")
        pend[docket_id] = {"reason": reason, "first_failed_in": run_id}
        return f"fetch-pending ({reason}) under {run_id}"
    first = entry["first_failed_in"]
    if first < run_id:
        del pend[docket_id]
        gone[docket_id] = {"reason": reason, "first_failed_in": first, "expired_in": run_id}
        return (f"fetch-pending since {first} and failed again ({reason}) under {run_id}: no longer pending, so the "
                f"build refuses it")
    if first == run_id:
        return f"still fetch-pending since {first} ({reason}; the same monthly's id)"
    return f"still fetch-pending since {first} ({reason}; this run's id {run_id} is earlier, not a later monthly)"


# === Main ===
def get_stub_dockets(agency=None):
    """Get docket IDs that are stubs (no title) from the database."""
    if not DB_PATH.exists():
        log.error(f"Database not found: {DB_PATH}")
        return []

    db = sqlite3.connect(str(DB_PATH))
    query = "SELECT id, agency_id FROM dockets WHERE title IS NULL OR title = ''"
    if agency:
        query += f" AND agency_id = '{agency}'"
    query += " ORDER BY agency_id, id"
    rows = db.execute(query).fetchall()
    db.close()
    return rows


def fetch_docket(session, rate, docket_id):
    """Fetch a single docket by ID."""
    rate.wait()
    url = f"{API_BASE}/dockets/{docket_id}"
    resp = session.get(url, timeout=120)

    if resp.status_code == 429:
        retry_after = int(resp.headers.get("Retry-After", 60))
        log.warning(f"Rate limited (429). Sleeping {retry_after}s...")
        time.sleep(retry_after)
        rate.wait()
        resp = session.get(url, timeout=120)

    if resp.status_code in (400, 404):
        # 404 = doesn't exist; 400 = malformed/invalid docket id (e.g. "-DRAFT" stubs that
        # are really document ids). Treat both as "gone": caller marks completed (so they
        # are not retried every run) and they don't count toward the consecutive-error halt.
        return None

    if resp.status_code == 403:
        log.error(f"403 Forbidden — check API key. Response: {resp.text[:500]}")
        raise RuntimeError("API key rejected (403)")

    resp.raise_for_status()
    return resp.json()


def main():
    # Corpus write-lock seam gate (completeness spec §0.12, wave 1): delegated
    # under monthly_update.sh's lock via CORPUS_LOCK_TOKEN_OPENREGS; standalone
    # runs acquire (auto-release at exit); any other holder = hard stop.
    import sys
    sys.path.insert(0, "/mnt/data/datadawn/tools")
    from corpus_lock import gate as _corpus_gate
    _corpus_gate("openregs", intent="16_backfill_dockets.py (docket backfill)")

    parser = argparse.ArgumentParser(
        description="Backfill stub dockets by fetching each by ID from Regulations.gov."
    )
    parser.add_argument("--agency", help="Only backfill this agency (e.g., EPA, FDA)")
    parser.add_argument("--api-key-2", action="store_true", help="Use second API key")
    parser.add_argument("--limit", type=int, default=0, help="Stop after N dockets")
    parser.add_argument("--shard", help="Process only shard I of M (e.g. '1/2') for a disjoint parallel two-key run")
    parser.add_argument("--ids-file", help="Fetch EXACTLY the docket ids listed in this file (one per line, # comments ok), "
                        "ignoring the DB stub query AND the resume state (an explicit list is a request to fetch, not to resume). "
                        "Added 2026-09-25 for the 239 merged-build stubs (decisions_log §167 punch-list item 1), which exist only "
                        "in a merged build and so are invisible to the openregs.db stub query.")
    parser.add_argument("--run-id", help="The monthly's id, YYYY-MM (monthly_update.sh passes it to both its 16 calls). With "
                        "it, a fetch that fails for a temporary reason is recorded as fetch-pending in the state file and the "
                        "build goes ahead with it; a later monthly's failed try refuses it (decision 175, decisions_log "
                        "§1024). Without it nothing is recorded pending, as before.")
    args = parser.parse_args()
    if args.run_id is not None and not RUN_ID_RE.match(args.run_id):
        parser.error(f"--run-id must be the monthly's YYYY-MM, got {args.run_id!r}")
    if args.run_id and args.shard:
        parser.error("--run-id records fetch-pending in the canonical state file, which --shard does not use")

    api_key = _cfg["regulations_gov_api_key_2"] if args.api_key_2 else _cfg["regulations_gov_api_key"]

    # State file: canonical by default, so a single resumable run (on ANY key) picks
    # up the accumulated completions. Forked ONLY per --shard, so a parallel split
    # uses disjoint, non-clobbering state files. (Forking by KEY was a bug: an
    # --api-key-2 resume started from an empty state and re-queued all 141,667.)
    global STATE_FILE
    shard_i = shard_m = None
    if args.shard:
        shard_i, shard_m = (int(x) for x in args.shard.split("/"))
        STATE_FILE = LOG_DIR / f"docket_backfill_state_shard{shard_i}of{shard_m}.json"

    # Get stub docket list
    if args.ids_file:
        with open(args.ids_file) as fh:
            _ids = sorted({ln.strip() for ln in fh if ln.strip() and not ln.startswith("#")})
        stubs = [(did, did.split("-")[0]) for did in _ids]
        log.info(f"--ids-file {args.ids_file}: {len(stubs):,} explicit ids (DB stub query and resume state bypassed)")
    else:
        stubs = get_stub_dockets(args.agency)
    # Disjoint, stable index-based shard on the deterministically-sorted stub list
    if shard_m:
        stubs = [s for idx, s in enumerate(stubs) if idx % shard_m == (shard_i - 1)]
    log.info(f"Found {len(stubs):,} stub dockets"
             + (f" for {args.agency}" if args.agency else "")
             + (f" [shard {args.shard}]" if args.shard else ""))

    # Load state for resume (before the empty-list return: decision 175's carry may have dockets to try)
    state = load_state()
    carry = []
    if args.run_id and not args.ids_file:
        carry = sorted(d for d, e in state["pending"].items() if e["first_failed_in"] < args.run_id)

    if not stubs and not carry:
        log.info("No stub dockets to backfill!")
        return

    if not state["started_at"]:
        state["started_at"] = time.strftime("%Y-%m-%d %H:%M:%S")

    completed_set = set(state["completed"]) if not args.ids_file else set()
    pending = [(did, aid) for did, aid in stubs if did not in completed_set]
    log.info(f"Already completed: {len(completed_set):,}, pending: {len(pending):,}")

    if args.limit:
        pending = pending[:args.limit]
        log.info(f"Limited to {args.limit} dockets")

    # Decision 175, the carry: under a run id, every entry made under an EARLIER id is tried first (stub mode only),
    # outside --limit and whatever the stub query or the completed list say, so the later monthly's try happens.
    if carry:
        cset = set(carry)
        pending = [(d, d.split("-")[0]) for d in carry] + [p for p in pending if p[0] not in cset]
        log.info(f"Fetch-pending from an earlier monthly, tried first: {len(carry)} ({', '.join(carry[:20])})")

    if not pending:
        log.info("All stubs already backfilled!")
        return

    # Setup
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    rate = RateLimiter(MIN_INTERVAL)
    session = create_session(api_key)
    errors = 0
    consec_errors = 0
    fetched = 0
    start_time = time.time()

    log.info(f"Starting backfill: {len(pending):,} dockets at ~{int(3600/MIN_INTERVAL)}/hr")
    log.info(f"Estimated time: {len(pending) * MIN_INTERVAL / 3600:.1f} hours")

    for i, (docket_id, agency_id) in enumerate(pending):
        if _shutdown:
            break

        try:
            data = fetch_docket(session, rate, docket_id)

            if data is None:
                # 404 — docket doesn't exist
                state["errors"].append(docket_id)
                errors += 1
                note = settle_pending(state, docket_id, args.run_id, None)
            else:
                # Save the raw JSON
                outfile = DATA_DIR / f"{docket_id}.json"
                outfile.write_text(json.dumps(data, indent=2))
                fetched += 1
                note = settle_pending(state, docket_id, args.run_id, None, ok=True)

            state["completed"].append(docket_id)
            state["total_fetched"] = fetched
            consec_errors = 0  # reset on any completed iteration (fetch or benign 404)
            if note:
                log.info(f"{docket_id}: {note}")

        except Exception as e:
            errors += 1
            consec_errors += 1  # halt only on CONSECUTIVE hard failures, not benign 404s
            state["errors"].append(docket_id)
            note = settle_pending(state, docket_id, args.run_id, classify_failure(e))
            log.warning(f"Error for {docket_id}: {e}" + (f" [{note}]" if note else ""))
            if consec_errors > 50:
                log.error(f"Too many consecutive errors ({consec_errors}), stopping")
                break

        # Progress every 200
        if (i + 1) % 200 == 0:
            elapsed = time.time() - start_time
            rate_hr = (i + 1) / (elapsed / 3600) if elapsed > 0 else 0
            remaining = (len(pending) - i - 1) / rate_hr if rate_hr > 0 else 0
            log.info(
                f"  {i+1:,}/{len(pending):,} processed | "
                f"{fetched:,} fetched, {errors} errors | "
                f"{rate_hr:.0f}/hr | ~{remaining:.1f}hr remaining"
            )
            save_state(state)

    # Final save
    save_state(state)

    elapsed = time.time() - start_time
    status = "Interrupted" if _shutdown else "Complete"
    log.info(f"\nDocket backfill: {status}")
    log.info(f"  Fetched: {fetched:,}")
    log.info(f"  Errors/404s: {errors}")
    held = sorted(state["pending"].items())
    shown = ", ".join(d + " since " + e["first_failed_in"] for d, e in held[:20])
    log.info(f"  Fetch-pending: {len(held)}" + (f" ({shown})" if held else "")
             + (f" [run id {args.run_id}]" if args.run_id else " [no run id: nothing recorded pending]"))
    log.info(f"  API calls: {rate.count}")
    log.info(f"  Duration: {elapsed/3600:.1f} hours")


if __name__ == "__main__":
    main()
