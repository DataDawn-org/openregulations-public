#!/usr/bin/env python3
"""
50_generate_dumps.py — Generate weekly gzipped SQLite snapshots of the 6
Datasette-served databases and upload to Cloudflare R2 at dumps.datadawn.org.

Spec:   bestpractices/bulk_dumps_phase1_spec.md
Origin: bestpractices/decisions_log.md §74 (close §58 + bulk dumps as
        leverage extension, 2026-05-24)

Runs ON THE VPS (not the workstation). Sources from /opt/openregs/ and
/opt/datasette/ — the deployed Datasette serving roots that already passed
the PII redaction in 05_build_database.py. Invoked from weekly_update.sh
via ssh after deploy + smoke-test pass; smoke pass is the gating signal
per spec.

Uses boto3 (not rclone) for R2 operations: the VPS's apt-installed
rclone 1.60.1-DEV silently 403s on R2 writes (auth header mismatch).
boto3 hits the same R2 S3 endpoint cleanly. Credentials come from the
[r2-dumps] section of ~/.config/rclone/rclone.conf to avoid duplicating
secret storage.

Pipeline:
  1. Pre-flight PII guards: allowlist match + source under deployed root
  2. Per-file: pigz --best → sha256 → upload to _pending_{week_id}/ → delete
     local. Caps peak local disk at one compressed artifact (~15 GB) instead
     of ~30 GB cumulative — mitigation for the 2026-05-23 disk-full class.
  3. Build manifest.json, upload to _pending_{week_id}/.
  3b. If this ISO week was already published, keep that set first at its own dated
     address, weekly/{week_id}_{its manifest_generated_at}/, verified, and keep its
     history line (the maintainer's decision 66, decisions_log §964). Fails closed.
  4. Atomic dated-archive promotion: list+copy+delete each object under
     _pending_{week_id}/ to {week_id}/. R2 metadata ops, fast. Failure
     semantics: mid-run crash leaves _pending_* operator-visible (24h R2
     lifecycle cleans it), consumers never see a half-populated dated archive.
  5. Update current-pointer manifest: copy {week_id}/manifest.json to root.
  6. Upload dumps.datadawn.org/robots.txt (idempotent each run).

Log markers (for weekly_update.sh grep):
  DUMPS_OK       — successful run
  DUMPS_FAILED   — any fatal error (PII guard, compression, upload)
"""

import argparse
import re
import configparser
import datetime
import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

try:
    import boto3
    from botocore.exceptions import ClientError
except ImportError:
    print("[FATAL] boto3 not installed (apt-get install python3-boto3 or pip install boto3)",
          flush=True)
    print("DUMPS_FAILED", flush=True)
    sys.exit(1)

# ─── #288 lobbying egress strip (2026-07-04) ────────────────────────────────
# WITHHOLD the entity-attribution layer from the lobbying bulk dump until the
# client-resolution matcher clears its precision bar (C2 measured 95.3% → <97%
# STOP band). Doctrine: sever the assertion, keep the filing fact; NULL not drop.
# Belt-and-suspenders with deploy.sh's egress strip (which already NULLs the
# SERVED copy this reads) — guarantees the dump can't carry the columns even if a
# lobbying.db reaches /opt un-stripped. Columns enumerated 2026-07-04 (class-
# closed): client_entity_id + client_match_method + client_match_confidence
# (road-2, C2-measured) + client_government_unit_id (2nd resolved-entity FK →
# government_units, method government_unit_name_state, unmeasured).
LOBBYING_EGRESS_NULL_COLS = (
    "client_entity_id", "client_match_method",
    "client_match_confidence", "client_government_unit_id",
)


def strip_lobbying_egress(source_path):
    """Return a stripped standalone copy of the lobbying DB with the entity-
    attribution columns NULLed (source untouched). VACUUM INTO builds a compact,
    consistent copy on the source filesystem (/opt has ample space). Fail-closed:
    die() if any attribution value survives or the copy fails quick_check.

    NO BLANKED VALUE MAY BE READABLE ANYWHERE IN THE PUBLISHED FILE (relay datadawn
    orange #9; the datadawn-deepdata chat's note #78). A plain UPDATE frees the old
    cells, and whether their bytes stay readable in free space depends on SQLite's
    compile-time secure_delete default (1 on this server's 3.45.1 build, 0 in a stock
    build). So the NULLing runs on an intermediate copy with secure_delete ON, and the
    published copy is then REBUILT from it by a second VACUUM INTO, which writes only
    live (already NULL) content: nothing blanked can survive in its free pages or page
    gaps whatever the build. The intermediate is removed. Test:
    selftest_dump_blank_residue.py (green 2d52da6b's planted-value probe)."""
    tmp = source_path.with_name("lobbying_egress_dump_tmp.db")
    blank = source_path.with_name("lobbying_egress_dump_blank.db")
    for base in (tmp, blank):
        for p in (base, Path(str(base) + "-wal"), Path(str(base) + "-shm"), Path(str(base) + "-journal")):
            if p.exists():
                p.unlink()
    src = sqlite3.connect(f"file:{source_path}?mode=ro", uri=True)
    try:
        src.execute(f"VACUUM INTO '{blank}'")
    finally:
        src.close()
    con = sqlite3.connect(blank)
    try:
        con.execute("PRAGMA secure_delete=ON")
        con.execute("UPDATE lobbying_filings_raw SET "
                    + ", ".join(f"{c}=NULL" for c in LOBBYING_EGRESS_NULL_COLS))
        con.commit()
        con.execute(f"VACUUM INTO '{tmp}'")      # the rebuild: only live content reaches the published copy
    finally:
        con.close()
    for p in (blank, Path(str(blank) + "-wal"), Path(str(blank) + "-shm"), Path(str(blank) + "-journal")):
        if p.exists():
            p.unlink()
    con = sqlite3.connect(tmp)
    try:
        left = con.execute(
            "SELECT " + "+".join(f"COUNT({c})" for c in LOBBYING_EGRESS_NULL_COLS)
            + " FROM lobbying_filings_raw").fetchone()[0]
        if left != 0:
            die(f"#288 lobbying dump strip FAILED — {left} attribution values remain")
        qc = con.execute("PRAGMA quick_check").fetchone()[0]
        if qc != "ok":
            die(f"#288 lobbying dump strip quick_check failed: {qc}")
    finally:
        con.close()
    log(f"  #288 lobbying dump strip OK (0 attribution values remain, quick_check ok)")
    return tmp

# ── WH visitor-name survivor check BEGIN (R12(a) decisions_log §396, R13 §400, R14 §403, R15 §409; relay datadawn red #13) ──
# Delete with 05's strip, on the condition its header gives (R13(b), §607). Belt-and-suspenders with deploy.sh's
# identical check: the openregs.db dump must carry no White House visitor name, fingerprint (R14, §403), visitor link,
# confidence value, name flag, visitee link (R15, §409) or visitor-name index term, even if a build reaches /opt
# un-stripped. Read-only, immutable. Byte-identical to
# the function in deploy/deploy.sh; tested against its LITERAL text by
# openregs/scripts/test_wh_survivor_check.py.
def wh_visitor_survivors(db_path):
    """R13, R14 and R15 (decisions_log §400, §403, §409) STOPGAP survivor check, read-only. Returns the reasons to
    refuse; an empty list means no White House visitor name, fingerprint, visitor link, confidence value, name flag or
    visitee link survives, and wh_visits_fts holds no visitor-name term. Opened immutable, so not even the -shm file
    is touched."""
    import sqlite3
    cols = ("visitor_name_full", "visitor_public_actor_id", "visitor_match_confidence",
            "visitor_is_lda_lobbyist", "visitor_is_plum_book", "visitee_public_actor_id")
    fingerprint = "visitor_name_hash"
    con = sqlite3.connect(f"file:{db_path}?immutable=1", uri=True)
    try:
        have = {r[1] for r in con.execute("PRAGMA table_info(wh_visits)")}
        missing = [c for c in cols + (fingerprint,) if c not in have]
        if missing:
            return [f"cannot verify: wh_visits lacks {missing}"]
        reasons = []
        n = con.execute("SELECT COUNT(*) FROM wh_visits WHERE " + " OR ".join(c + " IS NOT NULL" for c in cols)
                        + f" OR {fingerprint} IS NOT ''").fetchone()[0]
        if n:
            reasons.append(f"{n} wh_visits rows still carry a visitor name, fingerprint, link, confidence value, name flag or visitee link")
        con.execute("CREATE VIRTUAL TABLE temp.wh_fts_vocab USING fts5vocab(main, wh_visits_fts, 'col')")
        terms = con.execute("SELECT COUNT(*) FROM temp.wh_fts_vocab WHERE col = 'visitor_name_full'").fetchone()[0]
        if terms:
            reasons.append(f"{terms} visitor-name terms remain in wh_visits_fts")
        return reasons
    except sqlite3.Error as e:
        return [f"cannot verify: {type(e).__name__}: {e}"]
    finally:
        con.close()
# ── WH visitor-name survivor check END ──

# ─── Allowlist (PII guard #1) ───────────────────────────────────────────────
#
# Exact-string match. Any filename outside this set is a hard error. Tracks
# vps-config/systemd/openregs.service + datasette.service ExecStart args,
# verified 2026-05-24. Re-verify before any change. Future Datasette DB
# additions must be added here explicitly — silent omission is the intended
# failure mode for unknown files.
#
# ⚠ IF YOU ARE ADDING A NAME HERE, YOU ARE PERFORMING THE PII REVIEW.
# THE ALLOWLIST *IS* THE REVIEW — nothing downstream inspects a single row.
# Publishing a DB to R2 takes exactly three human decisions and none of them
# reads content: (1) deploy it to a served root, (2) add its filename here,
# (3) ship. Guard #2 only checks that the source resolves under /opt/openregs
# or /opt/datasette, i.e. it enforces "is this ALREADY SERVED PUBLICLY?" — the
# real boundary — not "is this publishable in bulk?". Those differ: a value
# queryable one row at a time is a different exposure from the same value
# downloadable whole, which is why lobbying needs strip_lobbying_egress()
# above and why that strip is EGRESS-specific rather than a serve-layer rule.
#
# So before adding a name, answer these yourself — no code will:
#   * Does it carry any of the standing PII carve-outs (bestpractices/
#     pii_standard.md)? WH-visitor identities, congressional staff names, and
#     the 990 private analysis tables are all enforced UPSTREAM — by build-time
#     redaction, by table design, and (for 990) by FILENAME alone. Note the
#     990 entry below: `990data_public.db` NOT `990data.db`. That is a naming
#     guard, and a same-prefix-different-suffix slip defeats it silently.
#   * Is anything in it acceptable to serve but NOT to bulk-export? If yes it
#     needs an egress strip like lobbying's, not just an allowlist entry.
# Recorded 2026-08-11 (#476 routing question) because the previous version of
# this comment established that additions must be EXPLICIT without saying that
# the person being explicit is the last line of defence.
CANONICAL_DEPLOYED_DUMPS = frozenset({
    "openregs.db",
    "990data_public.db",  # NOT 990data.db. The unsanitized 990data.db holds
                          # target_orgs, funder_bench, op_retreat_*, and
                          # other private analysis tables that must NEVER
                          # be published. Datasette serves only
                          # 990data_public.db. Same-prefix-different-suffix
                          # is a known footgun.
    "aphis.db",
    "lobbying.db",
    "fara.db",
    "open_comments.db",
})

# ─── Allowed source roots (PII guard #2) ───────────────────────────────────
#
# Source path must resolve under one of these. Tracks systemd ExecStart
# args. Any path resolving to a staging directory (`staging/`), acquisition
# output, or anywhere else is rejected. Hard error.
ALLOWED_SOURCE_ROOTS = (
    "/opt/openregs/",
    "/opt/datasette/",
)

# Phase 1: every artifact at schema_version 1. S-C1 (2026-05-22 lobbying
# schema redesign) backfilled retroactively in the Phase 2 public changelog.
DEFAULT_SCHEMA_VERSION = 1
# TODO(phase-2): emit schema_version_note alongside any schema_version > 1
# at the manifest-entry construction site below.

# ── Per-artifact grain notes (queue #653, maintainer-authorised 2026-08-26) ──────
#
# WHY THIS EXISTS. A dump is a bare SQLite file: no metadata.json, no column
# descriptions, no release notes. Every warning we publish about a column lives
# on a surface a dump consumer never touches. This is the ONLY channel that
# travels with the artifact itself.
#
# SCOPE, deliberately narrow: a note here describes a property of the DATA that
# a consumer cannot discover from the file and would otherwise get wrong. It is
# not a changelog and not a general description field.
#
# EVERY NOTE MUST CARRY ITS OWN SELF-TEST. A consumer who reads the note and
# still cannot determine which state their copy is in has gained nothing --
# they have been told a hazard exists without being told whether it applies to
# them, which is worse than silence because it is unactionable alarm.
ARTIFACT_GRAIN_NOTES = {
    "open_comments.db.gz": (
        "documents.comment_end_date is MID-CORRECTION. Before the "
        "correction it holds the UTC-rolled calendar day AFTER the official 11:59:59 PM "
        "Eastern deadline -- one day LATE on every end-of-day close. After it, it holds the "
        "Eastern calendar date. No field marks which one this copy has. "
        "SELF-TEST: pick any row with both columns set and compare "
        "substr(comment_end_datetime,1,10) to comment_end_date -- EQUAL means the OLD "
        "(one-day-late) grain; comment_end_date one day EARLIER means the corrected grain. "
        "documents.comment_end_datetime is the full UTC instant and is AUTHORITATIVE in "
        "every dump ever published, before and after the correction -- prefer it "
        "unconditionally and convert to America/New_York. Do not subtract a fixed offset: "
        "36% of the corpus is EST-era and that reintroduces the same one-day error."
    ),
    # decisions_log §145 (the maintainer 2026-09-21), its bulk-text sentence replaced by §1165 (the maintainer
    # 2026-12-23): about 1 in 80 bulk texts still holds HTML. The sentence is approved word for word, so
    # don't paraphrase it; the pages and the AI tool carry their own approved words. §129 reasoned that dump readers "see the raw tables and therefore see
    # the distinction without a field": true for PROVENANCE (which table the text came from),
    # FALSE for TREATMENT (that it was decoded), which no schema reveals. A dump is
    # immutable and its readers have no consumer channel, so this must exist BEFORE the first
    # merged dump, not after.
    "openregs.db.gz": (
        "READ THIS FIRST -- which kind of copy is this? Run "
        "SELECT value FROM build_metadata WHERE key='bulk_merge'. "
        "'disabled' means this copy has NO bulk-export text at all: the comment_texts and "
        "comment_bodies tables are ABSENT ENTIRELY, and the only comment text present is API "
        "text in comment_details.comment_text (a small minority of comments). If you got "
        "'disabled', the rest of the bulk paragraph below does not describe your copy. A value "
        "starting 'merged:' means bulk text IS present and everything below applies; the digits "
        "after the colon are the comment row count that merge produced. "
        "ON A 'merged:' COPY, comment text comes from TWO regulations.gov channels and they are "
        "not interchangeable. API text lives in comment_details.comment_text. Bulk-export text "
        "lives in comment_texts.comment_text, reached from a comment id through "
        "comment_bodies.body_sha256. Which table a row's text came from IS its provenance -- "
        "there is no stored source column. For the bulk channel: \"Bulk export text has been "
        "decoded. Some of it still contains HTML; wording is otherwise as published.\" API text is "
        "NOT normalised and still carries the publisher's markup, so the same comment can differ "
        "byte-for-byte between the two channels while saying the same thing. Do not diff one "
        "against the other expecting equality. "
        "TEXT IS WITHHELD -- deliberately, and is not missing data -- for rows marked withdrawn "
        "and for rows marked \"No longer posted on regulations.gov\". Such a row is kept with "
        "its metadata and carries no text in either channel present in this copy. An empty "
        "comment text on one of those rows is the intended state. "
        # Operator classes (the maintainer 2026-09-25). DRAFT wording; the served page (deploy/explore/
        # shared.js OPERATOR_NOTE_DRAFT) is the source of truth and §145 requires this note to
        # reuse its sentences -- change both in one commit.
        "A THIRD KIND OF WITHHELD ROW carries comments.suppression_reason of the form "
        "operator:<class>:<date>: DataDawn, not the source, withheld the text. The served page "
        "says, for class privacy: \"Text withheld by DataDawn on <date> (privacy: personal "
        "information of a private individual beyond what the source redacted). The comment "
        "itself remains on the public docket at regulations.gov. How to request a correction: https://datadawn.org/methodology#independence\"; "
        "for class legal: \"Text withheld by DataDawn on <date> in response to a legal request. "
        "The comment itself remains on the public docket at regulations.gov. How to request a correction: https://datadawn.org/methodology#independence\"; "
        "for class review: \"Text temporarily withheld by DataDawn on <date> while a report "
        "about it is reviewed. The comment itself remains on the public docket at "
        "regulations.gov. How to request a correction: https://datadawn.org/methodology#independence\" "
        "SELF-TEST 2, was withheld-row suppression applied: "
        "SELECT value FROM build_metadata WHERE key='withdrawn_text_suppressed' -- returns a "
        "JSON object (phase, counts, ruling) when it ran and NO ROW AT ALL when it did not. A "
        "copy with no such row predates the suppression and may still carry text on withdrawn "
        "rows. "
        "SELF-TEST 3, which withheld classes exist in this copy and how to select them: "
        "comments.suppression_reason is the marker. It is NULL on a row whose text was not "
        "withheld, 'withdrawn' on the withdrawn class, and 'not_posted' on the \"No longer "
        "posted on regulations.gov\" class. SELECT suppression_reason, COUNT(*) FROM comments "
        "GROUP BY 1 -- gives the whole picture. If your copy's comments table has NO "
        "suppression_reason column it predates this marker: only the withdrawn class exists in "
        "it, and comments.withdrawn = 1 identifies that class. "
        "DO NOT USE comments.withdrawn = 1 AS THE WITHHELD TEST ON A COPY THAT HAS THE MARKER. "
        "The two are not the same set and are not meant to be. comments.withdrawn reports what "
        "the source flags; suppression_reason reports what this copy withheld. A small number of "
        "rows are withheld while carrying withdrawn = 0 -- those are rows where the bulk export's "
        "withdrawal REASON TEXT and its withdrawal BOOLEAN disagree, which we resolve toward "
        "withholding unless a dated per-id check against regulations.gov confirms the comment is "
        "live there. Selecting on withdrawn alone therefore UNDERCOUNTS the withheld set."
        # Owner queue 1180 part 2d (decisions_log §939 (a), the maintainer's decision 91): decision 86's downloads note in its
        # manifest form (2d), approved with BULK_DUMPS.md's (2a) and the dumps changelog's (2c), each its own text.
        " LOBBYING ROWS: every lobbying.db.gz and openregs.db.gz published before 2026-11-21 counts "
        "some lobbying filings' rows more than once (lobbying_activities, lobbying_lobbyists, "
        "lobbying_contributions, and openregs.db's lobbying_bills), so totals and row counts from "
        "those copies are overstated, and their contribution amounts lack cents. SELF-TEST: SELECT "
        "COUNT(*) FROM lobbying_contributions WHERE "
        "filing_uuid='418db336-e7e4-4128-944d-56adaf821f5f' returns 120 on an affected copy and 60 on "
        "a corrected one. Details: BULK_DUMPS.md in "
        "https://github.com/DataDawn-org/openregulations-public"
    ),
    # Owner queue 1180 part 2d (decisions_log §939 (a)): the lobbying dump carries the same note. It stays as long as
    # the affected archives are published; it does not come off with decision 84's warning.
    "lobbying.db.gz": (
        "LOBBYING ROWS: every lobbying.db.gz and openregs.db.gz published before 2026-11-21 counts "
        "some lobbying filings' rows more than once (lobbying_activities, lobbying_lobbyists, "
        "lobbying_contributions, and openregs.db's lobbying_bills), so totals and row counts from "
        "those copies are overstated, and their contribution amounts lack cents. SELF-TEST: SELECT "
        "COUNT(*) FROM lobbying_contributions WHERE "
        "filing_uuid='418db336-e7e4-4128-944d-56adaf821f5f' returns 120 on an affected copy and 60 on "
        "a corrected one. Details: BULK_DUMPS.md in "
        "https://github.com/DataDawn-org/openregulations-public"
    ),
}

# ─── R2 configuration ──────────────────────────────────────────────────────
#
# Bucket bound to dumps.datadawn.org via Cloudflare CNAME.
# Credentials live in ~/.config/rclone/rclone.conf [r2-dumps] section.
R2_BUCKET = os.environ.get("DUMPS_R2_BUCKET", "datadump")
RCLONE_CONFIG_PATH = Path(os.environ.get(
    "RCLONE_CONFIG", "~/.config/rclone/rclone.conf")).expanduser()
RCLONE_SECTION = os.environ.get("DUMPS_R2_REMOTE", "r2-dumps")

# ONE source for the public base URL. It was inlined in three places and that is exactly the
# shape of the defect §154 fixes — two copies of a path that must agree, agreeing only by
# nobody having edited one of them yet.
DUMPS_BASE_URL = os.environ.get("DUMPS_BASE_URL", "https://dumps.datadawn.org").rstrip("/")

# Staging directory for compressed artifacts before R2 upload. Cleaned
# after each per-file upload; size never exceeds one compressed artifact.
STAGING_DIR = Path(os.environ.get("DUMPS_STAGING_DIR", "/var/tmp/dumps_staging"))

# Static dumps.datadawn.org/robots.txt source path. Uploaded to bucket root
# on each run for idempotency (kept in version control, not bucket-managed).
DUMPS_ROBOTS_TXT = Path(os.environ.get(
    "DUMPS_ROBOTS_TXT", "/opt/openregs/dumps/robots.txt"))

# ─── Logging ───────────────────────────────────────────────────────────────


def _ts():
    return datetime.datetime.utcnow().isoformat(timespec="seconds") + "Z"


# Decision 74 (decisions_log §916, relay datadawn cyan #4 item 3): a dump's own manifest entry says when its source
# data were retrieved, where the database records it. Today only lobbying.db does: 15_lobbying_disclosure.py stamps
# the per-filing-year retrieval dates (from its raw pages' times) and the run's window into build_metadata.
# Read-only. Not a gate: a missing table or key leaves the field out and never stops the dump.
# The two _posted_ keys: the posted-date pulls since each year's full pull, each fetching what LDA.gov posted after a
# date for every filing year (relay datadawn cyan #2 item 1); stamped only once one has run.
SOURCE_RETRIEVED_KEYS = {
    "lobbying.db": ("lda_filings_retrieved", "lda_contributions_retrieved", "lda_pull_window_utc",
                    "lda_filings_posted_retrieved", "lda_contributions_posted_retrieved"),
}


def source_retrieved(filename, db_path):
    """{key: value} of the retrieval keys this artifact's database records, or None."""
    keys = SOURCE_RETRIEVED_KEYS.get(filename)
    if not keys:
        return None
    try:
        con = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
        try:
            rows = con.execute(
                f"SELECT key, value FROM build_metadata WHERE key IN ({','.join('?' * len(keys))})", keys
            ).fetchall()
        finally:
            con.close()
    except Exception as e:  # any failure, not only sqlite3.Error: this never stops a dump (purple's B1-C2)
        log(f"  source_retrieved: {filename}: not read ({type(e).__name__}: {e}); field left out")
        return None
    got = {k: v for k, v in rows if v}
    return {k: got[k] for k in keys if k in got} or None


def log(msg, level="INFO"):
    print(f"[{_ts()}] [{level}] {msg}", flush=True)


def die(msg):
    log(msg, level="FATAL")
    print("DUMPS_FAILED", flush=True)
    sys.exit(1)


# ─── Allowlist coverage check (not a PII guard) ────────────────────────────
#
# The allowlist is a PII guard — entries here are explicit "publish this"
# decisions. But a new DB added to Datasette that ISN'T added to the
# allowlist would be silently absent from dumps. This check surfaces drift
# at runtime: WARN-only (not a hard fail), so an operator sees coverage
# gaps in the build log without blocking the dump.
#
# Reads the live systemd unit files (world-readable mode 644 on the VPS),
# extracts *.db tokens from ExecStart lines, compares to the allowlist.

SYSTEMD_UNITS_FOR_COVERAGE = (
    "/etc/systemd/system/openregs.service",
    "/etc/systemd/system/datasette.service",
)


def systemd_served_dbs():
    """Return set of *.db filenames mentioned in ExecStart of known units.

    Tolerates missing units (returns empty set + logs). The dumps script
    can run on a non-VPS host (testing) without the units present; in that
    case the coverage check is a no-op."""
    served = set()
    for unit_path in SYSTEMD_UNITS_FOR_COVERAGE:
        p = Path(unit_path)
        if not p.exists():
            log(f"  coverage check: {unit_path} not found; skipping unit")
            continue
        try:
            content = p.read_text()
        except PermissionError as e:
            log(f"  coverage check: cannot read {unit_path} ({e}); skipping")
            continue
        for line in content.splitlines():
            if line.startswith("ExecStart="):
                for token in line.split():
                    if token.endswith(".db"):
                        served.add(token.rsplit("/", 1)[-1])
    return served


def verify_allowlist_completeness():
    """Surface drift between CANONICAL_DEPLOYED_DUMPS and the live Datasette
    ExecStart args. WARN-only — does not fail the run."""
    served = systemd_served_dbs()
    if not served:
        log("  coverage check: no systemd units inspected (running off-VPS?)")
        return
    served_but_not_allowlisted = served - CANONICAL_DEPLOYED_DUMPS
    allowlisted_but_not_served = CANONICAL_DEPLOYED_DUMPS - served
    if served_but_not_allowlisted:
        log(
            "WARN coverage drift — Datasette serves DBs missing from dumps "
            f"allowlist: {sorted(served_but_not_allowlisted)}. Add to "
            "CANONICAL_DEPLOYED_DUMPS in this script if they should be "
            "published, or document the deliberate exclusion.",
            level="WARN",
        )
    if allowlisted_but_not_served:
        log(
            "WARN coverage drift — dumps allowlist includes DBs no longer "
            f"served by Datasette: {sorted(allowlisted_but_not_served)}. "
            "ExecStart args may have changed; review the systemd unit.",
            level="WARN",
        )
    if not (served_but_not_allowlisted or allowlisted_but_not_served):
        log(f"  coverage check: allowlist matches Datasette ExecStart args "
            f"({len(served)} DBs)")


# ─── PII guards ────────────────────────────────────────────────────────────


def resolve_and_check_source(filename):
    """Apply PII guards #1+#2. Return the resolved absolute Path."""
    if filename not in CANONICAL_DEPLOYED_DUMPS:
        die(
            f"PII guard #1: {filename!r} not in allowlist. "
            f"Allowlist: {sorted(CANONICAL_DEPLOYED_DUMPS)}. "
            f"Add explicitly if intentional."
        )

    for root in ALLOWED_SOURCE_ROOTS:
        candidate = Path(root) / filename
        if candidate.exists():
            resolved = candidate.resolve()
            if not any(str(resolved).startswith(r) for r in ALLOWED_SOURCE_ROOTS):
                die(
                    f"PII guard #2: {filename!r} at {candidate} "
                    f"resolves to {resolved} outside {ALLOWED_SOURCE_ROOTS} "
                    f"(symlink escape)."
                )
            return resolved

    die(
        f"PII guard #2: {filename!r} not found under {ALLOWED_SOURCE_ROOTS}. "
        f"Source must be the deployed Datasette serving root; "
        f"staging/acquisition/analysis paths are forbidden."
    )


# ─── Compression + hashing ─────────────────────────────────────────────────


def compress_with_pigz(source_path: Path, output_path: Path) -> int:
    """pigz --best (parallel gzip, gzip-compatible output). Returns bytes."""
    log(f"compress: {source_path} → {output_path.name} (pigz --best)")
    with open(output_path, "wb") as out:
        proc = subprocess.run(
            ["pigz", "--best", "-c", str(source_path)],
            stdout=out,
            check=False,
        )
    if proc.returncode != 0:
        die(f"pigz failed (returncode {proc.returncode}) for {source_path}")
    size = output_path.stat().st_size
    log(f"  → {output_path.name}: {size:,} bytes ({size / 1024**3:.2f} GiB)")
    return size


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            chunk = f.read(1024 * 1024)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


# ─── R2 ops via boto3 ──────────────────────────────────────────────────────

_s3_client = None


def get_s3_client():
    """Lazy-init boto3 S3 client with credentials from rclone.conf."""
    global _s3_client
    if _s3_client is not None:
        return _s3_client

    if not RCLONE_CONFIG_PATH.exists():
        die(f"rclone config not found at {RCLONE_CONFIG_PATH}")

    cfg = configparser.RawConfigParser()
    cfg.read(RCLONE_CONFIG_PATH)
    if RCLONE_SECTION not in cfg:
        die(f"[{RCLONE_SECTION}] section missing from {RCLONE_CONFIG_PATH}")
    section = cfg[RCLONE_SECTION]

    _s3_client = boto3.session.Session().client(
        "s3",
        endpoint_url=section["endpoint"],
        aws_access_key_id=section["access_key_id"],
        aws_secret_access_key=section["secret_access_key"],
        region_name=section.get("region", "auto"),
    )
    return _s3_client


def s3_upload_file(local_path: Path, key: str):
    log(f"upload: {local_path.name} → s3://{R2_BUCKET}/{key}")
    try:
        get_s3_client().upload_file(str(local_path), R2_BUCKET, key)
    except ClientError as e:
        die(f"S3 upload failed: {local_path} → {key} ({e})")


def s3_list_prefix(prefix: str):
    """Return list of object keys under prefix."""
    s3 = get_s3_client()
    paginator = s3.get_paginator("list_objects_v2")
    keys = []
    try:
        for page in paginator.paginate(Bucket=R2_BUCKET, Prefix=prefix):
            for obj in page.get("Contents", []):
                keys.append(obj["Key"])
    except ClientError as e:
        die(f"S3 list failed: prefix={prefix} ({e})")
    return keys


def s3_list_prefix_sizes(prefix: str) -> dict:
    """Return {key: size_bytes} under prefix.

    The key-only sibling above cannot answer "is this artifact WHOLE", and a
    promotion that stalled mid-copy leaves a short object, not a missing one.
    """
    s3 = get_s3_client()
    paginator = s3.get_paginator("list_objects_v2")
    out = {}
    try:
        for page in paginator.paginate(Bucket=R2_BUCKET, Prefix=prefix):
            for obj in page.get("Contents", []):
                out[obj["Key"]] = obj["Size"]
    except ClientError as e:
        die(f"S3 list failed: prefix={prefix} ({e})")
    return out


def s3_get_json(key: str):
    """Fetch and parse a small JSON object. Returns None if it is not there or not JSON."""
    try:
        body = get_s3_client().get_object(Bucket=R2_BUCKET, Key=key)["Body"].read()
        return json.loads(body)
    except Exception:                            # noqa: BLE001 — absent/corrupt both mean "cannot vouch"
        return None


def s3_copy_object(src_key: str, dst_key: str):
    """Server-side copy via boto3 managed transfer.

    Uses client.copy() (managed) rather than client.copy_object() (raw S3
    API). The managed wrapper transparently handles multipart upload for
    objects > 5 GiB; copy_object would 403 with EntityTooLarge — hit by
    the first run when promoting 990data_public.db.gz (5.44 GiB) on
    2026-05-24.
    """
    log(f"copy: {src_key} → {dst_key}")
    try:
        get_s3_client().copy(
            CopySource={"Bucket": R2_BUCKET, "Key": src_key},
            Bucket=R2_BUCKET,
            Key=dst_key,
        )
    except ClientError as e:
        die(f"S3 copy failed: {src_key} → {dst_key} ({e})")


def s3_delete_object(key: str):
    try:
        get_s3_client().delete_object(Bucket=R2_BUCKET, Key=key)
    except ClientError as e:
        die(f"S3 delete failed: {key} ({e})")


def s3_move_prefix(src_prefix: str, dst_prefix: str):
    """Atomic-ish promotion: copy each object under src_prefix to dst_prefix,
    then delete from src_prefix. R2 metadata ops, fast for small object counts.

    manifest.json goes LAST, so the week's manifest appears only once every file it lists is in place: a move that
    dies partway leaves the old manifest (or none), never a new one beside old files.
    """
    log(f"promote: {src_prefix} → {dst_prefix}")
    keys = s3_list_prefix(src_prefix)
    if not keys:
        die(f"No objects found under {src_prefix} to promote")
    for src_key in sorted(keys, key=lambda k: (k == f"{src_prefix}manifest.json", k)):
        suffix = src_key[len(src_prefix):]
        dst_key = dst_prefix + suffix
        s3_copy_object(src_key, dst_key)
        s3_delete_object(src_key)


# ─── Pipeline ──────────────────────────────────────────────────────────────



# ── RETENTION LIVES IN THE BUCKET, NOT HERE (the maintainer, 2026-09-22) ─────────────────────────────
# The `--prune` selector, `KEEP_WEEKS`, `prune_weekly_archives()`, the `RETENTION_DELETED`
# token and the retention selftest were REMOVED here. They were a second deleter that never
# ran: `weekly_update.sh:1349` invokes this script with no `--prune` and no crontab passes it,
# so R2's `weekly-archive-rotation` lifecycle rule (28 days, prefix `weekly/`) has always been
# the real weekly rotation.
#
# WHAT DECIDED IT was not tidiness. Aligning KEEP_WEEKS to R9's four weeks made the dormant
# path's behaviour visible: at keep=4 it selects `2026-W34/` for deletion, and BULK_DUMPS.md —
# now public — states that the legacy bare-path archives are kept indefinitely. A dormant
# deleter that contradicts a published statement is a hazard, and the hazard grows the longer
# nobody looks at it. `RETENTION_DELETED` went with it: the detector `weekly_update.sh` wired
# to that token could never fire, which is the can't-fail quadrant at the alerting altitude.
#
# To change weekly retention, change the bucket's lifecycle rule. It is the mechanism that
# deletes, and after this commit it is the ONLY one.

def promotion_shortfall(manifest_artifacts, month_sizes, month_prefix):
    """Which artifacts a monthly archive is MISSING or holding SHORT.

    Returns [(filename, expected_bytes, actual_bytes_or_None), ...] — empty means the
    month is complete and a re-promotion would be a no-op.

    ⚠ MATCHES BY FILENAME, DELIBERATELY, NOT BY THE MANIFEST'S OWN `key`. The promoted
    manifest.json is a BYTE COPY of the week's manifest, so every entry's `key`/`url`
    still names `weekly/<week>/...`. Following those fields would check the WEEKLY
    prefix — which the bucket's 28-day rule deletes — and would therefore report a
    complete month as incomplete forever, then "repair" it by copying from a prefix
    that no longer exists. Measured 2026-09-22 against the live monthly/2026-09/
    manifest: all six entries carry weekly/2026-W37/ keys while the bytes sit, at
    exactly the listed sizes, under monthly/2026-09/. Whether promotion should rewrite
    those fields is a separate, published-content question and is NOT decided here.
    """
    bad = []
    for a in manifest_artifacts:
        fn = a.get("filename")
        want = a.get("size_bytes")
        if not fn or want is None:
            bad.append((fn or "<unnamed>", want, None))
            continue
        got = month_sizes.get(month_prefix + fn)
        if got != want:
            bad.append((fn, want, got))
    return bad


# ── PROMOTION CAPABILITY (the maintainer 2026-09-22, item 4b) ───────────────────────────────────────────
# The monthly promotion refuses to run unless the code running it declares the §154 manifest
# rewrite. Bumped ONLY when the promotion's output contract changes; the selftest pins it.
#
# ⚠ WHAT THIS CANNOT DO, said plainly so nobody relies on it for the wrong thing: it CANNOT catch
# a missed deploy. A copy of this script old enough to lack the rewrite also lacks this constant
# and this check, so it promotes happily. An in-script guard is structurally incapable of catching
# "the wrong script is running" — that check has to come from something that is not this script.
# It DOES catch a partial edit, a future silent removal of the rewrite, and a half-applied patch,
# which is worth having. The missed-deploy case is covered on the consumer side by
# weekly_update.sh's post-Phase-5 assertion, which reads the PUBLISHED manifest from the
# workstation and does not depend on which version of this file produced it.
PROMOTION_CAPABILITY = "s154-monthly-manifest-rewrite"
PROMOTION_CAPABILITIES = frozenset({PROMOTION_CAPABILITY})


def require_promotion_capability():
    """Refuse to promote rather than promote with the old logic."""
    if PROMOTION_CAPABILITY not in PROMOTION_CAPABILITIES:
        raise RuntimeError(
            f"monthly promotion REFUSED: this code does not declare {PROMOTION_CAPABILITY!r}. "
            f"Promoting without the §154 manifest rewrite would publish a monthly manifest whose "
            f"keys name weekly/<week>/ — a prefix deleted 28 days later. A month with no archive "
            f"is recoverable; a published archive full of dead keys is not.")
    for fn in ("monthly_manifest_from_weekly", "write_monthly_manifest", "promotion_shortfall"):
        if fn not in globals():
            raise RuntimeError(f"monthly promotion REFUSED: {fn}() is missing while the capability "
                               f"constant claims {PROMOTION_CAPABILITY!r} — a half-applied patch.")
    return PROMOTION_CAPABILITY


def monthly_manifest_from_weekly(weekly_manifest, month_prefix, dated_prefix):
    """Build the MONTHLY copy of a manifest from the week's (the maintainer's pick, §154, 2026-09-22).

    Each artifact's `key` and `url` are rewritten to name that artifact's own
    monthly/<month>/ location, and a top-level `promoted_from` records the
    weekly/<week>/ prefix it was promoted from.

    ⚠ `sha256_gzipped` AND `size_bytes` ARE COPIED UNTOUCHED, and that is the whole
    safety argument: this changes where the manifest SAYS the bytes are, never what it
    says the bytes ARE. The artifacts themselves are not rewritten, reissued or rebuilt.
    Every other field is passed through, so a grain_note or a future key survives without
    this function being taught about it.

    `promoted_from` is TOP-LEVEL rather than per-artifact because one monthly archive is
    promoted from exactly one week, so a per-artifact copy would be the same string N
    times — N places for it to disagree with itself, which is the defect class this
    function exists to close.
    """
    out = dict(weekly_manifest)
    out["promoted_from"] = dated_prefix
    arts = []
    for a in weekly_manifest.get("artifacts", []):
        b = dict(a)
        fn = b.get("filename")
        if fn:
            b["key"] = f"{month_prefix}{fn}"
            b["url"] = f"{DUMPS_BASE_URL}/{month_prefix}{fn}"
        arts.append(b)
    out["artifacts"] = arts
    return out


def write_monthly_manifest(weekly_manifest, month_prefix, dated_prefix, month_manifest_key):
    """Transform, upload, and READ BACK. The read-back is the point.

    The upload call returning is the process reporting on itself; re-fetching the object
    and confirming it parses and names the month is the world agreeing. A manifest is the
    one object here whose correctness nothing downstream would notice being wrong.
    """
    monthly = monthly_manifest_from_weekly(weekly_manifest, month_prefix, dated_prefix)
    STAGING_DIR.mkdir(parents=True, exist_ok=True)
    tmp = STAGING_DIR / "monthly_manifest.json"
    tmp.write_text(json.dumps(monthly, indent=2) + "\n")
    try:
        s3_upload_file(tmp, month_manifest_key)
    finally:
        tmp.unlink(missing_ok=True)

    back = s3_get_json(month_manifest_key)
    if back is None:
        raise RuntimeError(f"{month_manifest_key} uploaded but unreadable on read-back")
    bad = [a.get("filename") for a in back.get("artifacts", [])
           if a.get("key") != f"{month_prefix}{a.get('filename')}"]
    if bad or back.get("promoted_from") != dated_prefix:
        raise RuntimeError(
            f"{month_manifest_key} read-back disagrees: keys not under {month_prefix} for {bad}, "
            f"promoted_from={back.get('promoted_from')!r}"
        )
    return back


# ── THE PROMOTION'S RETRY AND READ-BACK (decisions_log §866, the maintainer "1024 -- ok yes"; design
# working-docs/receipts/2026-11-05_orange_99a52c98/promotion_fix/DESIGN.md; relay datadawn orange #1 item 6c) ──
# A month left half-copied by an interrupted run is finished FROM THE WEEK ITS FILES CAME FROM, never mixed with
# another week's bytes, and never by copying over an object already there (under the bucket lock, §865, such a write is
# refused 409 anyway). Files carry no week and no stored metadata (measured 11-06), but a server-side copy keeps the
# source's ETag, so the source week is the surviving weekly prefix whose (size, ETag) matches EVERY artifact already in
# the month: the current run's week when it matches, else exactly one other. That is MATCHING. VERIFYING is separate:
# every artifact in the month (E1: the ones copied by an earlier, interrupted run too) is read back through the public
# URL, the surface a reader fetches (rule 10), and its sha256 compared with the source week's manifest sha256_gzipped.
# An ETag comparison would only show the tag was copied (a server-side copy carries it over unchanged).
# A refusal prints one fixed line, MONTHLY_PROMOTION_REFUSED: <why>, and the run carries on with exit 0 (the weekly
# dumps are already published); the weekly's Phase 5 turns OpenRegs operational health red on that line or on an
# incomplete month (the weekly half of §866, built separately).
#
# THE READ-BACK'S CURL (relay datadawn white #6; white b05fbc37's B2 job, orchestrators 6d94935, mirrored): three
# curl 92 failures ("HTTP/2 stream 1 was not closed cleanly: INTERNAL_ERROR") were seen on large public downloads in two
# days, and curl's own --retry does not retry them. So each read is HTTP/1.1, up to READBACK_ATTEMPTS whole attempts,
# READBACK_DELAY seconds apart, each from the beginning with the hash restarted (never -C), each keeping the stall guard.
# A read that never completes is its own refusal, naming every attempt's exit, never a checksum mismatch.
# NO TEST MODE: nothing here reads a NEW override variable (user-level rule 13 (b)); the test patches this module in
# its own process. The read-back's host does follow one OLD variable, DUMPS_BASE_URL (:315, https://dumps.datadawn.org
# unless the environment sets it): set it, and the verification reads another host (purple b1f84101's note S1; on
# 11-08 nothing on the workstation set it, and the server's environment was not read).
READBACK_ATTEMPTS = 3
READBACK_DELAY = 30


def s3_list_prefix_meta(prefix: str) -> dict:
    """Return {key: (size_bytes, etag)} under prefix (the ETag as R2 lists it, quotes included)."""
    s3 = get_s3_client()
    paginator = s3.get_paginator("list_objects_v2")
    out = {}
    try:
        for page in paginator.paginate(Bucket=R2_BUCKET, Prefix=prefix):
            for obj in page.get("Contents", []):
                out[obj["Key"]] = (obj["Size"], obj.get("ETag"))
    except ClientError as e:
        die(f"S3 list failed: prefix={prefix} ({e})")
    return out


def readback_curl_argv(url: str, header_path: str) -> list:
    """The read-back's command: HTTP/1.1, fail on HTTP errors, the stall guard, response headers to a file."""
    return ["curl", "--http1.1", "-fsS", "--speed-limit", "1024", "--speed-time", "300", "-D", header_path, url]


def readback_fetch_once(url: str):
    """One whole read of url, streamed into sha256 (nothing staged). Returns (rc, sha256 hex or None, bytes read,
    the response's cf-cache-status (E2), so a later cache rule cannot silently serve a cached body)."""
    STAGING_DIR.mkdir(parents=True, exist_ok=True)
    hdr = STAGING_DIR / "readback_headers.txt"
    h, n = hashlib.sha256(), 0
    p = subprocess.Popen(readback_curl_argv(url, str(hdr)), stdout=subprocess.PIPE, stdin=subprocess.DEVNULL)
    for chunk in iter(lambda: p.stdout.read(1 << 20), b""):
        h.update(chunk)
        n += len(chunk)
    rc = p.wait()
    cf = "absent"
    try:
        for line in hdr.read_text(errors="replace").splitlines():
            if line.lower().startswith("cf-cache-status:"):
                cf = line.split(":", 1)[1].strip()
    except OSError:
        cf = "unread"
    finally:
        hdr.unlink(missing_ok=True)
    return rc, (h.hexdigest() if rc == 0 else None), n, cf


def readback_sha256(url: str, label: str):
    """Up to READBACK_ATTEMPTS whole reads. Returns (sha256 or None, bytes read, [each attempt's curl exit], cf)."""
    rcs = []
    for i in range(1, READBACK_ATTEMPTS + 1):
        rc, sha, n, cf = readback_fetch_once(url)
        rcs.append(rc)
        if rc == 0:
            return sha, n, rcs, cf
        if i < READBACK_ATTEMPTS:
            log(f"   retry: {label}, read-back attempt {i} of {READBACK_ATTEMPTS} failed (curl exited {rc}); "
                f"starting it again from the beginning in {READBACK_DELAY}s")
            time.sleep(READBACK_DELAY)
    return None, 0, rcs, None


def _promotion_refused(why: str) -> str:
    """The one fixed line the weekly's Phase 5 reads (§866 (d)); the run itself carries on."""
    print(f"MONTHLY_PROMOTION_REFUSED: {why}", flush=True)
    log(f"MONTHLY_PROMOTION_REFUSED: {why}", "WARNING")
    return "refused"


def _promotion_mismatch(why: str) -> str:
    """The same refusal line, for a refusal that PROVES the source week disagrees with its own manifest (its files
    are not the build the manifest describes). Only this status lets R1(b)'s caller rebuild over the published week:
    that week can't finish the month either way. Every other refusal may pass on a retry, so the caller stops
    before rebuilding (purple b1f84101's C3)."""
    _promotion_refused(why)
    return "mismatch"


def _repair_monthly_manifest(month_id: str, dry_run: bool = False) -> int:
    """One-off repair for a month promoted BEFORE §154 (i.e. 2026-09).

    Reads the month's current manifest, derives the source week from its own
    `promoted_from` if present and otherwise from `current_week`, and rewrites it
    through the SAME transform promotion uses. Refuses rather than guesses.

    REFUSED UP FRONT since 2026-12 (row 534; relay datadawn orange #6 item 2, the drafting chat's "(b), test first"):
    a finished month under monthly/ is never rewritten (the maintainer's ruling on owner queue 1024, decisions_log §866), and
    rewriting monthly/<month>/manifest.json was this flag's only job. It now stops before any bucket call, with or
    without --dry-run, and returns 78. The body below is kept as the record of what it did; restoring it needs a
    ruling that reopens §866.
    """
    log(f"REPAIR: REFUSED — --repair-monthly-manifest would rewrite monthly/{month_id}/manifest.json, and a finished "
        "month under monthly/ is never rewritten (the maintainer's ruling on owner queue 1024, decisions_log §866). "
        "Nothing was read or written.", "ERROR")
    return 78

    month_prefix = f"monthly/{month_id}/"
    key = f"{month_prefix}manifest.json"
    cur = s3_get_json(key)
    if cur is None:
        log(f"REPAIR: {key} is absent or unreadable — nothing to repair")
        return 1

    dated_prefix = cur.get("promoted_from")
    if not dated_prefix:
        wk = cur.get("current_week")
        if not wk:
            log(f"REPAIR: {key} carries neither promoted_from nor current_week — refusing to guess")
            return 1
        dated_prefix = f"weekly/{wk}/"
    log(f"REPAIR: {key}  source week prefix = {dated_prefix}")

    # The month's own bytes are the authority for what is actually there.
    sizes = s3_list_prefix_sizes(month_prefix)
    short = promotion_shortfall(cur.get("artifacts", []), sizes, month_prefix)
    if short:
        for fn, want, got in short:
            log(f"REPAIR: REFUSING — {month_prefix}{fn} expected {want}, found {got}")
        log("REPAIR: the month is incomplete; repairing its manifest would describe bytes that are not there")
        return 1

    new = monthly_manifest_from_weekly(cur, month_prefix, dated_prefix)
    changed = [a["filename"] for a, b in zip(cur.get("artifacts", []), new["artifacts"])
               if a.get("key") != b.get("key") or a.get("url") != b.get("url")]
    # Fields that MUST be identical before and after — this is the safety claim, asserted.
    for a, b in zip(cur.get("artifacts", []), new["artifacts"]):
        if a.get("sha256_gzipped") != b.get("sha256_gzipped") or a.get("size_bytes") != b.get("size_bytes"):
            log(f"REPAIR: REFUSING — transform altered sha/size for {a.get('filename')}")
            return 1
    log(f"REPAIR: {len(changed)} artifact key(s)/url(s) would change; every sha256 and size_bytes identical")
    for fn in changed:
        log(f"REPAIR:   {fn}")
    if dry_run:
        log("REPAIR: DRY RUN — nothing written")
        print(json.dumps(new, indent=2))
        return 0
    write_monthly_manifest(cur, month_prefix, dated_prefix, key)
    log(f"REPAIR: {key} rewritten and read back OK")
    return 0


def _promotion_selftest():
    ok = True
    def ck(label, cond):
        nonlocal ok
        print(f"  {'PASS' if cond else 'FAIL'}  {label}")
        ok = ok and cond
    mp = "monthly/2026-09/"
    arts = [
        {"filename": "openregs.db.gz", "size_bytes": 100, "key": "weekly/2026-W37/openregs.db.gz"},
        {"filename": "aphis.db.gz", "size_bytes": 20, "key": "weekly/2026-W37/aphis.db.gz"},
    ]
    whole = {mp + "openregs.db.gz": 100, mp + "aphis.db.gz": 20, mp + "manifest.json": 7}
    ck("complete month -> no shortfall", promotion_shortfall(arts, whole, mp) == [])
    # THE KNOWN POSITIVE this check exists for: the 4(b) partial, where manifest.json
    # sorts 5th of 7 lexically and a stall after it left the two largest artifacts behind.
    partial = {mp + "aphis.db.gz": 20, mp + "manifest.json": 7}
    ck("missing artifact -> reported with actual None",
       promotion_shortfall(arts, partial, mp) == [("openregs.db.gz", 100, None)])
    short = {mp + "openregs.db.gz": 99, mp + "aphis.db.gz": 20, mp + "manifest.json": 7}
    ck("SHORT artifact -> reported (a stalled copy leaves bytes, not absence)",
       promotion_shortfall(arts, short, mp) == [("openregs.db.gz", 100, 99)])
    # the weekly prefix being gone must NOT make a complete month look incomplete
    gone_weekly = dict(whole)
    ck("weekly prefix absent is irrelevant — matching is by filename under the month",
       promotion_shortfall(arts, gone_weekly, mp) == [])
    ck("an entry with no size_bytes is a shortfall, not a pass",
       promotion_shortfall([{"filename": "x.gz"}], {mp + "x.gz": 5}, mp) == [("x.gz", None, None)])
    ck("empty manifest -> vacuously complete (caller gates on the manifest existing)",
       promotion_shortfall([], whole, mp) == [])

    # ── the §154 transform ──────────────────────────────────────────────────────────
    dp = "weekly/2026-W37/"
    wk = {
        "manifest_generated_at": "2026-09-12T00:00:00Z",
        "current_week": "2026-W37",
        "artifacts": [
            {"filename": "openregs.db.gz", "key": dp + "openregs.db.gz",
             "url": "https://dumps.datadawn.org/" + dp + "openregs.db.gz",
             "size_bytes": 13380217231, "sha256_gzipped": "abc", "grain_note": "keep me"},
        ],
    }
    mm = monthly_manifest_from_weekly(wk, mp, dp)
    a0 = mm["artifacts"][0]
    ck("key names the artifact's own monthly path", a0["key"] == mp + "openregs.db.gz")
    ck("url names the artifact's own monthly path",
       a0["url"] == f"{DUMPS_BASE_URL}/{mp}openregs.db.gz")
    ck("promoted_from is top-level and carries the weekly prefix", mm["promoted_from"] == dp)
    ck("sha256_gzipped UNTOUCHED", a0["sha256_gzipped"] == "abc")
    ck("size_bytes UNTOUCHED", a0["size_bytes"] == 13380217231)
    ck("unknown fields pass through (grain_note survives)", a0.get("grain_note") == "keep me")
    ck("current_week preserved — it identifies the vintage", mm["current_week"] == "2026-W37")
    ck("the source manifest is not mutated",
       wk["artifacts"][0]["key"] == dp + "openregs.db.gz" and "promoted_from" not in wk)
    ck("rendered url host matches the weekly path's own construction",
       f"{DUMPS_BASE_URL}/{dp}openregs.db.gz" == "https://dumps.datadawn.org/" + dp + "openregs.db.gz")
    # idempotent: re-running the transform on an already-monthly manifest changes nothing
    ck("idempotent — re-transforming a monthly manifest is a no-op",
       monthly_manifest_from_weekly(mm, mp, dp) == mm)
    # a manifest whose entries carry NO filename must not silently lose its keys
    nofn = {"artifacts": [{"key": dp + "x.gz", "size_bytes": 1}]}
    ck("entry with no filename keeps its original key rather than being blanked",
       monthly_manifest_from_weekly(nofn, mp, dp)["artifacts"][0]["key"] == dp + "x.gz")

    # ── the capability, PINNED (the maintainer 2026-09-22 item 4b) ────────────────────────────────────
    ck("capability constant is declared and self-consistent",
       require_promotion_capability() == "s154-monthly-manifest-rewrite")
    _saved = globals().pop("monthly_manifest_from_weekly")
    try:
        require_promotion_capability()
        ck("a HALF-APPLIED patch (capability claimed, function missing) REFUSES", False, "no raise")
    except RuntimeError as e:
        ck("a HALF-APPLIED patch (capability claimed, function missing) REFUSES",
           "half-applied" in str(e))
    finally:
        globals()["monthly_manifest_from_weekly"] = _saved
    ck("...and the capability check passes again once restored",
       require_promotion_capability() == "s154-monthly-manifest-rewrite")
    print("promotion selftest:", "GREEN" if ok else "RED"); return 0 if ok else 1


# ── A WEEK PUBLISHED TWICE KEEPS ITS FIRST SET (the maintainer's decision 66, decisions_log §964, 2026-11-17) ─────────────────
# A week can be published twice. The monthly (cron, the 15th) ends with a hand-off weekly whose Phase 5 publishes
# the ISO week it finishes in, and Saturday's weekly publishes that same week whenever the hand-off finishes Monday to
# Saturday (UTC): W42 (10-16, 10-17) and W47 (11-16, 11-21). Until §964 the second run overwrote weekly/<week>/ and
# replaced the week's history line, so the first set and its record were lost, though both had been served.
#
# Now, before anything overwrites weekly/<week>/, the set already there is copied to
#     weekly/<week>_<its manifest_generated_at as YYYYMMDDTHHMMSSZ>/
# and the history keeps every publication's line (main(), the vintage record). The address is a SIBLING of
# weekly/<week>/, never inside it, so the monthly promotion, which copies everything under weekly/<week>/, never
# picks it up. It sits under weekly/, so the bucket's weekly-archive-rotation rule reaps it 28 days after the copy,
# like any weekly set. Each repeat costs one more set of that size for those 28 days.
#
# FAILS CLOSED. The set is kept only when weekly/<week>/manifest.json is readable, names this week, and lists
# artifacts that are all present at their listed sizes (the monthly promotion's own completeness test). Every
# object is copied, the copies are checked by size against the source listing, and then the kept manifest is
# written LAST and read back (keys and urls name the new address; sizes and sha256s are untouched). Any failure
# raises, and main() refuses the whole publication before anything is moved.
def keep_earlier_publication(dated_prefix: str, week_id: str):
    """Copy the set at dated_prefix to its own dated address and verify it (§964).

    Returns that address, or None when the week has not been published yet. Raises RuntimeError (and an S3 failure
    exits through die()) when the set can't be kept, so the caller publishes nothing.
    """
    existing = s3_list_prefix_sizes(dated_prefix)
    if not existing:
        return None
    man_key = f"{dated_prefix}manifest.json"
    man = s3_get_json(man_key)
    if not isinstance(man, dict) or not man.get("manifest_generated_at"):
        raise RuntimeError(f"{man_key} is missing or unreadable, so the {len(existing)} object(s) under "
                           f"{dated_prefix} can't be accounted for")
    if man.get("current_week") != week_id:
        raise RuntimeError(f"{man_key} names week {man.get('current_week')!r}, not {week_id}")
    short = promotion_shortfall(man.get("artifacts", []), existing, dated_prefix)
    if not man.get("artifacts") or short:
        raise RuntimeError("the set there is incomplete: " + ("; ".join(
            f"{fn} expected {w}, found {g}" for fn, w, g in short) or "its manifest lists no artifacts"))
    gen = man["manifest_generated_at"]
    try:
        stamp = datetime.datetime.strptime(gen, "%Y-%m-%dT%H:%M:%SZ").strftime("%Y%m%dT%H%M%SZ")
    except (TypeError, ValueError):
        raise RuntimeError(f"{man_key} has an unreadable manifest_generated_at {gen!r}")
    keep_prefix = f"weekly/{week_id}_{stamp}/"
    keep_man_key = f"{keep_prefix}manifest.json"
    body_keys = sorted(k for k in existing if k != man_key)

    def mismatched():
        after = s3_list_prefix_sizes(keep_prefix)
        return [(k, existing[k], after.get(keep_prefix + k[len(dated_prefix):])) for k in body_keys
                if after.get(keep_prefix + k[len(dated_prefix):]) != existing[k]]

    if keep_man_key in s3_list_prefix_sizes(keep_prefix):
        # Kept already: a re-run after a run that kept this set and died before it moved anything.
        back = s3_get_json(keep_man_key)
        if isinstance(back, dict) and back.get("manifest_generated_at") == gen and not mismatched():
            log(f"  {week_id}'s earlier publication ({gen}) is already kept at {keep_prefix} (verified); not copied again")
            return keep_prefix
        raise RuntimeError(f"{keep_prefix} already exists but does not match the set at {dated_prefix}")

    log(f"  {week_id} was already published ({gen}): keeping that set at {keep_prefix} before replacing it (§964)")
    for k in body_keys:
        s3_copy_object(k, keep_prefix + k[len(dated_prefix):])
    bad = mismatched()
    if bad:
        raise RuntimeError("copy check failed, kept manifest deliberately NOT written: "
                           + "; ".join(f"{k} expected {w}, found {g}" for k, w, g in bad))
    kept = dict(man)
    kept["kept_from"] = dated_prefix
    arts = []
    for a in man.get("artifacts", []):
        b = dict(a)
        if b.get("filename"):
            b["key"] = f"{keep_prefix}{b['filename']}"
            b["url"] = f"{DUMPS_BASE_URL}/{keep_prefix}{b['filename']}"
        arts.append(b)
    kept["artifacts"] = arts
    STAGING_DIR.mkdir(parents=True, exist_ok=True)
    tmp = STAGING_DIR / "kept_manifest.json"
    tmp.write_text(json.dumps(kept, indent=2) + "\n")
    try:
        s3_upload_file(tmp, keep_man_key)
    finally:
        tmp.unlink(missing_ok=True)
    back = s3_get_json(keep_man_key)
    if (not isinstance(back, dict) or back.get("manifest_generated_at") != gen or back.get("kept_from") != dated_prefix
            or any(a.get("key") != f"{keep_prefix}{a.get('filename')}" for a in back.get("artifacts", []))):
        raise RuntimeError(f"{keep_man_key} uploaded but its read-back disagrees")
    log(f"  kept: {len(body_keys)} object(s) verified at their sizes; its manifest written last and read back")
    return keep_prefix


def iso_week_id(now=None) -> str:
    """ISO-8601 year-week identifier (e.g. 2026-W22)."""
    now = now or datetime.datetime.utcnow()
    iso_year, iso_week, _ = now.isocalendar()
    return f"{iso_year}-W{iso_week:02d}"


def iso_now() -> str:
    return datetime.datetime.utcnow().isoformat(timespec="seconds") + "Z"


def iso_week_month(week_id: str) -> str:
    """The month an ISO week promotes into: its Thursday's month (2026-W45 -> 2026-11)."""
    return datetime.date.fromisocalendar(int(week_id[:4]), int(week_id[6:]), 4).strftime("%Y-%m")


def promote_month(week_id: str, dated_prefix: str) -> str:
    """The monthly promotion (moved out of main() so its retry and read-back can be tested). Returns "complete",
    "promoted", "mismatch" (a refusal that PROVES the source week disagrees with its own manifest), "unread" (a
    refusal because a read-back never completed) or "refused" (any other refusal). main()'s R1(b) step lets the
    rebuild go ahead only on None, "complete", "promoted" or "mismatch"; its normal call after the rebuild treats
    every refusal alike. Never raises and never exits on a refusal (the weekly dumps are already published). A die()
    inside an S3 helper (a ClientError) still exits 1, as before."""
    try:
        # Derive the month from the ISO week id itself, not from today: a --week-id override
        # (backfill, re-run) must promote into THAT week's month, not the month it is run in.
        month_id = iso_week_month(week_id)                     # Thursday = the ISO week's month
        require_promotion_capability()
        month_prefix = f"monthly/{month_id}/"
        month_manifest_key = f"{month_prefix}manifest.json"

        # ── IDEMPOTENCE IS A COMPLETENESS TEST, NOT A PRESENCE TEST (the maintainer 2026-09-22) ──
        # The old form was `if s3_list_prefix(f"{month_prefix}manifest.json")` — manifest
        # present ⇒ skip. Copies run in lexical key order and manifest.json sorts 5th of
        # 7, ahead of open_comments.db.gz and openregs.db.gz, so a promotion that died
        # mid-run left a month missing its two LARGEST artifacts and every later run read
        # it as done. Two changes, and they are a pair: (1) the manifest is written LAST, so
        # its presence means the copy finished; (2) the skip is earned by re-listing the month
        # and checking every artifact the manifest names exists at its named size.
        month_meta = s3_list_prefix_meta(month_prefix)
        month_sizes = {k: v[0] for k, v in month_meta.items()}
        listed = None
        if month_manifest_key in month_meta:
            listed = s3_get_json(month_manifest_key)
            if listed is None:
                return _promotion_refused(
                    f"{month_manifest_key} is present but unreadable; under the bucket lock it cannot be rewritten, "
                    f"so the month is left as it is")
            shortfall = promotion_shortfall(listed.get("artifacts", []), month_sizes, month_prefix)
            if not shortfall:
                log(f"  monthly archive {month_id} already present and COMPLETE "
                    f"({len(listed.get('artifacts', []))} artifacts verified at their listed sizes) — not re-promoting")
                return "complete"
            for fn, want, got in shortfall:
                log(f"  monthly archive {month_id} INCOMPLETE: {fn} expected {want}, found {got}")

        # ── WHICH WEEK THE MONTH'S FILES CAME FROM (§866 (b)) ──
        present = {k[len(month_prefix):]: v for k, v in month_meta.items() if k != month_manifest_key}
        if not present:
            source_prefix = dated_prefix                       # a first promotion: unchanged, plus the read-back
        else:
            weeks = {}
            for k, v in s3_list_prefix_meta("weekly/").items():
                parts = k.split("/")
                if len(parts) == 3 and parts[2]:
                    weeks.setdefault(f"weekly/{parts[1]}/", {})[parts[2]] = v

            # C1 (purple b1f84101, governance b7761c8): only the month's OWN weeks may be a source. The 28-day rule
            # keeps about four weeks, so the listing holds the previous month's too, and under the indefinite lock a
            # month filled from another month's week stays wrong for good. The true source always qualifies: an
            # interrupted run promoted into its own week's month.
            def _week_month(wp):
                try:
                    return iso_week_month(wp.split("/")[1])
                except (IndexError, ValueError):
                    return None
            weeks = {wp: m for wp, m in weeks.items() if _week_month(wp) == month_id}

            def _matches(wp):
                w = weeks.get(wp, {})
                return all(w.get(fn) == meta for fn, meta in present.items())

            if _matches(dated_prefix):
                source_prefix = dated_prefix
            else:
                cands = sorted(wp for wp in weeks if wp != dated_prefix and _matches(wp))
                if len(cands) != 1:
                    return _promotion_refused(
                        f"{month_prefix} holds {len(present)} artifact(s) ({', '.join(sorted(present))}) and "
                        + ("no surviving weekly prefix matches all of them by size and ETag (their week is gone, or "
                           "an artifact is not any week's bytes); nothing is copied over them"
                           if not cands else
                           f"{len(cands)} weekly prefixes match them ({', '.join(cands)}) and the current week doesn't; "
                           f"refusing to guess")
                        + "; the month stays unfinished")
                source_prefix = cands[0]
        if listed is not None and listed.get("promoted_from") and listed.get("promoted_from") != source_prefix:
            return _promotion_refused(
                f"{month_manifest_key} names promoted_from {listed.get('promoted_from')!r}, but the month's files match "
                f"{source_prefix!r}; nothing is copied")

        src_meta = {k[len(source_prefix):]: v for k, v in s3_list_prefix_meta(source_prefix).items()}
        body = sorted(fn for fn in src_meta if fn != "manifest.json")
        if not body:
            return _promotion_refused(f"source prefix {source_prefix} is empty or gone — nothing to promote")
        wk_manifest = s3_get_json(f"{source_prefix}manifest.json")
        if wk_manifest is None:
            return _promotion_refused(
                f"cannot read {source_prefix}manifest.json, which the read-back checks against — nothing copied, "
                f"monthly manifest deliberately NOT written")
        want = {a.get("filename"): (a.get("size_bytes"), a.get("sha256_gzipped")) for a in wk_manifest.get("artifacts", [])}
        if set(want) != set(body):
            return _promotion_mismatch(
                f"{source_prefix}manifest.json names {sorted(want)} but the prefix holds {body}; nothing copied")

        # ── THE SOURCE CHECK, BEFORE ANY COPY INTO A MONTH THAT ALREADY HOLDS FILES (relay datadawn orange #2
        # item 2, the drafter's call; purple b1f84101's audit, addenda 1 and 2, governance f3f266b, bfab461) ──
        # Matching (size and ETag) says which week the month's files came from. It cannot say the week's files are
        # the bytes its manifest vouches for: a same-size file with other bytes passes it (lobbying.db.gz keeps one
        # size across weeks while its bytes change), and a move that died after manifest.json leaves a new manifest
        # beside older files. E1 below would catch either only AFTER the gap was copied into the locked month, for
        # good. So when the month already holds files, every file the source week's manifest lists is read back as
        # published (its public URL, the surface a reader fetches) and its size and sha256 compared with that
        # manifest, before anything is copied. A first promotion (an empty month) copies the build this run just
        # published, as before, and E1 checks it.
        if present:
            for fn in body:
                src_url = f"{DUMPS_BASE_URL}/{source_prefix}{fn}"
                s_sha, s_n, s_rcs, s_cf = readback_sha256(src_url, f"{source_prefix}{fn}")
                if s_sha is None:
                    _promotion_refused(
                        f"reading back {source_prefix}{fn} as published failed: {READBACK_ATTEMPTS} attempts, each "
                        f"from the beginning, curl exited {', '.join(str(r) for r in s_rcs)}; the read never completed, "
                        f"so the source is not verified and nothing is copied into {month_prefix}")
                    return "unread"
                log(f"  source check {source_prefix}{fn}: {s_n} bytes, sha256 {s_sha[:16]}…, "
                    f"cf-cache-status {s_cf}, attempts {len(s_rcs)}")
                w_size, w_sha = want[fn]
                if s_n != w_size or s_sha != w_sha:
                    return _promotion_mismatch(
                        f"{source_prefix}{fn} read back as published is {s_n} bytes, sha256 {s_sha[:16]}…; "
                        f"{source_prefix}manifest.json says {w_size} bytes, sha256 {str(w_sha)[:16]}…; the published "
                        f"week is not the build its manifest describes, so nothing is copied into {month_prefix}")

        # ── COPY ONLY THE GAPS (§866 (a)); never over an object already in the month ──
        for fn in body:
            if fn not in present:
                s3_copy_object(source_prefix + fn, month_prefix + fn)

        # POST-STATE: the month re-read from R2 against the source listing (size and ETag).
        after = s3_list_prefix_meta(month_prefix)
        mismatched = [(fn, src_meta[fn], after.get(month_prefix + fn)) for fn in body
                      if after.get(month_prefix + fn) != src_meta[fn]]
        if mismatched:
            return _promotion_refused(
                "post-state check failed, manifest deliberately NOT written: "
                + "; ".join(f"{fn} expected {w} found {g}" for fn, w, g in mismatched))

        # ── READ BACK EVERY ARTIFACT IN THE MONTH (§866 (c), E1-E3) ──
        for fn in body:
            url = f"{DUMPS_BASE_URL}/{month_prefix}{fn}"
            sha, n, rcs, cf = readback_sha256(url, fn)
            if sha is None:
                _promotion_refused(
                    f"reading back {month_prefix}{fn} failed: {READBACK_ATTEMPTS} attempts, each from the beginning, "
                    f"curl exited {', '.join(str(r) for r in rcs)}; the read never completed, so the month is not "
                    f"verified and its manifest deliberately NOT written")
                return "unread"
            log(f"  read-back {month_prefix}{fn}: {n} bytes, sha256 {sha[:16]}…, cf-cache-status {cf}, "
                f"attempts {len(rcs)}")
            w_size, w_sha = want[fn]
            if n != w_size or sha != w_sha:
                return _promotion_refused(
                    f"{month_prefix}{fn} read back as {n} bytes, sha256 {sha[:16]}…; {source_prefix}manifest.json says "
                    f"{w_size} bytes, sha256 {str(w_sha)[:16]}…; manifest deliberately NOT written")

        # Marker last — and REWRITTEN, not copied (the maintainer's pick, §154, 2026-09-22): a byte copy of the week's
        # manifest names weekly/<week>/ keys, which the 28-day rule deletes. Written once: a month that already
        # carries a manifest keeps it (the lock refuses a rewrite), and it must already say what the rewrite would.
        if listed is None:
            write_monthly_manifest(wk_manifest, month_prefix, source_prefix, month_manifest_key)
        elif listed.get("artifacts") != monthly_manifest_from_weekly(wk_manifest, month_prefix, source_prefix).get("artifacts"):
            return _promotion_refused(
                f"{month_manifest_key} exists and differs from the monthly form of {source_prefix}manifest.json; "
                f"under the bucket lock it cannot be rewritten")
        log(f"  monthly archive promoted: {month_prefix} (from {source_prefix}) — {len(body)} artifacts present, "
            f"{len(body) - len(present)} copied this run, every one read back at its manifest sha256; manifest last")
        return "promoted"
    except Exception as e:                       # noqa: BLE001 — non-gating, but no longer silent (§866 (d))
        log(f"WARNING: monthly promotion failed ({e}) — weekly dumps are published and unaffected")
        return _promotion_refused(f"unexpected error ({type(e).__name__}: {e})")


def promote_published_week_first(week_id: str, dated_prefix: str):
    """R1(b), as narrowed (relay datadawn orange #2 item 2, the drafter's call after purple b1f84101's question;
    purple's audit and its addenda 1 and 2, governance b7761c8, f3f266b, bfab461).

    Every run rebuilds weekly/<week>/ before it promotes, and some artifacts never come out byte-identical
    (lobbying.db.gz gets a new gzip header each run). So if a run dies with the month PARTLY filled from this week's
    published build, a same-week re-run that rebuilt first would leave the month's files matching no week, and under
    the indefinite monthly/ lock (§866) the month could never be finished. So, before rebuilding: when
    monthly/<month>/ already holds files, every one of them matches this week's PUBLISHED prefix by size and ETag,
    and the month is not complete, promote from that published prefix now. promote_month() reads every file the
    week's manifest lists back as published, against that manifest, before any copy, then reads the month back.

    An EMPTY month never triggers it: the run takes its normal path (rebuild, publish, then promote), so a same-week
    re-run can still keep a bad week out of the locked tier while none of it is locked. A month whose files match
    another week, or a complete month, doesn't trigger it either; the promotion after the rebuild handles both.

    Returns None (not triggered) or promote_month()'s status. main() lets the rebuild go ahead only on None,
    "complete", "promoted" or "mismatch" (the published week disagrees with its own manifest, so it can't finish the
    month either way; the promotion after the rebuild applies its own checks). On anything else (a read that never
    completed, a manifest that couldn't be read, an unexpected error: failures that may pass on a retry) it stops
    BEFORE rebuilding, since rebuilding would overwrite the only bytes that can finish the month (purple b1f84101's
    C3, governance 645b9aa)."""
    try:
        month_prefix = f"monthly/{iso_week_month(week_id)}/"
        month_manifest_key = f"{month_prefix}manifest.json"
        month_meta = s3_list_prefix_meta(month_prefix)
        held = {k[len(month_prefix):]: v for k, v in month_meta.items() if k != month_manifest_key}
        if not held:
            return None                          # an empty month: rebuild, publish, then promote
        if month_manifest_key in month_meta:
            listed = s3_get_json(month_manifest_key)
            if listed is not None and not promotion_shortfall(
                    listed.get("artifacts", []), {k: v[0] for k, v in month_meta.items()}, month_prefix):
                return None                      # complete
        published = {k[len(dated_prefix):]: v for k, v in s3_list_prefix_meta(dated_prefix).items()}
        if any(published.get(fn) != meta for fn, meta in held.items()):
            return None                          # the month's files are not this week's published bytes
    except Exception as e:                       # noqa: BLE001 — can't tell, so don't risk the month's only source
        _promotion_refused(f"before rebuilding {dated_prefix}: could not tell whether its published files feed a "
                           f"partly filled month ({type(e).__name__}: {e})")
        return "unread"
    log(f"  R1(b): {month_prefix} holds {len(held)} artifact(s) ({', '.join(sorted(held))}) matching "
        f"{dated_prefix} as published; promoting from the published week BEFORE rebuilding it")
    return promote_month(week_id, dated_prefix)


def main():
    parser = argparse.ArgumentParser(
        description="Generate weekly bulk dumps for dumps.datadawn.org"
    )

    parser.add_argument("--promotion-selftest", action="store_true", help="run the monthly-promotion completeness selftest and exit")
    parser.add_argument("--repair-monthly-manifest", metavar="YYYY-MM", default=None,
                        help="REFUSED (exit 78, before any bucket call): it would rewrite a finished month's "
                             "manifest.json, and a finished month under monthly/ is never rewritten (decisions_log "
                             "§866). Kept so an old command line fails loudly rather than as an unknown flag.")
    parser.add_argument(
        "--dry-run", action="store_true",
        help="Resolve sources + log paths but do not compress/upload.",
    )
    parser.add_argument(
        "--week-id", default=None,
        help="Override ISO week id (default: current UTC week).",
    )
    args = parser.parse_args()

    if args.promotion_selftest:
        sys.exit(_promotion_selftest())
    if args.repair_monthly_manifest:
        sys.exit(_repair_monthly_manifest(args.repair_monthly_manifest, dry_run=bool(args.dry_run)))

    week_id = args.week_id or iso_week_id()
    pending_prefix = f"_pending_{week_id}/"
    # Prefix restructure (2026-09-06 ruling). The bucket-wide 28-day delete rule cannot be
    # exempted per-prefix, so a monthly vintage sitting alongside the weeklies would be eaten
    # at 28 days like everything else. Weeklies move under weekly/ so the rotation rule can be
    # re-scoped to that prefix and monthly/ is left ungoverned.
    # ⚠ Prefix matching is on the object key FROM THE START — verified against the live
    # pending-cleanup rule (prefix "_pending_", which correctly reaps _pending_<week>/...),
    # not assumed. So weekly/<week_id>/... is caught and monthly/<YYYY-MM>/... is not.
    dated_prefix = f"weekly/{week_id}/"

    log("=" * 70)
    log("Bulk dumps run starting")
    log(f"  week_id={week_id}")
    log(f"  dry_run={args.dry_run}")
    log(f"  bucket=s3://{R2_BUCKET}")
    log(f"  pending={pending_prefix}")
    log("=" * 70)

    # Tool availability.
    if not shutil.which("pigz"):
        die("pigz not installed (apt-get install pigz)")

    # Coverage check: warn (don't fail) if Datasette ExecStart args drift
    # from CANONICAL_DEPLOYED_DUMPS. A new DB added to Datasette without
    # being added here would be silently absent from dumps.
    verify_allowlist_completeness()

    # Pre-flight: resolve + apply PII guards 1+2 for every allowlisted file.
    resolved = []
    for filename in sorted(CANONICAL_DEPLOYED_DUMPS):
        path = resolve_and_check_source(filename)
        size_bytes = path.stat().st_size
        log(f"  ✓ {filename:24s} → {path}  ({size_bytes / 1024**3:.2f} GiB)")
        resolved.append((filename, path))

    # R13 (decisions_log §400) STOPGAP: refuse before anything is compressed or uploaded.
    for filename, path in resolved:
        if filename == "openregs.db":
            reasons = wh_visitor_survivors(path)
            if reasons:
                die(f"R13 White House visitor-name survivor check REFUSED {path}: " + "; ".join(reasons))
            log("  R13 survivor check OK: no White House visitor name, fingerprint, link, confidence value, name flag, visitee link or index term in openregs.db")

    if args.dry_run:
        log("Dry-run complete — no compression/upload performed.")
        print("DUMPS_OK", flush=True)
        return 0

    # R1(b) (relay datadawn orange #2 item 2): a same-week re-run finishes a month partly filled from this week's
    # PUBLISHED build before the rebuild overwrites it (promote_published_week_first). Never in a dry run. The
    # rebuild goes ahead only on an outcome in this list; anything else stops the run here (purple's C3).
    r1b = promote_published_week_first(week_id, dated_prefix)
    if r1b not in (None, "complete", "promoted", "mismatch"):
        die(f"not rebuilding {dated_prefix}: monthly/{iso_week_month(week_id)}/ is partly filled from its published "
            f"files and promoting from them did not finish ({r1b}); rebuilding would overwrite the only bytes that "
            f"can finish it, so re-run once the cause above is cleared (decisions_log §866; relay datadawn orange #2 "
            f"item 2)")

    STAGING_DIR.mkdir(parents=True, exist_ok=True)

    # Per-file: compress → hash → upload → delete local → next.
    artifacts = []
    for filename, source_path in resolved:
        compressed_name = f"{filename}.gz"
        compressed_path = STAGING_DIR / compressed_name

        if compressed_path.exists():
            log(f"  removing stale staging file: {compressed_path}")
            compressed_path.unlink()

        # #288 (2026-07-04): withhold the entity-attribution columns from the
        # lobbying dump (sever the assertion, keep the filing fact). Compress the
        # stripped copy, not the served source; clean the temp after upload.
        meta_path = source_path  # the database itself; the #288 strip below swaps source_path for a copy
        strip_tmp = None
        if filename == "lobbying.db":
            log("  #288: building stripped lobbying egress copy for the dump...")
            strip_tmp = strip_lobbying_egress(source_path)
            source_path = strip_tmp

        size_bytes = compress_with_pigz(source_path, compressed_path)
        sha256 = sha256_file(compressed_path)
        log(f"  sha256({compressed_name}) = {sha256}")

        # Audit log (PII guard #3): source path + sha256 in traceable form.
        log(
            f"AUDIT source={source_path} target={compressed_name} "
            f"size={size_bytes} sha256={sha256}"
        )

        s3_upload_file(compressed_path, f"{pending_prefix}{compressed_name}")

        compressed_path.unlink()
        log(f"  → local {compressed_name} deleted (push-and-delete)")
        if strip_tmp is not None:  # #288: remove the stripped lobbying egress temp
            strip_tmp.unlink()

        entry = {
            "filename": compressed_name,
            # FULL OBJECT KEY, added 2026-09-06. `filename` alone was a defect, not just a
            # documentation gap: artifacts live under a prefix, so the natural guess is the
            # bucket root and the root 404s. The ONLY plausibly-human dump request in seven
            # days of edge analytics was exactly that — a HEAD for /990data_public.db.gz at
            # the root, 404. One person's guess failing is the whole observed demand signal,
            # and it is the first thing a real consumer would hit.
            "key": f"{dated_prefix}{compressed_name}",
            "url": f"{DUMPS_BASE_URL}/{dated_prefix}{compressed_name}",
            "size_bytes": size_bytes,
            "sha256_gzipped": sha256,
            "generated_at": iso_now(),
            "schema_version": DEFAULT_SCHEMA_VERSION,
        }
        # Additive and optional: absent for artifacts with no note. Unknown keys are
        # ignored by ordinary JSON consumers, so this cannot break an existing reader.
        grain_note = ARTIFACT_GRAIN_NOTES.get(compressed_name)
        if grain_note:
            entry["grain_note"] = grain_note
        retrieved = source_retrieved(filename, meta_path)
        if retrieved:
            entry["source_retrieved"] = retrieved
        artifacts.append(entry)

    # Build manifest + upload under pending prefix.
    manifest = {
        "manifest_generated_at": iso_now(),
        "schema_version_format": "integer-monotonic",
        "sha256_target": "gzipped_artifact",
        "current_week": week_id,
        "artifacts": artifacts,
    }
    manifest_path = STAGING_DIR / "manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")
    s3_upload_file(manifest_path, f"{pending_prefix}manifest.json")
    manifest_path.unlink()

    # A week published twice keeps its first set (the maintainer's decision 66, decisions_log §964). Before this run's set
    # replaces weekly/<week>/, the set already there (if any) is kept at its own dated address and verified. FAILS
    # CLOSED: if it can't be kept, nothing is moved, the current pointer still names what it named, the run fails,
    # and this run's set waits in _pending_ (reaped after a day).
    try:
        kept_prefix = keep_earlier_publication(dated_prefix, week_id)
    except Exception as e:                       # noqa: BLE001 — any failure to keep refuses the publication
        die(f"REFUSED to publish {week_id} again: the set already at {dated_prefix} could not be kept at its own "
            f"dated address ({e}). Nothing was moved: {dated_prefix} and the current pointer are as they were. "
            f"Decision 66 (decisions_log §964): a week published twice keeps its first set.")
    if kept_prefix:
        log(f"  earlier {week_id} set kept at {DUMPS_BASE_URL}/{kept_prefix}manifest.json")

    # Atomic promotion: pending → dated archive.
    s3_move_prefix(pending_prefix, dated_prefix)

    # ── Retained vintage record (data-history audit 2026-09-06) ───────────────
    #
    # THE PROBLEM THIS SOLVES. A dump is a bare SQLite file. `sha256_gzipped` in the
    # manifest is the only thing that can identify a copy after download — but the
    # manifest describing week N lives under `N/`, and that prefix is reaped after
    # ~3 weeks. So a consumer holding an unlabeled dump older than that cannot
    # identify it by ANY means, and nothing written later can fix it retroactively.
    #
    # Two writes, deliberately redundant, because they fail differently:
    #
    #  (1) manifests/<week_id>.json — a ~2.5 KB per-week manifest. ⚠ THE SIBLING-PREFIX
    #      EXPERIMENT IS SETTLED AND IT LOST: the rule was read on 2026-09-06 and is
    #      weekly-archive-rotation, delete after 28 days, NO PREFIX -- i.e. bucket-wide.
    #      So this copy is reaped at 28 days like everything else. Kept as a 28-day
    #      convenience, NOT as a retained record. The retained record is git.
    #
    #  (2) manifest_history.jsonl at the bucket ROOT — one line per week, cumulative,
    #      ~130 KB/year. This is the copy a consumer is meant to find: root-level,
    #      next to the current-pointer manifest.json they already know about. Read-
    #      modify-write, and idempotent on week_id so a re-run never double-appends.
    #
    # The durable third copy is git (see tools/append_manifest_history.py, run from
    # the workstation) — immune to any R2 policy. Do not treat either write here as
    # the system of record.
    #
    # GATING, and BEFORE the current pointer: the pointer never names a set the record doesn't hold. If either write
    # fails, or the history can't be read, the run fails here and the root manifest.json is left as it was.
    try:
        s3_copy_object(f"{dated_prefix}manifest.json", f"manifests/{week_id}.json")

        history_key = "manifest_history.jsonl"
        entry = {
            "week_id": week_id,
            "manifest_generated_at": manifest["manifest_generated_at"],
            "artifacts": [
                {"filename": a["filename"], "size_bytes": a["size_bytes"],
                 "sha256_gzipped": a["sha256_gzipped"], "schema_version": a["schema_version"]}
                for a in artifacts
            ],
        }
        # Only an object that is NOT THERE starts a fresh history. A failed read refuses: taken for "none yet", it
        # would replace every earlier line with this one.
        existing = []
        if history_key in s3_list_prefix(history_key):
            body = get_s3_client().get_object(Bucket=R2_BUCKET, Key=history_key)["Body"].read()
            existing = [ln for ln in body.decode("utf-8").splitlines() if ln.strip()]
        # A week published twice keeps BOTH lines (the maintainer's decision 66, decisions_log §964). Idempotent on the
        # PUBLICATION, not the week: only a line with this week_id AND this run's manifest_generated_at is this
        # run's own line written again, and is replaced; every other line, the same week's earlier publication
        # included, is kept. (Until §964 a re-run of the week REPLACED its line, losing the first one's record.)
        kept = []
        for ln in existing:
            try:
                o = json.loads(ln)
                if (o.get("week_id") == week_id
                        and o.get("manifest_generated_at") == manifest["manifest_generated_at"]):
                    continue
            except (json.JSONDecodeError, AttributeError):
                pass               # keep an unparseable line rather than silently dropping it
            kept.append(ln)
        kept.append(json.dumps(entry, separators=(",", ":")))
        history_path = STAGING_DIR / history_key
        history_path.write_text("\n".join(kept) + "\n")
        s3_upload_file(history_path, history_key)
        history_path.unlink()
        log(f"  vintage record: manifests/{week_id}.json + {history_key} ({len(kept)} publications)")
    except Exception as e:                       # noqa: BLE001 — any failure to record refuses the pointer
        die(f"REFUSED to point at {week_id}: its vintage record could not be written ({e}). The set is at "
            f"{dated_prefix}, but the current pointer (manifest.json) was not updated. Run the dumps again.")

    # Update current-pointer manifest: only now, with the set in place and its record written.
    s3_copy_object(f"{dated_prefix}manifest.json", "manifest.json")

    # ── Monthly archive promotion (2026-09-06 ruling) ─────────────────────────
    #
    # THE CITATION TRAP THIS CLOSES. manifest_history.jsonl lets a consumer PROVE which weekly
    # copy they hold, forever. On its own that guarantees they can prove they hold something
    # nobody — us included — can ever supply again. The monthly tier is what makes a citation
    # RESOLVE: stable YYYY-MM identifiers, ungoverned by the weekly rotation rule.
    #
    # First dump run of a calendar month promotes that week's artifacts. Server-side COPY, so no
    # egress and no re-upload of 22 GB. Idempotent: a second run in the same month sees the
    # manifest already there and skips.
    #
    # ⊞ THE MONTHLY TIER IS LIVE (the maintainer's rulings R3/R4, decisions_log §150/§151, 2026-09-22).
    # A "NOT EFFECTIVE until the bucket-wide 28-day rule is re-scoped" warning stood here from
    # 2026-09-06. It was true when written and is not now.
    #
    # THE BUCKET'S RULES, read from the Cloudflare dashboard by the maintainer 2026-09-22 — three, and
    # NONE of them matches monthly/:
    #   Default Multipart Abort Rule  no prefix    aborts incomplete multipart uploads after 7d
    #   pending-cleanup               _pending_    deletes after 1 day
    #   weekly-archive-rotation       weekly/      deletes after 28 days
    # Corroborated behaviourally: the FLAT archive 2026-W34/ (created 2026-08-22) was still
    # present at 31 days, confirmed by a direct R2 API listing rather than an HTTP 200 through
    # Cloudflare, which an edge cache could serve for a deleted object.
    #
    # ⚠ monthly/ ITSELF HAS NOT YET AGED PAST 28 DAYS: monthly/2026-09 was written 2026-09-12, so
    # its own test lands 2026-10-10. That check is KEPT as corroboration of the dashboard read,
    # not as the deciding evidence it was before.
    #
    # ⚠ R4 — ARCHIVES ARE NOT REISSUED. A comment withdrawn or removed at source AFTER an archive
    # was built stays in that archive. §128/§144 suppression is a property of the BUILT artifact,
    # so it reaches every archive built after the comment is hidden and never reaches back into
    # earlier ones. That is the guarantee, not an accident, and BULK_DUMPS.md states it publicly.
    #
    promote_month(week_id, dated_prefix)   # §866: retry from the files' own week, read back every artifact; a refusal prints MONTHLY_PROMOTION_REFUSED and the run carries on



    # Upload dumps subdomain robots.txt (idempotent each run).
    if DUMPS_ROBOTS_TXT.exists():
        s3_upload_file(DUMPS_ROBOTS_TXT, "robots.txt")
    else:
        log(f"WARNING: {DUMPS_ROBOTS_TXT} not found; skipped robots.txt upload.")

    log("=" * 70)
    log(f"Bulk dumps run complete — week_id={week_id}")
    log(f"  Current pointer: {DUMPS_BASE_URL}/manifest.json")
    # ⚠ was `/{week_id}/manifest.json` — the PRE-restructure flat path, which 404s. The operator
    # reading this line at the end of a run was being handed a dead URL for the thing just built.
    log(f"  Dated archive:   {DUMPS_BASE_URL}/{dated_prefix}manifest.json")
    log("=" * 70)
    print("DUMPS_OK", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
