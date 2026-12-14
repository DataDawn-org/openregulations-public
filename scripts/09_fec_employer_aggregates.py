#!/usr/bin/env python3
"""
Build FEC employer aggregate tables from the raw fec.db.

Produces fec_employers.db with NO individual names or personal info —
just employer-level rollups of campaign contributions.

REWRITE (2026-07-11, spec: working-docs/fec_reaggregate_rebuild_spec_2026-07-10.md §0):
  - suffix-PRESERVING normalization (canonicalize LLC/INC-class suffixes, never strip)
  - conduit tier-1 exclusion on totals + occupations (ActBlue/WinRed only — curated
    allowlist, each verified ccl=0; never auto-enumerate from 15E other_id)
  - 22Y refunds excluded from all aggregation inputs (ruled: never summed positive;
    exclusion over netting — a refund has no principled employer/cycle attribution)
  - per-employer per-cycle sums retained internally (ratify census $-line + priority)
  - COUNT(DISTINCT contributor name) computed internally, NEVER written to the output DB
  - EXCLUDE list widened with typo/placeholder patterns + standing junk flag (#321)
  - input guard BEFORE any output mutation; output built to .new + atomic rename
  - A7 FTS-membership (v2, 2026-07-12): the real r11 arbiter (fec_identity) decides FTS
    MEMBERSHIP, not table membership. Person-shaped keys STAY in every aggregate table;
    fec_employer_fts indexes only org-confirmed keys (NOT net-caught, OR net-caught with
    eff<=0.1). One corpus scan → self/family/other via fec_identity.match_row → fts_eligible.
    Build-time Gate 1 fail-loud (against the build's own shares); floor is a --floor param.
    Arbiter VERIFIED GREEN vs the real DB: gate1_realdb_2026-07-12.py (person-FN 0/26,
    org-FP 0/40 on scorable controls).

⚠ DEPLOYABLE BUILD IS GATED (BUILD_UNBLOCKED=False) pending maintainer ratification of the
  corpus-derived NOUNS — building fec_employer_fts with today's fec_identity.NOUNS excludes
  real operating businesses from search (magnitude under measurement — see the corrected
  uncapped census; the first estimate was cap-inflated). Sequence (SWEEP RESULT): ratify the
  NOUNS additions maintainer approves → re-run Gate 1 → floor decision → this build. Legal-suffix
  tokens are NOT added (r11/§3 r4 — a suffix alone doesn't make an eponym a business).
  Receipts: working-docs/fec_selfmatch_reference_2026-07-11/A7_arbiter_nouns_gap_findings_
  2026-07-12.md, nouns_candidates_2026-07-12.tsv.

Usage:
    python3 09_fec_employer_aggregates.py                  # aborts: build gated (see above)
    python3 09_fec_employer_aggregates.py --dev-unpoliced  # local inspection build to a
                                                           # dev-named output; never deployable
    python3 09_fec_employer_aggregates.py --floor N        # net lexicon count floor (A8)
"""

import argparse
import json
import os
import re
import sqlite3
import time
import sys
from pathlib import Path

import fec_identity as fi   # v2 (2026-07-12): the real r11 net + arbiter + fts_eligible,
                            # verified GREEN vs the real DB (gate1_realdb_2026-07-12.py:
                            # person-FN 0/26, org-FP 0/40 on scorable controls, floor 3).
                            # NOUNS/CORP live in fec_identity — expanding them is a maintainer
                            # ratification that this module picks up automatically (import).

PROJECT_DIR = Path(__file__).resolve().parent.parent
FEC_DB = PROJECT_DIR / "fec.db"
OUT_DB = PROJECT_DIR / "fec_employers.db"
DEV_OUT_DB = PROJECT_DIR / "fec_employers_UNPOLICED_dev.db"  # --dev-unpoliced target; never deployed
INTERNAL_DB = PROJECT_DIR / "fec_employers_internal.db"  # per-cycle sums + donor counts; NEVER deploy
STATE_FILE = PROJECT_DIR / "fec" / "employer_aggregates_state.json"  # last-good source counts
RATIFY_FILE = PROJECT_DIR / "fec" / "employer_identity_ratifications.json"  # persisted allow/deny

EXPECTED_CYCLES = list(range(2010, 2028, 2))  # [2010 .. 2026]

# ── Identity policy: A7 FTS-MEMBERSHIP via the real r11 arbiter (v2, 2026-07-12) ──
# A7 pivot (spec ADDENDUM A7): the arbiter decides FTS MEMBERSHIP, not table membership.
# Person-shaped keys STAY in totals/to_candidate/to_party; they are EXCLUDED from
# fec_employer_fts iff net-caught AND eff>0.1. Everything else is INDEXED. Nothing is
# deleted from any table. The net (fi.is_name over the in-corpus first-name lexicon) and
# arbiter (fi.match_row → eff_share → fts_eligible) are in fec_identity, Gate-1-verified.
#
# ⚠ BUILD IS NOT UNBLOCKED YET (do not remove this gate without maintainer):
#   1. NOUNS vocabulary gap — building the FTS with today's fec_identity.NOUNS bakes in
#      ~5,900+ org-FP (real businesses excluded from search: TYSON FOODS, MOLINA HEALTHCARE
#      …). Receipts: working-docs/fec_selfmatch_reference_2026-07-11/
#      A7_arbiter_nouns_gap_findings_2026-07-12.md. The corpus-derived NOUNS proposal
#      (nouns_candidates_2026-07-12.tsv, 999 words) is a LOCKED-RULE change awaiting maintainer's
#      ratification; the SWEEP RESULT sequence is: expand+ratify NOUNS → re-run Gate 1 →
#      floor decision → THEN this build.
#   2. Full build writes fec_employers.db — a corpus write outside a wired script; announce
#      per CLAUDE.md corpus-write rule, do not run silently.
# BUILD_UNBLOCKED stays False until (1) is ratified; --dev-unpoliced still builds a local
# inspection copy (unpoliced) for wiring checks.
BUILD_UNBLOCKED = True  # A13 ratified 2026-07-12 (maintainer); vocabulary in fec_identity.NOUNS


def load_lexicon_for_build(floor):
    """In-corpus first-name lexicon at the given floor (spec A8 — floor is a PARAMETER)."""
    return fi.load_lexicon(floor)


def compute_key_shares(src, net_keys, floor):
    """ONE streaming pass over the corpus → self/family/other per NET (person-shaped) key.

    Keys are normalize_employer(employer) (suffix-preserving, matching the aggregation).
    Only rows whose normalized key is in net_keys are classified (fi.match_row is the
    per-row cost; most rows are skipped by the O(1) membership check). Same input filter as
    the aggregation (non-22Y, non-conduit). Returns {key: (self, family, other)}."""
    shares = {k: [0, 0, 0] for k in net_keys}
    distinct = {k: set() for k in net_keys}      # distinct donor names (Layer-1 needs it)
    conduit_sql = ",".join(f"'{c}'" for c in CONDUIT_COMMITTEES)
    n = 0
    t0 = time.time()
    cur = src.execute(f"""
        SELECT employer, name FROM fec_individual_contributions
        WHERE employer IS NOT NULL AND employer != ''
          AND transaction_tp != '22Y'
          AND cmte_id NOT IN ({conduit_sql})
    """)
    for employer, name in cur:
        n += 1
        if n % 25_000_000 == 0:
            log(f"  arbiter share scan: {n:,} rows ({time.time()-t0:.0f}s)")
        key = normalize_employer(employer)
        acc = shares.get(key)
        if acc is None:
            continue
        if not name:
            acc[2] += 1
            continue
        nm = name.upper()
        distinct[key].add(nm)
        c = fi.match_row(key, nm)
        if c == 2:
            acc[0] += 1
        elif c == 1:
            acc[1] += 1
        else:
            acc[2] += 1
    log(f"  arbiter share scan complete: {n:,} rows, {len(net_keys):,} net keys "
        f"({time.time()-t0:.0f}s)")
    return {k: (v[0], v[1], v[2], len(distinct[k])) for k, v in shares.items()}


def build_time_gate1(shares, lex, distinct_k):
    """Run the preserved control sets through the SHIPPING (layered) rule, from the build's own
    scan. person-FN>0 or org-FP>0 → SystemExit (fail loud before any FTS is populated). A
    control absent from this build's keys (0 corpus rows) is UNSCORABLE and reported by name,
    never silently dropped (matches gate1_realdb_2026-07-12.py)."""
    def shares_fn(control):
        return shares.get(normalize_employer(control), (0, 0, 0, 0))
    fn = fp = np_ = no_ = 0
    fnd, fpd, unp, uno = [], [], [], []
    for k in fi.PERSONS:
        nk = normalize_employer(k)
        s, f_, o, dist = shares_fn(k)
        if s + f_ + o == 0:
            unp.append(k); continue
        np_ += 1
        if fi.fts_eligible_layered(nk, fi.is_name(nk, lex), s, f_, o, dist, distinct_k):
            fn += 1; fnd.append(k)
    for k in fi.ORGS:
        nk = normalize_employer(k)
        s, f_, o, dist = shares_fn(k)
        if s + f_ + o == 0:
            uno.append(k); continue
        no_ += 1
        if not fi.fts_eligible_layered(nk, fi.is_name(nk, lex), s, f_, o, dist, distinct_k):
            fp += 1; fpd.append(k)
    log(f"  build-time Gate 1: person-FN={fn}/{np_}, org-FP={fp}/{no_} "
        f"(unscorable: {len(unp)} persons, {len(uno)} orgs — reported, not dropped)")
    if unp or uno:
        log(f"    unscorable persons: {unp}")
        log(f"    unscorable orgs:    {uno}")
    if fn or fp:
        log(f"🛑 BUILD-TIME GATE 1 FAILED — person-FN={fnd}  org-FP={fpd}")
        sys.exit(7)
    log("  build-time Gate 1 GREEN (no person indexed, no org excluded on scorable controls)")


def load_ratifications():
    """Persisted human allow/deny list for RATIFY keys (r14: absent → suppress)."""
    if RATIFY_FILE.exists():
        with open(RATIFY_FILE) as f:
            return json.load(f)
    return {}


# ── Employers to exclude (self-reported non-employers / junk) ─────────────
EXCLUDE_EMPLOYERS = {
    'NONE', 'N/A', 'NA', 'RETIRED', 'SELF-EMPLOYED', 'SELF EMPLOYED', 'SELF',
    'NOT EMPLOYED', 'NOT-EMPLOYED', 'UNEMPLOYED', 'HOMEMAKER', 'STUDENT',
    'INFORMATION REQUESTED', 'INFORMATION REQUESTED PER BEST EFFORTS',
    'REQUESTED', 'REFUSED', 'DISABLED', 'ENTREPRENEUR',
    'CORPORATION', 'COMPANY', 'BUSINESS', 'EMPLOYER', 'PRIVATE',
    'VARIOUS', 'MULTIPLE', 'OTHER', 'SAME', 'SAME AS ABOVE',
    # Widened 2026-07-11 (spec §0 step 4; receipts inbox R8b — observed slip-throughs):
    'SELF EMLOYED', 'EDUCATOR', 'SEMI-RETIRED', 'SEMI RETIRED', 'MY BUSINESS',
    'NONNONEE', 'NONE NONE', 'SELFEMPLOYED', 'SELF EMPLOYEED', 'SELF-EMPLOYEED',
}

# Typo/placeholder shapes the exact-match set can't enumerate (same receipts).
EXCLUDE_PATTERNS = [
    re.compile(r'^UNASSIGNED EMPLOYER'),
    re.compile(r'^SELF[\s\-]*(EMPLOYED|EMPLOYEED|EMPLOYE|EMLOYED|EMPOLYED|EMPLYED|EMPLOYD)$'),
    re.compile(r'^N[O0]N+[\s\-]*E+$'),          # NONNEE / NONNONEE-class
    re.compile(r'^(NOT|NO)[\s\-]*EMPLOY'),
    re.compile(r'^SEMI[\s\-]*RETIRED$'),
]


def is_excluded_employer(norm_emp):
    if norm_emp in EXCLUDE_EMPLOYERS:
        return True
    return any(p.match(norm_emp) for p in EXCLUDE_PATTERNS)


# ── Conduit tier-1 exclusion (spec §1, RULED 2026-07-10 r4) ───────────────
# ActBlue + WinRed ONLY: pure transaction conduits; excluding their conduit-side
# rows removes the earmark double-count from totals/occupations. Tier-2 hybrids
# REJECTED (would over-remove non-earmarked receipts). to_candidate/to_party are
# untouched by construction (conduits have ccl=0 → INNER JOIN contributes zero
# rows), so the filter is applied ONLY where the ruling says.
# 🚨 CURATED allowlist: any future addition must be re-verified ccl=0 across all
# cycles first — behavioral auto-enumeration from 15E other_id pulls in candidate
# committees (ccl>0) and corrupts to_candidate.
CONDUIT_COMMITTEES = {'C00401224', 'C00694323'}  # ACTBLUE, WINRED

MIN_DONATIONS_EMPLOYER = 10   # min donations for employer_totals (pre-existing shape)
MIN_DONATIONS_CANDIDATE = 5   # min donations for employer_to_candidate (pre-existing shape)

# Junk-flag thresholds (#321 standing check: logged, never gating)
JUNK_FLAG_MIN_NAMES = 200

# ── Employer name normalization: suffix-PRESERVING (spec §3 r4) ───────────
# Canonicalize suffix spelling variants to one token, never drop them:
# "FAHR LLC" / "FAHR, LLC." / "Fahr L.L.C." → "FAHR LLC"; bare "FAHR" stays a
# SEPARATE key (ruled: stop manufacturing bare names from eponymous entities;
# suffixed-vs-bare non-merge is an expected, accepted consequence).
_SUFFIX_CANON = [
    (re.compile(r',?\s*\b(LLC|L\.L\.C\.?)\s*\.?\s*$', re.IGNORECASE), 'LLC'),
    (re.compile(r',?\s*\b(INC\.?|INCORPORATED)\s*$', re.IGNORECASE), 'INC'),
    (re.compile(r',?\s*\b(CORP\.?|CORPORATION)\s*$', re.IGNORECASE), 'CORP'),
    (re.compile(r',?\s*\b(CO\.?|COMPANY)\s*$', re.IGNORECASE), 'CO'),
    (re.compile(r',?\s*\b(LTD\.?|LIMITED)\s*$', re.IGNORECASE), 'LTD'),
    (re.compile(r',?\s*\b(LP|L\.P\.?)\s*$', re.IGNORECASE), 'LP'),
    (re.compile(r',?\s*\b(LLP|L\.L\.P\.?)\s*$', re.IGNORECASE), 'LLP'),
    (re.compile(r',?\s*\b(PLC|P\.L\.C\.?)\s*$', re.IGNORECASE), 'PLC'),
    (re.compile(r',?\s*\b(PLLC|P\.L\.L\.C\.?)\s*$', re.IGNORECASE), 'PLLC'),
    (re.compile(r',?\s*\b(PC|P\.C\.?)\s*$', re.IGNORECASE), 'PC'),
    (re.compile(r',?\s*\b(PA|P\.A\.?)\s*$', re.IGNORECASE), 'PA'),
    (re.compile(r',?\s*\b(NA|N\.A\.?)\s*$', re.IGNORECASE), 'NA'),
]
_CLEAN_PATTERN = re.compile(r'[.,\s]+$')


def normalize_employer(name):
    """Uppercase, collapse whitespace, canonicalize (never strip) legal suffixes."""
    n = name.upper().strip()
    suffixes = []
    changed = True
    while changed:
        changed = False
        for pat, canon in _SUFFIX_CANON:
            m = pat.search(n)
            if m:
                n = n[:m.start()]
                suffixes.append(canon)
                changed = True
                break
    n = _CLEAN_PATTERN.sub('', n)
    n = re.sub(r'\s+', ' ', n).strip()
    if suffixes:
        # innermost suffix last in scan order → restore outermost-last order
        n = (n + ' ' + ' '.join(reversed(suffixes))).strip()
    return n


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


# ── Input guard (spec §0 step 4: input-empty guard; relative, not hardcoded) ──
# No bootstrap constant: with no state file this guard REFUSES outright (a magic
# floor would fire exactly on the first post-wipe run and pass a half-loaded
# corpus). The state file is written by a verified load — the reload driver
# (working-docs/reload_indiv_2026-07-11.py) writes it only after its per-cycle
# zip-line-vs-DB-row validation goes GREEN — or by a human, explicitly.


def validate_source(src):
    """Abort (SystemExit 5) if the source table is empty, missing a cycle, or
    shrunk >10% vs the counts recorded by the last verified load."""
    log("Input guard: validating fec_individual_contributions...")
    counts = dict(src.execute(
        "SELECT cycle, COUNT(*) FROM fec_individual_contributions GROUP BY cycle"
    ).fetchall())
    total = sum(counts.values())
    problems = []
    for cyc in EXPECTED_CYCLES:
        if counts.get(cyc, 0) == 0:
            problems.append(f"cycle {cyc} has ZERO rows")
    if STATE_FILE.exists():
        with open(STATE_FILE) as f:
            last = json.load(f).get("source_cycle_counts", {})
        for cyc_s, prev in last.items():
            cur = counts.get(int(cyc_s), 0)
            if cur < prev * 0.9:
                problems.append(
                    f"cycle {cyc_s} shrank {prev:,} → {cur:,} (<0.9× last good load)")
    else:
        problems.append(
            f"no state file at {STATE_FILE} — this guard has no verified baseline. "
            "Bootstrap explicitly: run the verified reload "
            "(working-docs/reload_indiv_2026-07-11.py writes the state file on GREEN) "
            "or create the file by hand after independently verifying the source")
    if problems:
        log("🛑 INPUT GUARD FAILED — refusing to aggregate:")
        for p in problems:
            log(f"    - {p}")
        log("  (a premature 09 run against an empty/partial source is the failure "
            "mode this guard exists for — see spec §0 step 3)")
        sys.exit(5)
    log(f"  source OK: {total:,} rows across {len(counts)} cycles")
    return counts


def write_state(source_counts):
    STATE_FILE.parent.mkdir(exist_ok=True)
    # Atomic (queue #403): plain "w" truncates in place, so a crash mid-write
    # leaves partial JSON and the unguarded json.load() above then raises on
    # EVERY subsequent run -- the script dies, and per the pipeline contract a
    # download-script failure logs without aborting, so this source silently
    # stops updating. That is the decisions_log §23 staleness shape. tmp+replace
    # matches the pattern already used by 03_regs_gov_comments and the 990
    # backfills; this file was simply inconsistent with it.
    _tmp = str(STATE_FILE) + ".tmp"
    with open(_tmp, "w") as f:
        json.dump({
            "written": time.strftime("%Y-%m-%d %H:%M:%S"),
            "source_cycle_counts": {str(k): v for k, v in sorted(source_counts.items())},
        }, f, indent=1)
        f.flush()
        os.fsync(f.fileno())
    os.replace(_tmp, STATE_FILE)
    log(f"State written: {STATE_FILE}")


def build_internal(src, internal):
    """Per-employer per-cycle sums + distinct contributor-name counts.

    Internal only (spec §3: donor-name counts are computed in the aggregation
    pass and never published; per-cycle sums serve the ratify census $-line).
    Also emits the #321 junk flags (logged, not gating).
    """
    log("Internal pass: per-employer per-cycle sums + distinct-name counts...")
    internal.execute("DROP TABLE IF EXISTS employer_cycle_stats")
    internal.execute("""
        CREATE TABLE employer_cycle_stats (
            employer TEXT,
            cycle INTEGER,
            donation_count INTEGER,
            total_amount INTEGER,
            distinct_names INTEGER,       -- NEVER copy into fec_employers.db
            PRIMARY KEY (employer, cycle)
        )
    """)
    t0 = time.time()
    rows = src.execute(f"""
        SELECT
            normalize_employer(employer) AS norm_emp,
            cycle,
            COUNT(*),
            CAST(SUM(transaction_amt) AS INTEGER),
            COUNT(DISTINCT UPPER(name))
        FROM fec_individual_contributions
        WHERE employer IS NOT NULL AND employer != ''
          AND transaction_tp != '22Y'
          AND cmte_id NOT IN ({','.join(f"'{c}'" for c in CONDUIT_COMMITTEES)})
        GROUP BY normalize_employer(employer), cycle
    """)
    n = 0
    batch = []
    for r in rows:
        if r[0] and len(r[0]) > 1 and not is_excluded_employer(r[0]):
            batch.append(r)
            n += 1
            if len(batch) >= 50000:
                internal.executemany(
                    "INSERT OR REPLACE INTO employer_cycle_stats VALUES (?,?,?,?,?)", batch)
                batch = []
    if batch:
        internal.executemany(
            "INSERT OR REPLACE INTO employer_cycle_stats VALUES (?,?,?,?,?)", batch)
    internal.commit()
    log(f"  {n:,} employer-cycle rows ({time.time()-t0:.0f}s)")

    # #321 standing junk flag: generic-shaped string + business-sized distinct-name
    # count = placeholder signature. Logged for the DQ-audit review, never gating.
    flags = internal.execute(f"""
        SELECT employer, SUM(distinct_names) AS names, SUM(donation_count) AS dons
        FROM employer_cycle_stats
        WHERE employer NOT LIKE '% %'
        GROUP BY employer
        HAVING SUM(distinct_names) >= {JUNK_FLAG_MIN_NAMES}
        ORDER BY names DESC LIMIT 200
    """).fetchall()
    if flags:
        flag_file = PROJECT_DIR / "working-docs" / f"junk_employer_flags_{time.strftime('%Y-%m-%d')}.txt"
        with open(flag_file, "w") as f:
            f.write("# 321 junk-candidate flags: single-token employer keys with "
                    f">={JUNK_FLAG_MIN_NAMES} distinct contributor names (review, not gate)\n")
            for emp, names, dons in flags:
                f.write(f"{names:>8}  {dons:>10}  {emp}\n")
        log(f"  #321 flags: {len(flags)} single-token high-name keys → {flag_file.name}")


def fts_eligible_keys(all_keys, net_keys, shares, lex, distinct_k):
    """FTS membership under the LAYERED rule (spec A9): a person-shaped key is EXCLUDED iff
    eff>0.1 AND distinct_donor_names<=distinct_k (Layer 1 publishes high-distinct large firms
    regardless of form). All non-net keys (orgs) eligible. Nothing removed from any table.

    Optional corrections layer: load_ratifications() may flip individual keys (rare,
    incremental, per A7 consequence 3 — corrections when noticed, not a gate)."""
    ratify = load_ratifications()  # {key: 'PUBLISH'|'EXCLUDE'} — optional, usually empty
    elig = set()
    n_excl = 0
    for k in all_keys:
        if k not in net_keys:
            elig.add(k)
            continue
        s, f_, o, dist = shares.get(k, (0, 0, 0, 0))
        ok = fi.fts_eligible_layered(k, True, s, f_, o, dist, distinct_k)
        override = ratify.get(k)
        if override == 'PUBLISH':
            ok = True
        elif override == 'EXCLUDE':
            ok = False
        if ok:
            elig.add(k)
        else:
            n_excl += 1
    log(f"  FTS eligibility: {len(elig):,} indexed, {n_excl:,} excluded (person-shaped ∧ "
        f"eff>0.1); all {len(all_keys):,} keys remain in the aggregate tables")
    return elig


# ── FOURTH GUARD (maintainer 2026-07-12) ──────────────────────────────────────────────────────
# The 05_build [1%,5%] exclusion band watches TOTAL exclusion; it is BLIND to the size of the
# set that actually carries the privacy weight: person-shaped keys Layer 1 PUBLISHES despite
# their form — is_person_shaped ∧ distinct_donor_names > K ∧ fts_eligible. This guard watches
# that set with an observed-value band. It lives HERE, not on the served table: §3 (line ~333)
# forbids publishing donor-name counts, so the distinct-derived signal must NOT become a
# fec_employers.db column. Fires build-time on the in-memory arbiter output; writes a NON-served
# read-list for maintainer's Gate-2 scan (same class as the #321 junk flags — internal, never deployed).
PERSON_PUBLISHED_BAND = (2521, 7563)   # MINTED 2026-07-13 from the re-run's observed N=5,042
# (person_shaped ∧ distinct>25 ∧ fts_eligible) at K=25, band ≈0.5×–1.5× (snapshot, collapse detector).
# ⚠ TIED TO K=25: if maintainer raises DISTINCT_OVERRIDE_K at ratification, N shrinks — RE-MINT from the new N.


def person_published_count(net_keys, eligible, shares, distinct_k):
    """Return (N, keys) for person_shaped ∧ distinct>distinct_k ∧ fts_eligible, keys sorted by
    distinct desc (for the read-list). Pure — takes the arbiter's in-memory structures."""
    hits = [k for k in net_keys
            if k in eligible and shares.get(k, (0, 0, 0, 0))[3] > distinct_k]
    hits.sort(key=lambda k: -shares.get(k, (0, 0, 0, 0))[3])
    return len(hits), hits


def assert_person_published_band(n_pp, band):
    """Fail-loud fourth guard. Returns True if enforced-and-passed, False if band is UNMINTED
    (caller logs the N + a 'mint me' note). Raises SystemExit(5) if N is outside a minted band."""
    if band is None:
        return False
    lo, hi = band
    if not (lo <= n_pp <= hi):
        log(f"  ✗ FOURTH GUARD: person-shaped published N={n_pp:,} OUTSIDE band [{lo:,},{hi:,}] — "
            "Layer-1 person-shaped population drifted (K change / arbiter regression / vocab).")
        raise SystemExit(5)
    return True


_LEGAL_SUFFIX_TOKENS = {'LLC', 'INC', 'CORP', 'CO', 'LTD', 'LP', 'LLP', 'PLC', 'PLLC',
                        'PC', 'PA', 'NA'}


def assert_no_suffix_artifact(dev=False):
    """A7 consequence 5: the ONE class DataDawn manufactured was a BARE person name produced by
    STRIPPING a legal suffix (old normalize: JANE DOE LLC → JANE DOE, where 'already public' is
    literally false). The suffix-PRESERVING normalize prevents it BY CONSTRUCTION — a suffixed
    employer keeps its suffix token. This asserts that PRESERVATION property: normalize must
    never drop a legal suffix.

    It does NOT flag a retained-suffix key (JANE DOE LLC) as an artifact: whether such a key is
    person- or business-shaped is r11's business-form ruling — and §3 r4 rules that a legal
    suffix does NOT by itself make an eponymous name a business (a single-member LLC is the
    self-employed-individual vehicle). Adding LLC/INC/… to the org-vocabulary would flip those
    to publish, contradicting r11 for exactly the self-employed class; that is maintainer's ruling,
    NOT this build's, and is NOT done here."""
    cases = ["JANE DOE LLC", "JANE DOE, L.L.C.", "SMITH INC", "SMITH INCORPORATED",
             "ACME CORP", "ACME CORPORATION", "DOE CO", "DOE COMPANY", "X LTD", "X LIMITED",
             "Y LP", "Z LLP", "W PLLC", "V PLC", "U PC", "T PA", "JOHN SMITH L.L.C",
             "MARY JONES, INC."]
    bad = [(c, normalize_employer(c)) for c in cases
           if not normalize_employer(c).split()
           or normalize_employer(c).split()[-1] not in _LEGAL_SUFFIX_TOKENS]
    if bad:
        log(f"🛑 suffix-artifact (construction): normalize STRIPPED a legal suffix → manufactures "
            f"bare names (A7 §5): {bad}")
        sys.exit(8)  # hard correctness invariant — abort even in dev
    log("  suffix-artifact check: normalize preserves all legal suffixes (no manufactured bare "
        "names; §3 r4). Person/business shape of retained-suffix keys is r11's ruling, not this.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dev-unpoliced", action="store_true",
                        help="build a local inspection output WITHOUT the FTS-eligibility "
                             "filter (writes to fec_employers_UNPOLICED_dev.db; never "
                             "deployable)")
    parser.add_argument("--floor", type=int, default=fi.DEFAULT_FLOOR,
                        help="first-name lexicon count floor for the net (spec A8 — a "
                             f"PARAMETER; default {fi.DEFAULT_FLOOR})")
    parser.add_argument("--distinct-k", type=int, default=fi.DISTINCT_OVERRIDE_K,
                        help="Layer-1 distinct-donor override threshold (spec A9; maintainer "
                             f"ratified {fi.DISTINCT_OVERRIDE_K})")
    args = parser.parse_args()

    if not FEC_DB.exists():
        print(f"ERROR: {FEC_DB} not found. Run 08_fec_campaign_finance.py first.")
        sys.exit(1)

    log(f"Source: {FEC_DB} ({FEC_DB.stat().st_size / 1e9:.1f} GB)")
    lex = load_lexicon_for_build(args.floor)
    log(f"Net lexicon: {len(lex):,} first-name tokens at floor {args.floor}")

    src = sqlite3.connect(f"file:{FEC_DB}?mode=ro", uri=True)
    src.execute("PRAGMA cache_size = -2000000")  # 2GB cache
    src.create_function("normalize_employer", 1, normalize_employer)

    # Guard FIRST — before any output-side mutation (spec §0 step 3/4).
    source_counts = validate_source(src)

    # Deployable build is gated on maintainer's NOUNS ratification (see BUILD_UNBLOCKED note
    # above) — building the FTS with today's NOUNS bakes in ~5,900+ org-FP. --dev-unpoliced
    # still builds a local inspection copy for wiring checks.
    if not BUILD_UNBLOCKED and not args.dev_unpoliced:
        log("🛑 ABORT: deployable build gated — the corpus-derived NOUNS expansion "
            "(nouns_candidates_2026-07-12.tsv, 999 words) is a LOCKED-RULE change awaiting "
            "maintainer ratification; building fec_employer_fts with today's fec_identity.NOUNS "
            "excludes ~5,900+ real businesses from search (see A7_arbiter_nouns_gap_findings"
            "_2026-07-12.md). Sequence: ratify NOUNS → re-run Gate 1 → floor → this build. "
            "Use --dev-unpoliced for a local inspection build.")
        sys.exit(6)

    # Load bioguide crosswalk into memory
    crosswalk = {}
    for row in src.execute("SELECT fec_candidate_id, bioguide_id FROM fec_candidate_crosswalk"):
        crosswalk[row[0]] = row[1]
    log(f"Loaded {len(crosswalk):,} FEC→bioguide mappings")

    # ── Source indexes if missing ─────────────────────────────────────────
    log("Checking indexes on fec_individual_contributions...")
    existing = {r[1] for r in src.execute("PRAGMA index_list(fec_individual_contributions)").fetchall()}
    needed_indexes = {
        "idx_indiv_employer": "CREATE INDEX IF NOT EXISTS idx_indiv_employer ON fec_individual_contributions(UPPER(employer))",
        "idx_indiv_cmte_cycle": "CREATE INDEX IF NOT EXISTS idx_indiv_cmte_cycle ON fec_individual_contributions(cmte_id, cycle)",
    }
    missing = [k for k in needed_indexes if k not in existing]
    if missing:
        src.close()
        log(f"Creating {len(missing)} indexes (this may take a while on 100M+ rows)...")
        src_rw = sqlite3.connect(str(FEC_DB))
        src_rw.execute("PRAGMA journal_mode = WAL")
        src_rw.execute("PRAGMA cache_size = -2000000")
        for name in missing:
            t0 = time.time()
            log(f"  Creating {name}...")
            src_rw.execute(needed_indexes[name])
            src_rw.commit()
            log(f"  {name} done ({time.time()-t0:.0f}s)")
        src_rw.close()
        src = sqlite3.connect(f"file:{FEC_DB}?mode=ro", uri=True)
        src.execute("PRAGMA cache_size = -2000000")
        src.create_function("normalize_employer", 1, normalize_employer)

    # ── Internal per-cycle pass (also runs the #321 junk flags) ───────────
    if INTERNAL_DB.exists():
        INTERNAL_DB.unlink()
    internal = sqlite3.connect(str(INTERNAL_DB))
    internal.execute("PRAGMA journal_mode = WAL")
    build_internal(src, internal)

    # ── Build output to .new, atomic rename at the end ────────────────────
    target = DEV_OUT_DB if args.dev_unpoliced else OUT_DB
    build_path = Path(str(target) + ".new")
    for suf in ("", "-wal", "-shm"):
        p = Path(str(build_path) + suf)
        if p.exists():
            p.unlink()
    out = sqlite3.connect(str(build_path))
    out.execute("PRAGMA journal_mode = WAL")
    out.execute("PRAGMA synchronous = NORMAL")
    out.execute("PRAGMA cache_size = -500000")

    exclude_sql = ",".join(f"'{e}'" for e in EXCLUDE_EMPLOYERS)
    conduit_sql = ",".join(f"'{c}'" for c in CONDUIT_COMMITTEES)

    # v2 (A7): tables carry ALL keys — person-shaped keys STAY (only FTS membership is
    # filtered, below). key_ok is now just the junk/length exclusion, NO identity suppression.
    def key_ok(emp):
        return bool(emp) and len(emp) > 1 and not is_excluded_employer(emp)

    # ── fec_employer_totals (lifetime rollup; conduit + 22Y excluded) ─────
    log("Building fec_employer_totals...")
    out.execute("""
        CREATE TABLE fec_employer_totals (
            employer TEXT PRIMARY KEY,
            donation_count INTEGER,
            total_amount INTEGER,
            avg_amount INTEGER,
            unique_states INTEGER,
            min_cycle INTEGER,
            max_cycle INTEGER
        )
    """)
    t0 = time.time()
    rows = src.execute(f"""
        SELECT
            normalize_employer(employer) AS norm_emp,
            COUNT(*) AS donation_count,
            CAST(SUM(transaction_amt) AS INTEGER) AS total_amount,
            CAST(AVG(transaction_amt) AS INTEGER) AS avg_amount,
            COUNT(DISTINCT state) AS unique_states,
            MIN(cycle) AS min_cycle,
            MAX(cycle) AS max_cycle
        FROM fec_individual_contributions
        WHERE employer IS NOT NULL AND employer != ''
          AND transaction_tp != '22Y'
          AND cmte_id NOT IN ({conduit_sql})
          AND UPPER(employer) NOT IN ({exclude_sql})
        GROUP BY normalize_employer(employer)
        HAVING COUNT(*) >= {MIN_DONATIONS_EMPLOYER}
        ORDER BY total_amount DESC
    """).fetchall()
    clean_rows = [r for r in rows if key_ok(r[0])]
    out.executemany(
        "INSERT OR IGNORE INTO fec_employer_totals VALUES (?,?,?,?,?,?,?)", clean_rows)
    out.commit()
    log(f"  {len(clean_rows):,} employers ({time.time()-t0:.0f}s)")

    # ── fec_employer_to_candidate (conduits drop via ccl INNER JOIN by
    #    construction — spec §1 leaves this query without the cmte filter) ──
    log("Building fec_employer_to_candidate...")
    out.execute("""
        CREATE TABLE fec_employer_to_candidate (
            employer TEXT,
            cand_id TEXT,
            bioguide_id TEXT,
            cand_name TEXT,
            party TEXT,
            office TEXT,
            state TEXT,
            cycle INTEGER,
            donation_count INTEGER,
            total_amount INTEGER
        )
    """)
    t0 = time.time()
    rows = src.execute(f"""
        SELECT
            normalize_employer(i.employer) AS employer,
            l.cand_id,
            c.cand_name,
            c.cand_pty_affiliation AS party,
            c.cand_office AS office,
            c.cand_office_st AS state,
            i.cycle,
            COUNT(*) AS donation_count,
            CAST(SUM(i.transaction_amt) AS INTEGER) AS total_amount
        FROM fec_individual_contributions i
        JOIN fec_candidate_committee_linkages l
            ON i.cmte_id = l.cmte_id AND i.cycle = l.cycle
        JOIN fec_candidates c
            ON l.cand_id = c.cand_id AND l.cycle = c.cycle
        WHERE i.employer IS NOT NULL AND i.employer != ''
          AND i.transaction_tp != '22Y'
          AND UPPER(i.employer) NOT IN ({exclude_sql})
        GROUP BY normalize_employer(i.employer), l.cand_id, i.cycle
        HAVING COUNT(*) >= {MIN_DONATIONS_CANDIDATE}
        ORDER BY total_amount DESC
    """).fetchall()
    enriched = []
    for r in rows:
        emp, cand_id, cand_name, party, office, state, cycle, cnt, total = r
        if key_ok(emp):
            enriched.append((emp, cand_id, crosswalk.get(cand_id), cand_name,
                             party, office, state, cycle, cnt, total))
    out.executemany(
        "INSERT INTO fec_employer_to_candidate VALUES (?,?,?,?,?,?,?,?,?,?)", enriched)
    out.commit()
    log(f"  {len(enriched):,} employer-candidate-cycle combos ({time.time()-t0:.0f}s)")
    if enriched:
        bio_linked = sum(1 for r in enriched if r[2] is not None)
        log(f"  {bio_linked:,} linked to bioguide_id ({bio_linked*100/len(enriched):.1f}%)")

    # ── fec_employer_to_party (derived) ───────────────────────────────────
    log("Building fec_employer_to_party...")
    out.execute("""
        CREATE TABLE fec_employer_to_party (
            employer TEXT,
            party TEXT,
            cycle INTEGER,
            donation_count INTEGER,
            total_amount INTEGER,
            candidate_count INTEGER
        )
    """)
    t0 = time.time()
    rows = out.execute("""
        SELECT employer, party, cycle,
               SUM(donation_count), SUM(total_amount), COUNT(DISTINCT cand_id)
        FROM fec_employer_to_candidate
        GROUP BY employer, party, cycle
        ORDER BY SUM(total_amount) DESC
    """).fetchall()
    out.executemany("INSERT INTO fec_employer_to_party VALUES (?,?,?,?,?,?)", rows)
    out.commit()
    log(f"  {len(rows):,} employer-party-cycle combos ({time.time()-t0:.0f}s)")

    # ── fec_top_occupations (conduit + 22Y excluded, spec §1) ─────────────
    log("Building fec_top_occupations...")
    out.execute("""
        CREATE TABLE fec_top_occupations (
            employer TEXT,
            occupation TEXT,
            donation_count INTEGER,
            total_amount INTEGER
        )
    """)
    t0 = time.time()
    rows = src.execute(f"""
        SELECT
            normalize_employer(employer) AS employer,
            UPPER(occupation) AS occupation,
            COUNT(*) AS donation_count,
            CAST(SUM(transaction_amt) AS INTEGER) AS total_amount
        FROM fec_individual_contributions
        WHERE employer IS NOT NULL AND employer != ''
          AND occupation IS NOT NULL AND occupation != ''
          AND transaction_tp != '22Y'
          AND cmte_id NOT IN ({conduit_sql})
          AND UPPER(employer) NOT IN ({exclude_sql})
        GROUP BY normalize_employer(employer), UPPER(occupation)
        HAVING COUNT(*) >= 10
        ORDER BY employer, donation_count DESC
    """).fetchall()
    clean_occ = [r for r in rows if key_ok(r[0])]
    out.executemany("INSERT INTO fec_top_occupations VALUES (?,?,?,?)", clean_occ)
    out.commit()
    log(f"  {len(clean_occ):,} employer-occupation combos ({time.time()-t0:.0f}s)")

    # ── Indexes ────────────────────────────────────────────────────────────
    log("Creating indexes...")
    out.execute("CREATE INDEX idx_emp_cand_employer ON fec_employer_to_candidate(employer)")
    out.execute("CREATE INDEX idx_emp_cand_cand ON fec_employer_to_candidate(cand_id)")
    out.execute("CREATE INDEX idx_emp_cand_bioguide ON fec_employer_to_candidate(bioguide_id)")
    out.execute("CREATE INDEX idx_emp_party_employer ON fec_employer_to_party(employer)")
    out.execute("CREATE INDEX idx_emp_occ_employer ON fec_top_occupations(employer)")
    out.commit()

    # ── A7 arbiter: decide FTS membership (NOT table membership) ────────────
    all_keys = [r[0] for r in out.execute("SELECT employer FROM fec_employer_totals")]
    net_keys = {k for k in all_keys if fi.is_name(k, lex)}
    log(f"Arbiter: {len(all_keys):,} keys, {len(net_keys):,} person-shaped (net-caught @ "
        f"floor {args.floor}); scanning corpus for r11 shares...")
    shares = compute_key_shares(src, net_keys, args.floor)

    # Build-time Gate 1 — fail loud BEFORE any FTS is populated (uses the build's own shares).
    build_time_gate1(shares, lex, args.distinct_k)

    # Suffix-artifact assertion (A7 consequence 5): normalize must PRESERVE legal suffixes
    # (never strip → never manufacture a bare person name). Retained-suffix keys being
    # person-shaped is r11-correct (§3 r4), NOT flagged here.
    assert_no_suffix_artifact(args.dev_unpoliced)

    # FTS membership: exclude person-shaped ∧ eff>0.1; everything else indexed. dev keeps all.
    if args.dev_unpoliced:
        eligible = set(all_keys)
        log("  ⚠ DEV: FTS indexes ALL keys (unpoliced) — not the A7 filter")
    else:
        eligible = fts_eligible_keys(all_keys, net_keys, shares, lex, args.distinct_k)

    # Persist the decision on the table (so 05_build's import can populate the served
    # fec_employer_fts WHERE fts_eligible=1). Column is metadata; the strings stay browsable.
    out.execute("ALTER TABLE fec_employer_totals ADD COLUMN fts_eligible INTEGER DEFAULT 1")
    out.executemany("UPDATE fec_employer_totals SET fts_eligible=? WHERE employer=?",
                    [(1 if k in eligible else 0, k) for k in all_keys])
    out.commit()

    # ── FOURTH GUARD (maintainer 2026-07-12): watch the person-shaped set Layer 1 publishes ──────
    # §3: NO donor-name count reaches fec_employers.db. Fires here (in-memory), writes a
    # NON-served read-list for maintainer's Gate-2 scan, enforces the band once minted.
    n_pp, pp_keys = person_published_count(net_keys, eligible, shares, args.distinct_k)
    log(f"  FOURTH GUARD — person-shaped published (person_shaped ∧ distinct>{args.distinct_k} "
        f"∧ fts_eligible): {n_pp:,}")
    if not args.dev_unpoliced:
        _rl = PROJECT_DIR / "working-docs" / f"fec_person_override_readlist_{time.strftime('%Y-%m-%d')}.txt"
        with open(_rl, "w") as _f:
            _f.write(f"# FOURTH-GUARD read-list — maintainer Gate-2 scan (A9 K={args.distinct_k}). "
                     f"person_shaped ∧ distinct>{args.distinct_k} ∧ fts_eligible=1: the names Layer 1 "
                     "places in the PUBLIC search index. INTERNAL — never served (§3).\n")
            _f.write(f"# N = {n_pp}. Ratify on sight if these read as law firms / medical practices; "
                     f"if self-employed contractors, K={args.distinct_k} is too low — raise before deploy.\n")
            _f.write("# distinct   self_n   employer_key\n")
            for _k in pp_keys:
                _s, _fa, _o, _d = shares.get(_k, (0, 0, 0, 0))
                _f.write(f"{_d:>8}   {_s:>6}   {_k}\n")
        log(f"  → fourth-guard read-list: {_rl.name} ({n_pp} keys)")
    if not assert_person_published_band(n_pp, PERSON_PUBLISHED_BAND):
        log(f"  ⚠ FOURTH-GUARD BAND UNMINTED — mint PERSON_PUBLISHED_BAND=(lo,hi) from N={n_pp:,} at "
            "Gate 2 (≈0.5×–1.5× observed, snapshot). Reports N; not yet enforcing.")

    # Standalone fec_employer_fts (A7: not external-content — a subset, populated by
    # INSERT…SELECT of the eligible set only; same shape as dockets_fts). 05_build must
    # mirror this (redefine its fec_employer_fts as standalone fts5(employer) and populate
    # WHERE fts_eligible=1, OR import this table directly).
    out.execute("CREATE VIRTUAL TABLE fec_employer_fts USING fts5(employer)")
    out.execute("INSERT INTO fec_employer_fts(employer) "
                "SELECT employer FROM fec_employer_totals WHERE fts_eligible=1")
    n_fts = out.execute("SELECT COUNT(*) FROM fec_employer_fts").fetchone()[0]
    log(f"  fec_employer_fts: {n_fts:,} eligible employers indexed "
        f"({len(all_keys)-n_fts:,} person-shaped excluded, still in the tables)")
    out.commit()

    # ── Summary ───────────────────────────────────────────────────────────
    log("=== Summary ===")
    for table in ['fec_employer_totals', 'fec_employer_to_candidate',
                  'fec_employer_to_party', 'fec_top_occupations']:
        ct = out.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
        log(f"  {table}: {ct:,}")
    per_cycle = out.execute(
        "SELECT cycle, COUNT(*) FROM fec_employer_to_candidate GROUP BY cycle ORDER BY cycle"
    ).fetchall()
    log("  to_candidate rows by cycle: " + ", ".join(f"{c}:{n:,}" for c, n in per_cycle))

    out.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    src.close()
    out.close()
    internal.close()

    # Atomic install + state write (only on full success)
    build_path.rename(target)
    for suf in ("-wal", "-shm"):
        p = Path(str(build_path) + suf)
        if p.exists():
            p.unlink()
    if not args.dev_unpoliced:
        write_state(source_counts)
    db_size = target.stat().st_size / 1e6
    log(f"Output installed: {target} ({db_size:.0f} MB)")
    log("Done — zero individual names or personal data in output.")


if __name__ == "__main__":
    main()
