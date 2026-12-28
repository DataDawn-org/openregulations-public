#!/usr/bin/env bash
#
# Master runner for APHIS Public Search Tool extraction.
#
# Phases:
#   1. Discover API action names
#   2. Extract all categories (metadata)
#   3. Download licensee list
#   4. Download PDFs (long-running, can run separately)
#   5. Build SQLite database
#
# Usage:
#   ./run_aphis.sh              # Run all phases
#   ./run_aphis.sh --skip-pdfs  # Skip PDF downloads (fastest)
#   ./run_aphis.sh --pdfs-only  # Only download PDFs
#   ./run_aphis.sh --db-only    # Only rebuild database
#   ./run_aphis.sh --resume     # Keep the extraction state: finish a run that stopped partway (default: every run
#                               # extracts afresh, the earlier state kept under a dated name)
#

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BASE_DIR="$(dirname "$SCRIPT_DIR")"
LOG_DIR="$BASE_DIR/logs"

mkdir -p "$LOG_DIR"

TIMESTAMP=$(date +%Y%m%d_%H%M%S)
LOG_FILE="$LOG_DIR/run_${TIMESTAMP}.log"

# The refusal stop (the drafting chat's call, relays datadawn green #22-#24, on the owner's July words recorded in
# decisions_log §1050: "if we get any sense they do anything to stop us we stop period"). lib/aura_client.py writes
# REFUSAL_MARKER on a 401/403/429/451 or a block page and its step exits
# REFUSED_RC; the run stops there and says so, and no later run fetches while the marker exists. The refusal goes to
# the agency through the owner (§1050); the marker is moved aside (kept, under a dated name) only on his word.
# A step whose requests end "source unavailable" too often in a row (a 5xx, a timeout or a reset; the client's 5xx
# bound, relay datadawn green #24) exits UNAVAILABLE_RC with no marker: the run stops there, and the next run starts
# as normal. Every fetching step goes through the client: 01-04 and Phase 4b (relay #23 item 2, #24 items 2-3).
# Test: selftest_aphis_refusal_stop.py.
REFUSED_RC=77
UNAVAILABLE_RC=75
REFUSAL_MARKER="$LOG_DIR/SOURCE_REFUSED.json"

# Parse arguments
SKIP_PDFS=false
PDFS_ONLY=false
DB_ONLY=false
RESUME=false

for arg in "$@"; do
    case $arg in
        --skip-pdfs) SKIP_PDFS=true ;;
        --pdfs-only) PDFS_ONLY=true ;;
        --db-only) DB_ONLY=true ;;
        --resume) RESUME=true ;;
        --help)
            echo "Usage: $0 [--skip-pdfs|--pdfs-only|--db-only] [--resume]"
            exit 0
            ;;
        *)
            echo "Unknown argument: $arg"
            exit 1
            ;;
    esac
done

log() {
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] $*" | tee -a "$LOG_FILE"
}

run_script() {
    local name="$1"
    local script="$2"
    shift 2

    log "=== Starting: $name ==="
    local start_time=$(date +%s)

    if python3 "$script" "$@" 2>&1 | tee -a "$LOG_FILE"; then
        local end_time=$(date +%s)
        local duration=$(( end_time - start_time ))
        log "=== Completed: $name (${duration}s) ==="
    else
        local exit_code=$?
        log "=== FAILED: $name (exit code $exit_code) ==="
        if [ "$exit_code" -eq "$REFUSED_RC" ]; then
            log "=== STOPPED: SOURCE REFUSED during $name — decisions_log §419: we stop; no later step runs, and no fetch runs while $REFUSAL_MARKER exists. The refusal goes to the agency through the owner (§1050). ==="
        elif [ "$exit_code" -eq "$UNAVAILABLE_RC" ]; then
            log "=== STOPPED: SOURCE UNAVAILABLE during $name — its requests ended 5xx, timed out or were reset too often in a row (the client's 5xx bound); no marker, so the next run starts as normal ==="
        fi
        return $exit_code
    fi
}

# Phase 5 and after: 05 deletes aphis.db and rebuilds it without pdf_sha256 or cert_verification, so every rebuild
# runs the certificate checker (new PDFs only; it resumes) and the populate step after it. aphis.db is what deploy.sh
# uploads as it is, so a copy is taken first and put back if 05, the checker or the populate step fails: the values
# already served are kept (owner queue 944; yellow 26875742's plan step 8; relay datadawn green #2 item 6).
# Test: selftest_aphis_cert_packet.py.
DB_FILE="$BASE_DIR/db/aphis.db"

# Put the kept copy back after a failed rebuild (purple 56fbf00a's AC1). The failed build's file and its -wal, -shm
# and -journal are moved aside together as aphis.db.failed-<time>-<pid>* (a consistent set, kept for a look, never
# deleted; one per failure, N4): a -wal
# left beside the restored file would be read into it, and the failed build would be served. "Put back" counts only
# once the file reads as the copy: the copy's bytes, no sidecar beside it, integrity ok.
FAILED_SET=""
put_back() {
    local kept="$1" want="$2" s base taken n=1
    # Each failed set is named by its own time and pid (purple 56fbf00a's N4), so a later failure never lands beside
    # an older set's -wal; every set is kept. A name already taken (any member) moves to the next free suffix, -2, -3
    # and on, and the copy is still put back (purple 74b06e3f's S1). mv -n never overwrites, and each move is checked.
    base="${DB_FILE:?}.failed-$(date +%Y%m%dT%H%M%S)-$$"
    FAILED_SET="$base"
    while :; do
        taken=""
        for s in "" "-wal" "-shm" "-journal"; do
            if [[ -e "${FAILED_SET:?}$s" ]]; then taken="${FAILED_SET}$s"; fi
        done
        if [[ -z "$taken" ]]; then break; fi
        n=$((n + 1))
        if (( n > 99 )); then
            log "PUT BACK NOT CONFIRMED: no free failed-set name after 99 tries; nothing moved"
            return 1
        fi
        log "Failed-set name taken ($(basename "$taken")); using suffix -$n"
        FAILED_SET="$base-$n"
    done
    for s in "" "-wal" "-shm" "-journal"; do
        if [[ -e "${DB_FILE:?}$s" ]]; then
            mv -n "${DB_FILE:?}$s" "${FAILED_SET:?}$s"
            if [[ -e "${DB_FILE:?}$s" ]]; then
                log "PUT BACK NOT CONFIRMED: ${DB_FILE}$s could not be moved aside without overwriting"
                return 1
            fi
        fi
    done
    mv -f "${kept:?}" "${DB_FILE:?}"
    for s in "-wal" "-shm" "-journal"; do
        if [[ -e "${DB_FILE:?}$s" ]]; then
            log "PUT BACK NOT CONFIRMED: ${DB_FILE}$s is beside the restored file"
            return 1
        fi
    done
    if [[ "$(sha256sum "$DB_FILE" | cut -d' ' -f1)" != "$want" ]]; then
        log "PUT BACK NOT CONFIRMED: aphis.db's bytes are not the kept copy's"
        return 1
    fi
    python3 - "$DB_FILE" <<'PY' || { log "PUT BACK NOT CONFIRMED: aphis.db does not read as a sound database"; return 1; }
import sqlite3, sys
c = sqlite3.connect(f"file:{sys.argv[1]}?mode=ro&immutable=1", uri=True)
ok = c.execute("PRAGMA integrity_check").fetchone()[0]
c.close()
sys.exit(0 if ok == "ok" else 1)
PY
}

# Before 05: the build about to be replaced is kept byte for byte under a dated name, read-only, never overwritten
# (user-level rule 16; green's 11-16 row; bestpractices/queue_inbox/2026-11-11_green_run_aphis_keep_dated_builds.md).
# Name: aphis.db.build-<UTC date of build_metadata's build_completed, else of the file's mtime>-<first 8 of its sha256>,
# the hand copies' form; a -wal holding frames goes with it as <name>-wal. The same bytes already kept are not copied
# again; a name taken by other bytes gets the next free suffix (-2, -3 ...). A copy that cannot be made or does not
# match stops the run here, before 05 has touched aphis.db, with a NOT KEPT line; a partial copy is moved aside as
# <name>.short-copy-<pid>. .prev stays the put-back source. To read a kept set, copy the main file and its -wal
# together into a writable folder and open the copy there (immutable=1 ignores the -wal and reads the older state).
# Test: selftest_aphis_dated_builds.py.
same_set() {   # same_set NAME MAIN_SHA WAL_SHA: NAME already holds these bytes, and this -wal (none if WAL_SHA is "")
    [[ -f "$1" && "$(sha256sum "$1" | cut -d' ' -f1)" == "$2" ]] || return 1
    [[ -n "$3" ]] || [[ ! -s "$1-wal" ]] || return 1
    if [[ -n "$3" ]]; then
        [[ -f "$1-wal" && "$(sha256sum "$1-wal" | cut -d' ' -f1)" == "$3" ]] || return 1
    fi
    return 0
}
not_kept() {   # not_kept WHY [CAND]: move a partial CAND (and CAND-wal) aside, log NOT KEPT, stop before 05
    local why="$1" cand="${2:-}" s moved="" left=""
    if [[ -n "$cand" ]]; then
        for s in "" "-wal"; do
            if [[ -e "$cand$s" ]]; then
                mv -n "$cand$s" "$cand$s.short-copy-$$" 2>/dev/null || true
                if [[ -e "$cand$s" ]]; then
                    left="$left $(basename "$cand$s")"
                else
                    moved="$moved $(basename "$cand$s").short-copy-$$"
                fi
            fi
        done
        if [[ -n "$left" ]]; then
            why="$why (could NOT be moved aside:$left; check it by hand)"
        elif [[ -n "$moved" ]]; then
            why="$why (moved aside as$moved)"
        fi
    fi
    log "NOT KEPT: $why; stopping before the rebuild (aphis.db untouched)"
    exit 1
}
keep_dated_build() {
    # Each step that can fail calls not_kept explicitly: set -e alone would stop here without a word.
    local src_sha wal_sha="" day name cand n=1
    src_sha="$(sha256sum "$DB_FILE" | cut -d' ' -f1)" || not_kept "aphis.db's sha256 could not be read"
    [[ "$src_sha" =~ ^[0-9a-f]{64}$ ]] || not_kept "aphis.db's sha256 could not be read"
    if [[ -s "$DB_FILE-wal" ]]; then
        wal_sha="$(sha256sum "$DB_FILE-wal" | cut -d' ' -f1)" || not_kept "aphis.db-wal's sha256 could not be read"
        [[ "$wal_sha" =~ ^[0-9a-f]{64}$ ]] || not_kept "aphis.db-wal's sha256 could not be read"
    fi
    if ! day="$(python3 - "$DB_FILE" <<'PY'
import datetime, os, sqlite3, sys
p, d = sys.argv[1], None
try:
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True)
    r = c.execute("SELECT value FROM build_metadata WHERE key = 'build_completed'").fetchone()
    c.close()
    if r and r[0]:
        d = datetime.datetime.strptime(r[0][:10], "%Y-%m-%d")
except (sqlite3.Error, ValueError):
    d = None
if d is None:
    d = datetime.datetime.fromtimestamp(os.stat(p).st_mtime, datetime.timezone.utc)
print(d.strftime("%Y%m%d"))
PY
)"; then
        not_kept "aphis.db's build date could not be read"
    fi
    name="$DB_FILE.build-$day-${src_sha:0:8}"
    cand="$name"
    while [[ -e "$cand" || -e "$cand-wal" ]]; do
        if same_set "$cand" "$src_sha" "$wal_sha"; then
            log "Earlier build already kept byte for byte: $(basename "$cand")"
            return 0
        fi
        n=$((n + 1))
        if (( n > 99 )); then
            not_kept "no free dated name after 99 tries"
        fi
        cand="$name-$n"
    done
    cp -n --preserve=timestamps "$DB_FILE" "$cand" || not_kept "the dated copy could not be made" "$cand"
    if [[ -n "$wal_sha" ]]; then
        cp -n --preserve=timestamps "$DB_FILE-wal" "$cand-wal" || not_kept "the dated copy's -wal could not be made" "$cand"
    fi
    if ! same_set "$cand" "$src_sha" "$wal_sha"; then
        not_kept "the dated copy did not match aphis.db's bytes" "$cand"
    fi
    chmod a-w "$cand" || not_kept "the dated copy could not be made read-only" "$cand"
    if [[ -n "$wal_sha" ]]; then
        chmod a-w "$cand-wal" || not_kept "the dated copy's -wal could not be made read-only" "$cand"
    fi
    log "Kept the earlier build byte for byte: $(basename "$cand") (sha256 $src_sha)"
}

rebuild_database() {
    local kept="" want=""
    if [[ -f "$DB_FILE" ]]; then
        keep_dated_build
        # sqlite's backup API: a consistent copy even with a WAL beside the file
        python3 - "$DB_FILE" "$DB_FILE.prev" <<'PY'
import sqlite3, sys
src = sqlite3.connect(f"file:{sys.argv[1]}?mode=ro", uri=True)
dst = sqlite3.connect(sys.argv[2])
src.backup(dst)
dst.close()
src.close()
PY
        kept="$DB_FILE.prev"
        want="$(sha256sum "$kept" | cut -d' ' -f1)"
        log "Kept a copy of aphis.db before the rebuild: $kept (sha256 $want)"
    fi
    local rc=0
    run_script "Build Database" "$SCRIPT_DIR/05_build_database.py" || rc=$?
    if [[ $rc -eq 0 ]]; then
        run_script "Certificate check" "$SCRIPT_DIR/verify_pdf_cert_match.py" || rc=$?
    fi
    if [[ $rc -eq 0 ]]; then
        run_script "Populate PDF paths, fingerprints and certificate verdicts" "$SCRIPT_DIR/populate_pdf_paths.py" || rc=$?
    fi
    if [[ $rc -ne 0 ]]; then
        if [[ -n "$kept" ]]; then
            if put_back "$kept" "$want"; then
                log "=== REBUILD FAILED (exit $rc): aphis.db put back as it was before the rebuild, and checked; the failed build is aside as $(basename "$FAILED_SET")* ==="
            else
                log "=== REBUILD FAILED (exit $rc), AND aphis.db COULD NOT BE CONFIRMED PUT BACK: do not deploy until it is checked ==="
            fi
        else
            log "=== REBUILD FAILED (exit $rc): there was no aphis.db before it to put back ==="
        fi
        exit "$rc"
    fi
}

log "APHIS extraction starting"
log "Base directory: $BASE_DIR"
log "Log file: $LOG_FILE"

if $DB_ONLY; then
    rebuild_database
    log "Done (database only)."
    exit 0
fi

# Every mode below fetches from the source: none starts while a refusal stands (the refusal stop, above).
if [ -e "$REFUSAL_MARKER" ]; then
    log "=== STOPPED: SOURCE REFUSED earlier — decisions_log §419: we stop; this run fetches nothing while $REFUSAL_MARKER exists. The refusal goes to the agency through the owner (§1050); move the marker aside (kept, under a dated name) only on his word. The marker: ==="
    head -c 1200 "$REFUSAL_MARKER" | tee -a "$LOG_FILE"
    echo | tee -a "$LOG_FILE"
    exit "$REFUSED_RC"
fi

if $PDFS_ONLY; then
    run_script "Download PDFs" "$SCRIPT_DIR/04_download_pdfs.py"
    log "Done (PDFs only)."
    exit 0
fi

# Phase 1: Discover actions
run_script "Action Discovery" "$SCRIPT_DIR/01_discover_actions.py"

# Phase 2 starts with no finished-category state (relay datadawn green #19 item 3; maintainer's decision 282, decisions_log
# §973 A2). 02_extract_all.py skips every category its state file marks completed, and nothing cleared that file
# between runs, so the 12-15 monthly logged OK and fetched no inspections. Each run sets the earlier state aside under
# the run's own stamp (the run log's), kept and never deleted (user-level rule 16); --resume keeps it in place, to
# finish a run that stopped partway. Test: selftest_aphis_fresh_state.py.
STATE_FILE="$LOG_DIR/extraction_state.json"
if $RESUME; then
    log "Extraction state: --resume, so $STATE_FILE stays as it is"
elif [[ -e "$STATE_FILE" ]]; then
    kept_state="$LOG_DIR/extraction_state.${TIMESTAMP}.json"
    if [[ -e "$kept_state" ]]; then
        log "STOP: $kept_state already exists, so the earlier extraction state was not set aside"
        exit 1
    fi
    mv -- "$STATE_FILE" "$kept_state"
    if [[ -e "$STATE_FILE" || ! -e "$kept_state" ]]; then
        log "STOP: the earlier extraction state was not set aside as $kept_state"
        exit 1
    fi
    log "Extraction state: the earlier run's kept as $kept_state; this run extracts every category afresh"
else
    log "Extraction state: none in place; this run extracts every category"
fi

# Phase 2: Extract all categories
run_script "Bulk Extraction" "$SCRIPT_DIR/02_extract_all.py"

# Phase 3: Download licensee list
run_script "Licensee List" "$SCRIPT_DIR/03_download_licensee_list.py"

# Phase 4: Download PDFs (optional)
if ! $SKIP_PDFS; then
    run_script "PDF Downloads" "$SCRIPT_DIR/04_download_pdfs.py"
fi

# Phase 4b: USDA's answers for served reports this extraction no longer lists (decisions_log §859, §862; owner
# queue 1016). Before the build, which reads them and marks a carried report "No longer posted by USDA" only on two
# answers a day apart. Its failure never stops the build: the build marks from the file as it stands. A refusal does
# stop the run (relay datadawn green #23 item 2): the build does not run, and nothing more is fetched.
rc_4b=0
run_script "Source-state lookups" "$SCRIPT_DIR/confirm_aphis_source_state.py" || rc_4b=$?
if [[ $rc_4b -eq $REFUSED_RC ]]; then
    exit "$REFUSED_RC"
elif [[ $rc_4b -ne 0 ]]; then
    log "WARNING: the source-state lookups failed (exit $rc_4b); the build marks from aphis_source_confirmations.json as it stands"
fi

# Phase 5: Build database, then the certificate check and the populate step
rebuild_database

log ""
log "=== All phases complete ==="
log "Database: $BASE_DIR/db/aphis.db"
log "Raw data: $BASE_DIR/raw/"
if ! $SKIP_PDFS; then
    log "PDFs: $BASE_DIR/pdfs/"
fi
log "Logs: $LOG_FILE"
