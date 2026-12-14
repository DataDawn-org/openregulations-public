#!/usr/bin/env python3
"""confirm_aphis_source_state.py — look up, by its own link, each served APHIS inspection report that this month's
extraction no longer lists, and record USDA's answer (decisions_log §859, §862; owner queue 1016). The build
(05_build_database.py) reads the answers and marks a carried report "No longer posted by USDA" only on two answers
given while the window was open, at least a day apart (relay datadawn green #1 item 2c: on 08-23, 52 reports that read
as deleted came back as PDFs about 20 hours later, fetch_pdfs_archival.py:39-42). The mark stands until a later
answer finds the PDF or the extraction lists the report again (relay datadawn green #3 item 2).

Why controls: USDA's links answer a takedown and a throttle the same way, HTTP 200 with a short HTML page. So each
session looks up CONTROLS reports the extraction still lists, before the candidates, again after every RECHECK_EVERY
candidate lookups, and again after the last. If any control lookup of the session is not a PDF, the window is shut and
every answer of the session is recorded with window_open false. The build never counts such a not_posted answer
toward a mark, and never lets it or an unreadable answer remove one; a PDF counts whatever the window. A failed
control also ends the candidate phase at once (purple ac1bc2f6's N6): no not-posted answer of the session could count,
and USDA answers a throttle with the same page. The controls are the listed links that never failed as a control
first, then the rest by their latest failure, oldest first; each session records its control links and the ones that
failed, so one broken listed link shuts one session, not every session (purple's C6 (a)). With fewer than CONTROLS
listed reports there is nothing to judge the window by, and with no candidate there is nothing to look up; either way
no request is made.

Bounds (purple ac1bc2f6's conditions C1-C3, governance 7d826c8f): at most MAX_LOOKUPS candidate lookups a session,
and none started after MAX_SECONDS of the candidate phase. The rest wait for later sessions: never-asked first, then
the oldest-asked (by its latest answer), then by id. THROTTLE_LIMIT throttle answers (the source's "Unable to Process
Request" page, or HTTP 429) within THROTTLE_WINDOW end the session at once, with the window shut. Sized against the
monthly: run_aphis.sh and the PDF fetch share 28,800 s (monthly_update.sh:482), and the 08-27 full extraction took
5 h 02 m of it (logs/extract_refresh_2026-08-27.log, 08:46:19 to 13:48:50). This step's worst case is about 40 minutes
(every lookup at its 60 s timeout); a month like 12-03's (16 candidates) takes under a minute.

Run by run_aphis.sh after the extraction and before the build (never on --db-only). Reads the served build
(db/aphis.db, before the build replaces it) and the extraction (raw/inspections); appends to
aphis_source_confirmations.json, written whole to a temporary file and renamed into place, once, at the session's end.
Answers are never rewritten. Exit 0 after any number of unreadable answers; non-zero only when it cannot read its
inputs or the file is malformed (it refuses to overwrite a file it cannot read).
Test: selftest_aphis_source_status.py (S1-S20)."""
import datetime
import importlib.util
import json
import os
import sqlite3
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
BASE_DIR = HERE.parent
DB = BASE_DIR / "db" / "aphis.db"
OUT = BASE_DIR / "aphis_source_confirmations.json"
UA = "Mozilla/5.0 (compatible; DataDawn/1.0; +https://datadawn.org)"   # §419 A1's form; §419 A3: no address here
SPACING = 0.8                                                                  # the archival fetcher's own
CONTROLS = 3
MAX_LOOKUPS = 600        # candidate lookups a session (C3)
MAX_SECONDS = 1800       # no candidate lookup starts after this many seconds of the candidate phase (C3)
RECHECK_EVERY = 100      # the controls again after every 100 candidate lookups, and after the last (C2)
THROTTLE_LIMIT = 5       # throttle answers ...
THROTTLE_WINDOW = 1800   # ... within 30 minutes end the session (C3)
DELETED_MARKER = b"content has been deleted"
THROTTLE_MARKER = b"Unable to Process Request"
SHORT_PAGE = 4096
_monotonic = time.monotonic


def classify(status, body):
    """posted (a PDF), not_posted (the source's short 'content has been deleted' page) or unreadable (anything else,
    including its 'Unable to Process Request' page, which says nothing about the report)."""
    if status == 200 and body[:5] == b"%PDF-":
        return "posted"
    if status == 200 and len(body) <= SHORT_PAGE and DELETED_MARKER in body:
        return "not_posted"
    return "unreadable"


def _answer(fetch, url):
    """(answer, throttled): throttled for the source's 'Unable to Process Request' page or an HTTP 429."""
    try:
        status, body = fetch(url)
    except Exception as e:       # an HTTP error, a timeout, a reset: no answer about the report
        return "unreadable", getattr(e, "code", None) == 429
    return classify(status, body), (status == 200 and body[:5] != b"%PDF-" and THROTTLE_MARKER in body)


def _load(path):
    path = Path(path)
    if not path.exists():
        return {"version": 1, "confirmations": [], "sessions": []}
    j = json.loads(path.read_text())          # malformed: raises, and nothing is written over it
    if not isinstance(j, dict) or not isinstance(j.get("confirmations"), list):
        raise ValueError(f"{path} has no confirmations list")
    j.setdefault("sessions", [])
    return j


def _write(path, j):
    path = Path(path)
    with tempfile.NamedTemporaryFile("w", encoding="utf-8", delete=False, dir=path.parent,
                                     prefix=path.name + ".") as t:
        json.dump(j, t, indent=1, sort_keys=True)
        t.write("\n")
        t.flush()
        os.fsync(t.fileno())
        tmp = t.name
    os.replace(tmp, path)


def run(served, extract_links, out_path, fetch, now=None, controls=CONTROLS, spacing=SPACING):
    """served: [(id, link or None)] from the build being replaced; extract_links: this extraction's links."""
    now = now or datetime.datetime.now(datetime.timezone.utc)
    at = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    listed = set(extract_links)
    j = _load(out_path)
    by_link = {e["link"]: e for e in j["confirmations"]}

    def last_asked(link):
        e = by_link.get(link)
        return max((a["at"] for a in e["answers"]), default="") if e else ""
    # never asked first ("" sorts first), then the oldest-asked, then by id and link (C3)
    cands = sorted(((i, l) for i, l in served if l and l not in listed), key=lambda x: (last_asked(x[1]), x[0], x[1]))
    no_link = sum(1 for _i, l in served if not l)
    # the controls: listed links that never failed as a control first, then by their latest failure, oldest first, so
    # one broken listed link shuts one session, not every session (purple's C6 (a))
    failed_before = {}
    for s in j["sessions"]:
        for l in s.get("failed_controls", []):
            failed_before[l] = max(failed_before.get(l, ""), s.get("at", ""))
    ctl = sorted(listed, key=lambda l: (failed_before.get(l, ""), l))[:controls]
    counts = {"posted": 0, "not_posted": 0, "unreadable": 0}
    st = {"window": True, "control_lookups": 0, "control_failures": 0, "failed": [], "stop_at": None}
    throttles = []
    pending = []                 # (id, link, answer): the window is known only at the session's end (C2)
    stop = "none"

    def throttled_out():
        t = _monotonic()
        throttles.append(t)
        return sum(1 for x in throttles if t - x < THROTTLE_WINDOW) >= THROTTLE_LIMIT

    def judge():
        """Look up every control once; any answer but a PDF shuts the window. Gives the stop it calls for:
        "throttle" if the throttle rule fired, "control_failed" if a control was not a PDF, else None."""
        failed = out = False
        for url in ctl:
            a, thr = _answer(fetch, url)
            st["control_lookups"] += 1
            if a != "posted":
                st["window"] = False
                st["control_failures"] += 1
                failed = True
                if url not in st["failed"]:
                    st["failed"].append(url)
            if thr and throttled_out():
                out = True
            time.sleep(spacing)
        return "throttle" if out else ("control_failed" if failed else None)

    if len(ctl) < controls:      # nothing to judge the window by (C1)
        st["window"] = False
        stop = "too_few_controls"
    elif not cands:              # nothing to look up: no request at all (purple's N7)
        st["window"] = False
        stop = "no_candidates"
    else:
        # a failed control ends the candidate phase: the window is shut for the session, so no not-posted answer could
        # count, and the site may be throttling (purple's N6)
        stop = judge() or "none"
        if stop != "none":
            st["stop_at"] = "opening"
        else:
            limit = min(len(cands), MAX_LOOKUPS)
            t0 = _monotonic()
            for rid, url in cands:
                if len(pending) >= MAX_LOOKUPS:
                    stop = "cap"
                    break
                if _monotonic() - t0 >= MAX_SECONDS:
                    stop = "time"
                    break
                a, thr = _answer(fetch, url)
                counts[a] += 1
                pending.append((rid, url, a))
                time.sleep(spacing)
                if thr and throttled_out():
                    stop = "throttle"
                    break
                if len(pending) % RECHECK_EVERY == 0 and len(pending) < limit:
                    s = judge()
                    if s:
                        stop, st["stop_at"] = s, "recheck"
                        break
            if stop in ("none", "cap", "time"):     # the controls after the last (C2); a failure is named (N9)
                s = judge()
                if s:
                    stop, st["stop_at"] = s, "closing"
    if stop == "throttle":
        st["window"] = False

    for rid, url, a in pending:
        e = by_link.get(url)
        if e is None:
            e = {"id": rid, "link": url, "answers": []}
            j["confirmations"].append(e)
            by_link[url] = e
        e["answers"].append({"at": at, "answer": a, "window_open": st["window"]})
    summary = {"at": at, "controls": len(ctl), "control_lookups": st["control_lookups"],
               "control_failures": st["control_failures"], "window_open": st["window"], "candidates": len(cands),
               "looked_up": len(pending), "left": len(cands) - len(pending), "stop": stop,
               "control_stop_at": st["stop_at"], "control_links": ctl, "failed_controls": st["failed"],
               "throttle_answers": len(throttles), "no_link": no_link, **counts}
    j["sessions"].append(summary)
    _write(out_path, j)
    return summary


def _fetch(url):
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    with urllib.request.urlopen(req, timeout=60) as r:
        return r.status, r.read()


def main():
    sys.path.insert(0, str(HERE))
    from lib.corpus_gate import acquire
    acquire("record USDA's answers for served APHIS reports the extraction no longer lists (§859)",
            "aphis-scripts")
    spec = importlib.util.spec_from_file_location("aphis05_for_confirm", HERE / "05_build_database.py")
    b05 = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(b05)
    records = b05.load_results("inspections")
    if not records:
        sys.exit("REFUSED: the extraction holds no inspection records; nothing to compare the served build with")
    links = [b05.get_field(r, *b05.LINK_FIELDS) for r in records]
    links = [l for l in links if l]
    c = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    try:
        served = c.execute("SELECT id, NULLIF(TRIM(COALESCE(pdf_url, '')), '') FROM inspections").fetchall()
    finally:
        c.close()
    s = run(served, links, OUT, _fetch)
    why = {"none": "all looked up", "cap": f"stopped at the cap of {MAX_LOOKUPS}",
           "time": f"stopped at the {MAX_SECONDS} s bound", "throttle": "STOPPED on the throttle rule",
           "control_failed": f"a control was not a PDF at the {s['control_stop_at']} round; window SHUT",
           "no_candidates": "nothing to look up, no request made",
           "too_few_controls": f"NOTHING looked up: fewer than {CONTROLS} listed reports to judge the window by"}
    window = ("not judged" if not s["control_lookups"] else
              "open" if s["window_open"] else "SHUT (no not-posted answer of this session counts)")
    print(f"Source-state lookups: {s['candidates']} served report(s) the extraction no longer lists; "
          f"{s['looked_up']} looked up by link ({s['not_posted']} not posted, {s['posted']} posted, "
          f"{s['unreadable']} unreadable), {s['left']} left for a later session ({why.get(s['stop'], s['stop'])}); "
          f"window {window} on "
          f"{s['controls']} control(s), {s['control_lookups']} control lookup(s), {s['control_failures']} not a PDF; "
          f"{s['throttle_answers']} throttle answer(s); {s['no_link']} served report(s) with no link, never looked "
          f"up. Appended to {OUT}")


if __name__ == "__main__":
    main()
