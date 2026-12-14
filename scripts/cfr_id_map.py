#!/usr/bin/env python3
"""cfr_id_map.py -- stable CFR section IDs (blue fc6ed0eb, relay datadawn blue #2 item 2).

10_ecfr.py names each section by eCFR's NODE value (`<title>:<NODE>`, `::N` for NODE collisions). NODE values move
between eCFR's weekly releases, so the same section can change ID from one weekly to the next. This module keeps a map,
outside the rebuilt database (like openregs/state/dd_id_snapshot.db), from what a section is to the ID it was first
given, and rewrites the parser's IDs to those before 10_ecfr.py saves a title's parsed JSON.

The rules (the relay's):
  - Seeded from 12-10's served map (the cfr_sections rows as regs.datadawn.org served them; `seed`).
  - Match on title + section number where that pair is unique on both sides; otherwise add heading, and part where
    the part is on record (seeded rows carry none until their first match); last, the text's hash (sha256 of the full
    text, first 16 hex, as the served rows were hashed). A row that still can't be matched uniquely gets a new ID and is
    listed (table `ambiguous`). Ambiguity never reuses an ID. (Relay datadawn blue #5 item 3 added the hash.)
  - The ever-issued set is every ID the map has held plus every ID ever served (table `served_ids`: the 12-10 and 12-12
    served copies; `add_served`). A later served copy can be absorbed (`absorb_served`): it is matched like a weekly,
    so a section new since the seed keeps the ID it was served under, and then every ID it served is recorded.
  - A new section gets an ID never issued before: its natural ID if that was never issued, else the natural ID plus
    `::x<k>`, k one above the highest issued for that base (form A, confirmed by relay datadawn blue #5 item 3).
  - The ID of a gone section is retired and never reissued.
  - Each run logs one count line per title (report only; no check blocks on it).
  - A run that would retire more than max(50, 5%) of a title's live IDs (a collapsed parse) is refused (MapRefused)
    and changes nothing; 10_ecfr.py then leaves that title's previous parsed JSON in place.

CLI:
  cfr_id_map.py seed SIDECAR SEED_TSV NOTE   make the sidecar from a served-rows TSV (refuses if SIDECAR exists)
  cfr_id_map.py absorb SIDECAR SERVED_TSV NOTE   match a later served copy in, then record its IDs as ever issued
  cfr_id_map.py served SIDECAR SERVED_TSV NOTE   record a served copy's IDs as ever issued (no matching)
  cfr_id_map.py stats SIDECAR                counts only (live, retired, by origin, runs, ambiguous)
Prints counts only: section IDs can hold address-shaped strings and are never printed."""
import datetime, logging, os, re, sqlite3, sys

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SIDECAR = os.path.join(PROJECT_DIR, "state", "cfr_section_ids.db")
RETIRE_CAP_MIN, RETIRE_CAP_SHARE = 50, 0.05

SCHEMA = """
CREATE TABLE ids (
  stable_id TEXT PRIMARY KEY,
  title INTEGER NOT NULL,
  part TEXT,
  section_number TEXT NOT NULL,
  heading TEXT NOT NULL,
  natural_id TEXT,
  text_sha16 TEXT,
  status TEXT NOT NULL CHECK (status IN ('live', 'retired')),
  origin TEXT NOT NULL CHECK (origin IN ('seed', 'new')),
  first_seen TEXT NOT NULL,
  last_seen TEXT NOT NULL,
  retired_at TEXT
);
CREATE INDEX ids_title_live ON ids (title, status);
CREATE TABLE runs (run_at TEXT NOT NULL, title INTEGER NOT NULL, rows_in INTEGER, matched INTEGER, matched_changed INTEGER,
                   new INTEGER, ambiguous INTEGER, retired INTEGER);
CREATE TABLE ambiguous (run_at TEXT NOT NULL, title INTEGER NOT NULL, part TEXT, section_number TEXT, heading TEXT,
                        natural_id TEXT, given_id TEXT NOT NULL);
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE served_ids (stable_id TEXT PRIMARY KEY, source TEXT NOT NULL);
"""


class MapRefused(Exception):
    pass


def _now():
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def seed(path, tsv_path, note):
    """Make the sidecar from a served-rows TSV (section_id, title, section_number, heading, ...). Refuses an existing
    sidecar and a TSV with a repeated ID; on refusal no file is left behind."""
    if os.path.exists(path):
        raise FileExistsError("the sidecar exists; seeding refused (it would overwrite the IDs on record)")
    rows, seen = [], set()
    with open(tsv_path, encoding="utf-8") as f:
        head = f.readline().rstrip("\n").split("\t")
        need = ["section_id", "title", "section_number", "heading"]
        if head[:4] != need:
            raise ValueError(f"seed header is not {need}")
        for n, line in enumerate(f, start=2):
            p = line.rstrip("\n").split("\t")
            if len(p) < 4:
                raise ValueError(f"seed line {n} has {len(p)} fields")
            if p[0] in seen:
                raise ValueError(f"seed line {n} repeats an ID")
            seen.add(p[0]); rows.append((p[0], int(p[1]), p[2], _norm(p[3]), p[5] if len(p) > 5 and p[5] else None))
    import hashlib
    digest = hashlib.sha256(open(tsv_path, "rb").read()).hexdigest()
    tmp = path + ".seeding"
    if os.path.exists(tmp):
        os.unlink(tmp)
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    c = sqlite3.connect(tmp)
    try:
        c.executescript(SCHEMA)
        at = _now()
        c.executemany("INSERT INTO ids (stable_id, title, part, section_number, heading, natural_id, text_sha16, status, origin, first_seen, last_seen)"
                      " VALUES (?, ?, NULL, ?, ?, ?, ?, 'live', 'seed', ?, ?)", [(s, t, num, h, s, x, at, at) for s, t, num, h, x in rows])
        c.executemany("INSERT INTO served_ids VALUES (?, ?)", [(s, "seed: " + note) for s, _, _, _, _ in rows])
        c.executemany("INSERT INTO meta VALUES (?, ?)", [("seed_note", note), ("seed_sha256", digest), ("seed_rows", str(len(rows))),
                                                         ("seeded_at", at), ("id_form", "A: natural ID if never issued, else ::x<k>")])
        c.commit()
    except BaseException:
        c.close(); os.unlink(tmp); raise
    c.close()
    os.replace(tmp, path)
    return len(rows)


_X = re.compile(r"::x(\d+)$")


def _norm(h):
    return (h or "").replace("\t", " ").replace("\n", " ")


def _sha16(s):
    if s.get("text_sha16"):
        return s["text_sha16"]
    if "full_text" in s:
        import hashlib
        return hashlib.sha256((s.get("full_text") or "").encode("utf-8")).hexdigest()[:16]
    return None


def _new_id(natural, issued, max_x):
    if natural not in issued:
        return natural
    k = max_x.get(natural, 0) + 1
    return f"{natural}::x{k}"


def _record_issue(sid, issued, max_x):
    issued.add(sid)
    m = _X.search(sid)
    if m:
        b = sid[:m.start()]
        max_x[b] = max(max_x.get(b, 0), int(m.group(1)))


def assign(conn, title, sections, run_at=None):
    """Rewrites each section's section_id to its stable ID; records the run. One transaction: on any error, or a
    refusal, the sidecar is unchanged. Returns (sections, counts)."""
    run_at = run_at or _now()
    old = [dict(stable_id=r[0], part=r[1], num=r[2], heading=_norm(r[3]), sha=r[4]) for r in
           conn.execute("SELECT stable_id, part, section_number, heading, text_sha16 FROM ids WHERE title=? AND status='live'", (title,))]
    new = [dict(i=i, natural=s["section_id"], part=str(s.get("part_number") or ""), num=str(s.get("section_number") or ""),
                heading=_norm(str(s.get("section_heading") or "")), sha=_sha16(s)) for i, s in enumerate(sections)]
    match = {}            # new index -> old index
    # pass 1: title + section number, unique on both sides (an empty number is no number)
    og, ng = {}, {}
    for k, o in enumerate(old):
        if o["num"]:
            og.setdefault(o["num"], []).append(k)
    for n in new:
        if n["num"]:
            ng.setdefault(n["num"], []).append(n["i"])
    for num, ns in ng.items():
        if len(ns) == 1 and len(og.get(num, [])) == 1:
            match[ns[0]] = og[num][0]
    by_number = len(match)
    taken = set(match.values())
    # pass 2: number + heading, and part where the old row has it on record; unique both ways
    cand_of_new, cand_of_old = {}, {}
    by_nh = {}
    for k, o in enumerate(old):
        if k not in taken:
            by_nh.setdefault((o["num"], o["heading"]), []).append(k)
    for n in new:
        if n["i"] in match:
            continue
        cs = [k for k in by_nh.get((n["num"], n["heading"]), []) if old[k]["part"] is None or not n["part"] or old[k]["part"] == n["part"]]
        cand_of_new[n["i"]] = cs
        for k in cs:
            cand_of_old.setdefault(k, []).append(n["i"])
    for i, cs in cand_of_new.items():
        if len(cs) == 1 and len(cand_of_old[cs[0]]) == 1:
            match[i] = cs[0]
    # pass 3, the last tie-breaker (relay datadawn blue #5 item 3): the text's hash, among what pass 2 left tied
    taken3 = set(match.values())
    h_new, h_old = {}, {}
    for i, cs in cand_of_new.items():
        if i in match or new[i]["sha"] is None:
            continue
        h = [k for k in cs if k not in taken3 and old[k]["sha"] is not None and old[k]["sha"] == new[i]["sha"]]
        h_new[i] = h
        for k in h:
            h_old.setdefault(k, []).append(i)
    for i, h in h_new.items():
        if len(h) == 1 and len(h_old[h[0]]) == 1:
            match[i] = h[0]
    # can't be matched uniquely: an unmatched row that had a candidate on heading, or whose number some live row holds
    ambiguous = {n["i"] for n in new if n["i"] not in match and (cand_of_new.get(n["i"]) or (n["num"] and og.get(n["num"])))}
    matched_old = set(match.values())
    retire = [k for k in range(len(old)) if k not in matched_old]
    cap = max(RETIRE_CAP_MIN, int(len(old) * RETIRE_CAP_SHARE))
    if len(retire) > cap:
        raise MapRefused(f"title {title}: this run would retire {len(retire)} of {len(old)} live IDs (cap {cap}); "
                         f"{len(sections)} sections parsed. Nothing changed.")
    issued, max_x = set(), {}
    for (sid,) in conn.execute("SELECT stable_id FROM ids UNION SELECT stable_id FROM served_ids"):
        _record_issue(sid, issued, max_x)
    counts = dict(rows=len(sections), matched=len(match), by_number=by_number, matched_changed=0, new=0, ambiguous=len(ambiguous), retired=len(retire))
    upd, ins, amb_rows = [], [], []
    for n in new:
        s = sections[n["i"]]
        if n["i"] in match:
            o = old[match[n["i"]]]
            if o["stable_id"] != n["natural"]:
                counts["matched_changed"] += 1
            upd.append((n["part"], n["num"], n["heading"], n["natural"], n["sha"], run_at, o["stable_id"]))
            s["section_id"] = o["stable_id"]
        else:
            sid = _new_id(n["natural"], issued, max_x)
            _record_issue(sid, issued, max_x)
            ins.append((sid, title, n["part"] or None, n["num"], n["heading"], n["natural"], n["sha"], run_at, run_at))
            if n["i"] in ambiguous:
                amb_rows.append((run_at, title, n["part"], n["num"], n["heading"], n["natural"], sid))
            else:
                counts["new"] += 1
            s["section_id"] = sid
    if len({s["section_id"] for s in sections}) != len(sections):
        raise MapRefused(f"title {title}: the IDs given are not unique (a defect in this module). Nothing changed.")
    with conn:
        conn.executemany("UPDATE ids SET part=COALESCE(NULLIF(?, ''), part), section_number=?, heading=?, natural_id=?,"
                         " text_sha16=COALESCE(?, text_sha16), last_seen=? WHERE stable_id=?", upd)
        conn.executemany("INSERT INTO ids (stable_id, title, part, section_number, heading, natural_id, text_sha16, status, origin, first_seen, last_seen)"
                         " VALUES (?, ?, ?, ?, ?, ?, ?, 'live', 'new', ?, ?)", ins)
        conn.executemany("UPDATE ids SET status='retired', retired_at=? WHERE stable_id=?", [(run_at, old[k]["stable_id"]) for k in retire])
        conn.executemany("INSERT INTO ambiguous VALUES (?, ?, ?, ?, ?, ?, ?)", amb_rows)
        conn.execute("INSERT INTO runs VALUES (?, ?, ?, ?, ?, ?, ?, ?)", (run_at, title, counts["rows"], counts["matched"],
                     counts["matched_changed"], counts["new"], counts["ambiguous"], counts["retired"]))
    return sections, counts


def _read_served(tsv_path):
    rows = []
    with open(tsv_path, encoding="utf-8") as f:
        head = f.readline().rstrip("\n").split("\t")
        if head[:4] != ["section_id", "title", "section_number", "heading"]:
            raise ValueError("served copy header is not section_id, title, section_number, heading")
        for line in f:
            p = line.rstrip("\n").split("\t")
            rows.append(dict(section_id=p[0], title_number=int(p[1]), part_number="", section_number=p[2],
                             section_heading=p[3], text_sha16=p[5] if len(p) > 5 and p[5] else None))
    if len({r["section_id"] for r in rows}) != len(rows):
        raise ValueError("the served copy repeats an ID")
    return rows


def add_served(path, tsv_path, note):
    """Record every ID a served copy carries as ever issued (never given to a new section). No matching."""
    if not os.path.exists(path):
        raise FileNotFoundError("no sidecar to record served IDs in")
    rows = _read_served(tsv_path)
    c = sqlite3.connect(path)
    try:
        with c:
            c.executemany("INSERT OR IGNORE INTO served_ids VALUES (?, ?)", [(r["section_id"], note) for r in rows])
    finally:
        c.close()
    return len(rows)


def absorb_served(path, tsv_path, note):
    """Match a later served copy in, title by title, as a weekly would (a section new since the seed keeps the ID it
    was served under), then record all its IDs as ever issued. All or nothing: run on a copy, swapped in at the end."""
    import shutil
    if not os.path.exists(path):
        raise FileNotFoundError("no sidecar to absorb into")
    rows = _read_served(tsv_path)
    served = [(r["section_id"], note) for r in rows]   # before assign(), which writes the stable IDs into the rows
    tmp = path + ".absorbing"
    shutil.copy2(path, tmp)
    out = {}
    try:
        c = sqlite3.connect(tmp)
        try:
            at = _now()
            for t in sorted({r["title_number"] for r in rows}):
                _, out[t] = assign(c, t, [r for r in rows if r["title_number"] == t], run_at=at)
            with c:
                c.executemany("INSERT OR IGNORE INTO served_ids VALUES (?, ?)", served)
                c.execute("INSERT OR REPLACE INTO meta VALUES (?, ?)", ("absorbed: " + note, at))
        finally:
            c.close()
        os.replace(tmp, path)
    except BaseException:
        if os.path.exists(tmp):
            os.unlink(tmp)
        raise
    return out


def count_line(title, c):
    return (f"CFR IDs title {title}: rows {c['rows']}, matched {c['matched']} (IDs that changed without the map "
            f"{c['matched_changed']}), new {c['new']}, ambiguous {c['ambiguous']} (listed in the sidecar), retired {c['retired']}")


def apply_to_title(title, sections, path=SIDECAR, log=None):
    """10_ecfr.py's hook. A missing sidecar: the parser's IDs pass through, nothing is made, a warning is logged."""
    log = log or logging.getLogger(__name__)
    if not os.path.exists(path):
        log.warning(f"CFR IDs title {title}: the ID map sidecar is missing ({path}); the parser's own IDs are used and nothing is recorded")
        return sections
    conn = sqlite3.connect(path)
    try:
        sections, c = assign(conn, title, sections)
    finally:
        conn.close()
    log.info(count_line(title, c))
    return sections


def _stats(path):
    c = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    q = lambda s: c.execute(s).fetchall()
    print("ids by status, origin:", q("SELECT status, origin, COUNT(*) FROM ids GROUP BY 1, 2"))
    print("runs:", q("SELECT COUNT(*), COUNT(DISTINCT run_at) FROM runs")[0], "| ambiguous listed:", q("SELECT COUNT(*) FROM ambiguous")[0][0])
    print("meta:", [(k, v) for k, v in q("SELECT key, value FROM meta") if k != "seed_note"])
    c.close()


if __name__ == "__main__":
    a = sys.argv[1:]
    if len(a) == 4 and a[0] == "seed":
        print(f"seeded {seed(a[1], a[2], a[3])} IDs")
    elif len(a) == 4 and a[0] == "absorb":
        tot = {}
        for c in absorb_served(a[1], a[2], a[3]).values():
            for k, v in c.items(): tot[k] = tot.get(k, 0) + v
        print("absorbed:", ", ".join(f"{k} {v}" for k, v in tot.items()))
    elif len(a) == 4 and a[0] == "served":
        print(f"recorded {add_served(a[1], a[2], a[3])} served IDs")
    elif len(a) == 2 and a[0] == "stats":
        _stats(a[1])
    else:
        print("usage: cfr_id_map.py seed|absorb|served SIDECAR TSV NOTE | stats SIDECAR", file=sys.stderr); sys.exit(2)
