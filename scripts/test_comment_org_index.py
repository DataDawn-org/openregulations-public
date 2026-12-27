#!/usr/bin/env python3
"""test_comment_org_index.py [--dir=D]: the organization-name table must be findable BY NAME after the build.

The regs finder's docket comment list joins comment_org_entities on name_key. Without an index on that column every
comment is compared with every name, the server stops the query at 10 s, and the list is blank (2026-12-23: every docket
tried with about 3,500 comments or more). The pinned build copies a reviewed snapshot with CREATE TABLE AS, which keeps
no key, so it has to add the index itself.

Runs the real build_gated() on a small database of its own: the pinned path with a snapshot, and refusals that must stay.
Exit 0 pass, 1 fail. Reads no real database.
"""
import importlib, pathlib, sqlite3, sys, tempfile
D = next((a[6:] for a in sys.argv if a.startswith("--dir=")), str(pathlib.Path(__file__).resolve().parent))
sys.path[:0] = [D, "/mnt/data/datadawn/openregs/scripts"]
B = importlib.import_module("build_comment_org_entities")
assert pathlib.Path(B.__file__).resolve().parent == pathlib.Path(D).resolve(), B.__file__
JOIN = ("SELECT c.id, coe.hub FROM comments c LEFT JOIN comment_org_entities coe "
        "ON coe.name_key = UPPER(TRIM(c.submitter_name)) WHERE c.docket_id = 'D'")
bad = 0
def check(name, ok, got=""):
    global bad; bad += not ok; print(("ok    " if ok else "FAIL  ") + name + ("" if ok else f" | {got}"))
with tempfile.TemporaryDirectory() as t:
    t = pathlib.Path(t); snap = t / "snap.db"
    rows = [(f"ORG {i:04}", i, f"Org {i}", "company", None, i, "company", "exact") for i in range(500)]
    s = sqlite3.connect(snap); s.execute("CREATE TABLE comment_org_entities (name_key TEXT, entity_id INT, canonical_name TEXT, "
        "entity_type TEXT, ein TEXT, cik INT, hub TEXT, match_method TEXT)")
    s.executemany("INSERT INTO comment_org_entities VALUES (?,?,?,?,?,?,?,?)", rows[::-1]); s.commit(); want = B.table_hash(s); s.close()
    go = t / "GO"; go.write_text(f"mode=pinned\nsnapshot={snap}\nsha256={want}\nreviewed_by=test\n")
    c = sqlite3.connect(t / "o.db", uri=True); c.execute("CREATE TABLE comments (id TEXT PRIMARY KEY, docket_id TEXT, submitter_name TEXT)")
    c.executemany("INSERT INTO comments VALUES (?,?,?)", [(f"D-{i}", "D", f"Org {i:04} ") for i in range(0, 900, 3)]); c.commit()
    for run in ("first build", "built again over it"):
        r = B.build_gated(c, go, log=lambda *_: None)
        plan = [x[3] for x in c.execute("EXPLAIN QUERY PLAN " + JOIN)]
        coe = [p for p in plan if "coe" in p]
        check(f"{run}: the page's join looks a name up, never scans", len(coe) == 1 and coe[0].startswith("SEARCH coe") and "AUTOMATIC" not in coe[0], plan)
        check(f"{run}: every row, the reviewed hash", r == {"shipped": "pinned", "rows": 500, "sha256": want} and B.table_hash(c) == want, r)
        got = c.execute("SELECT count(*), count(coe) FROM (SELECT coe.hub AS coe FROM comments c LEFT JOIN comment_org_entities coe ON coe.name_key = UPPER(TRIM(c.submitter_name)))").fetchone()
        check(f"{run}: matches the right comments", got == (300, 167), got)
        check(f"{run}: the entity index is still there", c.execute("SELECT count(*) FROM sqlite_master WHERE name='idx_coe_entity'").fetchone()[0] == 1)
    go.write_text(f"mode=pinned\nsnapshot={snap}\nsha256={'0'*64}\n")
    try: B.build_gated(c, go, log=lambda *_: None); check("a wrong hash is refused", False, "accepted")
    except ValueError as e: check("a wrong hash is refused, table and indexes gone", "PIN_HASH_MISMATCH" in str(e) and not c.execute("SELECT count(*) FROM sqlite_master WHERE tbl_name='comment_org_entities'").fetchone()[0], str(e))
    check("no GO file still means held", B.build_gated(c, t / "none", log=lambda *_: None) is None)
print(f"RESULT {'PASS' if not bad else f'FAIL ({bad})'}"); sys.exit(bool(bad))
