#!/usr/bin/env python3
"""selftest_cfr_id_map.py MODULE.py -- stable CFR section IDs (blue fc6ed0eb, relay datadawn blue #2 item 2), written
BEFORE cfr_id_map.py. MODULE.py is loaded by path, so the same legs run on the candidate and on old_identity_map.py
(today's behaviour: the parser's own NODE-based ID, no map). Fixtures use made-up IDs ("7:N1"), never real ones.

What the relay rules, and the leg that holds each:
  L1  a section whose NODE moved keeps its ID (matched on title + section number, unique on both sides)
  L2  a heading edit with the same number keeps the ID
  L3  a number held twice is matched by heading
  L4  a number + heading held twice is matched by part, once the part is on record (seeded rows have none)
  L5  a new section gets its own natural ID when that ID was never issued
  L6  a new section whose natural ID was issued before (a retired one) gets a never-issued ID above the highest
      issued for that base ("::x1", then "::x2"), never the retired one
  L7  a new section whose natural ID is another section's live ID gets a never-issued ID; outputs stay unique
  L8  MUST REFUSE: rows that can't be matched uniquely each get a new, never-issued ID and are listed; neither takes
      an old ID, and the old ones are retired
  L9  a gone section's ID is retired and not reissued to a later section with the same natural ID
  L10 every output ID is unique and live in the sidecar
  L11 a missing sidecar: the parser's IDs pass through unchanged, no file is made, a warning is logged
  L12 MUST REFUSE: a run that would retire more than the cap (a collapsed parse) raises MapRefused and leaves the
      sidecar byte for byte as it was
  L13 MUST REFUSE: seeding over an existing sidecar, or from a seed with a repeated ID
  L14 the count line the weekly logs (report only)
  L15 the same input twice gives the same IDs; the second run issues nothing new
Added for relay datadawn blue #5 item 3 (form A confirmed; the text's hash as the last tie-breaker; the ever-issued set
holds every served ID), written BEFORE the module's change:
  L16 rows equal on number, heading and part are matched by their text's hash when that makes them unique
  L17 an ID that was served (added from a served copy) but is held by no section in the map is never issued again
  L18 absorbing a later served copy (12-12's): a section new since the seed keeps the ID it was served under; a moved
      section goes back to its seed ID; the moved-to ID it was served under is never reissued
  L19 a served copy without parts doesn't wipe a part on record (a later part-only match still works)
Exit 0 only when every leg passes."""
import hashlib, importlib.util, logging, os, sqlite3, sys, tempfile

spec = importlib.util.spec_from_file_location("cfr_id_map_under_test", sys.argv[1])
M = importlib.util.module_from_spec(spec); spec.loader.exec_module(M)
results = []


def leg(name, ok, detail=""):
    results.append(ok); print(f"{'PASS' if ok else 'FAIL'} {name}" + (f": {detail}" if detail else ""))


def sec(nat, num, head, part="1", title=7, text=""):
    return {"section_id": nat, "title_number": title, "part_number": part, "section_number": num, "section_heading": head,
            "full_text": text}


def seed_file(tmp, rows, name="seed.tsv"):
    """rows: (sid, title, num, heading) or (sid, title, num, heading, text) -- the text's sha256[:16] goes in text_sha16."""
    p = os.path.join(tmp, name)
    with open(p, "w") as f:
        f.write("section_id\ttitle\tsection_number\theading\ttext_len\ttext_sha16\n")
        for r in rows:
            sid, t, num, head = r[:4]; txt = r[4] if len(r) > 4 else ""
            f.write(f"{sid}\t{t}\t{num}\t{head}\t{len(txt)}\t{hashlib.sha256(txt.encode()).hexdigest()[:16]}\n")
    return p


class Grab(logging.Handler):
    def __init__(self): super().__init__(); self.lines = []
    def emit(self, r): self.lines.append(r.getMessage())


def run(db, title, secs, log=None):
    """Returns (ids, error) -- ids in input order."""
    try:
        out = M.apply_to_title(title, [dict(s) for s in secs], path=db, log=log or logging.getLogger("t"))
        return [s["section_id"] for s in out], None
    except Exception as e:  # noqa: BLE001 -- a leg reads the type
        return None, e


def live(db):
    if not os.path.exists(db): return set()
    c = sqlite3.connect(db)
    try: return {r[0] for r in c.execute("SELECT stable_id FROM ids WHERE status='live'")}
    except sqlite3.Error: return set()
    finally: c.close()


def table_count(db, sql):
    c = sqlite3.connect(db)
    try: return c.execute(sql).fetchone()[0]
    except sqlite3.Error: return None
    finally: c.close()


def sha(p):
    return hashlib.sha256(open(p, "rb").read()).hexdigest() if os.path.exists(p) else None


def fresh(tmp, name, rows):
    db = os.path.join(tmp, name + ".db")
    try: M.seed(db, seed_file(tmp, rows, name + ".tsv"), "test seed")
    except Exception as e:  # noqa: BLE001
        print(f"  (seed raised {type(e).__name__}: {e})")
    return db


with tempfile.TemporaryDirectory() as tmp:
    base = [("7:N1", 7, "1.1", "Scope"), ("7:N2", 7, "1.2", "Definitions"), ("7:N3", 7, "1.3", "Fees")]

    # L1 moved NODE keeps its ID
    db = fresh(tmp, "l1", base)
    ids, e = run(db, 7, [sec("7:N1", "1.1", "Scope"), sec("7:N20", "1.2", "Definitions"), sec("7:N3", "1.3", "Fees")])
    leg("L1 a moved section keeps its ID", ids is not None and ids[1] == "7:N2", f"got {ids} {e or ''}")

    # L2 heading edit, same number
    db = fresh(tmp, "l2", base)
    ids, e = run(db, 7, [sec("7:N1", "1.1", "Scope"), sec("7:N2", "1.2", "Definitions and terms"), sec("7:N30", "1.3", "Fees")])
    leg("L2 a heading edit keeps the ID", ids is not None and ids[1] == "7:N2" and ids[2] == "7:N3", f"got {ids} {e or ''}")

    # L3 number held twice, matched by heading
    rows3 = base + [("7:N4", 7, "1.4", "Forms"), ("7:N5", 7, "1.4", "Records")]
    db = fresh(tmp, "l3", rows3)
    ids, e = run(db, 7, [sec("7:N1", "1.1", "Scope"), sec("7:N2", "1.2", "Definitions"), sec("7:N3", "1.3", "Fees"),
                         sec("7:N41", "1.4", "Records"), sec("7:N51", "1.4", "Forms")])
    leg("L3 a repeated number is matched by heading", ids is not None and ids[3] == "7:N5" and ids[4] == "7:N4", f"got {ids} {e or ''}")

    # L4 part decides once it's on record
    rows4 = base + [("7:P1", 7, "9.1", "General"), ("7:P2", 7, "9.2", "General")]
    db = fresh(tmp, "l4", rows4)
    first = [sec("7:N1", "1.1", "Scope"), sec("7:N2", "1.2", "Definitions"), sec("7:N3", "1.3", "Fees"),
             sec("7:P1", "9.1", "General", part="9"), sec("7:P2", "9.2", "General", part="10")]
    ids1, e1 = run(db, 7, first)
    # now both sections carry number "9.0" and the same heading: only the part (on record since run 1) tells them apart
    second = first[:3] + [sec("7:Q1", "9.0", "General", part="10"), sec("7:Q2", "9.0", "General", part="9")]
    # first move each to the shared number one at a time is not needed: pass 1 can't match (number held twice), pass 2 needs part
    ok4 = False; ids2 = None; e2 = None
    if ids1 is not None and os.path.exists(db):
        c = sqlite3.connect(db)
        try:
            c.execute("UPDATE ids SET section_number='9.0' WHERE stable_id IN ('7:P1','7:P2')"); c.commit()
        except sqlite3.Error as x:
            e2 = x
        finally:
            c.close()
        if e2 is None:
            ids2, e2 = run(db, 7, second)
            ok4 = ids2 is not None and ids2[3] == "7:P2" and ids2[4] == "7:P1"
    leg("L4 number + heading held twice is matched by part once the part is on record", ok4, f"run1 {ids1} {e1 or ''} run2 {ids2} {e2 or ''}")

    # L5 new section, natural ID never issued
    db = fresh(tmp, "l5", base)
    ids, e = run(db, 7, [sec("7:N1", "1.1", "Scope"), sec("7:N2", "1.2", "Definitions"), sec("7:N3", "1.3", "Fees"), sec("7:N9", "1.9", "New")])
    leg("L5 a new section gets its natural ID when never issued", ids is not None and ids[3] == "7:N9" and "7:N9" in live(db), f"got {ids} {e or ''}")

    # L6 natural ID issued before (retired) -> ::x1, then ::x2
    db = fresh(tmp, "l6", base)
    ids_a, ea = run(db, 7, [sec("7:N1", "1.1", "Scope"), sec("7:N2", "1.2", "Definitions")])  # 1.3 gone: 7:N3 retired
    ids_b, eb = run(db, 7, [sec("7:N1", "1.1", "Scope"), sec("7:N2", "1.2", "Definitions"), sec("7:N3", "1.7", "Other")])
    ids_c, ec = run(db, 7, [sec("7:N1", "1.1", "Scope"), sec("7:N2", "1.2", "Definitions"), sec("7:N3", "1.8", "Another")])
    ok6 = ids_b is not None and ids_b[2] == "7:N3::x1" and ids_c is not None and ids_c[2] == "7:N3::x2"
    leg("L6 a retired ID is never reissued: ::x1, then ::x2 (above the highest)", ok6, f"b {ids_b} {eb or ''} c {ids_c} {ec or ''}")

    # L7 natural ID = another section's live ID
    db = fresh(tmp, "l7", base)
    ids, e = run(db, 7, [sec("7:N1", "1.1", "Scope"), sec("7:N20", "1.2", "Definitions"), sec("7:N3", "1.3", "Fees"), sec("7:N2", "1.5", "Fresh")])
    ok7 = ids is not None and ids[1] == "7:N2" and ids[3] not in ("7:N2", "7:N20") and ids[3].startswith("7:N2::x") and len(set(ids)) == 4
    leg("L7 a new section never takes another's live ID", ok7, f"got {ids} {e or ''}")

    # L8 MUST REFUSE: ambiguous rows
    rows8 = base + [("7:R1", 7, "", "[Reserved]"), ("7:R2", 7, "", "[Reserved]")]
    db = fresh(tmp, "l8", rows8)
    ids, e = run(db, 7, base_secs := [sec("7:N1", "1.1", "Scope"), sec("7:N2", "1.2", "Definitions"), sec("7:N3", "1.3", "Fees"),
                                      sec("7:R1", "", "[Reserved]"), sec("7:R2", "", "[Reserved]")])
    amb = table_count(db, "SELECT COUNT(*) FROM ambiguous") if os.path.exists(db) else None
    ret = table_count(db, "SELECT COUNT(*) FROM ids WHERE stable_id IN ('7:R1','7:R2') AND status='retired'") if os.path.exists(db) else None
    ok8 = ids is not None and not ({ids[3], ids[4]} & {"7:R1", "7:R2"}) and len(set(ids)) == 5 and amb == 2 and ret == 2
    leg("L8 MUST REFUSE: ambiguous rows take no old ID, get new ones, are listed; the old are retired", ok8,
        f"got {ids} {e or ''}; listed {amb}; old retired {ret}")

    # L9 gone -> retired, not reissued to the same natural ID later
    db = fresh(tmp, "l9", base)
    run(db, 7, [sec("7:N1", "1.1", "Scope"), sec("7:N3", "1.3", "Fees")])
    st = table_count(db, "SELECT status FROM ids WHERE stable_id='7:N2'") if os.path.exists(db) else None
    ids, e = run(db, 7, [sec("7:N1", "1.1", "Scope"), sec("7:N3", "1.3", "Fees"), sec("7:N2", "1.6", "Later")])
    leg("L9 a gone section is retired and its ID not reissued", st == "retired" and ids is not None and ids[2] != "7:N2", f"status {st}; got {ids} {e or ''}")

    # L10 unique + live
    db = fresh(tmp, "l10", base)
    ids, e = run(db, 7, [sec("7:N2", "1.1", "Scope"), sec("7:N1", "1.2", "Definitions"), sec("7:N3", "1.4", "New"), sec("7:N4", "1.3", "Fees")])
    lv = live(db)
    leg("L10 output IDs unique and live in the sidecar", ids is not None and len(set(ids)) == 4 and set(ids) <= lv, f"got {ids} {e or ''}; live {sorted(lv)}")

    # L11 missing sidecar
    g = Grab(); lg = logging.getLogger("l11"); lg.addHandler(g); lg.setLevel(logging.INFO)
    miss = os.path.join(tmp, "absent", "none.db")
    ids, e = run(miss, 7, [sec("7:N1", "1.1", "Scope"), sec("7:N20", "1.2", "Definitions")], log=lg)
    warned = any("missing" in l.lower() for l in g.lines)
    leg("L11 missing sidecar: natural IDs, no file made, a warning", ids == ["7:N1", "7:N20"] and not os.path.exists(miss) and warned,
        f"got {ids} {e or ''}; file made {os.path.exists(miss)}; warned {warned}")

    # L12 MUST REFUSE: collapsed parse
    rows12 = [(f"7:C{i}", 7, f"2.{i}", f"H{i}") for i in range(100)]
    db = fresh(tmp, "l12", rows12)
    before = sha(db)
    ids, e = run(db, 7, [sec("7:C1", "2.1", "H1"), sec("7:C2", "2.2", "H2")])
    refused = e is not None and type(e).__name__ == "MapRefused"
    leg("L12 MUST REFUSE: a run retiring past the cap raises MapRefused; sidecar unchanged", refused and sha(db) == before and before is not None,
        f"raised {type(e).__name__ if e else None}; sidecar same {sha(db) == before}")

    # L13 MUST REFUSE: seed over existing / repeated ID
    db = fresh(tmp, "l13", base)
    b13 = sha(db)
    try: M.seed(db, seed_file(tmp, base, "l13b.tsv"), "again"); r1 = None
    except Exception as x: r1 = x  # noqa: BLE001
    db2 = os.path.join(tmp, "l13dup.db")
    try: M.seed(db2, seed_file(tmp, base + [("7:N1", 7, "1.9", "Dup")], "l13dup.tsv"), "dup"); r2 = None
    except Exception as x: r2 = x  # noqa: BLE001
    leg("L13 MUST REFUSE: seed over an existing sidecar, and a seed with a repeated ID", r1 is not None and sha(db) == b13 and b13 is not None
        and r2 is not None and not os.path.exists(db2), f"over existing: {type(r1).__name__ if r1 else 'accepted'}; repeated: {type(r2).__name__ if r2 else 'accepted'}, file left {os.path.exists(db2)}")

    # L14 the count line
    g = Grab(); lg = logging.getLogger("l14"); lg.addHandler(g); lg.setLevel(logging.INFO)
    db = fresh(tmp, "l14", base)
    run(db, 7, [sec("7:N1", "1.1", "Scope"), sec("7:N20", "1.2", "Definitions"), sec("7:N3", "1.3", "Fees"), sec("7:N9", "1.9", "New")], log=lg)
    want = "CFR IDs title 7: rows 4, matched 3 (IDs that changed without the map 1), new 1, ambiguous 0 (listed in the sidecar), retired 0"
    leg("L14 the weekly's count line", want in g.lines, f"lines {g.lines}")

    # L15 idempotent
    db = fresh(tmp, "l15", base)
    inp = [sec("7:N1", "1.1", "Scope"), sec("7:N20", "1.2", "Definitions"), sec("7:N9", "1.9", "New")]
    a, ea = run(db, 7, inp); n1 = table_count(db, "SELECT COUNT(*) FROM ids") if os.path.exists(db) else None
    b, eb = run(db, 7, inp); n2 = table_count(db, "SELECT COUNT(*) FROM ids") if os.path.exists(db) else None
    leg("L15 the same input twice: same IDs, nothing new issued", a is not None and a == b and n1 == n2 and n1 is not None, f"{a} / {b}; ids {n1} -> {n2}")

    # L16 text hash breaks the tie
    rows16 = base + [("7:T1", 7, "", "[Reserved]", "alpha text"), ("7:T2", 7, "", "[Reserved]", "beta text")]
    db = fresh(tmp, "l16", rows16)
    ids, e = run(db, 7, [sec("7:N1", "1.1", "Scope"), sec("7:N2", "1.2", "Definitions"), sec("7:N3", "1.3", "Fees"),
                         sec("7:T9", "", "[Reserved]", text="beta text"), sec("7:T8", "", "[Reserved]", text="alpha text")])
    amb = table_count(db, "SELECT COUNT(*) FROM ambiguous") if os.path.exists(db) else None
    leg("L16 equal rows are matched by their text's hash", ids is not None and ids[3] == "7:T2" and ids[4] == "7:T1" and amb == 0,
        f"got {ids} {e or ''}; listed {amb}")

    # L17 a served-only ID is never issued
    db = fresh(tmp, "l17", base)
    srv = seed_file(tmp, base + [("7:N7", 7, "1.7", "Gone before")], "l17served.tsv")
    try:
        M.add_served(db, srv, "test served copy"); e0 = None
    except Exception as x:  # noqa: BLE001
        e0 = x
    ids, e = run(db, 7, [sec("7:N1", "1.1", "Scope"), sec("7:N2", "1.2", "Definitions"), sec("7:N3", "1.3", "Fees"), sec("7:N7", "1.8", "Someone else")])
    leg("L17 an ID served but held by no section is never issued", e0 is None and ids is not None and ids[3] != "7:N7" and ids[3].startswith("7:N7::x"),
        f"add_served {type(e0).__name__ if e0 else 'ok'}; got {ids} {e or ''}")

    # L18 absorbing a later served copy
    db = fresh(tmp, "l18", base)
    later = seed_file(tmp, [("7:N1", 7, "1.1", "Scope"), ("7:N20", 7, "1.2", "Definitions"), ("7:N3", 7, "1.3", "Fees"), ("7:N9", 7, "1.9", "New")], "l18served.tsv")
    try:
        M.absorb_served(db, later, "test later served copy"); e0 = None
    except Exception as x:  # noqa: BLE001
        e0 = x
    ids, e = run(db, 7, [sec("7:N1", "1.1", "Scope"), sec("7:N20", "1.2", "Definitions"), sec("7:N3", "1.3", "Fees"), sec("7:N9", "1.9", "New"),
                         sec("7:N20", "1.4", "Another new one")][:4] + [sec("7:N20b", "1.4", "Another new one")])
    ids2, e2 = run(db, 7, [sec("7:N1", "1.1", "Scope"), sec("7:N21", "1.2", "Definitions"), sec("7:N3", "1.3", "Fees"), sec("7:N9", "1.9", "New"),
                           sec("7:N20b", "1.4", "Another new one"), sec("7:N20", "1.5", "Later still")])
    ok18 = (e0 is None and ids is not None and ids[1] == "7:N2" and ids[3] == "7:N9" and ids2 is not None and ids2[5] != "7:N20"
            and ids2[5].startswith("7:N20::x"))
    leg("L18 a later served copy: new keeps its served ID, moved goes back, its served ID never reissued", ok18,
        f"absorb {type(e0).__name__ if e0 else 'ok'}: {e0 or ''}; run {ids} {e or ''}; next {ids2} {e2 or ''}")

    # L19 a served copy without parts keeps a part on record
    rows19 = base + [("7:P1", 7, "9.1", "General"), ("7:P2", 7, "9.2", "General")]
    db = fresh(tmp, "l19", rows19)
    first19 = [sec("7:N1", "1.1", "Scope"), sec("7:N2", "1.2", "Definitions"), sec("7:N3", "1.3", "Fees"),
               sec("7:P1", "9.1", "General", part="9"), sec("7:P2", "9.2", "General", part="10")]
    r1, e1 = run(db, 7, first19)
    srv19 = seed_file(tmp, [("7:N1", 7, "1.1", "Scope"), ("7:N2", 7, "1.2", "Definitions"), ("7:N3", 7, "1.3", "Fees"),
                            ("7:P1", 7, "9.1", "General"), ("7:P2", 7, "9.2", "General")], "l19served.tsv")
    try:
        M.absorb_served(db, srv19, "parts-less served copy"); e0 = None
    except Exception as x:  # noqa: BLE001
        e0 = x
    parts = None
    if os.path.exists(db):
        c = sqlite3.connect(db)
        try: parts = dict(c.execute("SELECT stable_id, part FROM ids WHERE stable_id IN ('7:P1','7:P2')").fetchall())
        except sqlite3.Error: parts = None
        finally: c.close()
    leg("L19 a parts-less served copy keeps the parts on record", e0 is None and parts == {"7:P1": "9", "7:P2": "10"},
        f"absorb {type(e0).__name__ if e0 else 'ok'}; parts {parts}")

print(f"{sum(results)} of {len(results)} legs passed")
sys.exit(0 if all(results) else 1)
