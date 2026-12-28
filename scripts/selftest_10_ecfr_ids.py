#!/usr/bin/env python3
"""selftest_10_ecfr_ids.py LOADER_10_ECFR CFR_ID_MAP (blue fc6ed0eb; relay datadawn blue #2 item 2 and #5 item 3; rule 4).

The ID map's hook in 10_ecfr.py. Copies the given 10_ecfr.py and cfr_id_map.py into a temporary <proj>/scripts/, so the
loader's log, parse_title's JSON and the sidecar (<proj>/state/cfr_section_ids.db) land in the temporary folder, never
in openregs/. Feeds parse_title (and main, --parse-only) a small title-9 XML file built here. No network.
  H1 a section whose NODE changed keeps the ID on record: the saved JSON carries the sidecar's IDs, not the parser's
  H2 MUST REFUSE: a collapsed parse (2 sections where 60 are on record) leaves the title's last JSON byte-identical,
     and main() exits 3
  H3 no sidecar: the parser's own IDs are saved, a warning is logged, and no sidecar is made
  H4 the run logs one counts line for the title ("CFR IDs title 9: rows ...") and main() exits 0 with no refusal
  H5 MUST REFUSE (purple 9237bd32's C1 of faa90ce0): a map failure that is not a refusal (a sidecar that is not a
     database) holds each title, keeps its last JSON byte-identical, still parses the next title, and main() exits 3
Prints one line per leg and a TOTAL; exit 0 only when every leg passes."""
import importlib.util, json, logging, os, shutil, sys, tempfile
from pathlib import Path
sys.dont_write_bytecode = True
LOADER, MAPMOD = sys.argv[1:3]

def sec(n, node, head):
    return f'<DIV8 N="§ {n}" NODE="{node}" TYPE="SECTION"><HEAD>§ {n} {head}</HEAD><P>Text of {n}.</P></DIV8>'

HEADS = {9: "CHAPTER I—ANIMAL AND PLANT HEALTH INSPECTION SERVICE, DEPARTMENT OF AGRICULTURE",
         10: "CHAPTER I—NUCLEAR REGULATORY COMMISSION"}   # as reviewed in the loader's CHAPTERS: another heading holds the title

def xml(secs, title=9):
    return ('<?xml version="1.0" encoding="UTF-8"?><ECFR><DIV1 N="9" TYPE="TITLE"><DIV3 N="I" TYPE="CHAPTER"><HEAD>' + HEADS[title] + '</HEAD>'
            '<DIV5 N="1" TYPE="PART"><HEAD>PART 1—TEST</HEAD>' + "".join(secs) + "</DIV5></DIV3></DIV1></ECFR>")

class Grab(logging.Handler):
    def __init__(self): super().__init__(); self.lines = []
    def emit(self, r): self.lines.append(r.getMessage())

def load(tmp):
    for d in ("scripts", "ecfr", "state", "logs"): (tmp / d).mkdir(exist_ok=True)
    shutil.copy2(LOADER, tmp / "scripts" / "10_ecfr.py"); shutil.copy2(MAPMOD, tmp / "scripts" / "cfr_id_map.py")
    sys.modules.pop("cfr_id_map", None)
    spec = importlib.util.spec_from_file_location(f"ecfr_ids_{tmp.name}", tmp / "scripts" / "10_ecfr.py")
    mod = importlib.util.module_from_spec(spec); spec.loader.exec_module(mod)
    for hd in list(mod.log.handlers):
        if isinstance(hd, logging.StreamHandler) and not isinstance(hd, logging.FileHandler): mod.log.removeHandler(hd)
    g = Grab(); mod.log.addHandler(g); mod.log.setLevel(logging.INFO)
    m = importlib.util.spec_from_file_location(f"map_{tmp.name}", tmp / "scripts" / "cfr_id_map.py")
    mm = importlib.util.module_from_spec(m); m.loader.exec_module(mm)
    return mod, mm, g

def close(mod, g):
    for hd in list(mod.log.handlers): hd.close(); mod.log.removeHandler(hd)

def seed(mm, tmp, rows):
    p = tmp / "seed.tsv"
    with open(p, "w") as f:
        f.write("section_id\ttitle\tsection_number\theading\ttext_len\ttext_sha16\n")
        for sid, num, head in rows: f.write(f"{sid}\t9\t{num}\t{head}\t10\t\n")
    mm.seed(str(tmp / "state" / "cfr_section_ids.db"), str(p), "selftest seed")

def run_main(mod, titles=("9",)):
    old = sys.argv; sys.argv = ["10_ecfr.py", "--titles", *titles, "--parse-only"]
    try:
        mod.main(); return 0
    except SystemExit as e:
        return e.code if isinstance(e.code, int) else 1
    except Exception as e:  # noqa: BLE001  a crash out of main() is a result here, not a test error
        return f"crashed: {type(e).__name__}"
    finally:
        sys.argv = old

res = []
def leg(name, ok, detail): res.append(ok); print(f"{'PASS' if ok else 'FAIL'} {name}: {detail}")

with tempfile.TemporaryDirectory() as td:
    base = Path(td)
    # H1
    t = base / "h1"; t.mkdir(); mod, mm, g = load(t)
    seed(mm, t, [("9:fixture-1", "1.1", "Test."), ("9:fixture-2", "1.2", "Plain.")])
    (t / "ecfr" / "title9.xml").write_text(xml([sec("1.1", "moved-11", "Test."), sec("1.2", "moved-12", "Plain.")]), encoding="utf-8")
    try:
        mod.parse_title(t / "ecfr" / "title9.xml", 9); saved = [s["section_id"] for s in json.load(open(t / "ecfr" / "title9_parsed.json"))]
    except Exception as e:  # noqa: BLE001
        saved = f"{type(e).__name__}: {e}"
    leg("H1 a moved NODE keeps the ID on record in the saved JSON", saved == ["9:fixture-1", "9:fixture-2"], f"saved {saved}")
    close(mod, g)
    # H2
    t = base / "h2"; t.mkdir(); mod, mm, g = load(t)
    seed(mm, t, [(f"9:n{i}", f"1.{i}", f"Section {i}.") for i in range(1, 61)])
    last = json.dumps([{"section_id": "9:n1", "kept": "last week's parse"}]).encode()
    (t / "ecfr" / "title9_parsed.json").write_bytes(last)
    (t / "ecfr" / "title9.xml").write_text(xml([sec("1.1", "n1", "Section 1."), sec("1.2", "n2", "Section 2.")]), encoding="utf-8")
    rc = run_main(mod)
    same = (t / "ecfr" / "title9_parsed.json").read_bytes() == last
    leg("H2 MUST REFUSE: a collapsed parse keeps last JSON byte-identical, main exits 3", same and rc == 3,
        f"JSON unchanged {same}, main exit {rc}, refusal logged {any('REFUSED' in l for l in g.lines)}")
    close(mod, g)
    # H3
    t = base / "h3"; t.mkdir(); mod, mm, g = load(t)
    (t / "ecfr" / "title9.xml").write_text(xml([sec("1.1", "nat-1", "Test.")]), encoding="utf-8")
    try:
        mod.parse_title(t / "ecfr" / "title9.xml", 9); saved = [s["section_id"] for s in json.load(open(t / "ecfr" / "title9_parsed.json"))]
    except Exception as e:  # noqa: BLE001
        saved = f"{type(e).__name__}: {e}"
    made = (t / "state" / "cfr_section_ids.db").exists()
    warned = any("sidecar is missing" in l for l in g.lines)
    leg("H3 no sidecar: parser's IDs saved, a warning, no sidecar made", saved == ["9:nat-1"] and not made and warned,
        f"saved {saved}, sidecar made {made}, warned {warned}")
    close(mod, g)
    # H4
    t = base / "h4"; t.mkdir(); mod, mm, g = load(t)
    seed(mm, t, [("9:fixture-1", "1.1", "Test."), ("9:fixture-2", "1.2", "Plain.")])
    (t / "ecfr" / "title9.xml").write_text(xml([sec("1.1", "fixture-1", "Test."), sec("1.2", "fixture-2", "Plain."), sec("1.3", "fixture-3", "New.")]), encoding="utf-8")
    rc = run_main(mod)
    cl = [l for l in g.lines if l.startswith("CFR IDs title 9: rows")]
    leg("H4 one counts line for the title, and main exits 0", len(cl) == 1 and rc == 0, f"counts lines {len(cl)}, main exit {rc}")
    close(mod, g)
    # H5
    t = base / "h5"; t.mkdir(); mod, mm, g = load(t)
    (t / "state" / "cfr_section_ids.db").write_bytes(b"this is not a database\n" * 64)
    last = {}
    for tn in (9, 10):
        last[tn] = json.dumps([{"section_id": f"{tn}:kept", "kept": "last week's parse"}]).encode()
        (t / "ecfr" / f"title{tn}_parsed.json").write_bytes(last[tn])
        (t / "ecfr" / f"title{tn}.xml").write_text(xml([sec("1.1", f"t{tn}-1", "Test.")], tn).replace('DIV1 N="9"', f'DIV1 N="{tn}"'), encoding="utf-8")
    rc = run_main(mod, ("9", "10"))
    same = all((t / "ecfr" / f"title{tn}_parsed.json").read_bytes() == last[tn] for tn in (9, 10))
    parsed10 = any("from Title 10" in l for l in g.lines)
    held = sum("the ID map FAILED" in l for l in g.lines)
    leg("H5 MUST REFUSE: a non-refusal map failure holds each title, JSON byte-identical, next title parsed, main exits 3",
        same and parsed10 and held == 2 and rc == 3, f"JSON unchanged {same}, title 10 parsed {parsed10}, titles held {held}, main exit {rc}")
    close(mod, g)
print(f"TOTAL: {sum(res)} of {len(res)} legs passed")
sys.exit(0 if all(res) else 1)
