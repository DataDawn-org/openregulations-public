#!/usr/bin/env python3
"""selftest_committees_from_chambers.py [LOADER] — the test of 13_committees_from_chambers.py (relay datadawn green #4
item 4, #5 items 3 and 5; green db103ba4). Synthetic fixtures served by a fake fetch: nothing leaves this machine, no
real key is read, and every write goes to a temporary members folder.

Legs (each must hold):
  S1 shape: 05_build_database.py's own import_committees() (extracted literally from the live 05, never copied) reads the
     written pair into its own DDL: 6 committees, 16 memberships, urls carried or empty, plain members' titles ''.
  S2 House rules: Clerk rank; Clerk title as written; "Ranking Member" for the untitled minority rank 1; side by caucus.
  S3 Senate rules: SSAF00 written SSAF; side by majority_party; rank = order within side; "Ranking" -> "Ranking Member".
  S4 joint: House members from the Clerk and senators from the Senate's file under one id; chamber key on joint only.
  S5 no key: the fake key is in no written file and not in stdout; it travelled only as api_key to Congress.gov.
  W1 dated copies: the old pair is kept in archive/ under its mtime date, byte for byte; the new files are mode 664.
  W2 a second identical run writes nothing (RESULT UNCHANGED, no new archive file).
  D1 a known committee Congress.gov no longer lists, whose file is gone, is dropped and recorded; the run passes.
  R1-R8 refusals, each rc 3 with the old pair untouched: R1 a senator missing from the Senate's list; R2 Congress.gov's
     state disagrees; R3 a senator missing from Congress.gov's current members; R4 a count under its floor; R5 a Clerk
     code with no id; R6 a known committee's file gone while Congress.gov still lists it; R7 the Clerk's file fails;
     R8 a senator matched twice (same last name and state, first name matching neither).
  B1-B13, H1, H2 (relay datadawn blue #3 item 2, blue f3e0deb8; B12, B13 on purple aee97a68's C1): www.senate.gov's first refusal (401/403/429) or block
     page (Akamai's: Server AkamaiGHost or X-Reference-Error at any status, its page markers at 4xx/5xx) stops the run
     whatever the code, never a drop, and the Senate is not asked again; 5 unavailable answers in a row (5xx, timeout,
     connection error) stop it; any other answer resets the count; ordinary answers (Server Apache) pass; http_fetch
     keeps a refusal's headers and page for the judge.
Exit 0 PASS, 1 FAIL, 2 cannot run. Run with -B under PYTHONDONTWRITEBYTECODE=1.
"""
import ast, copy, importlib.util, io, json, logging, os, sqlite3, sys, tempfile, contextlib
from datetime import date
from pathlib import Path

HERE = Path(__file__).resolve().parent
LOADER = Path(sys.argv[1]) if len(sys.argv) > 1 else HERE / "13_committees_from_chambers.py"
FIVE = Path("/mnt/data/datadawn/openregs/scripts/05_build_database.py")
KEY = "FAKE-KEY-7c1e-not-real"
try:
    spec = importlib.util.spec_from_file_location("committees_loader", LOADER)
    L = importlib.util.module_from_spec(spec); spec.loader.exec_module(L)
    src5 = FIVE.read_text(encoding="utf-8")
    fn = next(n for n in ast.parse(src5).body if isinstance(n, ast.FunctionDef) and n.name == "import_committees")
    IMPORT_COMMITTEES = ast.get_source_segment(src5, fn)
except Exception as e:
    print(f"CANNOT RUN: {type(e).__name__}: {e}"); sys.exit(2)

CLERK = """<MemberData publish-date="test"><title-info><majority>R</majority><minority>D</minority></title-info><members>
<member><statedistrict>AA01</statedistrict><member-info><bioguideID>H000001</bioguideID><lastname>Alpha</lastname><firstname>Ann</firstname><official-name>Ann Alpha</official-name><party>R</party><caucus>R</caucus></member-info>
 <committee-assignments><committee comcode="AG00" rank="1" leadership="Chairman"/><subcommittee subcomcode="AG15" rank="1" leadership="Chair"/><committee comcode="EC00" rank="1"/></committee-assignments></member>
<member><statedistrict>AA02</statedistrict><member-info><bioguideID>H000002</bioguideID><lastname>Beta</lastname><firstname>Bob</firstname><official-name>Bob Beta</official-name><party>D</party><caucus>D</caucus></member-info>
 <committee-assignments><committee comcode="AG00" rank="1"/><subcommittee subcomcode="AG15" rank="2"/></committee-assignments></member>
<member><statedistrict>AA03</statedistrict><member-info><bioguideID>H000003</bioguideID><lastname>Gamma</lastname><firstname>Cy</firstname><official-name>Cy Gamma</official-name><party>R</party><caucus>R</caucus></member-info>
 <committee-assignments><committee comcode="AG00" rank="2"/><committee comcode="EC00" rank="2"/></committee-assignments></member>
<member><statedistrict>AA04</statedistrict><member-info><bioguideID>H000004</bioguideID><lastname>Delta</lastname><firstname>Di</firstname><official-name>Di Delta</official-name><party>I</party><caucus>D</caucus></member-info>
 <committee-assignments><committee comcode="AG00" rank="2"/></committee-assignments></member>
<member><statedistrict>AA05</statedistrict><member-info><bioguideID>H000005</bioguideID><lastname>Eps</lastname><firstname>Ed</firstname><party>R</party></member-info><committee-assignments/></member>
</members><committees>
<committee type="standing" comcode="AG00"><committee-fullname>Committee on Agriculture</committee-fullname><subcommittee subcomcode="AG15"><subcommittee-fullname>Livestock</subcommittee-fullname></subcommittee></committee>
<committee type="joint" comcode="EC00"><committee-fullname>Joint Economic Committee (Clerk)</committee-fullname></committee>
</committees></MemberData>"""


def senate_file(code, name, maj, members, subs=()):
    def mm(rows):
        return "".join(f"<member><name><first>{f}</first><last>{l}</last></name><state>{s}</state><party>{p}</party><position>{pos}</position></member>" for f, l, s, p, pos in rows)
    sx = "".join(f"<subcommittee><subcommittee_name>{n}</subcommittee_name><committee_code>{c}</committee_code><members>{mm(r)}</members></subcommittee>" for c, n, r in subs)
    return (f"<committee_membership><committees><majority_party>{maj}</majority_party><committee_name>{name}</committee_name>"
            f"<committee_code>{code}00</committee_code><members>{mm(members)}</members>{sx}</committees></committee_membership>")


SEN = {"Sam": ("Sam", "Senone", "AL", "R"), "Tia": ("Tia", "Twosen", "AK", "R"), "Uma": ("Uma", "Usen", "AZ", "D")}
FILES = {
    "SSAF": senate_file("SSAF", "Agriculture, Nutrition, and Forestry", "R",
                        [SEN["Sam"] + ("Chairman",), SEN["Tia"] + ("Member",), SEN["Uma"] + ("Ranking",)],
                        [("SSAF13", "Rural Development", [SEN["Tia"] + ("Chairman",), SEN["Uma"] + ("Member",)])]),
    "JSEC": senate_file("JSEC", "Joint Economic Committee", "R", [SEN["Sam"] + ("Vice Chairman",), SEN["Uma"] + ("Member",)]),
    "SSXX": senate_file("SSXX", "Select Committee on Testing", "R", [SEN["Tia"] + ("Member",)]),
}
ROSTER = [("Senone", "Sam", "AL", "S000001"), ("Twosen", "Tia", "AK", "T000002"), ("Usen", "Uma", "AZ", "U000003")]
CG_MEMBERS = [{"bioguideId": "S000001", "name": "Senone, Sam", "state": "Alabama", "terms": {"item": [{"chamber": "Senate", "startYear": 2019}]}},
              {"bioguideId": "T000002", "name": "Twosen, Tia", "state": "Alaska", "terms": {"item": [{"chamber": "House of Representatives", "startYear": 2011, "endYear": 2015}, {"chamber": "Senate", "startYear": 2015}]}},
              {"bioguideId": "U000003", "name": "Usen, Uma", "state": "Arizona", "terms": {"item": [{"chamber": "Senate", "startYear": 2021}]}},
              {"bioguideId": "H000001", "name": "Alpha, Ann", "state": "Alabama", "terms": {"item": [{"chamber": "House of Representatives", "startYear": 2021}]}}]
CG_CODES = ["ssaf00", "jsec00", "ssxx00"]
FLOORS = {"house_committees": 1, "senate_committees": 2, "joint_committees": 1, "house_members_assigned": 4,
          "senators_assigned": 3, "pairs": 16}


def world(**over):
    w = {"clerk": CLERK, "files": dict(FILES), "roster": list(ROSTER), "cg_members": copy.deepcopy(CG_MEMBERS),
         "cg_codes": list(CG_CODES), "clerk_status": 200, "known": ["SSAF", "JSEC"]}
    w.update(over)
    return w


def fake_fetch_for(w, calls):
    def fetch(url, params):
        calls.append((url, dict(params or {})))
        if url == L.CLERK:
            return w["clerk_status"], (w["clerk"].encode() if w["clerk_status"] == 200 else b"")
        if url == L.SENATORS:
            x = "".join(f"<member><last_name>{a}</last_name><first_name>{b}</first_name><state>{c}</state><bioguide_id>{d}</bioguide_id></member>" for a, b, c, d in w["roster"])
            return 200, f"<contact_information>{x}</contact_information>".encode()
        if url.startswith(L.SENATE_FILE.split("{")[0]):
            code = url.rsplit("_", 1)[1].split(".")[0]
            return (200, w["files"][code].encode()) if code in w["files"] else (404, b"")
        if url == f"{L.CG}/member":
            if (params or {}).get("api_key") != KEY:
                return 403, b""
            if w.get("cg_raw") is not None:
                return 200, w["cg_raw"]
            if w.get("cg_raise"):
                raise RuntimeError(f"connection reset; request params {params}")
            off = int(params.get("offset", 0)); page = w["cg_members"][off:off + 2]
            return 200, json.dumps({"members": page, "pagination": {"count": len(w["cg_members"])}}).encode()
        if url.startswith(f"{L.CG}/committee/"):
            if (params or {}).get("api_key") != KEY:
                return 403, b""
            chamber = url.rsplit("/", 1)[1]
            items = [{"systemCode": c, "chamber": chamber} for c in w["cg_codes"] if (c[0] == "j") == (chamber == "joint")]
            return 200, json.dumps({"committees": items, "pagination": {"count": len(items)}}).encode()
        return 404, b""
    return fetch


OLD_C = b'[{"type": "house", "name": "Old", "thomas_id": "HSAG", "subcommittees": []}]\n'
OLD_M = b'{"HSAG": [{"name": "Old Member", "party": "majority", "rank": 1, "bioguide": "Z000009"}]}\n'


def run_world(w, members_dir, floors=FLOORS):
    calls, buf = [], io.StringIO()
    L.SENATE_CODES_KNOWN = list(w["known"])
    with contextlib.redirect_stdout(buf):
        rc = L.run(fetch=fake_fetch_for(w, calls), key=KEY, members_dir=members_dir, dry_run=False,
                   today=date(2026, 12, 13), floors=floors, spacing=0)
    return rc, buf.getvalue(), calls


def fresh_dir(tmp, name):
    d = Path(tmp) / name; d.mkdir()
    for n, b in (("committees-current.json", OLD_C), ("committee-membership-current.json", OLD_M)):
        (d / n).write_bytes(b); os.utime(d / n, (1772539200, 1772539200))      # 2026-03-03 12:00 UTC (06:00 CST)
    return d


fails, ran = [], []
EXPECTED_LEGS = 46   # + B1-B13 H1 H2 (relay datadawn blue #3 item 2, blue f3e0deb8; B12 B13 purple aee97a68's C1); (+ W5, S6)  18 in seal 6ed7e379, whose last line said 19/19 (hard-coded), + R9 and R10 (58f3fcbc), + W3 (orange), + R11 R12 W3b W4 (purple C5); + N1 N2 N3 M1 (relay datadawn green #8; M1 = purple's q9)
# The reason orange's January cover anchors on (relay datadawn green #8 item 1), and the machine line orange 9eb4ab21
# proposed for it (relay orange #10). Pinned here as literals, not read from the loader, so a change of wording fails.
NO_CG_COMMITTEES = "Congress.gov lists no committees for the current Congress"
NO_CG_LINE = "REFUSED-REASON: no-committees-listed"
refusal_outs = []    # (leg, output) of every refusal leg, for N2
def leg(name, ok, detail=""):
    ran.append(name)
    print(("ok   " if ok else "FAIL ") + name + ("" if ok else f": {detail}"))
    if not ok:
        fails.append(name)


tmp = tempfile.mkdtemp(prefix="committees_selftest_")
d = fresh_dir(tmp, "main")
rc, out, calls = run_world(world(), d)
if rc != 0:
    print(f"FAIL: the clean world refused (rc {rc}): {out.strip()[-300:]}"); sys.exit(1)
cm = json.loads((d / "committees-current.json").read_text()); mm = json.loads((d / "committee-membership-current.json").read_text())
# S1: 05's own importer
conn = sqlite3.connect(":memory:")
conn.executescript("""CREATE TABLE committees (committee_id TEXT PRIMARY KEY, name TEXT, chamber TEXT, url TEXT, parent_committee_id TEXT);
CREATE TABLE committee_memberships (bioguide_id TEXT NOT NULL, committee_id TEXT NOT NULL, member_name TEXT, party TEXT, title TEXT, rank INTEGER, PRIMARY KEY (bioguide_id, committee_id));""")
ns = {"json": json, "sqlite3": sqlite3, "log": logging.getLogger("t"), "MEMBERS_DIR": d}
exec(IMPORT_COMMITTEES, ns)
n_imp = ns["import_committees"](conn)
rows = {r[0]: r for r in conn.execute("SELECT committee_id, name, chamber, url, parent_committee_id FROM committees")}
blank_titles = conn.execute("SELECT COUNT(*) FROM committee_memberships WHERE title = ''").fetchone()[0]
null_titles = conn.execute("SELECT COUNT(*) FROM committee_memberships WHERE title IS NULL").fetchone()[0]
leg("S1 shape (05's importer)", sorted(rows) == ["HSAG", "HSAG15", "JSEC", "SSAF", "SSAF13", "SSXX"] and n_imp == 16
    and rows["HSAG"][3] == L.URLS["HSAG"] and rows["SSAF"][3] == L.URLS["SSAF"] and rows["SSXX"][3] == ""
    and rows["HSAG15"][4] == "HSAG" and rows["SSAF13"][4] == "SSAF" and rows["JSEC"][2] == "joint" and null_titles == 0 and blank_titles == 9,
    f"ids {sorted(rows)}, memberships {n_imp}, urls {[rows.get(k, (0, 0, 0, None))[3] for k in ('HSAG', 'SSAF', 'SSXX')]}, blank/null titles {blank_titles}/{null_titles}")
def ent(cid, bg):
    return next((e for e in mm.get(cid, []) if e["bioguide"] == bg), None)
want_h = {("HSAG", "H000001"): ("majority", 1, "Chairman"), ("HSAG", "H000002"): ("minority", 1, "Ranking Member"),
          ("HSAG", "H000003"): ("majority", 2, None), ("HSAG", "H000004"): ("minority", 2, None),
          ("HSAG15", "H000001"): ("majority", 1, "Chair"), ("HSAG15", "H000002"): ("minority", 2, None)}
got_h = {k: ((ent(*k) or {}).get("party"), (ent(*k) or {}).get("rank"), (ent(*k) or {}).get("title")) for k in want_h}
leg("S2 House rules", got_h == want_h and "H000005" not in json.dumps(mm), f"{got_h}")
want_s = {("SSAF", "S000001"): ("majority", 1, "Chairman"), ("SSAF", "T000002"): ("majority", 2, None),
          ("SSAF", "U000003"): ("minority", 1, "Ranking Member"), ("SSAF13", "T000002"): ("majority", 1, "Chairman"),
          ("SSAF13", "U000003"): ("minority", 1, None), ("SSXX", "T000002"): ("majority", 1, None)}
got_s = {k: ((ent(*k) or {}).get("party"), (ent(*k) or {}).get("rank"), (ent(*k) or {}).get("title")) for k in want_s}
leg("S3 Senate rules", got_s == want_s, f"{got_s}")
js = {(e["bioguide"], e.get("chamber"), e.get("title")) for e in mm.get("JSEC", [])}
chamber_elsewhere = any("chamber" in e for cid, es in mm.items() if not cid.startswith("J") for e in es)
leg("S4 joint merge", js == {("H000001", "house", None), ("H000003", "house", None), ("S000001", "senate", "Vice Chairman"), ("U000003", "senate", None)}
    and not chamber_elsewhere and next(c for c in cm if c["thomas_id"] == "JSEC")["name"] == "Joint Economic Committee", f"{js}, chamber off-joint {chamber_elsewhere}")
written = b"".join(p.read_bytes() for p in d.rglob("*") if p.is_file())
cg_calls = [c for c in calls if c[0].startswith(L.CG)]
leg("S5 no key written or printed", KEY.encode() not in written and KEY not in out and cg_calls and all(c[1].get("api_key") == KEY for c in cg_calls)
    and all(c[1].get("api_key") is None for c in calls if not c[0].startswith(L.CG)), "key found or misrouted")
arch = sorted(p.name for p in (d / "archive").iterdir())
modes = {oct((d / n).stat().st_mode & 0o777) for n in ("committees-current.json", "committee-membership-current.json", "committees_provenance.json")}
leg("W1 dated copies and modes", arch == ["committee-membership-current.2026-03-03.json", "committees-current.2026-03-03.json"]
    and (d / "archive/committees-current.2026-03-03.json").read_bytes() == OLD_C and (d / "archive/committee-membership-current.2026-03-03.json").read_bytes() == OLD_M
    and modes == {"0o664"}, f"archive {arch}, modes {modes}")
rc2, out2, _ = run_world(world(), d)
leg("W2 identical run writes nothing", rc2 == 0 and "RESULT UNCHANGED" in out2 and sorted(p.name for p in (d / "archive").iterdir()) == arch, out2.strip()[-200:])
dd = fresh_dir(tmp, "d1")
rcd, outd, _ = run_world(world(known=["SSAF", "JSEC", "SSOLD"]), dd)
prov = json.loads((dd / "committees_provenance.json").read_text()) if (dd / "committees_provenance.json").exists() else {}
leg("D1 a dissolved known committee is dropped and recorded", rcd == 0 and any(x.startswith("SSOLD") for x in prov.get("dropped_committees", [])), outd.strip()[-200:])
d2 = fresh_dir(tmp, "d2")
rc2b, out2b, _ = run_world(world(files=dict(FILES, SSXX="<html>no such page</html>")), d2, dict(FLOORS, senate_committees=1, pairs=15))
prov2 = json.loads((d2 / "committees_provenance.json").read_text()) if (d2 / "committees_provenance.json").exists() else {}
cm2 = json.loads((d2 / "committees-current.json").read_text()) if rc2b == 0 else []
leg("D2 a code only Congress.gov lists, with no Senate file, is dropped and recorded", rc2b == 0 and "SSXX" not in {c["thomas_id"] for c in cm2}
    and any(x.startswith("SSXX (only Congress.gov lists it") for x in prov2.get("dropped_committees", [])), out2b.strip()[-200:])


def refused(name, w, why, floors=FLOORS):
    """rc 3, the refusal names its own check (why), and the old pair untouched."""
    rd = fresh_dir(tmp, name.split()[0])
    try:
        rcx, outx, _ = run_world(w, rd, floors)
    except Exception as e:
        rcx, outx = None, f"escaped run(): {type(e).__name__}: {e}"
    untouched = (rd / "committees-current.json").read_bytes() == OLD_C and (rd / "committee-membership-current.json").read_bytes() == OLD_M \
        and not (rd / "archive").exists() and not (rd / "committees_provenance.json").exists()
    refusal_outs.append((name, outx))
    leg(name, rcx == 3 and "REFUSED" in outx and why in outx and untouched, f"rc {rcx}, untouched {untouched}, wanted {why!r}: {outx.strip()[-160:]}")


refused("R1 senator missing from the Senate's list", world(roster=ROSTER[:2]), "not matched exactly once in the Senate's list")
bad_state = copy.deepcopy(CG_MEMBERS); bad_state[2]["state"] = "Arkansas"
refused("R2 Congress.gov's state disagrees", world(cg_members=bad_state), "not confirmed by Congress.gov")
refused("R3 senator missing from Congress.gov", world(cg_members=[m for m in CG_MEMBERS if m["bioguideId"] != "T000002"]), "not confirmed by Congress.gov")
refused("R4 a count under its floor", world(), "under their floors", floors=dict(FLOORS, pairs=17))
refused("R5 a Clerk code with no id", world(clerk=CLERK.replace("</committees>", '<committee type="select" comcode="ZZ00"><committee-fullname>New</committee-fullname></committee></committees>')), "no id in HOUSE_CODE")
refused("R6 a known, listed committee's file gone", world(files={k: v for k, v in FILES.items() if k != "SSAF"}), "the Senate's file for SSAF: status 404")
refused("R6b a known committee's file not membership XML", world(files=dict(FILES, SSAF="<html>no such page</html>")), "the Senate's file for SSAF: status 200, not its membership XML")
refused("R7 the Clerk's file fails", world(clerk_status=500), "the Clerk's MemberData.xml: status 500")
refused("R8 a senator matched twice", world(roster=ROSTER + [("Usen", "Una", "AZ", "U000099")], files=dict(FILES, SSAF=FILES["SSAF"].replace("<first>Uma</first>", "<first>Ula</first>", 1))), "not matched exactly once in the Senate's list")
no_name = copy.deepcopy(CG_MEMBERS); no_name[2]["name"] = ""
refused("R9 Congress.gov gives a matched senator no name (purple 9348959a C1)", world(cg_members=no_name), "not confirmed by Congress.gov")
other_name = copy.deepcopy(CG_MEMBERS); other_name[2]["name"] = "Vee, Uma"
refused("R10 Congress.gov names a different last name", world(cg_members=other_name), "not confirmed by Congress.gov")
refused("R11 the Clerk's file is a 200 with broken XML (purple 9348959a C5)", world(clerk="<MemberData><members><member>"), "ParseError")
refused("R12 Congress.gov's member list is a 200 that isn't JSON (purple 9348959a C5)", world(cg_raw=b"<html>busy</html>"), "JSONDecodeError")


def write_fault(label, mod, attr, nth):
    """Plant OSError(28) on the nth call (or each call in a set) of mod.attr during a run that would replace the pair; restored after."""
    d = fresh_dir(tmp, label); real, n = getattr(mod, attr), [0]
    def failing(*a, **k):
        n[0] += 1
        if n[0] == nth or (isinstance(nth, set) and n[0] in nth):
            raise OSError(28, "No space left on device (planted)")
        return real(*a, **k)
    setattr(mod, attr, failing)
    try:
        try:
            rc, out, _ = run_world(world(), d)
        except Exception as e:
            rc, out = None, f"escaped run(): {type(e).__name__}: {e}"
    finally:
        setattr(mod, attr, real)
    pair_old = (d / "committees-current.json").read_bytes() == OLD_C and (d / "committee-membership-current.json").read_bytes() == OLD_M
    arch = {q.name: q.read_bytes() for q in (d / "archive").iterdir()} if (d / "archive").exists() else {}
    arch_ok = arch.get("committees-current.2026-03-03.json") == OLD_C and arch.get("committee-membership-current.2026-03-03.json") == OLD_M
    tmps = sorted(q.name for q in d.glob(".*.tmp"))
    no_prov = not (d / "committees_provenance.json").exists()
    return rc, out, pair_old, arch_ok, tmps, no_prov, n[0]


# W3, W3b (orange 9eb4ab21's finding; purple C5): an OSError after the first rename, or after both pair files, exits 4, puts
# the old pair back from what it replaced, leaves no temp file and no provenance, and says so.
for label, nth, name in (("W3", 2, "W3 an OSError between the two renames exits 4 and puts the old pair back (orange 9eb4ab21; purple C5)"),
                         ("W3b", 3, "W3b an OSError at the provenance rename, after both pair files, exits 4 and puts the old pair back")):
    rc, out, pair_old, arch_ok, tmps, no_prov, calls = write_fault(label, L.os, "replace", nth)
    refusal_outs.append((name, out))
    leg(name, rc == 4 and "REFUSED at the write" in out and "OSError" in out and "put back" in out and pair_old and arch_ok
        and not tmps and no_prov and calls >= nth,
        f"rc {rc}, old pair on disk {pair_old}, dated copies {arch_ok}, temp files {tmps}, no provenance {no_prov}, calls {calls}: {out.strip()[-200:]}")
# W4 (purple C5): an OSError while keeping the dated copies exits 4 with nothing replaced.
rc, out, pair_old, arch_ok, tmps, no_prov, calls = write_fault("W4", L.shutil, "copy2", 1)
refusal_outs.append(("W4", out))
leg("W4 an OSError while keeping the dated copies exits 4, nothing replaced (purple C5)",
    rc == 4 and "REFUSED at the write" in out and "OSError" in out and "nothing was replaced" in out and pair_old and not tmps and no_prov,
    f"rc {rc}, old pair on disk {pair_old}, temp files {tmps}, no provenance {no_prov}: {out.strip()[-200:]}")
# W5: the put-back itself fails (the disk stays full): exit 4, and the line says it could not finish and the pair may be mixed,
# never "the old pair is as it was". Written after the put-back code; its red half is the two earlier loaders.
rc, out, pair_old, arch_ok, tmps, no_prov, calls = write_fault("W5", L.os, "replace", {2, 3})
refusal_outs.append(("W5", out))
leg("W5 a failed put-back exits 4 and says the pair may be mixed, with the dated copies kept",
    rc == 4 and "could NOT finish" in out and "may be mixed" in out and "as it was" not in out and arch_ok and not pair_old,
    f"rc {rc}, old pair on disk {pair_old}, dated copies {arch_ok}, calls {calls}: {out.strip()[-200:]}")
# S6: an error whose text holds the key (here a fetch raising with its params) refuses (exit 3) without printing the key.
d6 = fresh_dir(tmp, "S6")
try:
    rc6, out6, _ = run_world(world(cg_raise=True), d6)
except Exception as e:
    rc6, out6 = None, f"escaped run(): {type(e).__name__}"
leg("S6 an error whose text holds the key refuses without printing it", rc6 == 3 and "RuntimeError" in out6 and KEY not in out6,
    f"rc {rc6}, key printed {KEY in out6}")
refusal_outs.append(("S6", out6))
# M1 (purple 9348959a's q9): config.json unreadable -> main() refuses, exit 3, naming config.json, and runs nothing.
bad_cfg = Path(tmp) / "config_broken.json"; bad_cfg.write_text("{not json", encoding="utf-8")
real_cfg, real_argv, buf = L.CONFIG, sys.argv, io.StringIO()
L.CONFIG, sys.argv = bad_cfg, ["13_committees_from_chambers.py", "--dry-run"]
try:
    with contextlib.redirect_stdout(buf):
        rcm = L.main()
    outm = buf.getvalue()
except BaseException as e:   # an unguarded read escapes main(); argparse's SystemExit is caught too
    rcm, outm = None, f"escaped main(): {type(e).__name__}"
finally:
    L.CONFIG, sys.argv = real_cfg, real_argv
refusal_outs.append(("M1", outm))
leg("M1 an unreadable config.json refuses (exit 3) and runs nothing (purple q9)",
    rcm == 3 and "REFUSED" in outm and "reading config.json" in outm and "RESULT" not in outm, f"rc {rcm}: {outm.strip()[-160:]}")
# B and H legs (relay datadawn blue #3 item 2; blue f3e0deb8). An ordinary www.senate.gov answer carries Server Apache and
# no Akamai reference (orange 88b8785c's re-probe 2026-11-28, README :27; orange 15e80665's 12-14, r20_senate/README :11);
# a refusal carries Server AkamaiGHost, X-Reference-Error and an "Access Denied" page (§813). Bodies here are planted.
class Hdr(bytes):
    """A fake answer body that carries response headers (lower-case names), as the candidate's http_fetch returns them."""
    headers = {}


def answer(body=b"", **hdrs):
    a = Hdr(body); a.headers = {k.replace("_", "-").lower(): v for k, v in hdrs.items()}
    return a


AKAMAI_PAGE = (b"<HTML><HEAD><TITLE>Access Denied</TITLE></HEAD><BODY>You don't have permission to access this server."
               b"<P>Reference #18.planted0<P>https://errors.edgesuite.net/18.planted0</BODY></HTML>")
SEN = "https://www.senate.gov/"
FL2 = dict(FLOORS, senate_committees=1, pairs=15)      # D2's floors: a run that drops SSXX still passes them
CG9 = CG_CODES + [f"ssz{c}00" for c in "abcdefghi"]    # nine more committees only Congress.gov lists, asked after SSXX


def senate_run(w, name, answers, floors=FL2, apache=False):
    """w with answers[code or 'SENATORS'] = (status, body) for www.senate.gov -> rc, out, calls, untouched, provenance."""
    rd = fresh_dir(tmp, name)
    calls = []; base = fake_fetch_for(w, calls)
    def fetch(url, params):
        key = "SENATORS" if url == L.SENATORS else (url.rsplit("_", 1)[1].split(".")[0] if url.startswith(L.SENATE_FILE.split("{")[0]) else None)
        if key is not None and key in answers:
            calls.append((url, dict(params or {})))
            return answers[key]
        st, body = base(url, params)
        return (st, answer(body, server="Apache")) if apache and url.startswith(SEN) else (st, body)
    buf = io.StringIO()
    L.SENATE_CODES_KNOWN = list(w["known"])
    try:
        with contextlib.redirect_stdout(buf):
            rc = L.run(fetch=fetch, key=KEY, members_dir=rd, dry_run=False, today=date(2026, 12, 13), floors=floors, spacing=0)
    except Exception as e:
        rc = None; buf.write(f"escaped run(): {type(e).__name__}: {e}")
    out = buf.getvalue()
    untouched = (rd / "committees-current.json").read_bytes() == OLD_C and (rd / "committee-membership-current.json").read_bytes() == OLD_M \
        and not (rd / "archive").exists() and not (rd / "committees_provenance.json").exists()
    prov = json.loads((rd / "committees_provenance.json").read_text()) if (rd / "committees_provenance.json").exists() else {}
    return rc, out, calls, untouched, prov


def senate_after(calls, key):
    """The www.senate.gov requests made after the first request for key (None if key was never asked)."""
    idx = next((i for i, (u, _) in enumerate(calls) if (u == L.SENATORS if key == "SENATORS" else u.endswith(f"_{key}.xml"))), None)
    return None if idx is None else [u.rsplit("/", 1)[1] for u, _ in calls[idx + 1:] if u.startswith(SEN)]


def stops(name, w, answers, key, says=()):
    """rc 3, the old pair untouched, no www.senate.gov request after key's, and the REFUSED line says each of says."""
    rc, out, calls, untouched, _ = senate_run(w, name.split()[0], answers)
    after = senate_after(calls, key)
    refusal_outs.append((name, out))
    leg(name, rc == 3 and "REFUSED" in out and untouched and after == [] and all(x in out for x in says),
        f"rc {rc}, untouched {untouched}, www.senate.gov asked after {key}: {after}; wanted {says}: {out.strip()[-200:]}")


STOP_SAYS = ("www.senate.gov", "not asked again")
stops("B1 a 403 on a committee only Congress.gov lists stops the run, not a drop", world(), {"SSXX": (403, b"")}, "SSXX", STOP_SAYS + ("403",))
# B12, B13 (purple aee97a68's C1, 12-19): B1's shape with a 429 and a 401, so neither status can leave the refusal list
# unseen (purple's plants dropping either passed 44/44).
stops("B12 a 429 on a committee only Congress.gov lists stops the run, not a drop", world(), {"SSXX": (429, b"")}, "SSXX", STOP_SAYS + ("429",))
stops("B13 a 401 on a committee only Congress.gov lists stops the run, not a drop", world(), {"SSXX": (401, b"")}, "SSXX", STOP_SAYS + ("401",))
stops("B2 a 403 on a known committee Congress.gov no longer lists stops the run, not a drop (green db103ba4's case)",
      world(known=["SSAF", "JSEC", "SSOLD"]), {"SSOLD": (403, b"")}, "SSOLD", STOP_SAYS + ("403",))
stops("B3 a block page served with 200 (Server AkamaiGHost) stops the run", world(),
      {"SSXX": (200, answer(AKAMAI_PAGE, server="AkamaiGHost"))}, "SSXX", STOP_SAYS + ("Akamai",))
stops("B4 a 404 carrying X-Reference-Error is Akamai's answer, not a missing file: it stops the run", world(cg_codes=CG9),
      {"SSZA": (404, answer(b"", x_reference_error="18.planted0"))}, "SSZA", STOP_SAYS + ("Akamai",))
stops("B5 a 503 whose page is Akamai's block page stops at once, not counted as unavailable", world(),
      {"SSXX": (503, answer(AKAMAI_PAGE))}, "SSXX", STOP_SAYS + ("Akamai",))
stops("B6 a 401 on the senators list stops the run (as today)", world(), {"SENATORS": (401, b"")}, "SENATORS")
stops("B7 a 403 on a known, listed committee stops at once (as today)", world(), {"JSEC": (403, b"")}, "JSEC")
stops("B8 5 unavailable answers (503) in a row stop the run at the 5th, with no 6th request", world(cg_codes=CG9),
      {k: (503, b"") for k in ("SSZA", "SSZB", "SSZC", "SSZD", "SSZE")}, "SSZE", STOP_SAYS + ("5 ",))
stops("B9 5 timeouts in a row stop the run", world(cg_codes=CG9),
      {k: ("TimeoutError", b"") for k in ("SSZA", "SSZB", "SSZC", "SSZD", "SSZE")}, "SSZE", STOP_SAYS + ("TimeoutError",))
# B10, the clean half of the count: 4 unavailable, a 404 (any other answer; SSZE has no file) resets the count, 4 more:
# the run passes and records the 9 drops (8 unavailable + SSZE's 404), as today.
ans10 = {k: (503, b"") for k in ("SSZA", "SSZB", "SSZC", "SSZD", "SSZF", "SSZG", "SSZH", "SSZI")}
rc10, out10, calls10, _, prov10 = senate_run(world(cg_codes=CG9), "B10", ans10)
drops10 = [x.split()[0] for x in prov10.get("dropped_committees", [])]
leg("B10 4 unavailable, then any other answer, resets the count: the run passes and records the 9 drops (as today)",
    rc10 == 0 and sorted(drops10) == sorted(list(ans10) + ["SSZE"]) and senate_after(calls10, "SSZI") == ["senators_cfm.xml"],
    f"rc {rc10}, drops {drops10}: {out10.strip()[-200:]}")
# B11, the clean half of the header test: every www.senate.gov answer carries Server Apache, as on 11-28 and 12-14.
rc11, out11, _, _, _ = senate_run(world(), "B11", {}, floors=FLOORS, apache=True)
leg("B11 ordinary answers carrying Server Apache pass (as today)", rc11 == 0 and "RESULT" in out11, f"rc {rc11}: {out11.strip()[-200:]}")


class _Resp:
    """A stand-in for urlopen's answer: status, headers, read(), and a context manager."""
    def __init__(self, status, body, headers):
        self.status, self._b, self.headers = status, body, headers
    def read(self, *a):
        return self._b
    def __enter__(self):
        return self
    def __exit__(self, *a):
        return False


def _msg(**hdrs):
    import email.message
    m = email.message.Message()
    for k, v in hdrs.items():
        m[k.replace("_", "-")] = v
    return m


def fetch_with(urlopen_fake, url):
    real = L.urllib.request.urlopen
    L.urllib.request.urlopen = urlopen_fake
    try:
        return L.http_fetch(url)
    except Exception as e:
        return f"escaped http_fetch: {type(e).__name__}: {e}", b""
    finally:
        L.urllib.request.urlopen = real


def _raise_403(req, timeout=None):
    import urllib.error
    raise urllib.error.HTTPError(req.full_url, 403, "Forbidden", _msg(Server="AkamaiGHost", X_Reference_Error="18.planted0"), io.BytesIO(AKAMAI_PAGE))


sth, bh = fetch_with(_raise_403, L.SENATE_FILE.format(code="SSAF"))
hh = getattr(bh, "headers", {}) or {}
leg("H1 http_fetch keeps a refusal's Akamai headers and page for the judge",
    sth == 403 and hh.get("server") == "AkamaiGHost" and "x-reference-error" in hh and b"edgesuite" in bytes(bh),
    f"status {sth}, headers kept {sorted(hh)}, page kept {b'edgesuite' in bytes(bh)}")
st2, b2 = fetch_with(lambda req, timeout=None: _Resp(200, b"<committee_membership/>", _msg(Server="Apache")), L.SENATE_FILE.format(code="SSAF"))
h2 = getattr(b2, "headers", {}) or {}
leg("H2 http_fetch on an ordinary 200 returns its body unchanged, with no Akamai mark (as today)",
    st2 == 200 and bytes(b2) == b"<committee_membership/>" and "x-reference-error" not in h2 and h2.get("server", "Apache") == "Apache",
    f"status {st2}, body {bytes(b2)[:40]!r}, headers {h2}")
# N1 (relay datadawn green #8 item 1): Congress.gov lists no committees for the current Congress (its senate and joint
# lists both empty, as after 2027-01-03 until the new Congress organizes; measured 12-13, c4/) -> exit 3 with the reason
# orange's January cover anchors on, the old pair untouched.
refused("N1 Congress.gov lists no committees for the current Congress", world(cg_codes=[]), NO_CG_COMMITTEES)
# N2: N1 prints the machine line exactly once, as a whole line, immediately before its REFUSED line.
n1_lines = next(o for n, o in refusal_outs if n.startswith("N1")).splitlines()
at = [i for i, l in enumerate(n1_lines) if l == NO_CG_LINE]
leg("N2 N1 prints 'REFUSED-REASON: no-committees-listed' once, just before its REFUSED line",
    len(at) == 1 and at[0] + 1 < len(n1_lines) and n1_lines[at[0] + 1].startswith("REFUSED: " + NO_CG_COMMITTEES)
    and sum(1 for l in n1_lines if l.startswith("REFUSED-REASON")) == 1, f"lines: {n1_lines[-3:]}")
# N3: both are N1's alone; no other refusal prints a REFUSED-REASON line or N1's reason.
others = [(n, o) for n, o in refusal_outs if not n.startswith("N1")]
naming = [n for n, o in others if NO_CG_COMMITTEES in o or "REFUSED-REASON" in o]
leg("N3 no other refusal prints a REFUSED-REASON line or N1's reason", len(others) >= 19 and not naming,
    f"{len(others)} other refusals; printing either: {naming}")
leg_fails = [f for f in fails if f in ran]
if len(ran) != EXPECTED_LEGS:
    fails.append(f"{len(ran)} legs ran, not {EXPECTED_LEGS}")
print(("PASS" if not fails else "FAIL") + f" {len(ran) - len(leg_fails)}/{len(ran)} legs ({LOADER.name})"
      + ("" if len(ran) == EXPECTED_LEGS else f"; {len(ran)} legs ran, {EXPECTED_LEGS} expected"))
sys.exit(0 if not fails else 1)
