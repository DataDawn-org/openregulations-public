#!/usr/bin/env python3
"""13_committees_from_chambers.py [--dry-run] — the committee and committee-membership files, from the chambers' own data,
each week (relay datadawn green #4 item 4, #5 items 3 and 5; green db103ba4).

Writes congress_members/committees-current.json and congress_members/committee-membership-current.json in the shape
05_build_database.py's import_committees() already reads, so the importer, the schema and the served columns don't change.
Until now both came from the congress-legislators project's file as retrieved on 2026-03-03.

Sources (government only; the declared agent on every request, 1.5 s apart):
  - House: the House Clerk's MemberData.xml (committees, subcommittees, each member's bioguide ID, rank, leadership title).
  - Senate and joint: the Senate's committee membership file per committee (committee_memberships_<CODE>.xml).
  - Senators' bioguide IDs: the Senate's senators list (senators_cfm.xml), matched by last name and state; each match is
    then checked against Congress.gov's current-member list (its API) for the same chamber, state and last name. Every
    senator must match once and be confirmed, or nothing is written (§392 R11; relay #5 item 3).
  - Which Senate and joint committees exist: the codes known on 2026-03-03, plus Congress.gov's committee lists for the
    current Congress (its API). A code only Congress.gov lists whose Senate file is missing or isn't membership XML (its
    lists carry commissions and duplicate codes the Senate publishes no file for), and a known committee Congress.gov no
    longer lists whose file is gone, are dropped and recorded; a known committee's failed file refuses the run.
Fields, by fixed rules (measured on 2026-12-13 against the March file, gov_committees/derived.out):
  - House: rank as the Clerk gives it; title as the Clerk writes it (Chair, Chairman, Vice Chair ...); "Ranking Member"
    for the minority member ranked 1 where the Clerk gives no title; side = majority when the member's caucus (else
    party) is the Clerk's majority party.
  - Senate: rank = listing order within each side; side = majority when the member's party is the file's majority_party;
    title = the position as written, "Ranking" written "Ranking Member", "Member" written as none.
  - Joint committees: House members from the Clerk, senators from the Senate's file, under one id.
  - Committee urls: the March file's .gov links, each read once with the declared agent on 2026-12-13 (43 of 47 read;
    JSLC 404, JSPR 404, JSTX 403 and SSBK 403 left out); committees new since March get none (relay #5 item 5).
Refusals (nothing is written and the old pair stays): a Clerk committee code the table below can't map; a senator not
matched exactly once in the Senate's list, or not confirmed by Congress.gov; a failed source fetch; any count under
FLOORS. The old pair is kept as a dated copy in congress_members/archive/ before a new pair replaces it, and a pair
equal to the current one writes nothing. congress_members/committees_provenance.json records each source (URL without
key, status, bytes, sha256, time), the counts and the checks.
API keys come from config.json, read in this process; never printed or written.
"""
import argparse, collections, hashlib, json, os, shutil, sys, time, unicodedata, urllib.error, urllib.parse, urllib.request
import xml.etree.ElementTree as ET
from datetime import date, datetime, timezone
from pathlib import Path

UA = "Mozilla/5.0 (compatible; DataDawn/1.0; +https://datadawn.org)"
HERE = Path(__file__).resolve().parent
MEMBERS_DIR = HERE.parent / "congress_members"
CONFIG = HERE / "config.json"
CLERK = "https://clerk.house.gov/xml/lists/MemberData.xml"
SENATORS = "https://www.senate.gov/general/contact_information/senators_cfm.xml"
SENATE_FILE = "https://www.senate.gov/general/committee_membership/committee_memberships_{code}.xml"
CG = "https://api.congress.gov/v3"
SPACING = 1.5
# THE SENATE'S STOP AT ITS FIRST REFUSAL (relay datadawn blue #3 item 2, blue f3e0deb8; the shape 10 and 12 got under relay
# datadawn blue #1 item 2): a refusal (401/403/429) or Akamai's block page from www.senate.gov stops the run at once,
# whatever the code (never a drop), and the Senate is not asked again; SENATE_UNAVAILABLE_IN_A_ROW unavailable answers in a
# row (5xx, timeout, connection error) stop it too; any other answer resets the count. A block page is Akamai's answer
# (decisions_log §813): Server AkamaiGHost or an X-Reference-Error header at any status, or its page markers at 4xx/5xx.
# An ordinary www.senate.gov answer carries Server Apache and no Akamai reference (orange's re-probes, 2026-11-28 and
# 12-14). Test: selftest_committees_from_chambers.py, legs B1-B11, H1, H2.
SENATE_ROOT = "https://www.senate.gov/"
SENATE_REFUSAL_STATUSES = (401, 403, 429)
SENATE_UNAVAILABLE_IN_A_ROW = 5
SENATE_BLOCK_BODY_MARKERS = (b"edgesuite", b"access denied", b"reference #", b"akamai")

# The Clerk's two-letter committee code -> committee id: the 2026-03-03 congress-legislators file's own
# house_committee_id table. A code not here refuses the run (add it here, by hand, from the Clerk's and Congress.gov's names).
HOUSE_CODE = {"AG": "HSAG", "AP": "HSAP", "AS": "HSAS", "BA": "HSBA", "BU": "HSBU", "EC": "JSEC", "ED": "HSED",
              "FA": "HSFA", "GO": "HSGO", "HA": "HSHA", "HM": "HSHM", "IF": "HSIF", "IG": "HLIG", "II": "HSII",
              "IT": "JSTX", "JL": "JSLC", "JP": "JSPR", "JU": "HSJU", "PW": "HSPW", "QJ": "HSQJ", "RU": "HSRU",
              "SM": "HSSM", "SO": "HSSO", "SY": "HSSY", "VR": "HSVR", "WM": "HSWM", "ZS": "HSZS"}
# Senate and joint committee codes in the 2026-03-03 file.
SENATE_CODES_KNOWN = ["JCSE", "JSEC", "JSLC", "JSPR", "JSTX", "SCNC", "SLET", "SLIA", "SLIN", "SPAG", "SSAF", "SSAP",
                      "SSAS", "SSBK", "SSBU", "SSCM", "SSEG", "SSEV", "SSFI", "SSFR", "SSGA", "SSHR", "SSJU", "SSRA",
                      "SSSB", "SSVA"]
# Committee urls carried from the 2026-03-03 file after one read each (relay #5 item 5; url_check/read_urls.py, unit -58).
# Generated from url_check/url_read.json (its ok rows, the March file's values as written), not typed.
URLS = {"HLIG": "https://intelligence.house.gov/", "HSAG": "https://agriculture.house.gov/",
        "HSAP": "https://appropriations.house.gov/", "HSAS": "https://armedservices.house.gov/",
        "HSBA": "https://financialservices.house.gov/", "HSBU": "https://budget.house.gov/",
        "HSED": "https://edlabor.house.gov/", "HSFA": "https://foreignaffairs.house.gov/",
        "HSGO": "https://oversight.house.gov/", "HSHA": "https://cha.house.gov/",
        "HSHM": "https://homeland.house.gov/", "HSIF": "https://energycommerce.house.gov/",
        "HSII": "https://naturalresources.house.gov/", "HSJU": "https://judiciary.house.gov/",
        "HSPW": "https://transportation.house.gov/", "HSRU": "https://rules.house.gov/",
        "HSSM": "https://smallbusiness.house.gov/", "HSSO": "https://ethics.house.gov/",
        "HSSY": "https://science.house.gov/", "HSVR": "https://veterans.house.gov/",
        "HSWM": "https://waysandmeans.house.gov/", "JCSE": "http://www.csce.gov/",
        "JSEC": "http://www.jec.senate.gov/", "SCNC": "http://www.drugcaucus.senate.gov/",
        "SLET": "http://www.ethics.senate.gov/", "SLIA": "http://www.indian.senate.gov/",
        "SLIN": "http://www.intelligence.senate.gov/", "SPAG": "http://www.aging.senate.gov/",
        "SSAF": "http://www.agriculture.senate.gov/", "SSAP": "http://www.appropriations.senate.gov/",
        "SSAS": "http://www.armed-services.senate.gov/", "SSBU": "http://www.budget.senate.gov/",
        "SSCM": "http://www.commerce.senate.gov/", "SSEG": "http://www.energy.senate.gov/",
        "SSEV": "http://www.epw.senate.gov/", "SSFI": "http://www.finance.senate.gov/",
        "SSFR": "http://www.foreign.senate.gov/", "SSGA": "http://www.hsgac.senate.gov/",
        "SSHR": "http://www.help.senate.gov/", "SSJU": "http://www.judiciary.senate.gov/",
        "SSRA": "http://www.rules.senate.gov/", "SSSB": "http://www.sbc.senate.gov/",
        "SSVA": "http://www.veterans.senate.gov/"}
# Provisional floors (purple's review): the 2026-03-03 file had 23 House, 21 Senate and 5 joint committees, 3,908 pairs.
FLOORS = {"house_committees": 18, "senate_committees": 16, "joint_committees": 3, "house_members_assigned": 400,
          "senators_assigned": 90, "pairs": 3000}
STATES = {"AL": "Alabama", "AK": "Alaska", "AZ": "Arizona", "AR": "Arkansas", "CA": "California", "CO": "Colorado",
          "CT": "Connecticut", "DE": "Delaware", "FL": "Florida", "GA": "Georgia", "HI": "Hawaii", "ID": "Idaho",
          "IL": "Illinois", "IN": "Indiana", "IA": "Iowa", "KS": "Kansas", "KY": "Kentucky", "LA": "Louisiana",
          "ME": "Maine", "MD": "Maryland", "MA": "Massachusetts", "MI": "Michigan", "MN": "Minnesota",
          "MS": "Mississippi", "MO": "Missouri", "MT": "Montana", "NE": "Nebraska", "NV": "Nevada",
          "NH": "New Hampshire", "NJ": "New Jersey", "NM": "New Mexico", "NY": "New York", "NC": "North Carolina",
          "ND": "North Dakota", "OH": "Ohio", "OK": "Oklahoma", "OR": "Oregon", "PA": "Pennsylvania",
          "RI": "Rhode Island", "SC": "South Carolina", "SD": "South Dakota", "TN": "Tennessee", "TX": "Texas",
          "UT": "Utah", "VT": "Vermont", "VA": "Virginia", "WA": "Washington", "WV": "West Virginia",
          "WI": "Wisconsin", "WY": "Wyoming"}


class Refused(Exception):
    """A check failed before the write: exit 3, nothing written. `token`, set on one refusal only, is printed as a
    machine line "REFUSED-REASON: <token>" just before the "REFUSED: ..." line, for a caller to anchor on."""
    def __init__(self, msg, token=None):
        super().__init__(msg)
        self.token = token


class SenateStop(Refused):
    """www.senate.gov refused, or answered unavailable SENATE_UNAVAILABLE_IN_A_ROW times in a row: exit 3, nothing written,
    and the Senate is not asked again this run. It carries no token, so the weekly reads it as an ordinary refusal."""


# Relay datadawn green #8 item 1, with the interface orange 9eb4ab21 proposed for its January cover (relay orange #10):
# when Congress.gov lists no committees for the current Congress, and only then, the loader prints exactly this line
# before its REFUSED line, and exits 3. No other refusal prints a REFUSED-REASON line.
NO_CG_COMMITTEES = "Congress.gov lists no committees for the current Congress"
NO_CG_TOKEN = "no-committees-listed"


def norm(s):
    return "".join(ch for ch in unicodedata.normalize("NFKD", (s or "").strip().lower()) if ch.isalnum())


def current_congress(d):
    c = (d.year - 1789) // 2 + 1
    if d.year % 2 == 1 and d.month == 1 and d.day < 3:
        c -= 1
    return c


class Answer(bytes):
    """A response body that also carries the two response headers the Senate's check reads (lower-case names)."""
    headers = {}


def _answer(body, headers):
    a = Answer(body or b"")
    a.headers = {str(k).lower(): str(v) for k, v in (headers or {}).items() if str(k).lower() in ("server", "x-reference-error")}
    return a


def http_fetch(url, params=None):
    """(status, body bytes). params go in the query string (Congress.gov's key travels there, as 09 sends it). The body
    keeps the answer's Server and X-Reference-Error headers (Answer.headers), and a refused answer keeps its page (up to
    64 KiB), so the Senate's check can tell Akamai's block page (relay datadawn blue #3 item 2)."""
    full = url + ("?" + urllib.parse.urlencode(params) if params else "")
    try:
        with urllib.request.urlopen(urllib.request.Request(full, headers={"User-Agent": UA}), timeout=60) as r:
            return r.status, _answer(r.read(), r.headers)
    except urllib.error.HTTPError as e:
        try:
            page = e.read(65536)
        except Exception:
            page = b""
        return e.code, _answer(page, e.headers)
    except Exception as e:
        return type(e).__name__, b""


class Sources:
    """Fetches each source once, records it for the provenance file (URL without query, status, bytes, sha256, time)."""
    def __init__(self, fetch, key, spacing):
        self.fetch, self.key, self.spacing, self.log = fetch, key, spacing, []
        self.senate_unavailable = 0

    def get(self, url, params=None, keyed=False):
        p = dict(params or {})
        if keyed:
            p["api_key"] = self.key
        if self.log and self.spacing:
            time.sleep(self.spacing)
        st, body = self.fetch(url, p or None)
        self.log.append({"url": url, "params": {k: v for k, v in (params or {}).items()}, "status": st, "bytes": len(body),
                         "sha256": hashlib.sha256(body).hexdigest() if body else None,
                         "fetched_utc": datetime.now(timezone.utc).isoformat(timespec="seconds")})
        if url.startswith(SENATE_ROOT):
            self.judge_senate(url, st, body)
        return st, body

    def judge_senate(self, url, st, body):
        """Judge a www.senate.gov answer before anything else is asked: raise SenateStop at the first refusal or block page,
        or at the SENATE_UNAVAILABLE_IN_A_ROW-th unavailable answer in a row; any other answer resets the count."""
        what = "the Senate's senators list" if url == SENATORS else f"the Senate's file for {url.rsplit('_', 1)[-1].split('.')[0]}"
        why = senate_refused(st, body)
        if why:
            raise SenateStop(f"www.senate.gov refused {what} ({why}); the Senate is not asked again this run")
        if not isinstance(st, int) or st >= 500:
            self.senate_unavailable += 1
            if self.senate_unavailable >= SENATE_UNAVAILABLE_IN_A_ROW:
                raise SenateStop(f"www.senate.gov answered unavailable {self.senate_unavailable} times in a row, the last for "
                                 f"{what} ({st}); the Senate is not asked again this run")
        else:
            self.senate_unavailable = 0


def senate_refused(st, body):
    """-> why, when www.senate.gov (or Akamai in front of it) refused this answer, else None."""
    h = getattr(body, "headers", None) or {}
    if "akamaighost" in str(h.get("server", "")).lower() or "x-reference-error" in h:
        return f"HTTP {st}, answered by Akamai (block page)"
    if isinstance(st, int) and st >= 400 and any(m in bytes(body or b"")[:65536].lower() for m in SENATE_BLOCK_BODY_MARKERS):
        return f"HTTP {st}, Akamai's block page"
    if st in SENATE_REFUSAL_STATUSES:
        return f"HTTP {st}"
    return None


def parse_house(body):
    root = ET.fromstring(body)
    majority = (root.findtext("title-info/majority") or "").strip()
    if not majority:
        raise Refused("the Clerk's file names no majority party")
    unmapped = sorted({c.get("comcode", "")[:2] for c in root.find("committees") if c.get("comcode", "")[:2] not in HOUSE_CODE})
    if unmapped:
        raise Refused(f"Clerk committee code(s) with no id in HOUSE_CODE: {unmapped}")
    comms = {}
    for c in root.find("committees"):
        cid = HOUSE_CODE[c.get("comcode")[:2]]
        subs = {cid + s.get("subcomcode")[2:]: (s.findtext("subcommittee-fullname") or "").strip() for s in c.findall("subcommittee")}
        comms[cid] = {"name": (c.findtext("committee-fullname") or "").strip(), "code": c.get("comcode")[:2], "subs": subs}
    members = collections.defaultdict(dict)
    n_assigned = set()
    for m in root.find("members"):
        info = m.find("member-info")
        bg = (info.findtext("bioguideID") or "").strip()
        ca = m.find("committee-assignments")
        if not bg or ca is None:
            continue
        name = (info.findtext("official-name") or "").strip() or " ".join(
            x for x in [(info.findtext("firstname") or "").strip(), (info.findtext("lastname") or "").strip()] if x)
        caucus = (info.findtext("caucus") or "").strip() or (info.findtext("party") or "").strip()
        side = "majority" if caucus == majority else "minority"
        for a in ca:
            code = a.get("comcode") if a.tag == "committee" else a.get("subcomcode")
            if not code:
                continue
            if code[:2] not in HOUSE_CODE:
                raise Refused(f"an assignment names Clerk code {code[:2]}, which has no id in HOUSE_CODE")
            cid = HOUSE_CODE[code[:2]] + (code[2:] if a.tag != "committee" else "")
            rank = int(a.get("rank")) if (a.get("rank") or "").isdigit() else None
            members[cid][bg] = {"name": name, "side": side, "rank": rank, "title": a.get("leadership") or None,
                                "chamber": "house"}
            n_assigned.add(bg)
    for cid, ms in members.items():      # "Ranking Member": the minority member ranked 1, where the Clerk gives no title
        for bg, e in ms.items():
            if e["title"] is None and e["side"] == "minority" and e["rank"] == 1:
                e["title"] = "Ranking Member"
    return comms, members, len(n_assigned)


def parse_senate(code, body):
    root = ET.fromstring(body).find("committees")
    if root is None:
        raise Refused(f"the Senate's file for {code} has no committees element")
    maj = (root.findtext("majority_party") or "").strip()
    out_code = (root.findtext("committee_code") or "").strip()
    if out_code.endswith("00"):
        out_code = out_code[:-2]          # the Senate writes a full committee as SSAF00; the files 05 reads, as SSAF
    if out_code != code:
        raise Refused(f"the Senate's file for {code} names committee {out_code}")
    comm = {"name": (root.findtext("committee_name") or "").strip(), "subs": {}}
    people = {}
    for block in [root] + root.findall("subcommittee"):
        bcode = out_code if block is root else (block.findtext("committee_code") or "").strip()
        if block is not root:
            comm["subs"][bcode] = (block.findtext("subcommittee_name") or "").strip()
        order = collections.Counter()
        rows = []
        for mem in block.findall("members/member"):
            side = "majority" if (mem.findtext("party") or "").strip() == maj else "minority"
            order[side] += 1
            pos = (mem.findtext("position") or "").strip()
            title = {"": None, "Member": None, "Ranking": "Ranking Member"}.get(pos, pos)
            rows.append(((mem.findtext("name/first") or "").strip(), (mem.findtext("name/last") or "").strip(),
                         (mem.findtext("state") or "").strip(), side, order[side], title))
        people[bcode] = rows
    return comm, people


def match_senators(people_all, senators_body):
    roster = [(norm(x.findtext("last_name")), norm(x.findtext("first_name")), (x.findtext("state") or "").strip(),
               (x.findtext("bioguide_id") or "").strip()) for x in ET.fromstring(senators_body).findall(".//member")]
    keys = sorted({(f, l, s) for rows in people_all.values() for (f, l, s, *_rest) in rows})
    found, bad = {}, []
    for f, l, s in keys:
        c = [r for r in roster if r[0] == norm(l) and r[2] == s]
        if len(c) > 1:
            c = [r for r in c if r[1] == norm(f)]
        if len(c) == 1 and c[0][3]:
            found[(f, l, s)] = c[0][3]
        else:
            bad.append(f"{s}: {len(c)} match(es)")
    if bad:
        raise Refused(f"{len(bad)} senator name(s) not matched exactly once in the Senate's list: {bad}")
    return found


def confirm_senators(found, cg_members):
    """Each matched bioguide is a current Congress.gov member serving in the Senate, same state, same last name."""
    by_bg = {m.get("bioguideId"): m for m in cg_members}
    bad = []
    for (f, l, s), bg in sorted(found.items()):
        m = by_bg.get(bg)
        if not m:
            bad.append(f"{s}: not in Congress.gov's current members"); continue
        terms = (m.get("terms") or {}).get("item") or []
        in_senate = any(t.get("chamber") == "Senate" and not t.get("endYear") for t in terms)
        last_cg, last_ch = norm((m.get("name") or "").split(",")[0]), norm(l)
        # An empty name on either side confirms nothing: "".startswith("") and x.startswith("") are both true (purple 9348959a C1).
        name_ok = bool(last_cg) and bool(last_ch) and (last_cg == last_ch or last_cg.startswith(last_ch) or last_ch.startswith(last_cg))
        if not in_senate or m.get("state") != STATES.get(s) or not name_ok:
            bad.append(f"{s}: Congress.gov disagrees (senate {in_senate}, state {m.get('state') == STATES.get(s)}, name {name_ok})")
    if bad:
        raise Refused(f"{len(bad)} senator match(es) not confirmed by Congress.gov: {bad}")
    return len(found)


def cg_members_all(src):
    out, offset = [], 0
    while True:
        st, body = src.get(f"{CG}/member", {"currentMember": "true", "format": "json", "limit": 250, "offset": offset}, keyed=True)
        if st != 200:
            raise Refused(f"Congress.gov member list: status {st}")
        d = json.loads(body)
        page = d.get("members") or []
        out.extend(page)
        count = (d.get("pagination") or {}).get("count") or 0
        offset += len(page)               # by what came back, not by the limit asked for
        if not page or offset >= count:
            return out


def cg_committee_codes(src, congress):
    """Congress.gov's top-level senate and joint committee codes for this Congress, and how many committees it listed in all."""
    codes, listed = set(), 0
    for chamber in ("senate", "joint"):
        offset = 0
        while True:
            st, body = src.get(f"{CG}/committee/{congress}/{chamber}", {"format": "json", "limit": 250, "offset": offset}, keyed=True)
            if st != 200:
                raise Refused(f"Congress.gov committee list ({chamber}): status {st}")
            d = json.loads(body)
            page = d.get("committees") or []
            listed += len(page)
            codes |= {(x.get("systemCode") or "")[:4].upper() for x in page if not x.get("parent") and (x.get("systemCode") or "").endswith("00")}
            offset += len(page)
            if not page or offset >= ((d.get("pagination") or {}).get("count") or 0):
                break
    return codes, listed


def entry(cid, name, side, rank, title, chamber, bg):
    """One membership entry as the 2026-03-03 file writes it: no title key for a plain member (05 then stores ''), and
    a chamber key on joint committees only."""
    e = {"name": name, "party": side, "rank": rank}
    if title:
        e["title"] = title
    if cid.startswith("J"):
        e["chamber"] = chamber
    e["bioguide"] = bg
    return e


def build(src, today=None, floors=None):
    floors = floors or FLOORS
    today = today or date.today()
    st, body = src.get(CLERK)
    if st != 200 or not body:
        raise Refused(f"the Clerk's MemberData.xml: status {st}")
    h_comms, h_members, h_assigned = parse_house(body)
    congress = current_congress(today)
    cg_codes, cg_listed = cg_committee_codes(src, congress)
    if cg_listed == 0:
        # Its own reason, printed by no other refusal, for orange's January cover to anchor on (relay datadawn green #8
        # item 1): from 2027-01-03 until the new Congress organizes, Congress.gov's lists are empty (measured 12-13, c4/).
        raise Refused(f"{NO_CG_COMMITTEES} (Congress {congress}): its senate and joint committee lists are both empty",
                      token=NO_CG_TOKEN)
    codes = sorted(set(SENATE_CODES_KNOWN) | cg_codes)
    s_comms, s_people, dropped = {}, {}, []
    for code in codes:
        st, body = src.get(SENATE_FILE.format(code=code))
        parsed, why = None, f"status {st}"
        if st == 200 and body:
            try:
                parsed = parse_senate(code, body)
            except (ET.ParseError, Refused) as e:
                why = f"status 200, not its membership XML ({type(e).__name__})"
        if parsed is None:
            if code not in SENATE_CODES_KNOWN:   # Congress.gov lists commissions and duplicate codes the Senate has no file for
                dropped.append(f"{code} (only Congress.gov lists it; the Senate's file: {why})"); continue
            if cg_codes and code not in cg_codes:
                dropped.append(f"{code} ({why}; not in Congress.gov's {congress}th-Congress list)"); continue
            raise Refused(f"the Senate's file for {code}: {why}")
        s_comms[code], people = parsed
        s_people.update(people)
    st, body = src.get(SENATORS)
    if st != 200 or not body:
        raise Refused(f"the Senate's senators list: status {st}")
    found = match_senators(s_people, body)
    confirmed = confirm_senators(found, cg_members_all(src))
    # assemble, in the shape 05 reads
    committees, membership = {}, collections.defaultdict(list)
    for cid, c in h_comms.items():
        committees[cid] = {"type": "joint" if cid.startswith("J") else "house", "name": c["name"], "thomas_id": cid,
                           "house_committee_id": c["code"], "subs": dict(c["subs"])}
    for code, c in s_comms.items():
        e = committees.setdefault(code, {"type": "joint" if code.startswith("J") else "senate", "thomas_id": code, "subs": {}})
        e["name"] = c["name"] if code.startswith("J") or "name" not in e else e["name"]
        e["senate_committee_id"] = code
        e["subs"].update(c["subs"])
    for cid, ms in sorted(h_members.items()):
        for bg, m in sorted(ms.items(), key=lambda kv: (kv[1]["side"] != "majority", kv[1]["rank"] or 999)):
            membership[cid].append(entry(cid, m["name"], m["side"], m["rank"], m["title"], "house", bg))
    senators = set()
    for bcode, rows in sorted(s_people.items()):
        for f, l, s, side, rank, title in rows:
            bg = found[(f, l, s)]
            senators.add(bg)
            membership[bcode].append(entry(bcode, f"{f} {l}", side, rank, title, "senate", bg))
    out_c = []
    for cid in sorted(committees):
        e = committees[cid]
        row = {"type": e["type"], "name": e["name"], "thomas_id": cid}
        if cid in URLS:
            row["url"] = URLS[cid]
        for k in ("house_committee_id", "senate_committee_id"):
            if e.get(k):
                row[k] = e[k]
        row["subcommittees"] = [{"name": n, "thomas_id": sid[len(cid):]} for sid, n in sorted(e["subs"].items())]
        out_c.append(row)
    counts = {"house_committees": sum(1 for r in out_c if r["type"] == "house"),
              "senate_committees": sum(1 for r in out_c if r["type"] == "senate"),
              "joint_committees": sum(1 for r in out_c if r["type"] == "joint"),
              "subcommittees": sum(len(r["subcommittees"]) for r in out_c),
              "house_members_assigned": h_assigned, "senators_assigned": len(senators),
              "senators_matched_and_confirmed": confirmed, "pairs": sum(len(v) for v in membership.values())}
    low = {k: (counts[k], v) for k, v in floors.items() if counts.get(k, 0) < v}
    if low:
        raise Refused(f"counts under their floors (count, floor): {low}")
    return out_c, dict(membership), {"counts": counts, "dropped_committees": dropped, "congress": congress}


def dump(obj):
    return (json.dumps(obj, indent=2, ensure_ascii=False) + "\n").encode("utf-8")


def write_pair(members_dir, out_c, out_m, prov):
    """Dated copy of the old pair (never overwritten), then the new pair and provenance, each by temp-then-rename, mode 664.
    Any error raises Refused saying what is on disk (purple 9348959a C5; orange 9eb4ab21): an error while keeping the dated
    copies replaces nothing; an error during the renames puts back, from memory, every file it had already replaced."""
    names = {"committees-current.json": dump(out_c), "committee-membership-current.json": dump(out_m)}
    cur = {n: (members_dir / n).read_bytes() if (members_dir / n).exists() else None for n in names}
    if all(cur[n] == b for n, b in names.items()):
        return "unchanged"
    try:
        arch = members_dir / "archive"
        arch.mkdir(exist_ok=True)
        for n, old in cur.items():
            if old is None:
                continue
            stamp = datetime.fromtimestamp((members_dir / n).stat().st_mtime).strftime("%Y-%m-%d")
            dest = arch / n.replace(".json", f".{stamp}.json")
            if dest.exists() and dest.read_bytes() != old:
                dest = arch / n.replace(".json", f".{stamp}.{hashlib.sha256(old).hexdigest()[:8]}.json")
            if not dest.exists():
                shutil.copy2(members_dir / n, dest)
            if dest.read_bytes() != old:
                raise Refused(f"the dated copy {dest.name} does not equal the file it keeps")
    except Exception as e:
        raise Refused(f"{type(e).__name__} while keeping the dated copies: {e}; nothing was replaced, the old pair is as it was") from e
    prov_name = "committees_provenance.json"
    olds = dict(cur, **{prov_name: (members_dir / prov_name).read_bytes() if (members_dir / prov_name).exists() else None})
    replaced = []
    try:
        for n, b in list(names.items()) + [(prov_name, dump(prov))]:
            tmp = members_dir / f".{n}.tmp"
            tmp.write_bytes(b)
            os.chmod(tmp, 0o664)
            os.replace(tmp, members_dir / n)
            replaced.append(n)
            if (members_dir / n).read_bytes() != b:
                raise Refused(f"{n} on disk is not what was written")
    except Exception as e:
        raise Refused(f"{type(e).__name__} during the renames: {e}; {put_back(members_dir, replaced, olds)}") from e
    return "written"


def put_back(members_dir, replaced, olds):
    """After a failed rename: each file already replaced gets its old bytes back (temp-then-rename, read back), or is
    removed if it didn't exist before; leftover temp files go. Returns what it did, for the exit-4 line."""
    done, failed = [], []
    for n in reversed(replaced):
        try:
            if olds.get(n) is None:
                (members_dir / n).unlink()
            else:
                tmp = members_dir / f".{n}.restore.tmp"
                tmp.write_bytes(olds[n])
                os.chmod(tmp, 0o664)
                os.replace(tmp, members_dir / n)
                if (members_dir / n).read_bytes() != olds[n]:
                    raise OSError(f"{n} reads back wrong after the put-back")
            done.append(n)
        except Exception as e:
            failed.append(f"{n} ({type(e).__name__}: {e})")
    for t in members_dir.glob(".*.tmp"):
        try:
            t.unlink()
        except OSError as e:
            failed.append(f"temp file {t.name} ({type(e).__name__})")
    if failed:
        return (f"put back {done or 'nothing'}, but could NOT finish: {failed}. The pair on disk may be mixed; the dated copies "
                f"in {members_dir / 'archive'}/ hold the old pair")
    if not replaced:
        return "nothing had been replaced (temp files removed); the old pair is as it was"
    return f"put back the old {', '.join(done)}; the old pair is as it was"


def scrub(text, key):
    """The key never reaches a printed line, whatever an error's text holds (raw or URL-encoded)."""
    for k in {key, urllib.parse.quote_plus(key or "")} - {"", None}:
        text = text.replace(k, "<congress_gov_api_key>")
    return text


def run(fetch=http_fetch, key=None, members_dir=MEMBERS_DIR, dry_run=False, today=None, floors=None, spacing=SPACING):
    src = Sources(fetch, key, spacing)
    try:
        out_c, out_m, info = build(src, today=today, floors=floors)
        prov = {"written_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"), "loader": Path(__file__).name,
                "sources": src.log, **info}
    except Refused as e:
        if e.token:
            print(f"REFUSED-REASON: {e.token}")
        print(scrub(f"REFUSED: {e}. Nothing written; the current pair stays.", key))
        return 3
    except Exception as e:   # a garbled reply (bad XML, not JSON), a network error, anything else before the write (purple C5)
        print(scrub(f"REFUSED: {type(e).__name__} while reading or checking the sources: {e}. Nothing written; the current pair stays.", key))
        return 3
    print(f"counts: {json.dumps(info['counts'])}; dropped committees: {info['dropped_committees'] or 'none'}")
    if dry_run:
        print("DRY RUN: every check passed; nothing written")
        return 0
    try:
        res = write_pair(Path(members_dir), out_c, out_m, prov)
    except Exception as e:   # write_pair says what is on disk (orange 9eb4ab21's finding; purple C5)
        what = str(e) if isinstance(e, Refused) else f"{type(e).__name__}: {e}; what is on disk is unknown, check against {Path(members_dir) / 'archive'}/"
        print(scrub(f"REFUSED at the write: {what}.", key))
        return 4
    print(f"RESULT {res.upper()}")
    return 0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()
    try:
        key = json.load(open(CONFIG)).get("congress_gov_api_key")
    except Exception as e:
        print(f"REFUSED: {type(e).__name__} reading config.json; nothing written"); return 3
    if not key:
        print("REFUSED: no congress_gov_api_key in config.json"); return 3
    if not a.dry_run:
        sys.path.insert(0, "/mnt/data/datadawn/tools")
        from corpus_lock import gate as _corpus_gate
        _corpus_gate("openregs", intent="13_committees_from_chambers.py (committee files from the House Clerk and the Senate)")
    return run(key=key, dry_run=a.dry_run)


if __name__ == "__main__":
    sys.exit(main())
