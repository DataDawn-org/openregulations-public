#!/usr/bin/env python3
"""
Phase 10: Download and parse eCFR (Electronic Code of Federal Regulations).

Downloads the current regulatory text for 19 CFR titles relevant to
EPA, FDA, USDA/APHIS, FWS, DOE, HUD, DOJ, ED, VA, NASA, SBA, DOT,
DOL, DOC, DHS, NOAA, OSHA, FAA, NHTSA, FEMA and related agencies
from GovInfo bulk data. Parses the XML hierarchy into structured JSON
for database import.

No API key required — direct file downloads from govinfo.gov.

Usage:
    python3 10_ecfr.py              # download all 19 titles
    python3 10_ecfr.py --titles 9   # download specific title(s)
    python3 10_ecfr.py --parse-only # skip download, just re-parse
"""

import argparse
import json
import logging
import re
import sys
import time
from pathlib import Path
from xml.etree.ElementTree import iterparse

sys.path.insert(0, str(Path(__file__).resolve().parent))
import cfr_id_map  # noqa: E402  stable section IDs (relay datadawn blue #2 item 2, #5 item 3)

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

USER_AGENT = "Mozilla/5.0 (compatible; DataDawn/1.0; +https://datadawn.org)"  # §419 A1's string; copied, no shared module holds it (relay datadawn blue #33)

# === Configuration ===
GOVINFO_BASE = "https://www.govinfo.gov/bulkdata/ECFR"
PROJECT_DIR = Path(__file__).resolve().parent.parent
OUTPUT_DIR = PROJECT_DIR / "ecfr"
LOG_DIR = PROJECT_DIR / "logs"

# CFR titles relevant to our agencies
TITLES = {
    7: "Agriculture",
    9: "Animals and Animal Products",
    10: "Energy",
    14: "Aeronautics and Space",
    15: "Commerce and Foreign Trade",
    17: "Commodity and Securities Exchanges",
    20: "Employees' Benefits",
    21: "Food and Drugs",
    24: "Housing and Urban Development",
    28: "Judicial Administration",
    29: "Labor",
    33: "Navigation and Navigable Waters",
    34: "Education",
    38: "Pensions, Bonuses, and Veterans' Relief",
    40: "Protection of Environment",
    44: "Emergency Management and Assistance",
    46: "Shipping",
    49: "Transportation",
    50: "Wildlife and Fisheries",
}

# The agency each chapter names in its own heading, reviewed chapter by chapter (relay datadawn blue #9 item 1): (title, the chapter's number,
# or its subtitle's where there is no chapter) -> (agency, the heading as reviewed, without "(CONTINUED)"; both headings, where two volumes print the chapter differently). The agency is our agency_map code for the
# body the heading names first; a part of a department with no code there has the department's; an independent body has its usual initials.
# A chapter that isn't here, or whose heading has changed, holds that title's update (see parse_title): read the new heading, correct the entry,
# then run `10_ecfr.py --parse-only --titles N`. eCFR's own agency list can't replace this one: it gives 50 CFR chapter VI, NOAA's, to FWS.
CHAPTERS = {
    # Title 7
    (7, "Subtitle A"): ("USDA", "Subtitle A—Office of the Secretary of Agriculture"),
    (7, "I"): ("AMS", "CHAPTER I—AGRICULTURAL MARKETING SERVICE (STANDARDS, INSPECTIONS, MARKETING PRACTICES), DEPARTMENT OF AGRICULTURE"),
    (7, "II"): ("FNS", "CHAPTER II—FOOD AND NUTRITION ADMINISTRATION, DEPARTMENT OF AGRICULTURE"),
    (7, "III"): ("APHIS", "CHAPTER III—ANIMAL AND PLANT HEALTH INSPECTION SERVICE, DEPARTMENT OF AGRICULTURE"),
    (7, "IV"): ("RMA", "CHAPTER IV—FEDERAL CROP INSURANCE CORPORATION, DEPARTMENT OF AGRICULTURE"),
    (7, "V"): ("ARS", "CHAPTER V—AGRICULTURAL RESEARCH SERVICE, DEPARTMENT OF AGRICULTURE"),
    (7, "VI"): ("NRCS", "CHAPTER VI—NATURAL RESOURCES CONSERVATION SERVICE, DEPARTMENT OF AGRICULTURE"),
    (7, "VII"): ("FSA", "CHAPTER VII—FARM SERVICE AGENCY, DEPARTMENT OF AGRICULTURE"),
    (7, "VIII"): ("AMS", "CHAPTER VIII—AGRICULTURAL MARKETING SERVICE (FEDERAL GRAIN INSPECTION SERVICE, FAIR TRADE PRACTICES PROGRAM), DEPARTMENT OF AGRICULTURE"),
    (7, "IX"): ("AMS", "CHAPTER IX—AGRICULTURAL MARKETING SERVICE (MARKETING AGREEMENTS AND ORDERS; FRUITS, VEGETABLES, NUTS), DEPARTMENT OF AGRICULTURE"),
    (7, "X"): ("AMS", "CHAPTER X—AGRICULTURAL MARKETING SERVICE (MARKETING AGREEMENTS AND ORDERS; MILK), DEPARTMENT OF AGRICULTURE"),
    (7, "XI"): ("AMS", "CHAPTER XI—AGRICULTURAL MARKETING SERVICE (MARKETING AGREEMENTS AND ORDERS; MISCELLANEOUS COMMODITIES), DEPARTMENT OF AGRICULTURE"),
    (7, "XIV"): ("CCC", "CHAPTER XIV—COMMODITY CREDIT CORPORATION, DEPARTMENT OF AGRICULTURE"),
    (7, "XV"): ("FAS", "CHAPTER XV—FOREIGN AGRICULTURAL SERVICE, DEPARTMENT OF AGRICULTURE"),
    (7, "XVII"): ("RUS", "CHAPTER XVII—RURAL UTILITIES SERVICE, DEPARTMENT OF AGRICULTURE"),
    (7, "XVIII"): ("RHS", "CHAPTER XVIII—RURAL HOUSING SERVICE, RURAL BUSINESS-COOPERATIVE SERVICE, AND RURAL UTILITIES SERVICE, DEPARTMENT OF AGRICULTURE",
        "CHAPTER XVIII—RURAL HOUSING SERVICE, RURAL BUSINESS-COOPERATIVE SERVICE, RURAL UTILITIES SERVICE, AND FARM SERVICE AGENCY, DEPARTMENT OF AGRICULTURE"),
    (7, "XXI"): ("USDA", "CHAPTER XXI—OFFICE OF ENERGY AND ENVIRONMENTAL POLICY, DEPARTMENT OF AGRICULTURE"),
    (7, "XXV"): ("USDA", "CHAPTER XXV—OFFICE OF ADVOCACY AND OUTREACH, DEPARTMENT OF AGRICULTURE"),
    (7, "XXVI"): ("USDA", "CHAPTER XXVI—OFFICE OF INSPECTOR GENERAL, DEPARTMENT OF AGRICULTURE"),
    (7, "XXVII"): ("USDA", "CHAPTER XXVII—OFFICE OF INFORMATION RESOURCES MANAGEMENT, DEPARTMENT OF AGRICULTURE"),
    (7, "XXVIII"): ("USDA", "CHAPTER XXVIII—OFFICE OF OPERATIONS, DEPARTMENT OF AGRICULTURE"),
    (7, "XXIX"): ("USDA", "CHAPTER XXIX—OFFICE OF ENERGY POLICY AND NEW USES, DEPARTMENT OF AGRICULTURE"),
    (7, "XXX"): ("USDA", "CHAPTER XXX—OFFICE OF THE CHIEF FINANCIAL OFFICER, DEPARTMENT OF AGRICULTURE"),
    (7, "XXXI"): ("USDA", "CHAPTER XXXI—OFFICE OF ENVIRONMENTAL QUALITY, DEPARTMENT OF AGRICULTURE"),
    (7, "XXXII"): ("USDA", "CHAPTER XXXII—OFFICE OF PROCUREMENT AND PROPERTY MANAGEMENT, DEPARTMENT OF AGRICULTURE"),
    (7, "XXXIII"): ("USDA", "CHAPTER XXXIII—OFFICE OF TRANSPORTATION, DEPARTMENT OF AGRICULTURE"),
    (7, "XXXIV"): ("NIFA", "CHAPTER XXXIV—NATIONAL INSTITUTE OF FOOD AND AGRICULTURE"),
    (7, "XXXV"): ("RHS", "CHAPTER XXXV—RURAL HOUSING SERVICE, DEPARTMENT OF AGRICULTURE"),
    (7, "XXXVI"): ("NASS", "CHAPTER XXXVI—NATIONAL AGRICULTURAL STATISTICS SERVICE, DEPARTMENT OF AGRICULTURE"),
    (7, "XXXVII"): ("ERS", "CHAPTER XXXVII—ECONOMIC RESEARCH SERVICE, DEPARTMENT OF AGRICULTURE"),
    (7, "XXXVIII"): ("USDA", "CHAPTER XXXVIII—WORLD AGRICULTURAL OUTLOOK BOARD, DEPARTMENT OF AGRICULTURE"),
    (7, "XLII"): ("RBS", "CHAPTER XLII—RURAL BUSINESS-COOPERATIVE SERVICE, DEPARTMENT OF AGRICULTURE"),
    (7, "L"): ("RBS", "CHAPTER L—RURAL BUSINESS-COOPERATIVE SERVICE, RURAL HOUSING SERVICE, AND RURAL UTILITIES SERVICE, DEPARTMENT OF AGRICULTURE"),
    # Title 9
    (9, "I"): ("APHIS", "CHAPTER I—ANIMAL AND PLANT HEALTH INSPECTION SERVICE, DEPARTMENT OF AGRICULTURE"),
    (9, "II"): ("AMS", "CHAPTER II—AGRICULTURAL MARKETING SERVICE (FAIR TRADE PRACTICES PROGRAM), DEPARTMENT OF AGRICULTURE"),
    (9, "III"): ("FSIS", "CHAPTER III—FOOD SAFETY AND INSPECTION SERVICE, DEPARTMENT OF AGRICULTURE"),
    # Title 10
    (10, "I"): ("NRC", "CHAPTER I—NUCLEAR REGULATORY COMMISSION"),
    (10, "II"): ("DOE", "CHAPTER II—DEPARTMENT OF ENERGY"),
    (10, "III"): ("DOE", "CHAPTER III—DEPARTMENT OF ENERGY"),
    (10, "X"): ("DOE", "CHAPTER X—DEPARTMENT OF ENERGY (GENERAL PROVISIONS)"),
    (10, "XIII"): ("NWTRB", "CHAPTER XIII—NUCLEAR WASTE TECHNICAL REVIEW BOARD"),
    (10, "XVII"): ("DNFSB", "CHAPTER XVII—DEFENSE NUCLEAR FACILITIES SAFETY BOARD"),
    (10, "XVIII"): ("NILLRWC", "CHAPTER XVIII—NORTHEAST INTERSTATE LOW-LEVEL RADIOACTIVE WASTE COMMISSION"),
    # Title 14
    (14, "I"): ("FAA", "CHAPTER I—FEDERAL AVIATION ADMINISTRATION, DEPARTMENT OF TRANSPORTATION"),
    (14, "II"): ("DOT", "CHAPTER II—OFFICE OF THE SECRETARY, DEPARTMENT OF TRANSPORTATION (AVIATION PROCEEDINGS)"),
    (14, "III"): ("FAA", "CHAPTER III—COMMERCIAL SPACE TRANSPORTATION, FEDERAL AVIATION ADMINISTRATION, DEPARTMENT OF TRANSPORTATION"),
    (14, "V"): ("NASA", "CHAPTER V—NATIONAL AERONAUTICS AND SPACE ADMINISTRATION"),
    (14, "VI"): ("ATSB", "CHAPTER VI—AIR TRANSPORTATION SYSTEM STABILIZATION"),
    # Title 15
    (15, "Subtitle A"): ("DOC", "Subtitle A—Office of the Secretary of Commerce"),
    (15, "I"): ("DOC", "CHAPTER I—BUREAU OF THE CENSUS, DEPARTMENT OF COMMERCE"),
    (15, "II"): ("NIST", "CHAPTER II—NATIONAL INSTITUTE OF STANDARDS AND TECHNOLOGY, DEPARTMENT OF COMMERCE"),
    (15, "III"): ("ITA", "CHAPTER III—INTERNATIONAL TRADE ADMINISTRATION, DEPARTMENT OF COMMERCE"),
    (15, "IV"): ("FTZ", "CHAPTER IV—FOREIGN-TRADE ZONES BOARD, DEPARTMENT OF COMMERCE"),
    (15, "VII"): ("BIS", "CHAPTER VII—BUREAU OF INDUSTRY AND SECURITY, DEPARTMENT OF COMMERCE"),
    (15, "VIII"): ("DOC", "CHAPTER VIII—BUREAU OF ECONOMIC ANALYSIS, DEPARTMENT OF COMMERCE"),
    (15, "IX"): ("NOAA", "CHAPTER IX—NATIONAL OCEANIC AND ATMOSPHERIC ADMINISTRATION, DEPARTMENT OF COMMERCE"),
    (15, "XI"): ("DOC", "CHAPTER XI—NATIONAL TECHNICAL INFORMATION SERVICE, DEPARTMENT OF COMMERCE"),
    (15, "XIV"): ("DOC", "CHAPTER XIV—MINORITY BUSINESS DEVELOPMENT AGENCY"),
    (15, "XV"): ("DOC", "CHAPTER XV—OFFICE OF THE UNDER-SECRETARY FOR ECONOMIC AFFAIRS, DEPARTMENT OF COMMERCE"),
    (15, "XX"): ("USTR", "CHAPTER XX—OFFICE OF THE UNITED STATES TRADE REPRESENTATIVE"),
    # Title 17
    (17, "I"): ("CFTC", "CHAPTER I—COMMODITY FUTURES TRADING COMMISSION"),
    (17, "II"): ("SEC", "CHAPTER II—SECURITIES AND EXCHANGE COMMISSION"),
    (17, "IV"): ("TREAS", "CHAPTER IV—DEPARTMENT OF THE TREASURY"),
    # Title 20
    (20, "I"): ("DOL", "CHAPTER I—OFFICE OF WORKERS' COMPENSATION PROGRAMS, DEPARTMENT OF LABOR"),
    (20, "II"): ("RRB", "CHAPTER II—RAILROAD RETIREMENT BOARD"),
    (20, "III"): ("SSA", "CHAPTER III—SOCIAL SECURITY ADMINISTRATION"),
    (20, "IV"): ("DOL", "CHAPTER IV—EMPLOYEES' COMPENSATION APPEALS BOARD, DEPARTMENT OF LABOR"),
    (20, "V"): ("DOL", "CHAPTER V—EMPLOYMENT AND TRAINING ADMINISTRATION, DEPARTMENT OF LABOR"),
    (20, "VI"): ("DOL", "CHAPTER VI—OFFICE OF WORKERS' COMPENSATION PROGRAMS, DEPARTMENT OF LABOR"),
    (20, "VII"): ("DOL", "CHAPTER VII—BENEFITS REVIEW BOARD, DEPARTMENT OF LABOR"),
    (20, "VIII"): ("JBEA", "CHAPTER VIII—JOINT BOARD FOR THE ENROLLMENT OF ACTUARIES"),
    (20, "IX"): ("VETS", "CHAPTER IX—OFFICE OF THE ASSISTANT SECRETARY FOR VETERANS' EMPLOYMENT AND TRAINING SERVICE, DEPARTMENT OF LABOR"),
    # Title 21
    (21, "I"): ("FDA", "CHAPTER I—FOOD AND DRUG ADMINISTRATION, DEPARTMENT OF HEALTH AND HUMAN SERVICES"),
    (21, "II"): ("DEA", "CHAPTER II—DRUG ENFORCEMENT ADMINISTRATION, DEPARTMENT OF JUSTICE"),
    (21, "III"): ("ONDCP", "CHAPTER III—OFFICE OF NATIONAL DRUG CONTROL POLICY"),
    # Title 24
    (24, "Subtitle A"): ("HUD", "Subtitle A—Office of the Secretary, Department of Housing and Urban Development"),
    (24, "I"): ("HUD", "CHAPTER I—OFFICE OF ASSISTANT SECRETARY FOR EQUAL OPPORTUNITY, DEPARTMENT OF HOUSING AND URBAN DEVELOPMENT"),
    (24, "II"): ("HUD", "CHAPTER II—OFFICE OF ASSISTANT SECRETARY FOR HOUSING—FEDERAL HOUSING COMMISSIONER, DEPARTMENT OF HOUSING AND URBAN DEVELOPMENT"),
    (24, "III"): ("HUD", "CHAPTER III—GOVERNMENT NATIONAL MORTGAGE ASSOCIATION, DEPARTMENT OF HOUSING AND URBAN DEVELOPMENT"),
    (24, "IV"): ("HUD", "CHAPTER IV—OFFICE OF HOUSING AND OFFICE OF MULTIFAMILY HOUSING ASSISTANCE RESTRUCTURING, DEPARTMENT OF HOUSING AND URBAN DEVELOPMENT"),
    (24, "V"): ("HUD", "CHAPTER V—OFFICE OF ASSISTANT SECRETARY FOR COMMUNITY PLANNING AND DEVELOPMENT, DEPARTMENT OF HOUSING AND URBAN DEVELOPMENT"),
    (24, "VII"): ("HUD", "CHAPTER VII—OFFICE OF THE SECRETARY, DEPARTMENT OF HOUSING AND URBAN DEVELOPMENT (HOUSING ASSISTANCE PROGRAMS AND PUBLIC AND INDIAN HOUSING PROGRAMS)"),
    (24, "VIII"): ("HUD", "CHAPTER VIII—OFFICE OF THE ASSISTANT SECRETARY FOR HOUSING-FEDERAL HOUSING COMMISSIONER, DEPARTMENT OF HOUSING AND URBAN DEVELOPMENT (SECTION 8 HOUSING ASSISTANCE PROGRAMS, SECTION 202 DIRECT LOAN PROGRAM, SECTION 202 SUPPORTIVE HOUSING FOR THE ELDERLY PROGRAM AND SECTION 811 SUPPORTIVE HOUSING FOR PERSONS WITH DISABILITIES PROGRAM)"),
    (24, "IX"): ("HUD", "CHAPTER IX—OFFICE OF ASSISTANT SECRETARY FOR PUBLIC AND INDIAN HOUSING, DEPARTMENT OF HOUSING AND URBAN DEVELOPMENT"),
    (24, "XII"): ("HUD", "CHAPTER XII—OFFICE OF INSPECTOR GENERAL, DEPARTMENT OF HOUSING AND URBAN DEVELOPMENT"),
    (24, "XX"): ("HUD", "CHAPTER XX—OFFICE OF ASSISTANT SECRETARY FOR HOUSING—FEDERAL HOUSING COMMISSIONER, DEPARTMENT OF HOUSING AND URBAN DEVELOPMENT"),
    (24, "XXV"): ("NEIGHBOR", "CHAPTER XXV—NEIGHBORHOOD REINVESTMENT CORPORATION"),
    # Title 28
    (28, "I"): ("DOJ", "CHAPTER I—DEPARTMENT OF JUSTICE"),
    (28, "III"): ("BOP", "CHAPTER III—FEDERAL PRISON INDUSTRIES, INC., DEPARTMENT OF JUSTICE"),
    (28, "V"): ("BOP", "CHAPTER V—BUREAU OF PRISONS, DEPARTMENT OF JUSTICE"),
    (28, "VI"): ("DOJ", "CHAPTER VI—OFFICES OF INDEPENDENT COUNSEL, DEPARTMENT OF JUSTICE"),
    (28, "VII"): ("OIC", "CHAPTER VII—OFFICE OF INDEPENDENT COUNSEL"),
    (28, "VIII"): ("CSOSA", "CHAPTER VIII—COURT SERVICES AND OFFENDER SUPERVISION AGENCY FOR THE DISTRICT OF COLUMBIA"),
    (28, "IX"): ("NCPPCC", "CHAPTER IX—NATIONAL CRIME PREVENTION AND PRIVACY COMPACT COUNCIL"),
    (28, "XI"): ("DOJ", "CHAPTER XI—DEPARTMENT OF JUSTICE AND DEPARTMENT OF STATE"),
    # Title 29
    (29, "Subtitle A"): ("DOL", "Subtitle A—Office of the Secretary of Labor"),
    (29, "I"): ("NLRB", "CHAPTER I—NATIONAL LABOR RELATIONS BOARD"),
    (29, "II"): ("DOL", "CHAPTER II—OFFICE OF LABOR-MANAGEMENT STANDARDS, DEPARTMENT OF LABOR"),
    (29, "III"): ("NRAB", "CHAPTER III—NATIONAL RAILROAD ADJUSTMENT BOARD"),
    (29, "IV"): ("DOL", "CHAPTER IV—OFFICE OF LABOR-MANAGEMENT STANDARDS, DEPARTMENT OF LABOR"),
    (29, "V"): ("DOL-WHD", "CHAPTER V—WAGE AND HOUR DIVISION, DEPARTMENT OF LABOR"),
    (29, "IX"): ("CICBC", "CHAPTER IX—CONSTRUCTION INDUSTRY COLLECTIVE BARGAINING COMMISSION"),
    (29, "X"): ("NMB", "CHAPTER X—NATIONAL MEDIATION BOARD"),
    (29, "XII"): ("FMCS", "CHAPTER XII—FEDERAL MEDIATION AND CONCILIATION SERVICE"),
    (29, "XIV"): ("EEOC", "CHAPTER XIV—EQUAL EMPLOYMENT OPPORTUNITY COMMISSION"),
    (29, "XVII"): ("OSHA", "CHAPTER XVII—OCCUPATIONAL SAFETY AND HEALTH ADMINISTRATION, DEPARTMENT OF LABOR"),
    (29, "XX"): ("OSHRC", "CHAPTER XX—OCCUPATIONAL SAFETY AND HEALTH REVIEW COMMISSION"),
    (29, "XXV"): ("EBSA", "CHAPTER XXV—EMPLOYEE BENEFITS SECURITY ADMINISTRATION, DEPARTMENT OF LABOR"),
    (29, "XXVII"): ("FMSHRC", "CHAPTER XXVII—FEDERAL MINE SAFETY AND HEALTH REVIEW COMMISSION"),
    (29, "XL"): ("PBGC", "CHAPTER XL—PENSION BENEFIT GUARANTY CORPORATION"),
    # Title 33
    (33, "I"): ("USCG", "CHAPTER I—COAST GUARD, DEPARTMENT OF HOMELAND SECURITY"),
    (33, "II"): ("USACE", "CHAPTER II—CORPS OF ENGINEERS, DEPARTMENT OF THE ARMY, DEPARTMENT OF DEFENSE"),
    (33, "IV"): ("DOT", "CHAPTER IV—GREAT LAKES ST. LAWRENCE SEAWAY DEVELOPMENT CORPORATION, DEPARTMENT OF TRANSPORTATION"),
    # Title 34
    (34, "Subtitle A"): ("ED", "Subtitle A—Office of the Secretary, Department of Education"),
    (34, "I"): ("ED", "CHAPTER I—OFFICE FOR CIVIL RIGHTS, DEPARTMENT OF EDUCATION"),
    (34, "II"): ("ED", "CHAPTER II—OFFICE OF ELEMENTARY AND SECONDARY EDUCATION, DEPARTMENT OF EDUCATION"),
    (34, "III"): ("ED", "CHAPTER III—OFFICE OF SPECIAL EDUCATION AND REHABILITATIVE SERVICES, DEPARTMENT OF EDUCATION"),
    (34, "IV"): ("ED", "CHAPTER IV—OFFICE OF CAREER, TECHNICAL, AND ADULT EDUCATION, DEPARTMENT OF EDUCATION"),
    (34, "VI"): ("ED", "CHAPTER VI—OFFICE OF POSTSECONDARY EDUCATION, DEPARTMENT OF EDUCATION"),
    (34, "XII"): ("NCD", "CHAPTER XII—NATIONAL COUNCIL ON DISABILITY"),
    # Title 38
    (38, "I"): ("VA", "CHAPTER I—DEPARTMENT OF VETERANS AFFAIRS"),
    (38, "II"): ("AFRH", "CHAPTER II—ARMED FORCES RETIREMENT HOME"),
    # Title 40
    (40, "I"): ("EPA", "CHAPTER I—ENVIRONMENTAL PROTECTION AGENCY"),
    (40, "IV"): ("EPA", "CHAPTER IV—ENVIRONMENTAL PROTECTION AGENCY AND DEPARTMENT OF JUSTICE"),
    (40, "V"): ("CEQ", "CHAPTER V—COUNCIL ON ENVIRONMENTAL QUALITY"),
    (40, "VI"): ("CSB", "CHAPTER VI—CHEMICAL SAFETY AND HAZARD INVESTIGATION BOARD"),
    (40, "VII"): ("EPA", "CHAPTER VII—ENVIRONMENTAL PROTECTION AGENCY AND DEPARTMENT OF DEFENSE; UNIFORM NATIONAL DISCHARGE STANDARDS FOR VESSELS OF THE ARMED FORCES"),
    (40, "VIII"): ("GCERC", "CHAPTER VIII—GULF COAST ECOSYSTEM RESTORATION COUNCIL"),
    (40, "IX"): ("FPISC", "CHAPTER IX—FEDERAL PERMITTING IMPROVEMENT STEERING COUNCIL"),
    # Title 44
    (44, "I"): ("FEMA", "CHAPTER I—FEDERAL EMERGENCY MANAGEMENT AGENCY, DEPARTMENT OF HOMELAND SECURITY"),
    (44, "IV"): ("DOC", "CHAPTER IV—DEPARTMENT OF COMMERCE AND DEPARTMENT OF TRANSPORTATION"),
    # Title 46
    (46, "I"): ("USCG", "CHAPTER I—COAST GUARD, DEPARTMENT OF HOMELAND SECURITY"),
    (46, "II"): ("MARAD", "CHAPTER II—MARITIME ADMINISTRATION, DEPARTMENT OF TRANSPORTATION"),
    (46, "III"): ("USCG", "CHAPTER III—COAST GUARD (GREAT LAKES PILOTAGE), DEPARTMENT OF HOMELAND SECURITY"),
    (46, "IV"): ("FMC", "CHAPTER IV—FEDERAL MARITIME COMMISSION"),
    # Title 49
    (49, "A"): ("DOT", "Subtitle A—Office of the Secretary of Transportation"),
    (49, "I"): ("PHMSA", "CHAPTER I—PIPELINE AND HAZARDOUS MATERIALS SAFETY ADMINISTRATION, DEPARTMENT OF TRANSPORTATION"),
    (49, "II"): ("FRA", "CHAPTER II—FEDERAL RAILROAD ADMINISTRATION, DEPARTMENT OF TRANSPORTATION"),
    (49, "III"): ("FMCSA", "CHAPTER III—FEDERAL MOTOR CARRIER SAFETY ADMINISTRATION, DEPARTMENT OF TRANSPORTATION"),
    (49, "IV"): ("USCG", "CHAPTER IV—COAST GUARD, DEPARTMENT OF HOMELAND SECURITY"),
    (49, "V"): ("NHTSA", "CHAPTER V—NATIONAL HIGHWAY TRAFFIC SAFETY ADMINISTRATION, DEPARTMENT OF TRANSPORTATION"),
    (49, "VI"): ("FTA", "CHAPTER VI—FEDERAL TRANSIT ADMINISTRATION, DEPARTMENT OF TRANSPORTATION"),
    (49, "VII"): ("AMTRAK", "CHAPTER VII—NATIONAL RAILROAD PASSENGER CORPORATION (AMTRAK)"),
    (49, "VIII"): ("NTSB", "CHAPTER VIII—NATIONAL TRANSPORTATION SAFETY BOARD"),
    (49, "X"): ("STB", "CHAPTER X—SURFACE TRANSPORTATION BOARD"),
    (49, "XII"): ("TSA", "CHAPTER XII—TRANSPORTATION SECURITY ADMINISTRATION, DEPARTMENT OF HOMELAND SECURITY"),
    # Title 50
    (50, "I"): ("FWS", "CHAPTER I—UNITED STATES FISH AND WILDLIFE SERVICE, DEPARTMENT OF THE INTERIOR"),
    (50, "II"): ("NOAA", "CHAPTER II—NATIONAL MARINE FISHERIES SERVICE, NATIONAL OCEANIC AND ATMOSPHERIC ADMINISTRATION, DEPARTMENT OF COMMERCE"),
    (50, "III"): ("NOAA", "CHAPTER III—INTERNATIONAL FISHING AND RELATED ACTIVITIES"),
    (50, "IV"): ("FWS", "CHAPTER IV—JOINT REGULATIONS (UNITED STATES FISH AND WILDLIFE SERVICE, DEPARTMENT OF THE INTERIOR AND NATIONAL MARINE FISHERIES SERVICE, NATIONAL OCEANIC AND ATMOSPHERIC ADMINISTRATION, DEPARTMENT OF COMMERCE); ENDANGERED SPECIES COMMITTEE REGULATIONS"),
    (50, "V"): ("MMC", "CHAPTER V—MARINE MAMMAL COMMISSION"),
    (50, "VI"): ("NOAA", "CHAPTER VI—FISHERY CONSERVATION AND MANAGEMENT, NATIONAL OCEANIC AND ATMOSPHERIC ADMINISTRATION, DEPARTMENT OF COMMERCE"),
}


# An authority or source line that names its sections: "Sections 28.401 to 28.451 issued under ..."
NAMES_SECTIONS = re.compile(r"Sec(?:tions?|s?\.)\s+(\d+\.[\w.-]*)\s+(?:to|through)\s+(\d+\.[\w.-]*\w)")


def names_section(line, number):
    """False only when the line names a run of sections and this one isn't in it."""
    m = NAMES_SECTIONS.match(line)
    if not m:
        return True
    first, last, this = ([(0, int(x)) if x.isdigit() else (1, x) for x in re.findall(r"\d+|[a-z]+", n.lower())] for n in (*m.groups(), number))
    return first <= this <= last


def heading_key(text):
    """A chapter heading as it is compared: capitals, letters and digits only, without the "(CONTINUED)" a later volume adds."""
    return re.sub(r"[^A-Z0-9]+", " ", text.upper().replace("(CONTINUED)", " ")).strip()


# === Logging ===
LOG_DIR.mkdir(parents=True, exist_ok=True)
log = logging.getLogger("ecfr")
log.setLevel(logging.INFO)
_fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s")
_fh = logging.FileHandler(LOG_DIR / "ecfr.log")
_fh.setFormatter(_fmt)
log.addHandler(_fh)
try:
    _sh = logging.StreamHandler(sys.stdout)
    _sh.setFormatter(_fmt)
    log.addHandler(_sh)
except Exception:
    pass


def create_session():
    """Create requests session with retry logic."""
    session = requests.Session()
    retries = Retry(total=3, backoff_factor=2, status_forcelist=[500, 502, 503, 504])
    session.mount("https://", HTTPAdapter(max_retries=retries))
    session.headers.update({"User-Agent": USER_AGENT})
    return session


def download_title(session, title_num):
    """Download a single eCFR title XML file."""
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    url = f"{GOVINFO_BASE}/title-{title_num}/ECFR-title{title_num}.xml"
    outfile = OUTPUT_DIR / f"title{title_num}.xml"

    log.info(f"Downloading Title {title_num} ({TITLES[title_num]})...")
    log.info(f"  URL: {url}")

    resp = session.get(url, stream=True, timeout=120)
    resp.raise_for_status()

    total = int(resp.headers.get("Content-Length", 0))
    downloaded = 0

    with open(outfile, "wb") as f:
        for chunk in resp.iter_content(chunk_size=1024 * 1024):
            f.write(chunk)
            downloaded += len(chunk)
            if total:
                pct = downloaded * 100 // total
                if pct % 20 == 0 and downloaded > 0:
                    log.info(f"  {downloaded / 1024 / 1024:.1f} MB / {total / 1024 / 1024:.1f} MB ({pct}%)")

    size_mb = outfile.stat().st_size / 1024 / 1024
    log.info(f"  Saved: {outfile} ({size_mb:.1f} MB)")
    return outfile


def get_text(elem):
    """Get all text content from an element, including tail text of children."""
    parts = []
    if elem.text:
        parts.append(elem.text)
    for child in elem:
        parts.append(get_text(child))
        if child.tail:
            parts.append(child.tail)
    return " ".join(parts)


def clean_text(text):
    """Clean extracted text: normalize whitespace."""
    if not text:
        return ""
    text = re.sub(r'\s+', ' ', text).strip()
    return text


HEAD_BLOCKS = {"P", "HED1", "HD1", "HD2", "HD3", "HD4", "HD5"}   # a second heading, or a volume's part range, set inside a HEAD


def head_text(elem):
    """A heading whole: the text of the tags inside it too (italics, subscripts, fractions), which head.text alone cut off. A footnote's
    number is left out: a <SU> of digits that a <FTREF> follows, or that ends the heading."""
    runs = []   # [text, is it a superscript number, is it a footnote reference]

    def walk(e):
        for child in e:
            if child.tag == "FTREF":
                runs.append(["", False, True])
            elif child.tag not in HEAD_BLOCKS:
                if child.tag == "FR" and runs and runs[-1][0][-1:].isdigit():
                    runs.append([" ", False, False])   # 6<FR>1/2</FR> is 6 1/2, not 61/2
                runs.append([child.text or "", child.tag == "SU" and (child.text or "").strip().isdigit(), False])
                walk(child)
            runs.append([child.tail or "", False, False])

    runs.append([elem.text or "", False, False])
    walk(elem)
    kept = []
    for i, (text, number, _) in enumerate(runs):
        if number:
            after = next((r for r in runs[i + 1:] if r[2] or r[0].strip()), None)
            if after is None or after[2]:
                continue
        kept.append(text)
    return clean_text("".join(kept))


def auth_source_text(elem):
    """Citation text of an AUTH/SOURCE/SECAUTH element. Both shapes occur in
    the wild: part-level AUTH/SOURCE usually wrap the citation in PSPACE, while
    SECAUTH carries it as direct text (0/36 PSPACE in title 9) -- so prefer
    PSPACE, fall back to the element's own text minus the HED label (#310)."""
    if elem is None:
        return ""
    pspace = elem.find("PSPACE")
    if pspace is not None:
        return clean_text(get_text(pspace))
    parts = [elem.text or ""]
    for child in elem:
        if child.tag != "HED":
            parts.append(get_text(child))
        if child.tail:
            parts.append(child.tail)
    return clean_text(" ".join(p for p in parts if p))


def table_text(table):
    """A table as text: one line a row, its cells in order with " | " between them (an empty cell keeps its place)."""
    lines = []
    for row in table.iter("TR"):
        cells = [clean_text(get_text(cell)) for cell in row if cell.tag in ("TH", "TD")]
        if any(cells):
            lines.append(" | ".join(cells))
    return "\n".join(lines)


# What a section holds that is not its text: its heading, amendment citations and authority have columns of their own, and an XREF beside the
# paragraphs is eCFR's own link to an amendment still to come.
NOT_TEXT = ("HEAD", "SECTNO", "CITA", "SECAUTH", "AUTH", "XREF")
PARAGRAPHS = ("P", "FP", "P-1", "P-2", "P-3", "FP-1", "FP-2", "EXTRACT")


def extract_section_text(section_elem):
    """Everything a section says, block by block in the source's order, each block once.

    Paragraphs and quoted blocks (EXTRACT) are taken whole, as before. Tables, which the walk used to skip (relay datadawn blue #9 item 1), come
    as rows; so do the notes, inner headings, captions and approval lines it skipped, among them the "Effective Date Note" that says a quoted
    text isn't in force yet.
    """
    parts = []

    def add(text):
        if text and text.strip():
            parts.append(text.strip())

    def whole(elem):
        """One block's text; a table inside it comes as rows, with the words before and after it as blocks of their own."""
        if elem.find(".//TABLE") is None:
            add(get_text(elem))
            return
        run = []

        def go(e):
            run.append(e.text or "")
            for child in e:
                if child.tag == "TABLE":
                    add(" ".join(run))
                    run.clear()
                    add(table_text(child))
                else:
                    go(child)
                run.append(child.tail or "")

        go(elem)
        add(" ".join(run))

    def walk(elem):
        for child in elem:
            if child.tag in NOT_TEXT and not (child.tag == "HEAD" and elem is not section_elem):   # a quoted later version keeps its heading
                pass
            elif child.tag == "TABLE":
                add(table_text(child))
            elif child.tag in PARAGRAPHS or (child.text or "").strip():
                whole(child)
            else:
                walk(child)   # a wrapper with no words of its own: a table's DIV, a NOTE
            add(child.tail)

    walk(section_elem)
    return "\n\n".join(parts)


def parse_title(xml_path, title_num):
    """Parse an eCFR title XML file into structured section records."""
    log.info(f"Parsing Title {title_num} ({TITLES[title_num]})...")

    sections = []
    unreviewed = {}   # a chapter's number -> its heading, where CHAPTERS doesn't have it

    # Use iterparse for memory efficiency (Title 40 is 153 MB)
    context = iterparse(str(xml_path), events=("start", "end"))

    section_count = 0
    # The DIVs open around the current element, outermost first. What a section is told about its part, subpart, authority and source comes from
    # here. Each is read when its element ENDS: at a DIV's start event its heading may not have arrived yet, which left part names blank or cut
    # wherever a read ended there. The authority and source lines ("auth", "source") each DIV keeps three times:
    #   own   printed in it before anything it contains: they hold for all its sections
    #   then  what a section goes back to once a subpart inside it has closed: that subpart's own (the source closes some subparts before their
    #         last sections, 29 CFR 1910 subpart Z before its first)
    #   now   the lines of the last heading that holds no section itself, or printed after it: they hold for the sections that follow, until the
    #         next such heading; a line that names its sections, for those only
    open_divs = []
    NONE = {"auth": "", "source": ""}
    parts_own = {}   # a part's own lines, for its next volume, which may not print them again (40 CFR part 52's fourth)

    def nearest(div_type):
        return next((d for d in reversed(open_divs) if d["type"] == div_type), {"n": "", "head": ""})

    def line_for(field, number):
        """The authority or source line that holds for a section, from its own DIV out to its part."""
        for d in reversed(open_divs):
            for kept in ("now", "then"):
                if d[kept][field] and names_section(d[kept][field], number):
                    return d[kept][field]
            if d["own"][field]:
                return d["own"][field]
            if d["type"] == "PART":
                return parts_own.get(d["n"], NONE)[field]
        return ""

    def closed(d):
        """A DIV has ended: what it leaves to the sections that come after it in the DIV around it."""
        if d["type"] == "PART":
            parts_own[d["n"]] = {k: d["own"][k] or parts_own.get(d["n"], NONE)[k] for k in NONE}
        around = open_divs[-1] if open_divs else None
        if around is None:
            return
        around["holds_section"] = around["holds_section"] or d["holds_section"]
        around["holds_div"] = True
        if d["type"] == "SUBPART":
            around.update(subpart=d, then={k: d["then"][k] or d["own"][k] for k in NONE}, now=dict(d["now"]))
        elif d["type"] == "SUBJGRP" and not d["holds_section"]:
            around["now"] = dict(d["own"])

    for event, elem in context:
        div_type = elem.get("TYPE", "") if elem.tag.startswith("DIV") else ""
        if event == "start":
            if div_type:
                if div_type == "SUBPART" and open_divs:
                    open_divs[-1].update(then=dict(NONE), now=dict(NONE))
                open_divs.append({"type": div_type, "n": elem.get("N", "").strip(), "head": "", "own": dict(NONE), "then": dict(NONE), "now": dict(NONE),
                                  "subpart": None, "holds_div": False, "holds_section": div_type == "SECTION"})

        elif event == "end":
            if open_divs:
                here = open_divs[-1]
                if elem.tag == "HEAD":
                    here["head"] = here["head"] or head_text(elem)
                elif elem.tag in ("AUTH", "SOURCE"):
                    field, line = elem.tag.lower(), auth_source_text(elem)
                    if line:
                        here["now" if here["holds_div"] else "own"][field] = line

            # Process sections (DIV8 TYPE="SECTION")
            if div_type == "SECTION":
                heading = open_divs[-1]["head"]

                # The eCFR bulk XML carries the section number in the DIV8 N
                # attribute (N="§ 1.1"); SECTNO is a govinfo annual-CFR element
                # that never appears in these files (0 occurrences corpus-wide,
                # verified 2026-07-10) -- kept only as a fallback. Semantics:
                # "§§ x-y" is a reserved RANGE with no single section number ->
                # "" (a legitimate absence); nonstandard conventions (Part 241
                # "Section 01", "13.83-13.87") keep the N value verbatim -- the
                # source has an identifier, so storing it beats a sentinel;
                # UNKNOWN marks only rows where no source yields anything
                # (failure != absence -- never leave those silently empty).
                sectno_elem = elem.find("SECTNO")
                sectno = clean_text(sectno_elem.text) if sectno_elem is not None and sectno_elem.text else ""
                raw_num = clean_text(elem.get("N") or "") or sectno
                if raw_num.startswith("§§"):
                    section_num = ""
                elif raw_num.startswith("§"):
                    section_num = raw_num.replace("§", "").strip()
                elif raw_num:
                    section_num = raw_num
                else:
                    m = re.match(r"^§\s+(\S+)", heading)
                    section_num = m.group(1).rstrip(".") if m else ("UNKNOWN" if heading.startswith("§") else "")

                # Section-level authority (SECAUTH carries direct text, not
                # PSPACE -- #310 defect 2; auth_source_text handles both)
                sec_auth = " ".join(t for t in (auth_source_text(e) for e in elem.iter("SECAUTH")) if t)

                # Amendment citations
                amendments = clean_text(" ".join(get_text(e) for e in elem.iter("CITA")))

                # Full text
                full_text = extract_section_text(elem)

                # The agency its chapter names (its subtitle, where there is no chapter)
                chapter, part = nearest("CHAPTER"), nearest("PART")
                subpart = next((d for d in open_divs if d["type"] == "SUBPART"), None) or part.get("subpart") or {"n": "", "head": ""}
                holder = chapter if chapter["n"] else nearest("SUBTITLE")
                agency, *reviewed = CHAPTERS.get((title_num, holder["n"]), ("",))
                if heading_key(holder["head"]) not in map(heading_key, reviewed):
                    unreviewed[holder["n"]] = holder["head"]

                # section_id stays NODE-based unconditionally: the number branch
                # never fired historically (section_num was always empty), so
                # every live row and citation URL is NODE-keyed -- populating
                # section_number (2026-07-10, #305 r4) must not rekey 121K ids.
                section_id = f"{title_num}:{elem.get('NODE', '')}"

                sections.append({
                    "section_id": section_id,
                    "title_number": title_num,
                    "title_name": TITLES[title_num],
                    "chapter": chapter["n"],
                    "subchapter": nearest("SUBCHAP")["n"],
                    "part_number": part["n"],
                    "part_name": part["head"],
                    "subpart": subpart["n"],
                    "subpart_name": subpart["head"],
                    "section_number": section_num,
                    "section_heading": heading,
                    "agency": agency,
                    "authority": sec_auth or line_for("auth", section_num),
                    "source_citation": line_for("source", section_num),
                    "amendment_citations": amendments,
                    "full_text": full_text,
                })

                section_count += 1
                if section_count % 5000 == 0:
                    log.info(f"  Parsed {section_count} sections...")

                # Free memory
                elem.clear()

            if div_type:
                closed(open_divs.pop())

    log.info(f"  Done: {len(sections)} sections from Title {title_num}")

    # A chapter nobody has reviewed: its sections' agency would be a guess, so this title keeps its last parsed JSON (as when the ID map refuses,
    # below) and main() exits 3. The title's IDs aren't touched either.
    if unreviewed:
        for number, head in unreviewed.items():
            log.error(f"  Title {title_num}, chapter or subtitle {number or '(none)'}: its heading isn't the one reviewed in CHAPTERS. It now reads: {head or '(no heading)'}")
        log.error(f"  Title {title_num} HELD: its last parsed JSON is kept unchanged. Correct CHAPTERS, then run 10_ecfr.py --parse-only --titles {title_num}")
        CHAPTERS_HELD.append(title_num)
        return sections

    # NODE collisions: eCFR reuses DIV8 NODE values (14 known instances --
    # 13 [Reserved]-range shadows plus 29 CFR 2520.104b-1, which the collision
    # silently dropped from the DB). Import is INSERT OR REPLACE, so the LAST
    # occurrence holds the bare section_id in the live DB today: it keeps it
    # (rekey trap -- live NODE-keyed ids must not move, see the 07-09 r4 note
    # above), and EARLIER occurrences get a ::N suffix instead of being lost.
    by_id = {}
    for idx, sec in enumerate(sections):
        by_id.setdefault(sec["section_id"], []).append(idx)
    collided = 0
    for sid, idxs in by_id.items():
        if len(idxs) > 1:
            for n, idx in enumerate(idxs[:-1], start=1):
                sections[idx]["section_id"] = f"{sid}::{n}"
                collided += 1
    if collided:
        log.info(f"  NODE collisions: {collided} earlier occurrence(s) re-keyed with ::N suffix")

    # Stable section IDs (relay datadawn blue #2 item 2 and #5 item 3; cfr_id_map.py, its sidecar
    # openregs/state/cfr_section_ids.db): each section keeps the ID it was served under, a new section gets an ID
    # never issued before, and one line of counts per title goes to this log (report only). If the map refuses (a
    # collapsed parse: more than max(50, 5%) of the title's live IDs would go) or fails, this title's parsed JSON
    # from the last run is kept unchanged, so the build imports last week's rows for it, and main() exits 3 at the
    # end: the weekly logs FAIL for 10_ecfr.py and pings its operational check red, without blocking the build.
    try:
        sections = cfr_id_map.apply_to_title(title_num, sections, log=log)
    except Exception as e:  # noqa: BLE001  cfr_id_map.MapRefused or any failure of the map
        kind = "REFUSED" if isinstance(e, cfr_id_map.MapRefused) else f"FAILED ({type(e).__name__})"
        log.error(f"  CFR IDs title {title_num}: the ID map {kind}: {e}; this title's last parsed JSON is kept unchanged")
        ID_MAP_HELD.append(title_num)
        return sections

    # Save parsed JSON
    output_file = OUTPUT_DIR / f"title{title_num}_parsed.json"
    with open(output_file, "w") as f:
        json.dump(sections, f)
    log.info(f"  Saved: {output_file}")

    return sections


ID_MAP_HELD = []   # titles whose JSON was kept because the ID map refused or failed (main exits 3)
CHAPTERS_HELD = []   # titles whose JSON was kept because a chapter's heading isn't the one reviewed (main exits 3)


def main():
    parser = argparse.ArgumentParser(description="Download and parse eCFR regulatory text")
    parser.add_argument("--titles", type=int, nargs="+",
                        help=f"Title numbers to download (default: all {list(TITLES.keys())})")
    parser.add_argument("--parse-only", action="store_true",
                        help="Skip download, just re-parse existing XML files")
    args = parser.parse_args()

    titles = args.titles or list(TITLES.keys())

    # Validate titles
    for t in titles:
        if t not in TITLES:
            log.error(f"Unknown title {t}. Available: {list(TITLES.keys())}")
            sys.exit(1)

    session = create_session()
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    log.info(f"{'=' * 60}")
    log.info(f"eCFR Download & Parse")
    log.info(f"Titles: {[f'{t} ({TITLES[t]})' for t in titles]}")
    log.info(f"{'=' * 60}")

    start_time = time.time()
    total_sections = 0

    for title_num in titles:
        xml_path = OUTPUT_DIR / f"title{title_num}.xml"

        # Download
        if not args.parse_only:
            xml_path = download_title(session, title_num)
        elif not xml_path.exists():
            log.error(f"XML file not found: {xml_path}")
            continue

        # Parse
        sections = parse_title(xml_path, title_num)
        total_sections += len(sections)

    elapsed = time.time() - start_time
    log.info(f"\n{'=' * 60}")
    log.info(f"eCFR complete")
    log.info(f"  Total sections: {total_sections:,}")
    log.info(f"  Elapsed: {elapsed / 60:.1f} minutes")
    log.info(f"  Output: {OUTPUT_DIR}")
    log.info(f"{'=' * 60}")
    if ID_MAP_HELD:
        log.error(f"CFR IDs: the ID map held {len(ID_MAP_HELD)} title(s), last week's parse kept: {ID_MAP_HELD}")
    if CHAPTERS_HELD:
        log.error(f"CFR chapters: {len(CHAPTERS_HELD)} title(s) held for a chapter heading not reviewed, last week's parse kept: {CHAPTERS_HELD}")
    if ID_MAP_HELD or CHAPTERS_HELD:
        sys.exit(3)


if __name__ == "__main__":
    main()
