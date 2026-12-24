# Bulk dumps — what persists, what doesn't, and how to cite

`dumps.datadawn.org` publishes the full databases as gzipped SQLite files. This page exists
because a bulk artifact makes a promise the serving layer does not: that someone can come back
later and get **the same bytes**. Below is exactly which parts of that promise we keep.

DataDawn is still being built. We're finding and fixing problems in the data as we go, so some of what you see here will change. Our downloads are dated snapshots: a fix reaches only downloads made after it.

> **Every archive is a snapshot as of its build date, and our practice is not to reissue it.** If a
> comment is withdrawn or removed at regulations.gov *after* an archive was built, that archive
> still contains it. On the live site, its Datasette and API, and the MCP, we hide a comment once
> our own checks confirm it was withdrawn or removed at the source. The practice exists because a
> citation is only worth making if the thing cited stays put: an archive that could be rewritten
> later is one a reader cannot check anything against, including our own published numbers. So a
> dated archive is left as a record of what the corpus looked like on its date. Prefer a recent
> archive if you need the current picture.

> *October 2026 archive replaced.* Our practice is not to reissue archives, but we replaced `monthly/2026-10/openregs.db.gz` to correct a suppression defect: the original file still showed some withdrawn public comments, by their ID, a link or their title, in places where DataDawn hides them. The replacement is built from the 31 October 2026 weekly, so it also carries that week's newer data. The replaced file is no longer published; both files' SHA-256 checksums are listed in BULK_DUMPS.md.
>
>     replaced file   sha256 (gzipped): 2c3574e80099fedfe4c6b1f246e786fc30c90df576dbd8e96b7db8d4e5d85cd1
>     replacement     sha256 (gzipped): b2d79307f4b2be9176d23bb90c4719dbc39f5b354f68de32d59ed24012c3b07b

> **White House visitor names withheld from 2026-11-07** *(note dated 2026-11-07)*
>
> From the weekly published on 2026-11-07 (2026-W45) on, openregs.db withholds seven columns of the White House visitor table, wh_visits: the visitor's name, the name fingerprint, the link to a visitor's record elsewhere in the database, the match confidence, two name flags, and the visitee link. Its search index, wh_visits_fts, no longer holds visitor names. Visitor names inside the free-text description field are removed in a follow-up, planned for the 2026-11-14 weekly.
>
> Archives published before 2026-11-07 are not reissued for this change. They stay exactly as published, so a citation to one keeps resolving to the same bytes. These still carry those columns:
> - monthly/2026-09/ and monthly/2026-10/ (monthly archives, retained);
> - the legacy weeklies 2026-W34/, 2026-W35/ and 2026-W36/ (kept, not citable);
> - weekly/2026-W42/ to weekly/2026-W44/, until each is deleted 28 days after upload.
>
> Why: the White House visitor records are public, and going forward DataDawn limits what it republishes about private individuals where it can.

> **Lobbying rows counted more than once in archives published before 2026-11-21** *(note dated 2026-11-21)*
>
> In every `lobbying.db.gz` and `openregs.db.gz` published before 2026-11-21, a loading error counted some lobbying
> filings' rows more than once. The extra rows are in `lobbying_activities`, `lobbying_lobbyists` and
> `lobbying_contributions`, in both files, and in `openregs.db.gz`'s `lobbying_bills`, which has one row per activity
> row. Totals and row counts taken from those tables are overstated: one 2025 contributions report, for example,
> lists 60 contributions totalling $5,142,500 on LDA.gov, and these archives hold 120 rows totalling $10,285,000 for
> it. The same error dropped the cents from contribution amounts.
>
> These archives are not reissued for this change. They stay exactly as published, so a citation to one keeps
> resolving to the same bytes. These carry the extra rows:
> - `monthly/2026-09/`, `monthly/2026-10/` and `monthly/2026-11/` (monthly archives, retained);
> - the legacy weeklies `2026-W34/`, `2026-W35/` and `2026-W36/` (kept, not citable);
> - the weeklies up to `weekly/2026-W46/`, until each is deleted 28 days after upload.
>
> To check a copy you hold, run
> `SELECT COUNT(*) FROM lobbying_contributions WHERE filing_uuid = '418db336-e7e4-4128-944d-56adaf821f5f';`
> It returns 120 in a copy with the extra rows, and 60 in a corrected one.
>
> LDA.gov's own filing pages show the correct figures, and so do our archives published from 2026-11-21 on.

## The two retention tiers, and why they differ

| tier | prefix | retained | citable? |
|---|---|---|---|
| **Monthly archive** | `monthly/YYYY-MM/` | **not rotated — retained** | ✅ **cite this** |
| Weekly snapshot | `weekly/YYYY-Www/` | 28 days, then deleted | ❌ ephemeral by design |
| *(legacy weeklies)* | `YYYY-Www/`, no prefix | kept indefinitely | ⚠ see below |
| Manifest history | `manifest_history.jsonl` | **every week from 2026-W37, forever** | identification only |

**Monthly archives are not rotated.** The bucket's rotation rule is scoped to the `weekly/`
prefix and does not reach `monthly/`, so a monthly archive stays where a citation can find it.
Weekly snapshots, which are published under `weekly/`, are deleted 28 days after upload.

**A few older weekly archives sit at a bare `YYYY-Www/` path**, from before weekly snapshots moved
under the `weekly/` prefix. The rotation rule does not reach those either, so they are still there
and we are not deleting them. They are not citable in the sense this page means — nothing promises
they will stay — but if you already hold a reference to one, it currently resolves.

**Cite the monthly archive.** A weekly prefix is a convenience for people who want the freshest
possible extract; it is deleted 28 days after upload and **will not be there when a reader
follows your citation**. The handful of legacy bare-path weeklies are an accident of an old
layout, not a promise — do not build a citation on one.

> **Why this is spelled out.** The manifest history records every weekly vintage from 2026-W37 on
> (the copy in this repository starts at 2026-W34), so you can always *prove* which copy you hold.
> **Treat the bucket copy as a convenience mirror and the public git repository as the record** — the
> git copy is the one with a history.
> If we stopped at identification we would have built a citation trap:
> you could demonstrate you had `2026-W37` and no one — including us — could ever obtain it
> again. The monthly tier exists so that a citation resolves to something a reader can actually
> download.

## Citing a vintage

    DataDawn OpenRegs database, monthly archive 2026-09.
    https://dumps.datadawn.org/monthly/2026-09/openregs.db.gz
    sha256 (gzipped): <from monthly/2026-09/manifest.json>

Cite the **month**, the **filename**, and the **sha256 of the gzipped artifact**. The sha256 is
what makes the citation checkable: it is stable, it is in the manifest, and it is the identifier
that survives a download.

## Downloading the large files

The largest files are big (`openregs.db.gz` is about 22 GB), and a long download can be cut off part-way. The server answers HTTP range requests, so you can resume an interrupted download instead of starting again:

    curl -C - -O https://dumps.datadawn.org/monthly/2026-11/openregs.db.gz

If curl ever stops at once with "Cannot resume", run the same command again; your partial file is kept. (`wget -c <url>` also resumes, but if the server ever ignores the range it restarts the whole download, so curl is the safer choice for the largest files.) A resumed file is only as good as its checksum, so check it against the manifest before you use it, as in the next section.

## Verifying a copy you already have

    sha256sum openregs.db.gz

Match that against `manifest_history.jsonl` — one JSON line for each publication (2026-W47 and 2026-W51
have two), cumulative, never pruned:

    curl -s https://dumps.datadawn.org/manifest_history.jsonl \
      | grep -F "<your sha256>"

The site's copy starts at 2026-W37. If your file is from 2026-W34, W35 or W36, search
`manifest_history.jsonl` in this repository instead. Neither copy covers weeks before 2026-W34.

**This works even for a weekly vintage whose files are long gone.** Identification and
availability are different things here: we can always tell you *what* you hold, because the
history is permanent; we can only still be **serving** the monthly ones. That is a separate matter
from reissuing — serving is handing back the same bytes that have been there all along, which is
what a monthly archive is for.

## Layout

    manifest.json                 current pointer — the most recent weekly
    (the entries for 2026-W34 to 2026-W36, which only this repository's copy holds,
     predate the prefix restructure and used a FLAT layout: <week_id>/ rather than
     weekly/<week_id>/. The sha256 identifies them either way; only the URL shape changed.)
    manifest_history.jsonl        every week from 2026-W37 on
                                  (the copy in this repository starts at 2026-W34)
    manifests/<week_id>.json      per-week manifest, kept outside the reaped prefix
    monthly/YYYY-MM/              MONTHLY ARCHIVE — not rotated, cite these
    weekly/YYYY-Www/              weekly — deleted 28 days after upload
    YYYY-Www/                     legacy weekly, no prefix — reached by no rule, kept indefinitely

⚠ **Artifacts live under a prefix, not at the root.** `dumps.datadawn.org/openregs.db.gz`
is a 404; the file is at `dumps.datadawn.org/monthly/2026-09/openregs.db.gz`. The manifest
lists `filename` only, so prepend the archive you want.

**A monthly archive's `manifest.json` names monthly paths.** Each entry's `key` and `url` point at
that artifact's own `monthly/<YYYY-MM>/` location, so you can follow them directly; a top-level
`promoted_from` records the `weekly/<week_id>/` prefix the month was promoted from, which is
provenance rather than a place to fetch from — that weekly prefix is deleted 28 days after upload.

Earlier monthly manifests were byte copies of the week's and named `weekly/` paths in `key` and
`url`. **2026-09 was rewritten on 2026-09-22 and every month since is written this way.** Only
`key` and `url` changed: each artifact's `sha256_gzipped` and `size_bytes` are exactly as first
published, and the artifacts themselves were never touched.

## What is in a dump

Whatever the database held at build time — no additional filtering beyond what the served
surfaces already apply. Two artifacts carry documented divergences from the served copy:
`lobbying.db.gz` withholds entity-attribution columns, and `open_comments.db.gz` carries a
`grain_note` in the manifest describing a mid-correction column. Read the manifest entry for the
artifact you are using. If your copy predates 2026-W37, read the 2026-W37 entry in the
[dumps changelog](https://dumps.datadawn.org/CHANGELOG.md) before using `documents.comment_end_date`.

`lobbying.db.gz` holds lobbying registrations and reports from LDA.gov. As [LDA.gov’s terms of use](https://lda.gov/api/tos/) require: “Senate Office of Public Records cannot vouch for the data or analyses derived from these data after the data have been retrieved from LDA.gov.” Its four `lobbying_*_summary` tables are computed by DataDawn from the quarterly reports; no one files them.

`openregs.db.gz`:
- `fec_employer_totals`, `fec_employer_to_candidate`, `fec_employer_to_party` and `fec_top_occupations`: By federal law, information about individual campaign donors taken from FEC reports may not be used to ask for donations or for commercial purposes. Details: https://datadawn.org/terms#licensing
- `stock_trades`, `oge_pas_filings` and `oge_pas_transactions`: By federal law, these financial disclosure reports may not be used for commercial purposes (news reporting excepted), to decide anyone's credit, or to ask for money. Details: https://datadawn.org/terms#licensing

`build_metadata` inside each database records when that database was built. Where a source has
its own vintage (the IRS Business Master File, for instance), that vintage is recorded in its own
table — `bmf_source_meta` — because a corpus build date and a source as-of date are different
facts and conflating them is how a stale figure gets cited as current.

`dump_uptake.jsonl`, in this repository, holds a weekly count of dump downloads (each row's
`method` says what was counted). A week whose `qualifying_downloads` is `null`, marked
`"measured": false`, was not measured — our counter failed that week — so leave it out of any
total or average rather than reading it as zero.
