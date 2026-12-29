"""audit_coverage.py: which papers of the crawled journals are not in the corpus, and why. READ-ONLY.

For every journal in journals_config.py the audit lists the articles Crossref registered in a period (by the date the
DOI was created, so an issue date in the future or on 1 January does not matter), compares their DOIs with `papers` and
`paper_redirects`, and looks each absent DOI up in OpenAlex to name the reason. It never writes to the database.

    python audit_coverage.py                                  # the last 60 days, every journal
    python audit_coverage.py --from 2026-01-01                # a longer period
    python audit_coverage.py --journal Econometrica           # journals whose name contains the text
    python audit_coverage.py --discipline economics
    python audit_coverage.py --arxiv --from 2026-12-01        # the arXiv categories instead of the journals
    python audit_coverage.py --refresh-issns                  # rewrite journal_issn_map.json after a config change

Output, in --out (default ../coverage_reports/<from>_<to>/): summary.md, journals.csv (one row per journal) and
missing.csv (one row per absent paper; backfill_missing.py reads it).

Reasons in missing.csv:
  date_outside_window   OpenAlex, or the publisher's own Crossref record, dates the paper more than WINDOW_DAYS before its
                        DOI existed (a year-only or month-only date), so the crawl's publication-date window never
                        contained it. OpenAlex often corrects such a date later, after the window has passed
  not_in_openalex       OpenAlex has no record of the DOI
  openalex_other_source OpenAlex files the DOI under another source id than the config's, or under none
  openalex_late         OpenAlex created its record more than WINDOW_DAYS after the DOI
  short_title           the 20-character title minimum of ingest_work.is_valid_paper drops it
  dropped_by_rules      OpenAlex has it with the right source, and normalize_openalex refuses it
  joined_to_other_row   OpenAlex keeps the article and an earlier version (a working paper, a preprint) as one work, and
                        the corpus row of that version holds the work's id
  recent                registered in the last RECENT_DAYS days: the crawl may still bring it
  unexplained           none of the above
Not counted as missing: front matter, notices, corrections and book reviews (record_kind.HIDDEN_KINDS), records without
an author, and a paper stored in the same journal under another DOI.
"""
import argparse
import csv
import re
import sys
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from dotenv import load_dotenv

from crossref_read import (attach_issns, config_journals, created, feed_date, get_json, is_article, openalex_records, published,
                           read_crossref, refresh_issns, title_of)
from db import get_client
from ingest_work import normalize_openalex
from journals_config import JOURNALS_BY_DISCIPLINE

HERE = Path(__file__).resolve().parent
OPENALEX_FIELDS = "id,doi,title,type,publication_date,created_date,primary_location,authorships"
WINDOW_DAYS = 7                  # the rolling crawl's publication-date window (ingest.yml)
RECENT_DAYS = 3
MIN_TITLE = 20


# ── the corpus ───────────────────────────────────────────────────────────────

def _rows(conn, sql: str, params=None) -> list[tuple]:
    with conn.cursor() as cur:
        cur.execute(sql, params)
        return cur.fetchall()


def corpus_dois(conn, dois: list[str]) -> dict[str, bool]:
    """DOI -> whether its row is on the site (core and vetted); a merged-away DOI counts as present."""
    have: dict[str, bool] = {}
    for i in range(0, len(dois), 5000):
        part = dois[i:i + 5000]
        have.update(_rows(conn, """SELECT normalize_doi(p.doi), coalesce(p.corpus_tier = 'core' AND p.vetted, false)
                                     FROM papers p WHERE p.doi IS NOT NULL AND normalize_doi(p.doi) = ANY(%s::text[])""",
                          [part]))
        for (d,) in _rows(conn, "SELECT normalize_doi(old_doi) FROM paper_redirects WHERE old_doi IS NOT NULL "
                                "AND normalize_doi(old_doi) = ANY(%s::text[])", [part]):
            have.setdefault(d, True)
    return have


def same_titles(conn, titles: list[str]) -> dict[str, list[tuple]]:
    """title -> [(source, doi)] of the corpus rows with the same normalized title."""
    out = defaultdict(list)
    for i in range(0, len(titles), 1000):
        for t, source, doi in _rows(conn, """
                WITH k AS MATERIALIZED (SELECT t, md5(paper_title_norm(t)) AS h FROM unnest(%s::text[]) t)
                SELECT k.t, p.source, p.doi FROM paper_search s
                  JOIN k ON k.h = md5(s.title_norm) JOIN papers p ON p.id = s.paper_id
                 WHERE s.searchable AND md5(s.title_norm) = ANY(ARRAY(SELECT h FROM k))""", [titles[i:i + 1000]]):
            out[t].append((source, doi))
    return out


# ── the reason ───────────────────────────────────────────────────────────────

def reason(row: dict, work: dict | None, joined: set[str], today: date) -> str:
    made = date.fromisoformat(row["created"])
    if len(row["title"]) < MIN_TITLE:
        return "short_title"
    if (today - made).days <= RECENT_DAYS:
        return "recent"
    if work is None:
        return "not_in_openalex"
    if work["id"] in joined:
        return "joined_to_other_row"
    source = (((work.get("primary_location") or {}).get("source") or {}).get("id") or "").rsplit("/", 1)[-1]
    if row["sources"] and source not in row["sources"]:
        return "openalex_other_source"
    if normalize_openalex(work) is None:
        return "dropped_by_rules"
    if date.fromisoformat(min(work["publication_date"], row["crossref_date"])) < made - timedelta(days=WINDOW_DAYS):
        return "date_outside_window"
    if date.fromisoformat(work["created_date"][:10]) > made + timedelta(days=WINDOW_DAYS):
        return "openalex_late"
    return "unexplained"


# ── the journal audit ────────────────────────────────────────────────────────

def audit_journals(args, conn, out: Path) -> None:
    journals = config_journals()
    if args.discipline:
        journals = [j for j in journals if args.discipline in j["disciplines"]]
    if args.journal:
        journals = [j for j in journals if args.journal.lower() in j["name"].lower()]
    if not journals:
        sys.exit("no configured journal matches")
    attach_issns(journals)
    found = read_crossref(journals, args.start, args.end, args.workers)
    print(f"{len(journals)} journals, {len(found):,} Crossref records {args.start}..{args.end}", flush=True)
    have = corpus_dois(conn, list(found))

    stats = {j["name"]: Counter() for j in journals}
    missing = []
    for doi, f in found.items():
        j, item = f["journal"], f["item"]
        s = stats[j["name"]]
        title = title_of(item)
        if doi in have:
            s["papers"] += 1
            s["present"] += 1
            s["hidden"] += not have[doi]
            continue
        if not is_article(item, j["name"]):
            s["not_articles"] += 1
            continue
        missing.append({"doi": doi, "journal": j["name"], "disciplines": j["disciplines"], "sources": j["sources"],
                        "created": created(item), "crossref_date": published(item),
                        "feed_date": feed_date(item), "title": title})
    print(f"{len(missing):,} DOIs are not in the corpus; reading titles and OpenAlex for them", flush=True)
    titles = same_titles(conn, sorted({m["title"] for m in missing}))
    absent = []
    for m in missing:
        s, twins = stats[m["journal"]], titles.get(m["title"], [])
        s["papers"] += 1
        if any((src or "").lower() == m["journal"].lower() for src, _ in twins):
            s["present"] += 1
            s["other_doi"] += 1
            continue
        m["other_version"] = "; ".join(sorted({src or "?" for src, _ in twins}))
        absent.append(m)
    works = openalex_records([m["doi"] for m in absent], args.workers, OPENALEX_FIELDS)
    ids = [w["id"] for w in works.values()]
    joined = {r[0] for r in _rows(conn, "SELECT openalex_id FROM papers WHERE openalex_id = ANY(%s) UNION "
                                        "SELECT old_openalex_id FROM paper_redirects WHERE old_openalex_id = ANY(%s)", [ids, ids])}
    today = datetime.now(timezone.utc).date()
    for m in absent:
        w = works.get(m["doi"])
        m["reason"] = reason(m, w, joined, today)
        m["openalex_date"] = w["publication_date"] if w else ""
        stats[m["journal"]]["missing"] += 1
        stats[m["journal"]][m["reason"]] += 1
    write_reports(args, out, journals, stats, absent)


REASONS = ["date_outside_window", "not_in_openalex", "openalex_other_source", "openalex_late", "short_title",
           "joined_to_other_row", "dropped_by_rules", "recent", "unexplained"]


def _csv(path: Path, header: list[str], rows) -> None:
    with path.open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)


def write_reports(args, out: Path, journals, stats, absent) -> None:
    out.mkdir(parents=True, exist_ok=True)
    absent.sort(key=lambda m: (m["journal"], m["created"], m["doi"]))
    _csv(out / "missing.csv", ["doi", "journal", "disciplines", "created", "crossref_date", "openalex_date", "feed_date", "reason",
                                   "other_version", "title"],
         [[m["doi"], m["journal"], "+".join(m["disciplines"]), m["created"], m["crossref_date"], m["openalex_date"], m["feed_date"], m["reason"],
           m["other_version"], m["title"]] for m in absent])
    order = sorted(journals, key=lambda j: (-stats[j["name"]]["missing"], j["name"]))
    cols = ["papers", "present", "missing", "hidden", "other_doi", "not_articles"] + REASONS
    _csv(out / "journals.csv", ["journal", "disciplines", "issns"] + cols,
         [[j["name"], "+".join(j["disciplines"]) or "(outside the six fields)", " ".join(j["issns"])]
          + [stats[j["name"]][c] for c in cols] for j in order])

    def total(names, col):
        return sum(stats[n][col] for n in names)

    def line(label, names):
        p, m = total(names, "papers"), total(names, "missing")
        return f"| {label} | {len(names)} | {p:,} | {m:,} | {100 * m / p if p else 0:.1f}% |"
    inside = [j["name"] for j in journals if j["disciplines"]]
    outside = [j["name"] for j in journals if not j["disciplines"]]
    text = [f"# Coverage of the crawled journals, {args.start} to {args.end}", "",
            "Papers Crossref registered in the period, compared with the corpus by DOI and by title.", "",
            "| Field | Journals | Papers | Missing | Share |", "|---|---|---|---|---|"]
    for slug in JOURNALS_BY_DISCIPLINE:
        names = [j["name"] for j in journals if j["disciplines"][:1] == [slug]]
        if names:
            text.append(line(slug, names))
    text += [line("**all six fields**", inside)] + ([line("outside the six fields", outside)] if outside else [])
    text += ["", "| Reason (six fields) | Papers |", "|---|---|"]
    text += [f"| {r} | {total(inside, r):,} |" for r in REASONS if total(inside, r)]
    text += ["", "| Journal (30 largest gaps) | Papers | Missing | Main reason |", "|---|---|---|---|"]
    for j in [j for j in order if j["disciplines"] and stats[j["name"]]["missing"]][:30]:
        s = stats[j["name"]]
        text.append(f"| {j['name']} | {s['papers']} | {s['missing']} | {max(REASONS, key=lambda r: s[r])} |")
    empty = [j["name"] for j in journals if j["disciplines"] and not stats[j["name"]]["papers"]]
    text += ["", f"Journals with no Crossref paper in the period, so not checked ({len(empty)}): " + ("; ".join(empty) or "none"), ""]
    (out / "summary.md").write_text("\n".join(text), encoding="utf-8", newline="")
    print("\n".join(text))
    print(f"reports: {out}")


# ── the arXiv audit ──────────────────────────────────────────────────────────

def audit_arxiv(args, conn, out: Path) -> None:
    """Papers of the crawled arXiv categories by submission day, against papers.arxiv_id without its version."""
    from ingest import ARXIV_CATEGORIES_TO_FETCH
    cats = " OR ".join(f"cat:{c}.*" for c in ARXIV_CATEGORIES_TO_FETCH)
    rows, day = [], date.fromisoformat(args.start)
    while day <= date.fromisoformat(args.end):     # a week per query keeps each under arXiv's paging trouble
        last = min(day + timedelta(days=6), date.fromisoformat(args.end))
        query = f"({cats}) AND submittedDate:[{day:%Y%m%d}0000 TO {last:%Y%m%d}2359]"
        at = 0
        while True:
            xml = get_json("https://export.arxiv.org/api/query",
                       {"search_query": query, "start": at, "max_results": 500, "sortBy": "submittedDate"}, gap=3.1)
            count = int(re.search(r"<opensearch:totalResults[^>]*>(\d+)", xml).group(1))
            got = re.findall(r"<entry>.*?</entry>", xml, re.S)
            for e in got:
                rows.append((re.search(r"<id>[^<]*/abs/([^<]+?)(?:v\d+)?</id>", e).group(1), re.search(r"<published>([\d-]{10})", e).group(1),
                             re.sub(r"\s+", " ", re.search(r"<title>(.*?)</title>", e, re.S).group(1)).strip()))
            at += len(got)
            if at >= count:
                break
            if not got:
                raise RuntimeError(f"arXiv returned an empty page at {at} of {count} for {day}..{last}")
        day = last + timedelta(days=1)
    ids = sorted({r[0] for r in rows})
    have = {r[0] for r in _rows(conn, r"SELECT regexp_replace(arxiv_id, 'v[0-9]+$', '') FROM papers WHERE arxiv_id IS NOT NULL "
                                      r"AND regexp_replace(arxiv_id, 'v[0-9]+$', '') = ANY(%s::text[])", [ids])}
    have |= {r[0] for r in _rows(conn, r"SELECT regexp_replace(old_arxiv_id, 'v[0-9]+$', '') FROM paper_redirects "
                                       r"WHERE old_arxiv_id IS NOT NULL")}
    out.mkdir(parents=True, exist_ok=True)
    seen = {r[0]: r for r in rows}
    gone = [r for i, r in seen.items() if i not in have]
    _csv(out / "arxiv_missing.csv", ["arxiv_id", "submitted", "title"], sorted(gone, key=lambda r: r[1]))
    month = defaultdict(lambda: [0, 0])
    for i, r in seen.items():
        month[r[1][:7]][0] += 1
        month[r[1][:7]][1] += i not in have
    print("| Month | arXiv papers | Missing |\n|---|---|---|")
    for m, (n, x) in sorted(month.items()):
        print(f"| {m} | {n} | {x} |")
    print(f"arXiv {args.start}..{args.end}: {len(seen):,} papers, {len(gone):,} missing; {out / 'arxiv_missing.csv'}")


def main() -> None:
    load_dotenv(HERE.parent / ".env.local")
    today = datetime.now(timezone.utc).date()
    ap = argparse.ArgumentParser(description="Which papers of the crawled journals are not in the corpus, and why (read-only)")
    ap.add_argument("--from", dest="start", default=(today - timedelta(days=60)).isoformat())
    ap.add_argument("--to", dest="end", default=today.isoformat())
    ap.add_argument("--journal")
    ap.add_argument("--discipline", choices=list(JOURNALS_BY_DISCIPLINE))
    ap.add_argument("--arxiv", action="store_true")
    ap.add_argument("--refresh-issns", action="store_true")
    ap.add_argument("--workers", type=int, default=3, help="at most 3: Crossref refuses more")
    ap.add_argument("--out", type=Path)
    args = ap.parse_args()
    if args.refresh_issns:
        return refresh_issns()
    out = args.out or HERE.parent / "coverage_reports" / f"{args.start}_{args.end}"
    conn = get_client()
    conn.set_session(readonly=True, autocommit=True)
    try:
        (audit_arxiv if args.arxiv else audit_journals)(args, conn, out)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
