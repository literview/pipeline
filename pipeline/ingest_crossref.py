#!/usr/bin/env python3
"""
Ingest from Crossref the papers the OpenAlex step did not bring.

Reads what Crossref registered for every configured journal in the last --days days, by the day the DOI was registered
(crossref_read.py says why not by publication date), and inserts the papers the corpus lacks. Until 2026-12-29 this step
read 73 journals by publication date, and Econometrica, dated 1 January by OpenAlex, had brought nothing since February.

A paper whose Crossref record has no abstract waits WAIT_DAYS for the OpenAlex step: an insert without an abstract is
tagged from its title only and never tagged again. After the wait it is inserted from OpenAlex's record when there is
one, else from Crossref's. A journal outside the six fields has no OpenAlex step, so it does not wait.

Usage:
    python ingest_crossref.py [--days 30] [--discipline SLUG] [--dry-run]
"""
import argparse
import sys
from collections import Counter
from datetime import date, datetime, timedelta, timezone

from crossref_read import (CROSSREF_SELECT, NBER_SOURCE, attach_issns, config_journals, created, feed_date, is_article,
                           openalex_records, published, read_crossref, repair_date, title_of)
from db import execute, get_client, get_disciplines_map, link_paper_to_discipline, upsert_paper
from ingest_journals import link_slugs_for
from ingest_work import normalize_crossref, normalize_openalex
from journals_config import JOURNALS_BY_DISCIPLINE

WAIT_DAYS = 2        # OpenAlex usually has a new DOI the next day
CAP = 60             # papers one run inserts per journal; the next run takes the rest
OLD_DAYS = 366       # a DOI registered now for an article this much older is a deposit of old volumes, not news
SELECT = CROSSREF_SELECT + ",abstract,link,volume,issue,page"


def known_dois(conn, dois: list[str]) -> set[str]:
    """Those of `dois` that a paper, or a merged-away paper, holds."""
    rows = execute(conn, """SELECT normalize_doi(doi) AS d FROM papers WHERE doi IS NOT NULL AND normalize_doi(doi) = ANY(%(d)s)
                            UNION SELECT normalize_doi(old_doi) FROM paper_redirects
                             WHERE old_doi IS NOT NULL AND normalize_doi(old_doi) = ANY(%(d)s)""", {"d": dois})
    return {r["d"] for r in rows}


def choose(found: dict[str, dict], known: set[str], today: date) -> tuple[list[str], Counter]:
    """The DOIs to insert now, oldest registration first, and the count of every other outcome."""
    take, why, per_journal = [], Counter(), Counter()
    for doi, f in sorted(found.items(), key=lambda x: (created(x[1]["item"]), x[0])):
        item, journal = f["item"], f["journal"]
        made = date.fromisoformat(created(item))
        if doi in known:
            why["already there"] += 1
        elif not is_article(item, journal["name"]):
            why["not an article"] += 1
        elif (made - date.fromisoformat(published(item))).days > OLD_DAYS:
            why["old volume"] += 1
        elif journal["sources"] and not item.get("abstract") and made > today - timedelta(days=WAIT_DAYS):
            why["waiting for OpenAlex"] += 1
        elif per_journal[journal["name"]] >= CAP:
            why["over the cap"] += 1
        else:
            per_journal[journal["name"]] += 1
            take.append(doi)
    for name, n in per_journal.items():
        if n >= CAP:
            print(f"::warning::{name}: {CAP} missing papers in one run, the cap; the next run continues")
    return take, why


def build(item: dict, work: dict | None, journal: str) -> dict | None:
    """The row to store: OpenAlex's record when there is one, with Crossref's abstract where OpenAlex has none."""
    from_crossref = normalize_crossref(item, journal, min_title=1)
    paper = (normalize_openalex(work, min_title=1) if work else None) or from_crossref
    if paper is None:
        return None
    paper.pop("source_openalex_id", None)
    paper["source"] = journal        # the config name, as the OpenAlex step stores it
    repair_date(paper, feed_date(item))
    if not paper.get("abstract") and from_crossref:
        paper["abstract"] = from_crossref["abstract"]
    return paper


def get_disciplines_for_journal(journal_name: str) -> list[str]:
    """The disciplines a journal's papers link to: the slugs whose lists hold this name (case-insensitive), in config
    order, through link_slugs_for (ingest-multi-discipline-link: a journal on both the Politics and the Policy lists
    gives both; any other journal its first listed discipline, as before)."""
    journal_lower = journal_name.lower()
    listed = [discipline for discipline, journals in JOURNALS_BY_DISCIPLINE.items()
              if any(name.lower() == journal_lower for name in journals.values())]
    return link_slugs_for(listed)


def main() -> int:
    parser = argparse.ArgumentParser(description="Ingest from Crossref the papers OpenAlex did not bring")
    parser.add_argument("--days", type=int, default=30, help="DOI registration days to look back")
    parser.add_argument("--discipline", choices=list(JOURNALS_BY_DISCIPLINE))
    parser.add_argument("--dry-run", action="store_true", help="Don't write to the database")
    args = parser.parse_args()

    today = datetime.now(timezone.utc).date()
    # NBER is left to the OpenAlex step, which reads it month by month
    journals = [j for j in config_journals() if NBER_SOURCE not in j["sources"]
                and (not args.discipline or args.discipline in j["disciplines"])]
    attach_issns(journals)
    found = read_crossref(journals, (today - timedelta(days=args.days)).isoformat(), today.isoformat(),
                          select=SELECT, cache=False)
    conn = get_client()
    try:
        take, stats = choose(found, known_dois(conn, list(found)), today)
        try:
            works = openalex_records(take)
        except RuntimeError as e:
            works = {}
            print(f"OpenAlex lookup failed, inserting from Crossref: {e}")
        slugs = get_disciplines_map(conn)
        for doi in take:
            item, name = found[doi]["item"], found[doi]["journal"]["name"]
            if args.dry_run:
                stats["would insert"] += 1
                print(f"  [DRY RUN] {created(item)} {name[:34]:34} {title_of(item)[:70]}")
                continue
            try:
                paper_id, inserted = upsert_paper(conn, build(item, works.get(doi), name))
                stats["inserted" if inserted else "matched another row"] += 1
                for slug in get_disciplines_for_journal(name):
                    if paper_id and slug in slugs:
                        link_paper_to_discipline(conn, paper_id, slugs[slug], source="crossref")
            except Exception as e:
                stats["errors"] += 1
                print(f"  Error inserting {doi}: {e}")
    finally:
        conn.close()
    print(f"[Crossref] {len(journals)} journals, {len(found):,} records registered in {args.days} days: "
          + ", ".join(f"{k} {v:,}" for k, v in stats.items()))
    return 1 if stats["errors"] else 0


if __name__ == "__main__":
    sys.exit(main())
