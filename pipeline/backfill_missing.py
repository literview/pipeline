"""backfill_missing.py: bring in the papers audit_coverage.py found missing.

    python backfill_missing.py ../coverage_reports/<period>/missing.csv            # dry run: counts and examples
    python backfill_missing.py ../coverage_reports/<period>/missing.csv --apply

Takes the rows of the six fields' journals (a journal outside JOURNALS_BY_DISCIPLINE is skipped, and so is reason
`recent`, which the crawl may still bring). The record is OpenAlex's when it has the DOI, else Crossref's, through the
crawl's own normalization. A new row gets origin 'backfill' and use_date = the report's feed_date (the day the DOI was registered), so it sits
in the lists where the crawl would have put it and never appears as today's paper. A row that exists by the time this
runs is left as it is, so it is safe to run twice. inserted.csv, beside the report, lists every inserted id: deleting
those ids undoes a run.
"""
import argparse
import csv
import threading
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from dotenv import load_dotenv

from crossref_read import get_json, mail, openalex_records, repair_date
from db import execute, execute_write, get_client, get_disciplines_map, link_paper_to_discipline, upsert_paper
from ingest_work import normalize_crossref, normalize_openalex, source_disciplines


def crossref_records(dois: list[str]) -> dict[str, dict]:
    out = {}
    for i in range(0, len(dois), 40):
        params = {"filter": ",".join(f"doi:{d}" for d in dois[i:i + 40]), "rows": 100}
        if mail():
            params["mailto"] = mail()
        for item in get_json("https://api.crossref.org/works", params)["message"]["items"]:
            out[item["DOI"].lower()] = item
    return out


def build(row: dict, works: dict, items: dict) -> dict | None:
    doi, paper = row["doi"], None
    if doi in works:
        paper = normalize_openalex(works[doi], min_title=1)
    if paper is None and doi in items:
        paper = normalize_crossref(items[doi], row["journal"], min_title=1)
    if paper:
        paper.pop("source_openalex_id", None)
        paper["source"] = row["journal"]        # the config name, as the crawl stores it
        paper["origin"] = "backfill"
        repair_date(paper, row["feed_date"])
    return paper


def stored_keys(conn, papers: list[dict]) -> tuple[set, set]:
    """The OpenAlex ids and the DOIs among `papers` that a corpus row or a merged-away row holds."""
    oa = [p["openalex_id"] for p in papers if p.get("openalex_id")]
    dois = [p["doi"] for p in papers]
    ids = execute(conn, "SELECT openalex_id AS k FROM papers WHERE openalex_id = ANY(%(a)s) UNION "
                        "SELECT old_openalex_id FROM paper_redirects WHERE old_openalex_id = ANY(%(a)s)", {"a": oa})
    ds = execute(conn, """WITH d AS MATERIALIZED (SELECT x, normalize_doi(x) AS n FROM unnest(%s::text[]) x),
                               h AS (SELECT normalize_doi(doi) AS n FROM papers
                                      WHERE doi IS NOT NULL AND normalize_doi(doi) = ANY(ARRAY(SELECT n FROM d))
                                     UNION SELECT normalize_doi(old_doi) FROM paper_redirects WHERE old_doi IS NOT NULL)
                          SELECT d.x AS k FROM d JOIN h USING (n)""", [dois])
    return {r["k"] for r in ids}, {r["k"] for r in ds}


def main() -> None:
    load_dotenv(Path(__file__).resolve().parent.parent / ".env.local")
    ap = argparse.ArgumentParser(description="Insert the papers audit_coverage.py found missing (dry run without --apply)")
    ap.add_argument("report", type=Path)
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--writers", type=int, default=4, help="database connections that insert at once")
    args = ap.parse_args()
    with args.report.open(encoding="utf-8-sig", newline="") as f:
        rows = [r for r in csv.DictReader(f) if r["disciplines"] and r["reason"] != "recent"]
    works = openalex_records([r["doi"] for r in rows if r["openalex_date"]])
    items = crossref_records([r["doi"] for r in rows if r["doi"] not in works])
    conn = get_client()
    slugs = get_disciplines_map(conn)
    done: Counter = Counter()
    built = [(r, build(r, works, items)) for r in rows]
    done["no usable record"] = sum(p is None for _, p in built)
    built = [(r, p) for r, p in built if p]
    ids, dois = stored_keys(conn, [p for _, p in built])
    conn.close()
    new = [(r, p) for r, p in built if p.get("openalex_id") not in ids and p["doi"] not in dois]
    done["already there"] = len(built) - len(new)
    print(f"{len(rows):,} rows, {len(new):,} to insert, {sum(bool(p.get('abstract')) for _, p in new):,} with an abstract; "
          + ", ".join(f"{k} {v:,}" for k, v in done.items()), flush=True)
    if not args.apply:
        for r, p in new[:: max(1, len(new) // 12)]:
            print(f"  {r['feed_date']}  {r['journal'][:32]:32}  {p['title'][:70]}")
        return

    log = (args.report.parent / "inserted.csv").open("a", encoding="utf-8", newline="")
    lock = threading.Lock()

    def write(part: list) -> None:
        own = get_client()
        for r, paper in part:
            try:
                paper_id, inserted = upsert_paper(own, paper)
                if inserted:
                    execute_write(own, "UPDATE papers SET use_date = %s WHERE id = %s", [r["feed_date"], paper_id])
                    for slug in source_disciplines({"source": r["journal"]})[0]:
                        link_paper_to_discipline(own, paper_id, slugs[slug], source="journal")
                outcome = "inserted" if inserted else "matched another row"
            except Exception as e:
                own.close()             # a dropped connection cannot roll back; a new one starts clean either way
                own = get_client()
                paper_id, outcome = None, "errors"
                print(f"  {r['doi']}: {type(e).__name__}: {e}", flush=True)
            with lock:
                done[outcome] += 1
                if outcome == "inserted":
                    csv.writer(log).writerow([paper_id, r["doi"], r["journal"], r["feed_date"]])
                    log.flush()
                if sum(done[k] for k in ("inserted", "matched another row", "errors")) % 250 == 0:
                    print(dict(done), flush=True)
        own.close()
    with ThreadPoolExecutor(args.writers) as ex:
        list(ex.map(write, [new[i::args.writers] for i in range(args.writers)]))
    log.close()
    print("applied: " + ", ".join(f"{k} {v:,}" for k, v in done.items()))


if __name__ == "__main__":
    main()
