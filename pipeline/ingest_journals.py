"""
Journal-based paper ingestion for LiterView.

Fetches papers from ALL journals in journals_config.py, batched by discipline.
Each discipline's journals are queried together using OpenAlex OR filter.
A source in SOURCE_WORK_FILTERS or MONTH_DATED_SOURCES (NBER) is read on its own, with its filter; a rolling run
reads a month-dated source one month at a time for the previous and the current month (ledger task nber-ingest-web).
"""
import os
import sys
import time
import httpx
from datetime import date, datetime, timedelta
from pathlib import Path
from dotenv import load_dotenv
from tenacity import retry, stop_after_attempt, wait_exponential

from db import get_client, upsert_paper, link_paper_to_discipline, get_disciplines_map
from db import _match_existing as db_match
from journals_config import JOURNALS_BY_DISCIPLINE, MONTH_DATED_SOURCES, SOURCE_WORK_FILTERS
# The per-work half of this file now lives in ingest_work.py, so the capture drain ingests
# under the same normalization (ledger task capture-drain-ingest, design item 2). Re-exported
# under their old names: every existing caller and test keeps working.
from ingest_work import is_valid_paper, normalize_openalex, reconstruct_abstract  # noqa: F401
# The link rule moved to ingest_work.py (ledger task ingest-work-fixes) so the capture drain and
# promote_captured.py apply it too; re-exported here for ingest_crossref.py, the backfill and tests.
from ingest_work import MULTI_LINK_SLUGS, link_slugs_for  # noqa: F401

PIPELINE_DIR = Path(__file__).resolve().parent
load_dotenv(dotenv_path=PIPELINE_DIR.parent / ".env.local")
load_dotenv()  # fallback for .env

OPENALEX_EMAIL = os.environ.get("OPENALEX_EMAIL", "")

# OpenAlex refuses cursor paging past page 1 without an API key (401 "API key required for cursor paging", measured
# 2026-11-22 and 2026-11-26), while `page=` paging works without one up to the first 10,000 results of a query
# (ledger task pipeline-diag-1126).
PAGE_PAGING_CAP = 10_000


def _api_key() -> str | None:
    """OPENALEX_API_KEY, read at call time; an empty value (an Actions secret that is not set) counts as no key."""
    return os.environ.get("OPENALEX_API_KEY") or None


class PagingCapError(Exception):
    """Keyless `page=` paging reached OpenAlex's 10,000-result limit before the query's last result."""


def trigger_revalidation(saved: int) -> None:
    """Bust the ISR cache for feed pages that depend on newly-ingested papers.

    POSTs to the site's /api/revalidate (Bearer CRON_SECRET). Vercel Deployment
    Protection is bypassed via x-vercel-protection-bypass when configured.
    Retries a non-2xx / network failure up to 3 times with a short backoff and
    then RAISES: a silently swallowed failure leaves every author and feed page
    stale until its TTL, with nothing in the cron result to show it. Missing
    config is still a logged skip (a local run has no deployed site to bust).
    """
    base_url = os.environ.get("SITE_URL") or os.environ.get("NEXT_PUBLIC_SITE_URL")
    cron_secret = os.environ.get("CRON_SECRET")
    bypass = os.environ.get("VERCEL_PROTECTION_BYPASS")

    if not base_url or not cron_secret:
        print("[Revalidate] Skipped: SITE_URL or CRON_SECRET not set")
        return

    url = base_url.rstrip("/") + "/api/revalidate"
    headers = {"Authorization": f"Bearer {cron_secret}"}
    if bypass:
        headers["x-vercel-protection-bypass"] = bypass

    attempts = 3
    for attempt in range(1, attempts + 1):
        try:
            resp = httpx.post(url, headers=headers, timeout=30)
            if 200 <= resp.status_code < 300:
                print(f"[Revalidate] OK ({saved} new papers), attempt {attempt}/{attempts}: "
                      f"{resp.json().get('revalidated')}")
                return
            print(f"[Revalidate] Attempt {attempt}/{attempts} failed "
                  f"({resp.status_code}): {resp.text[:200]}")
        except Exception as e:
            print(f"[Revalidate] Attempt {attempt}/{attempts} error: {e}")
        if attempt < attempts:
            time.sleep(2 * attempt)

    raise RuntimeError(f"[Revalidate] Giving up after {attempts} attempts: {url}")


def _describe(e: BaseException) -> str:
    """A failure for the log without the request URL: the URL carries the mailto address percent-encoded, which the
    Actions log of the public crawler repo would not mask."""
    if isinstance(e, httpx.HTTPStatusError):
        return f"HTTP {e.response.status_code}"
    return f"{type(e).__name__}: {e}"


class PartialFetchError(Exception):
    """A page fetch still failed after its retries. `papers` holds the normalized papers of the pages read before it
    (possibly none), `page` the 1-based number of the failed page, `cause` its last exception. main() keeps the papers
    and counts the failure (ledger task openalex-loud-failure)."""

    def __init__(self, papers: list[dict], page: int, cause: BaseException):
        super().__init__(f"page {page} failed after {len(papers)} papers: {_describe(cause)}")
        self.papers = papers
        self.page = page
        self.cause = cause


@retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1, min=2, max=10), reraise=True)
def _get_page(url: str, params: dict) -> dict:
    """One OpenAlex page, three attempts. The retry sits here rather than on the whole fetch so that a retry repeats
    only the failing page and a final failure keeps the pages already read."""
    response = httpx.get(url, params=params, timeout=30)
    response.raise_for_status()
    return response.json()


def fetch_papers_by_sources(
    source_ids: list[str],
    from_date: str,
    to_date: str | None = None,
    per_page: int = 200,
    max_papers: int = 100000,
    extra_filter: str | None = None,
    verify_count: bool = False,
) -> list[dict]:
    """
    Fetch papers from multiple sources via OpenAlex within [from_date, to_date].
    Uses OR filter to batch all source IDs for a discipline into one query.
    `extra_filter` is appended to the OpenAlex filter (SOURCE_WORK_FILTERS). With `verify_count` the distinct raw work
    ids read, counted before normalize_openalex drops any work, must equal the query's `meta.count`, else
    PartialFetchError: works of a month-dated source all share one publication date, so a page boundary falls inside
    a tie of the sort.
    With OPENALEX_API_KEY set, the key goes on every request and the pages are read by cursor. Without it, the pages
    are read by `page=`, which OpenAlex serves only up to the first PAGE_PAGING_CAP results: a query with more raises
    PartialFetchError (cause PagingCapError) after reading them, never a silent stop.
    Raises PartialFetchError, carrying the papers already read, when a page still fails after its retries.
    """
    papers = []
    source_filter = "|".join(source_ids)

    filter_parts = [
        f"from_publication_date:{from_date}",
        f"primary_location.source.id:{source_filter}",
    ]
    if to_date:
        filter_parts.insert(1, f"to_publication_date:{to_date}")
    if extra_filter:
        filter_parts.append(extra_filter)

    url = "https://api.openalex.org/works"
    params = {
        "filter": ",".join(filter_parts),
        "sort": "publication_date:desc",
        "per-page": per_page,
    }
    if OPENALEX_EMAIL:
        params["mailto"] = OPENALEX_EMAIL
    key = _api_key()
    if key:
        params["api_key"] = key

    cursor = "*"
    page = 0
    raw_ids: set[str] = set()
    expected: int | None = None
    while len(papers) < max_papers:
        page += 1
        if key:
            params["cursor"] = cursor
        else:
            if page * per_page > PAGE_PAGING_CAP:
                raise PartialFetchError(papers, page, PagingCapError(
                    f"keyless page paging stops at the first {PAGE_PAGING_CAP:,} results; this query has more. "
                    f"Set OPENALEX_API_KEY to read by cursor"))
            params["page"] = page
        try:
            data = _get_page(url, params)
        except Exception as e:
            raise PartialFetchError(papers, page, e) from e

        meta = data.get("meta", {})
        if isinstance(meta.get("count"), int):
            expected = meta["count"]
        results = data.get("results", [])
        if not results:
            break

        for work in results:
            if work.get("id"):
                raw_ids.add(work["id"])
            paper = normalize_openalex(work)
            if paper:
                papers.append(paper)

        if key:
            cursor = meta.get("next_cursor")
            if not cursor:
                break
        else:
            count = meta.get("count")
            if isinstance(count, int) and page * per_page >= count:
                break
        time.sleep(0.1)

    if verify_count and expected is not None and len(raw_ids) != expected:
        raise PartialFetchError(papers, page, RuntimeError(
            f"read {len(raw_ids)} distinct works, meta.count {expected}"))
    return papers


def month_windows(today: date) -> list[tuple[str, str]]:
    """(first day, last day) of the previous month and of the current month, oldest first: a rolling run's windows for
    a month-dated source (on 2027-01-05: 2026-12-01..2026-12-31, 2027-01-01..2027-01-31)."""
    cur = today.replace(day=1)
    prev = (cur - timedelta(days=1)).replace(day=1)
    nxt = (cur + timedelta(days=32)).replace(day=1)
    return [(prev.isoformat(), (cur - timedelta(days=1)).isoformat()),
            (cur.isoformat(), (nxt - timedelta(days=1)).isoformat())]


def save_papers(client, papers: list[dict], historical: bool) -> tuple[int, int]:
    """Upsert each paper and link it to each of its disciplines; returns (saved, linked), `linked` counting links.

    A paper carries `_discipline_ids` (main(), ingest-multi-discipline-link) or the older single `_discipline_id`
    (`_discipline_slug` beside it); all three keys are popped before the upsert, because upsert_paper writes every key it
    is given and an underscore key would fail the write inside this function's swallowed except.

    A paper that a --from/--to/--year run inserts is a deliberate past collection, origin
    'backfill' (owner decision O4, DECISIONS 2026-09-17), which papers_set_use_date() dates by
    publication on INSERT. `origin` goes into the paper only when no row matches, as the capture
    drain does: on a match upsert_paper updates every key it is given, so a matched row keeps its
    own. Before this, the 2026-04-16 period load went in as 'pipeline' and dated 125,860 papers of
    2020-2025 to that day (docs/ledger/use-date-april.md).
    """
    saved = 0
    linked = 0
    for paper in papers:
        try:
            ids = paper.pop("_discipline_ids", None)
            one = paper.pop("_discipline_id", None)
            paper.pop("_discipline_slug", None)
            ids = ids or [one]

            if historical and db_match(client, paper) is None:
                paper["origin"] = "backfill"
            paper_id, _inserted = upsert_paper(client, paper)
            if paper_id:
                saved += 1
                for discipline_id in ids:
                    link_paper_to_discipline(client, paper_id, discipline_id, source="journal")
                    linked += 1

        except Exception as e:
            print(f"[Ingest] Error saving paper: {e}")
    return saved, linked


def main(
    from_date: str | None = None,
    to_date: str | None = None,
    days: int = 7,
    per_page: int = 200,
    dry_run: bool = False,
):
    """Run the journal-based ingestion pipeline.

    Either pass (from_date, to_date) for historical backfill, or leave them None
    to use the rolling --days window (default cron behavior).

    Returns the number of disciplines whose fetch failed (0 when none did); the script exits 1 when it is not 0.
    """
    historical = from_date is not None
    if from_date is None:
        from_date = (datetime.now() - timedelta(days=days)).strftime("%Y-%m-%d")
        window_desc = f"last {days} days (from {from_date})"
    else:
        window_desc = f"{from_date} to {to_date or 'now'}"

    print(f"[Ingest] Starting journal-based ingestion at {datetime.now().isoformat()}")
    print(f"[Ingest] Window: {window_desc}  dry_run={dry_run}")

    # Count total journals
    total_journals = sum(len(journals) for journals in JOURNALS_BY_DISCIPLINE.values())
    print(f"[Ingest] {len(JOURNALS_BY_DISCIPLINE)} disciplines, {total_journals} journals")

    client = get_client()
    disciplines_map = get_disciplines_map(client)
    print(f"[Ingest] Loaded {len(disciplines_map)} disciplines from DB")

    # Build reverse maps: OpenAlex source URL -> config journal name, and -> the disciplines its papers link to
    # (link_slugs_for over the source's listed slugs in config order, only slugs present in the database)
    source_id_to_name = {}
    listed_slugs: dict[str, list[str]] = {}
    for disc, journals in JOURNALS_BY_DISCIPLINE.items():
        for src_id, name in journals.items():
            url = f"https://openalex.org/{src_id}"
            source_id_to_name[url] = name
            if disc in disciplines_map:
                listed_slugs.setdefault(url, []).append(disc)
    source_id_to_slugs = {url: link_slugs_for(slugs) for url, slugs in listed_slugs.items()}
    absent = 0

    all_papers = []
    seen_ids = set()
    failed: list[str] = []

    def collect(papers: list[dict], discipline_id) -> int:
        """Adds the papers not seen yet to all_papers with the config name as source and their disciplines; returns
        how many it added."""
        nonlocal absent
        new_count = 0
        for paper in papers:
            openalex_id = paper.get("openalex_id")
            if openalex_id and openalex_id not in seen_ids:
                seen_ids.add(openalex_id)
                # Normalize source name to match config
                src_oa_id = paper.pop("source_openalex_id", None)
                if src_oa_id and src_oa_id in source_id_to_name:
                    paper["source"] = source_id_to_name[src_oa_id]
                # the source's disciplines (a paper of a journal on both the Politics and the Policy lists links to
                # both, whichever discipline's query returned it first); a source absent from the map links to the
                # discipline that fetched it
                slugs = source_id_to_slugs.get(src_oa_id) if src_oa_id else None
                if slugs:
                    paper["_discipline_ids"] = [disciplines_map[s] for s in slugs]
                else:
                    paper["_discipline_ids"] = [discipline_id]
                    absent += 1
                all_papers.append(paper)
                new_count += 1
        return new_count

    # A source with its own filter or month-first dates is read on its own after the batches (nber-ingest-web).
    separate = set(SOURCE_WORK_FILTERS) | set(MONTH_DATED_SOURCES)
    separate_reads: list[tuple[str, str, object]] = []   # (discipline slug, source id, discipline id)

    for disc_idx, (discipline_slug, journals) in enumerate(JOURNALS_BY_DISCIPLINE.items(), 1):
        discipline_id = disciplines_map.get(discipline_slug)
        if not discipline_id:
            print(f"[{disc_idx}/{len(JOURNALS_BY_DISCIPLINE)}] {discipline_slug}: not in DB, skipping")
            continue

        separate_reads += [(discipline_slug, s, discipline_id) for s in journals if s in separate]
        source_ids = [s for s in journals.keys() if s not in separate]
        if not source_ids:
            continue

        try:
            try:
                papers = fetch_papers_by_sources(source_ids, from_date=from_date, to_date=to_date, per_page=per_page)
            except PartialFetchError as e:
                failed.append(discipline_slug)
                papers = e.papers
                print(f"[{disc_idx}/{len(JOURNALS_BY_DISCIPLINE)}] {discipline_slug}: Error - {e}; "
                      f"keeping {len(papers)} papers already read")
            new_count = collect(papers, discipline_id)

            print(f"[{disc_idx}/{len(JOURNALS_BY_DISCIPLINE)}] {discipline_slug} ({len(source_ids)} journals): {new_count} papers")
            time.sleep(0.1)

        except Exception as e:
            if discipline_slug not in failed:
                failed.append(discipline_slug)
            print(f"[{disc_idx}/{len(JOURNALS_BY_DISCIPLINE)}] {discipline_slug}: Error - {e}")

    # A rolling run reads a month-dated source by month; a historical run reads its own window. `historical` is not
    # touched, so a rolling run's papers are saved as rolling ones.
    for discipline_slug, src_id, discipline_id in separate_reads:
        label = f"{discipline_slug}:{src_id}"
        if not historical and src_id in MONTH_DATED_SOURCES:
            windows = month_windows(datetime.now().date())
        else:
            windows = [(from_date, to_date)]
        for win_from, win_to in windows:
            try:
                try:
                    papers = fetch_papers_by_sources([src_id], from_date=win_from, to_date=win_to, per_page=per_page,
                                                     extra_filter=SOURCE_WORK_FILTERS.get(src_id), verify_count=True)
                except PartialFetchError as e:
                    if label not in failed:
                        failed.append(label)
                    papers = e.papers
                    print(f"[separate] {label} {win_from}..{win_to or 'now'}: Error - {e}; "
                          f"keeping {len(papers)} papers already read")
                new_count = collect(papers, discipline_id)
                print(f"[separate] {label} {win_from}..{win_to or 'now'}: {new_count} papers")
                time.sleep(0.1)
            except Exception as e:
                if label not in failed:
                    failed.append(label)
                print(f"[separate] {label} {win_from}..{win_to or 'now'}: Error - {e}")

    print(f"\n[Ingest] Collected {len(all_papers)} unique papers from {len(JOURNALS_BY_DISCIPLINE)} disciplines")
    print(f"[Ingest] {absent} papers with a source id absent from the map")

    if dry_run:
        print("[Ingest] --dry-run: skipping DB writes")
        print(f"[Ingest] Completed at {datetime.now().isoformat()}")
        return _report_failures(failed)

    # Save to database
    saved, linked = save_papers(client, all_papers, historical)

    print(f"[Ingest] Saved {saved} papers to database")
    print(f"[Ingest] Linked {linked} paper-discipline links")

    # Only bust the cache when papers were actually written this run.
    if saved > 0:
        trigger_revalidation(saved)

    print(f"[Ingest] Completed at {datetime.now().isoformat()}")
    return _report_failures(failed)


def _report_failures(failed: list[str]) -> int:
    if failed:
        print(f"[Ingest] {len(failed)} discipline(s) failed: {', '.join(failed)}")
    return len(failed)


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--days", type=int, default=7, help="Rolling window (days back from today). Ignored if --from/--year set.")
    parser.add_argument("--from", dest="from_date", type=str, default=None, help="Start date YYYY-MM-DD (historical backfill)")
    parser.add_argument("--to", dest="to_date", type=str, default=None, help="End date YYYY-MM-DD (optional; pairs with --from)")
    parser.add_argument("--year", type=int, default=None, help="Shortcut: --year 2024 → --from 2024-01-01 --to 2024-12-31")
    parser.add_argument("--per-page", type=int, default=200, help="Papers per API page")
    parser.add_argument("--dry-run", action="store_true", help="Fetch and count only; skip DB writes")
    args = parser.parse_args()

    from_date = args.from_date
    to_date = args.to_date
    if args.year is not None:
        if from_date or to_date:
            parser.error("--year cannot be combined with --from/--to")
        from_date = f"{args.year}-01-01"
        to_date = f"{args.year}-12-31"

    failures = main(
        from_date=from_date,
        to_date=to_date,
        days=args.days,
        per_page=args.per_page,
        dry_run=args.dry_run,
    )
    if failures:
        sys.exit(1)
