"""
arXiv paper ingestion script.

Fetches papers from arXiv API across multiple categories
and links them to disciplines.
"""
import argparse
from datetime import date, datetime, timedelta

from db import execute, get_client, upsert_paper, get_disciplines_map
from ingest import fetch_arxiv, link_arxiv_paper_disciplines, ARXIV_CATEGORIES_TO_FETCH


REFRESH_DAYS = 5


def to_write(papers: list[dict], stored: set[str], today: date) -> list[dict]:
    """The fetched papers worth a write: every version not stored yet, and the last REFRESH_DAYS days' papers again for
    their metadata. The fetch reaches back weeks (arXiv lists a paper held for moderation under its old submission
    date), so writing all of it on every run would rewrite hundreds of unchanged rows."""
    since = (today - timedelta(days=REFRESH_DAYS)).isoformat()
    return [p for p in papers if p["arxiv_id"] not in stored or str(p.get("published_date") or "") >= since]


def main():
    parser = argparse.ArgumentParser(description='Ingest papers from arXiv')
    parser.add_argument('--max-per-category', type=int, default=50,
                        help='Max papers to fetch per category (default: 50)')
    parser.add_argument('--categories', type=str, default=None,
                        help='Comma-separated list of categories (default: all)')
    args = parser.parse_args()

    print(f"[arXiv Ingest] Starting at {datetime.now().isoformat()}")

    # Parse categories
    categories = None
    if args.categories:
        categories = [c.strip() for c in args.categories.split(',')]
        print(f"[arXiv Ingest] Categories: {categories}")
    else:
        print(f"[arXiv Ingest] Categories: {ARXIV_CATEGORIES_TO_FETCH}")

    # Fetch papers
    papers = fetch_arxiv(
        max_results_per_category=args.max_per_category,
        categories=categories
    )

    if not papers:
        print("[arXiv Ingest] No papers fetched")
        return

    # Save to database
    client = get_client()
    stored = {r["arxiv_id"] for r in execute(client, "SELECT arxiv_id FROM papers WHERE arxiv_id = ANY(%s)",
                                             [[p["arxiv_id"] for p in papers]])}
    fetched = len(papers)
    papers = to_write(papers, stored, date.today())
    print(f"[arXiv Ingest] {fetched} fetched, {len(papers)} to write")
    disciplines_map = get_disciplines_map(client)
    print(f"[arXiv Ingest] Loaded {len(disciplines_map)} disciplines")

    saved = 0
    linked = 0
    errors = 0

    for paper in papers:
        try:
            arxiv_categories = paper.get("arxiv_categories", [])

            paper_id, _inserted = upsert_paper(client, paper)  # (paper_id, inserted) since capture-drain-ingest
            if paper_id:
                saved += 1

                # Link to disciplines
                count = link_arxiv_paper_disciplines(
                    client, paper_id, arxiv_categories, disciplines_map
                )
                if count > 0:
                    linked += 1

        except Exception as e:
            errors += 1
            print(f"[arXiv Ingest] Error saving {paper.get('arxiv_id')}: {e}")

    print(f"[arXiv Ingest] Results:")
    print(f"  - Fetched: {len(papers)} papers")
    print(f"  - Saved: {saved} papers")
    print(f"  - Linked: {linked} papers to disciplines")
    print(f"  - Errors: {errors}")
    print(f"[arXiv Ingest] Completed at {datetime.now().isoformat()}")


if __name__ == "__main__":
    main()
