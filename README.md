# academic-crawler

## What it does

- **Ingest** (every 6h): Fetches new papers from OpenAlex, Crossref, and arXiv APIs across 200+ journals and 32 disciplines. Deduplicates by DOI.
- **Classify** (daily): Tags papers with subfield labels using keyword matching and sentence-transformer embeddings.

## Data sources

- [OpenAlex API](https://openalex.org/) - primary source
- [Crossref API](https://www.crossref.org/) - secondary fallback
- [arXiv API](https://arxiv.org/) - preprints

## Setup

Secrets required (set in GitHub repo settings):
- `SUPABASE_URL`
- `SUPABASE_SERVICE_ROLE_KEY`
- `OPENALEX_EMAIL`

## Coverage audit: which papers are missing

`pipeline/audit_coverage.py` compares every configured journal with what Crossref registered in a period, and names why each absent paper is absent. It only reads. Run it when a feed looks thin, after adding a journal, or after changing an ingest step.

```bash
cd pipeline                                            # DATABASE_URL and CROSSREF_EMAIL in ../.env.local or the environment
python audit_coverage.py                               # the last 60 days, every journal
python audit_coverage.py --from 2026-01-01             # a longer period (a year takes about 20 minutes the first time)
python audit_coverage.py --journal Econometrica        # one journal
python audit_coverage.py --arxiv --from 2026-12-01     # the arXiv categories
python audit_coverage.py --refresh-issns               # after a change of journals_config.py; commit journal_issn_map.json
```

Reports go to `coverage_reports/<from>_<to>/` (not committed): `summary.md`, `journals.csv` and `missing.csv`. Crossref answers are cached there for 24 hours, so a second run is quick. Crossref sometimes leaves part of a list out of a normal answer, so every list is checked against a second count and read again when it is short. Run one audit at a time: Crossref refuses more than three connections; if a run stops with HTTP 429, start it again with `--workers 1` and it goes on from the cache.

To bring the missing papers in, read `missing.csv`, then:

```bash
python backfill_missing.py ../coverage_reports/<from>_<to>/missing.csv            # dry run
python backfill_missing.py ../coverage_reports/<from>_<to>/missing.csv --apply
```

Each paper is dated by the day its DOI was registered, so none of them shows up as today's paper.

## Local development

```bash
pip install -r requirements-ingest.txt
cd pipeline
python ingest_journals.py --days 7
python deduplicate.py --yes --method doi --days 3
```
