"""Unit tests for the separately read sources of journal ingest (ledger task nber-ingest-web).

A source in SOURCE_WORK_FILTERS or MONTH_DATED_SOURCES (NBER working papers, whose OpenAlex publication_date is the 1st
of the month) is left out of its discipline's batch and read on its own with its filter; a rolling run reads a
month-dated source for the previous and the current month, and still saves as a rolling run (historical=False). Those
reads compare the distinct raw work ids with meta.count. No network and no database.

  python -m pytest pipeline/test_ingest_journals_month_dated.py
"""
from __future__ import annotations

from datetime import date, datetime

import httpx
import pytest

import ingest_journals
import journals_config

URL = "https://api.openalex.org/works"
NBER = "S2809516038"
CONFIG = {"economics": {"S1": "Econ J", NBER: "National Bureau of Economic Research"}}


# ── the config ──────────────────────────────────────────────────────────────


def test_nber_is_listed_on_economics_with_its_filter_and_month_dating():
    assert journals_config.JOURNALS_BY_DISCIPLINE["economics"][NBER] == "National Bureau of Economic Research"
    assert journals_config.SOURCE_WORK_FILTERS[NBER] == "type:report,doi_starts_with:10.3386/w"
    assert NBER in journals_config.MONTH_DATED_SOURCES
    assert all(NBER not in journals for slug, journals in journals_config.JOURNALS_BY_DISCIPLINE.items()
               if slug != "economics")


# ── month windows ───────────────────────────────────────────────────────────


@pytest.mark.parametrize("today,expected", [
    (date(2026, 11, 28), [("2026-10-01", "2026-10-31"), ("2026-11-01", "2026-11-30")]),
    (date(2027, 1, 5), [("2026-12-01", "2026-12-31"), ("2027-01-01", "2027-01-31")]),
    (date(2028, 3, 1), [("2028-02-01", "2028-02-29"), ("2028-03-01", "2028-03-31")]),
])
def test_month_windows_are_the_previous_and_the_current_month(today, expected):
    assert ingest_journals.month_windows(today) == expected


# ── the fetch: filter and count check ───────────────────────────────────────


class FakeGet:
    def __init__(self, pages):
        self.pages = list(pages)
        self.params: list[dict] = []

    def __call__(self, url, params=None, timeout=None):
        self.params.append(dict(params))
        ids, count = self.pages.pop(0)
        body = {"results": [{"id": i} for i in ids], "meta": {"count": count}}
        return httpx.Response(200, json=body, request=httpx.Request("GET", URL))


@pytest.fixture
def keyless(monkeypatch):
    monkeypatch.delenv("OPENALEX_API_KEY", raising=False)
    # a work without a title is dropped by the normalizer, as normalize_openalex drops one
    monkeypatch.setattr(ingest_journals, "normalize_openalex",
                        lambda w: None if w["id"].endswith("-untitled") else {"openalex_id": w["id"]})
    monkeypatch.setattr(ingest_journals.time, "sleep", lambda s: None)

    def install(pages):
        fake = FakeGet(pages)
        monkeypatch.setattr(ingest_journals.httpx, "get", fake)
        return fake

    return install


def test_the_extra_filter_reaches_the_request(keyless):
    fake = keyless([(["W1"], 1)])
    ingest_journals.fetch_papers_by_sources([NBER], from_date="2026-11-01", to_date="2026-11-30",
                                            extra_filter="type:report,doi_starts_with:10.3386/w", verify_count=True)
    assert fake.params[0]["filter"] == ("from_publication_date:2026-11-01,to_publication_date:2026-11-30,"
                                        f"primary_location.source.id:{NBER},type:report,doi_starts_with:10.3386/w")


def test_the_count_check_counts_raw_works_before_the_normalizer_drops_one(keyless):
    keyless([(["W1", "W2-untitled"], 2)])
    papers = ingest_journals.fetch_papers_by_sources([NBER], from_date="2026-11-01", verify_count=True, per_page=2)
    assert [p["openalex_id"] for p in papers] == ["W1"]


def test_a_count_mismatch_raises_with_the_papers_read(keyless):
    # page 2 repeats W2 (a page boundary inside a tie of the sort): 3 distinct works against meta.count 4
    keyless([(["W1", "W2"], 4), (["W2", "W3"], 4)])
    with pytest.raises(ingest_journals.PartialFetchError) as e:
        ingest_journals.fetch_papers_by_sources([NBER], from_date="2026-11-01", verify_count=True, per_page=2)
    assert "read 3 distinct works, meta.count 4" in str(e.value)
    assert [p["openalex_id"] for p in e.value.papers] == ["W1", "W2", "W2", "W3"]


def test_without_verify_count_a_mismatch_is_not_checked(keyless):
    keyless([(["W1", "W2"], 4), (["W2", "W3"], 4)])
    assert len(ingest_journals.fetch_papers_by_sources(["S1"], from_date="2026-11-01", per_page=2)) == 4


# ── main() ──────────────────────────────────────────────────────────────────


def _work(oa_id: str, source: str) -> dict:
    return {"openalex_id": oa_id, "source_openalex_id": f"https://openalex.org/{source}", "title": oa_id}


def _main(monkeypatch, fetch, **kwargs):
    seen = {}
    monkeypatch.setattr(ingest_journals, "get_client", lambda: object())
    monkeypatch.setattr(ingest_journals, "get_disciplines_map", lambda conn: {"economics": "d1"})
    monkeypatch.setattr(ingest_journals, "JOURNALS_BY_DISCIPLINE", CONFIG)
    monkeypatch.setattr(ingest_journals, "SOURCE_WORK_FILTERS", {NBER: "type:report,doi_starts_with:10.3386/w"})
    monkeypatch.setattr(ingest_journals, "MONTH_DATED_SOURCES", {NBER})
    monkeypatch.setattr(ingest_journals, "fetch_papers_by_sources", fetch)
    monkeypatch.setattr(ingest_journals, "trigger_revalidation", lambda saved: None)
    monkeypatch.setattr(ingest_journals.time, "sleep", lambda s: None)

    class FixedNow(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 11, 28, 12, 0, 0)

    monkeypatch.setattr(ingest_journals, "datetime", FixedNow)

    def fake_save(conn, papers, historical):
        seen["historical"] = historical
        seen["papers"] = papers
        return len(papers), len(papers)

    monkeypatch.setattr(ingest_journals, "save_papers", fake_save)
    seen["result"] = ingest_journals.main(**kwargs)
    return seen


class Recorder:
    def __init__(self, fail_window: str | None = None):
        self.calls: list[dict] = []
        self.fail_window = fail_window

    def __call__(self, ids, from_date, to_date=None, per_page=200, extra_filter=None, verify_count=False):
        self.calls.append({"ids": list(ids), "from": from_date, "to": to_date,
                           "filter": extra_filter, "verify": verify_count})
        if ids == [NBER]:
            if from_date == self.fail_window:
                raise ingest_journals.PartialFetchError([_work(f"N-{from_date}-kept", NBER)], 2,
                                                        RuntimeError("read 1 distinct works, meta.count 2"))
            return [_work(f"N-{from_date}", NBER)]
        return [_work("J1", "S1")]


def test_a_rolling_run_reads_nber_alone_by_month_and_saves_as_rolling(monkeypatch):
    rec = Recorder()
    seen = _main(monkeypatch, rec, days=7)
    batch, *separate = rec.calls
    assert batch["ids"] == ["S1"] and batch["from"] == "2026-11-21" and batch["filter"] is None
    assert [(c["ids"], c["from"], c["to"]) for c in separate] == [
        ([NBER], "2026-10-01", "2026-10-31"), ([NBER], "2026-11-01", "2026-11-30")]
    assert all(c["filter"] == "type:report,doi_starts_with:10.3386/w" and c["verify"] for c in separate)
    assert seen["historical"] is False
    nber = [p for p in seen["papers"] if p["openalex_id"].startswith("N-")]
    assert [p["source"] for p in nber] == ["National Bureau of Economic Research"] * 2
    assert all(p["_discipline_ids"] == ["d1"] for p in seen["papers"])
    assert seen["result"] == 0


def test_a_historical_run_reads_nber_alone_over_its_own_window(monkeypatch):
    rec = Recorder()
    seen = _main(monkeypatch, rec, from_date="2024-01-01", to_date="2024-12-31")
    assert [(c["ids"], c["from"], c["to"], c["filter"]) for c in rec.calls] == [
        (["S1"], "2024-01-01", "2024-12-31", None),
        ([NBER], "2024-01-01", "2024-12-31", "type:report,doi_starts_with:10.3386/w")]
    assert seen["historical"] is True


def test_a_failed_month_is_counted_and_its_papers_kept(monkeypatch, capsys):
    rec = Recorder(fail_window="2026-11-01")
    seen = _main(monkeypatch, rec, days=7)
    ids = [p["openalex_id"] for p in seen["papers"]]
    assert "N-2026-11-01-kept" in ids and "N-2026-10-01" in ids
    assert seen["result"] == 1
    assert f"economics:{NBER}" in capsys.readouterr().out
