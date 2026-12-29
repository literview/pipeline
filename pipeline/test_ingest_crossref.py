"""Unit tests for the Crossref step, which reads by DOI registration date. No network and no database.

  python -m pytest pipeline/test_ingest_crossref.py
"""
from datetime import date

import pytest

import audit_coverage
import backfill_missing  # noqa: F401 (imports cleanly)
import crossref_read
import ingest_arxiv
import ingest_crossref as ic

TODAY = date(2026, 12, 29)
ONSITE = {"name": "Econometrica", "sources": ["S1"], "disciplines": ["economics"], "issns": ["0012-9682"]}
OFFSITE = {"name": "Science Education", "sources": [], "disciplines": [], "issns": ["0036-8326"]}


def rec(day, *, title="Coalitions in Repeated Games", published=None, abstract=None, authors=True, journal=ONSITE):
    y, m, d = map(int, day.split("-"))
    item = {"DOI": "10.1/x", "title": [title], "created": {"date-parts": [[y, m, d]]},
            "published": {"date-parts": [published or [y, m, d]]},
            "author": [{"given": "Ann", "family": "Lee"}] if authors else []}
    if abstract:
        item["abstract"] = abstract
    return {"item": item, "journal": journal}


def outcome(record, known=()):
    take, why = ic.choose({"10.1/x": record}, set(known), TODAY)
    return "insert" if take else next(iter(why))


@pytest.mark.parametrize("record,expected", [
    (rec("2026-11-19", published=[2026]), "insert"),                                    # year only: 1 January
    (rec("2026-12-20", published=[2027, 3]), "insert"),                                 # a future issue
    (rec("2026-12-27"), "insert"),                                                      # the wait is over
    (rec("2026-12-28"), "waiting for OpenAlex"),
    (rec("2026-12-28", abstract="<jats:p>We study games.</jats:p>"), "insert"),         # an abstract needs no wait
    (rec("2026-12-29", journal=OFFSITE), "insert"),
    (rec("2026-12-20", title="China Walls"), "insert"),                                 # a short title
    (rec("2026-12-20", title="Front Matter"), "not an article"),
    (rec("2026-12-20", title="Corrigendum to “Coalitions in Repeated Games”"), "not an article"),
    (rec("2026-12-20", title=": <i>Advancing Immigrant Rights in Houston</i>"), "not an article"),   # a book review
    (rec("2026-12-20", title="Editor’s Comments"), "not an article"),
    (rec("2026-12-20", authors=False), "not an article"),
    (rec("2026-12-20", published=[2021, 5, 1]), "old volume"),
])
def test_choose(record, expected):
    assert outcome(record) == expected


def test_a_known_doi_is_left():
    assert outcome(rec("2026-12-20"), known=["10.1/x"]) == "already there"


def test_the_cap_holds_one_journal_and_not_another(capsys):
    found = {f"10.1/{i:03}": rec("2026-12-20") for i in range(ic.CAP + 5)}
    found["10.2/other"] = rec("2026-12-20", journal=OFFSITE)
    take, why = ic.choose(found, set(), TODAY)
    assert len(take) == ic.CAP + 1 and "10.2/other" in take and why["over the cap"] == 5
    assert "::warning::Econometrica" in capsys.readouterr().out


def test_build_prefers_openalex_and_keeps_the_crossref_abstract():
    item = rec("2026-12-20", abstract="<jats:p>We study games.</jats:p>")["item"]
    work = {"id": "https://openalex.org/W1", "doi": "https://doi.org/10.1/x", "title": "Coalitions in Repeated Games",
            "publication_date": "2026-01-01", "publication_year": 2026, "authorships": [{"author": {"display_name": "Ann Lee"}}]}
    paper = ic.build(item, work, "Econometrica")
    assert (paper["openalex_id"], paper["source"], paper["abstract"]) == (work["id"], "Econometrica", "We study games.")
    assert "source_openalex_id" not in paper and paper["published_date"] == "2026-12-20"      # not 1 January
    assert ic.build(item, None, "Econometrica")["doi"] == "10.1/x"


def test_feed_date_is_the_registration_day_unless_an_exact_earlier_day_is_known():
    assert crossref_read.feed_date(rec("2026-11-19", published=[2026])["item"]) == "2026-11-19"
    assert crossref_read.feed_date(rec("2026-11-19", published=[2027, 3])["item"]) == "2026-11-19"
    assert crossref_read.feed_date(rec("2026-11-19", published=[2026, 11, 2])["item"]) == "2026-11-02"


def test_month_spans_cover_the_period_once():
    assert crossref_read.month_spans("2026-11-29", "2027-01-02") == [
        ("2026-11-29", "2026-11-30"), ("2026-12-01", "2026-12-31"), ("2027-01-01", "2027-01-02")]


def test_a_short_crossref_answer_is_read_again(monkeypatch):
    """Crossref can leave records out of a 200 answer; the audit's list must be as long as a second count says."""
    reads = iter([["10.1/A"], ["10.1/a", "10.1/b"]])
    monkeypatch.setattr(crossref_read, "_crossref_read", lambda *a: [{"DOI": d} for d in next(reads)])
    monkeypatch.setattr(crossref_read, "crossref_count", lambda *a: 2)
    assert len(crossref_read.crossref_whole("w", "2020-07-01", "2020-07-31", "DOI")) == 2
    monkeypatch.setattr(crossref_read, "_crossref_read", lambda *a: [{"DOI": "10.1/a"}])
    with pytest.raises(RuntimeError, match="returned 1"):
        crossref_read.crossref_whole("w", "2020-07-01", "2020-07-31", "DOI")


def test_every_configured_journal_has_an_issn_and_no_issn_has_two_owners():
    journals = crossref_read.config_journals()
    crossref_read.attach_issns(journals)
    assert [j["name"] for j in journals if not j["issns"] and crossref_read.NBER_SOURCE not in j["sources"]] == []
    issns = [i for j in journals for i in j["issns"]]
    assert sorted(i for i in set(issns) if issns.count(i) > 1) == []


def test_arxiv_writes_new_versions_and_recent_papers_only():
    papers = [{"arxiv_id": "1v1", "published_date": "2026-12-01"}, {"arxiv_id": "2v2", "published_date": "2026-12-01"},
              {"arxiv_id": "3v1", "published_date": "2026-12-27"}]
    assert [p["arxiv_id"] for p in ingest_arxiv.to_write(papers, {"1v1", "2v1", "3v1"}, TODAY)] == ["2v2", "3v1"]


def work(published="2026-11-19", created="2026-11-20", source="S1", authors=1, id="W1"):
    return {"id": id, "title": "Coalitions in Repeated Games", "type": "article", "publication_date": published,
            "created_date": created, "primary_location": {"source": {"id": f"https://openalex.org/{source}"}},
            "authorships": [{"author": {"display_name": "Ann Lee"}}] * authors}


@pytest.mark.parametrize("row,found,expected", [
    ({}, work("2026-01-01"), "date_outside_window"),
    ({"crossref_date": "2026-11-01"}, work(), "date_outside_window"),       # OpenAlex has corrected the date since
    ({}, None, "not_in_openalex"),
    ({}, work(source="S9"), "openalex_other_source"),
    ({}, work(created="2026-12-15"), "openalex_late"),
    ({}, work(authors=0), "dropped_by_rules"),
    ({}, work(id="W2"), "joined_to_other_row"),
    ({"title": "China Walls"}, work(), "short_title"),
    ({"created": "2026-12-28", "crossref_date": "2026-12-28"}, None, "recent"),
    ({}, work(), "unexplained"),
])
def test_audit_reason(row, found, expected):
    base = {"title": "Coalitions in Repeated Games", "created": "2026-11-19", "crossref_date": "2026-11-19", "sources": ["S1"]}
    assert audit_coverage.reason(base | row, found, {"W2"}, TODAY) == expected
