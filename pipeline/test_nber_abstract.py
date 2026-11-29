"""Unit tests for nber_abstract.py and its calls on the ingest path (ledger task nber-abstract-spacing).

Pure: no network, no database. The strings are verbatim substrings of NBER abstracts stored in production on
2026-11-29 (docs/ledger/reports/nber-abstract-spacing/), except where a test says it builds its own case.
"""
from __future__ import annotations

import copy

import pytest

import ingest
import ingest_crossref
import ingest_work
from nber_abstract import is_nber_working_paper, nber_abstract, space_sentence_joins

# w35989 (production row a4228518): two joins, one after a word and one after "percent".
W35989 = ("which from July 1, 2024 required Airbnb and other providers to advertise fee-inclusive prices.Using "
          "Coarsened Exact Matching to compare Airbnb listings in San Diego and San Francisco with those in Seattle "
          "and Chicago, we find that all-in pricing made guests more price-sensitive relative to control cities; yet, "
          "contrary to the standard prediction that transparency lowers prices, average daily rates rose by 4.8 "
          "percent.We also observe significant market churn")
W35989_SPACED = W35989.replace("prices.Using", "prices. Using").replace("percent.We", "percent. We")
# w35248 (production row c0e8718b): the paper page the closure gate reads.
W35248 = "monitor, reward, and punish politicians and bureaucrats.Yet transparency"

NBER_DOI = "https://doi.org/10.3386/w35989"
NBER_SOURCE = "National Bureau of Economic Research"


# ── the function ────────────────────────────────────────────────────────────────────────────────

def test_w35989_joins_get_one_space():
    assert space_sentence_joins(W35989) == W35989_SPACED
    assert space_sentence_joins(W35248) == W35248.replace("bureaucrats.Yet", "bureaucrats. Yet")


@pytest.mark.parametrize("joined, spaced", [
    ("2015.Using", "2015. Using"),          # digit before the stop
    ("5%.We", "5%. We"),                    # percent
    ("US.We", "US. We"),                    # uppercase pair
    ("(2023).These", "(2023). These"),      # closing bracket
    ('police".We', 'police". We'),          # closing quote
    ("1980s.We", "1980s. We"),              # single lowercase letter after a digit
    ("(e.g.Michigan)", "(e.g. Michigan)"),  # single lowercase letter, an abbreviation
    ("decades.Why?We", "decades. Why? We"),  # question mark, two joins in one token
    ("migrants.Net transfers", "migrants. Net transfers"),  # ".Net" starts a sentence, not a domain
])
def test_each_class_of_join_gets_one_space(joined, spaced):
    assert space_sentence_joins(joined) == spaced


@pytest.mark.parametrize("text", [
    "U.S.The",                   # a single uppercase letter is not a sentence end
    "J.K.Rowling",
    "the U.S. economy, e.g. wages, i.e. hours, for a Ph.D. student.",  # abbreviations in ordinary text
    "np.array and data.frame",   # lowercase after the stop
])
def test_abbreviations_and_initials_are_unchanged(text):
    assert space_sentence_joins(text) == text


@pytest.mark.parametrize("text", [
    "please refer to www.g2aging.org.The Asian Development Bank",
    "is available at https://github.com/Joe-spearing/Remote_work_replication.The Viking cluster",
    "application data from Careerbuilder.com.We find direct evidence",
    "write to someone@nber.org.The office",
    "see doi:10.3386/w12345.The paper",
])
def test_urls_emails_dois_and_domains_are_unchanged(text):
    assert space_sentence_joins(text) == text


def test_idempotent():
    once = space_sentence_joins(W35989 + " " + W35248 + " (2023).These 5%.We US.We")
    assert space_sentence_joins(once) == once


def test_empty_and_none_pass_through():
    assert space_sentence_joins(None) is None
    assert space_sentence_joins("") == ""
    assert nber_abstract(None, NBER_DOI) is None


@pytest.mark.parametrize("doi, source, expected", [
    ("https://doi.org/10.3386/w35989", None, True),
    ("10.3386/w35989", "American Economic Review", True),   # an NBER DOI kept by a journal row
    ("doi:10.3386/W35989", None, True),
    (None, NBER_SOURCE, True),
    (None, "NBER Working Papers", True),
    ("https://doi.org/10.1016/j.euroecorev.2023.104475", "European Economic Review", False),
    (None, None, False),
])
def test_is_nber_working_paper(doi, source, expected):
    assert is_nber_working_paper(doi, source) is expected


def test_non_nber_abstract_is_unchanged():
    assert nber_abstract(W35248, "https://doi.org/10.1016/j.euroecorev.2023.104475", "European Economic Review") \
        == W35248
    assert nber_abstract(W35248, NBER_DOI, NBER_SOURCE) == W35248.replace("bureaucrats.Yet", "bureaucrats. Yet")


# ── the ingest path ─────────────────────────────────────────────────────────────────────────────

@pytest.fixture(autouse=True)
def no_crossref_cross_check(monkeypatch):
    # ingest.normalize_openalex cross-checks authors against Crossref over the network
    monkeypatch.setattr(ingest, "_cross_check_authors_with_crossref", lambda doi, authors: authors)


def inverted_index(text: str) -> dict[str, list[int]]:
    index: dict[str, list[int]] = {}
    for i, word in enumerate(text.split(" ")):
        index.setdefault(word, []).append(i)
    return index


def openalex_work(doi: str, source: str) -> dict:
    """An OpenAlex work built for this test, with W35989 as its inverted index."""
    return {
        "id": "https://openalex.org/W9999999999",
        "title": "Price Transparency and Short-Term Lodging Markets",
        "doi": doi,
        "abstract_inverted_index": inverted_index(W35989),
        "authorships": [{"author": {"display_name": "Ann Lee", "id": "https://openalex.org/A1"}}],
        "primary_location": {"source": {"display_name": source, "id": "https://openalex.org/S1"}},
        "publication_date": "2026-02-01",
        "publication_year": 2026,
        "type": "report",
    }


@pytest.mark.parametrize("normalize", [ingest_work.normalize_openalex, ingest.normalize_openalex])
def test_openalex_normalizers_space_nber_and_leave_others(normalize):
    nber = normalize(openalex_work(NBER_DOI, NBER_SOURCE))
    assert nber["abstract"] == W35989_SPACED
    other = normalize(openalex_work("https://doi.org/10.1016/j.jpubeco.2026.105000", "Journal of Public Economics"))
    assert other["abstract"] == W35989


def crossref_item(doi: str, journal: str) -> dict:
    return {
        "DOI": doi, "type": "report",
        "title": ["Price Transparency and Short-Term Lodging Markets"],
        "container-title": [journal],
        "abstract": f"<jats:p>{W35989}</jats:p>",
        "author": [{"given": "Ann", "family": "Lee", "affiliation": []}],
        "published": {"date-parts": [[2026, 2]]},
    }


@pytest.mark.parametrize("normalize", [
    lambda item, journal: ingest_work.normalize_crossref(item),
    lambda item, journal: ingest_crossref.normalize_crossref_paper(item, journal),
])
def test_crossref_normalizers_space_nber_and_leave_others(normalize):
    assert normalize(crossref_item("10.3386/w35989", NBER_SOURCE), NBER_SOURCE)["abstract"] == W35989_SPACED
    other = normalize(crossref_item("10.1016/j.jpubeco.2026.105000", "Journal of Public Economics"),
                      "Journal of Public Economics")
    assert other["abstract"] == W35989


def test_crossref_openalex_fallback_is_spaced(monkeypatch):
    """ingest_crossref fills a missing Crossref abstract from OpenAlex; the NBER rule runs after the fallback."""
    monkeypatch.setattr(ingest_crossref, "fetch_abstract_from_openalex", lambda doi: W35989)
    item = crossref_item("10.3386/w35989", NBER_SOURCE)
    item.pop("abstract")
    assert ingest_crossref.normalize_crossref_paper(copy.deepcopy(item), NBER_SOURCE)["abstract"] == W35989_SPACED


def test_nber_rss_normalizer_is_spaced():
    paper = ingest.normalize_nber({"title": "Price Transparency and Short-Term Lodging Markets",
                                   "summary": W35989, "author": "Ann Lee", "link": "https://www.nber.org/papers/w35989"})
    assert paper["abstract"] == W35989_SPACED
