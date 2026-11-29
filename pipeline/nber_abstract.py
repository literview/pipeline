"""nber_abstract.py — the space between sentences in NBER working-paper abstracts (ledger task nber-abstract-spacing).

OpenAlex's abstracts of NBER working papers often lose the space after a sentence: "...politicians and
bureaucrats.Yet transparency...". Semantic Scholar's copies, which the recovery sweep stores, do too. The rule runs
only on NBER working papers: a DOI holding 10.3386/w, or the NBER source name.

A join is a stop (".", "?" or "!") between a sentence end and a capitalized word (an uppercase letter, then a
lowercase one). The sentence end is a lowercase letter, a digit, "%", a closing bracket or quote, or two uppercase
letters: "bureaucrats.Yet", "1980s.We", "2015.Using", "5%.We", "(2023).These", 'police".We', "US.We",
"e.g.Michigan". One space goes after the stop. A single uppercase letter before the stop is not a sentence end
("U.S.The", "J.K.Rowling" stay as they are). A whitespace-delimited token that holds a URL ("://", "www."), an e-mail
address ("@"), a DOI ("10.<digits>/") or a lowercase domain ending (".com", ".org", ".net", ".edu", ".gov") is left
as it is, so "www.g2aging.org.The" stays joined while "migrants.Net transfers" gets its space.

Measured 2026-11-29 on the 8,385 stored NBER rows with an abstract (docs/ledger/reports/nber-abstract-spacing/):
every distinct token outside the plain word.Word shape and a random sample of every class read by eye, and every
match that was not inside a URL or domain token was a sentence join. Idempotent: a second pass finds no join.
No module-level side effects.
"""
from __future__ import annotations

import re

NBER_SOURCES = frozenset({"National Bureau of Economic Research", "NBER Working Papers"})
NBER_DOI_SQL = "%10.3386/w%"  # ILIKE pattern equal to is_nber_working_paper's DOI test

_NBER_DOI = re.compile(r"10\.3386/w", re.IGNORECASE)
JOIN = re.compile(r"(?:(?<=[a-z0-9%)\]\"”’])|(?<=[A-Z]{2}))([.?!])(?=[A-Z][a-z])")
_PROTECTED = re.compile(r"://|www\.|@|(?:^|[^0-9])10\.\d{4,9}/", re.IGNORECASE)
_DOMAIN = re.compile(r"\.(?:com|org|net|edu|gov)\b")
_TOKEN = re.compile(r"\S+")


def is_nber_working_paper(doi: str | None, source: str | None = None) -> bool:
    """True for a DOI holding 10.3386/w (bare, URL or doi: form) or an NBER source name."""
    return bool(doi and _NBER_DOI.search(doi)) or source in NBER_SOURCES


def is_protected(token: str) -> bool:
    """A URL, e-mail address, DOI or lowercase domain token, which the rule leaves as it is."""
    return bool(_PROTECTED.search(token) or _DOMAIN.search(token))


def space_sentence_joins(text: str | None) -> str | None:
    """Insert one space at every sentence join outside a protected token. `None` and "" pass through."""
    if not text:
        return text

    def fix(m: re.Match) -> str:
        token = m.group(0)
        return token if is_protected(token) else JOIN.sub(r"\1 ", token)

    return _TOKEN.sub(fix, text)


def nber_abstract(abstract: str | None, doi: str | None, source: str | None = None) -> str | None:
    """The abstract with its sentence joins spaced when the paper is an NBER working paper, else unchanged."""
    if abstract and is_nber_working_paper(doi, source):
        return space_sentence_joins(abstract)
    return abstract
