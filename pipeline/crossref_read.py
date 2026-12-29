"""crossref_read.py: the configured journals, their ISSNs, and what Crossref registered for them in a period.

Shared by ingest_crossref.py (the crawl), audit_coverage.py and backfill_missing.py. Crossref's `created` date is the
day the DOI was registered. It never depends on the issue date a publisher chose, which OpenAlex and `from-pub-date`
do: a journal whose papers are dated 1 January or the 1st of the month is invisible to a 7-day publication window.
"""
import hashlib
import json
import os
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
from pathlib import Path

import httpx

from ingest_work import normalize_crossref
from journals_config import JOURNAL_ISSNS, JOURNALS_BY_DISCIPLINE
from record_kind import HIDDEN_KINDS, record_kind

HERE = Path(__file__).resolve().parent
ISSN_MAP = HERE / "journal_issn_map.json"
CORPUS_START = "2020-01-01"      # the corpus holds journal papers published from this day on
NBER_SOURCE = "S2809516038"      # working papers: Crossref prefix 10.3386, no ISSN
CACHE = HERE.parent / "coverage_reports" / "cache"
CACHE_HOURS = 24
CROSSREF_SELECT = "DOI,ISSN,created,published,published-print,published-online,title,container-title,author,type"


def mail() -> str:
    return os.environ.get("CROSSREF_EMAIL") or os.environ.get("OPENALEX_EMAIL") or ""


_pace = threading.Lock()
_next_at = [0.0]


def get_json(url: str, params: dict, gap: float = 0.35, tries: int = 6) -> dict | str:
    """One GET, at most one start per `gap` seconds over all threads; retries 429, 5xx and network errors. Raises on the
    last failure, so a failed read is never reported as an empty one."""
    last = ""
    for attempt in range(tries):
        with _pace:
            wait = _next_at[0] - time.monotonic()
            if wait > 0:
                time.sleep(wait)
            _next_at[0] = time.monotonic() + gap
        try:
            r = httpx.get(url, params=params, timeout=60, headers={"User-Agent": "LiterView/1.0"}, follow_redirects=True)
            if r.status_code == 200:
                return r.json() if "json" in r.headers.get("content-type", "") else r.text
            if r.status_code not in (408, 429, 500, 502, 503, 504):
                raise RuntimeError(f"HTTP {r.status_code} from {url}")
            last = f"HTTP {r.status_code}"
        except (httpx.HTTPError, json.JSONDecodeError) as e:
            last = type(e).__name__
        time.sleep(min(30, 2 ** (attempt + 1)))
    raise RuntimeError(f"no answer from {url} after {tries} attempts, the last one: {last}")


def openalex(path: str, **params) -> dict:
    if os.environ.get("OPENALEX_API_KEY"):
        params["api_key"] = os.environ["OPENALEX_API_KEY"]
    if mail():
        params["mailto"] = mail()
    return get_json(f"https://api.openalex.org/{path}", params, gap=0.2)


OPENALEX_SELECT = ("id,doi,title,type,publication_date,publication_year,created_date,primary_location,best_oa_location,"
                   "locations,open_access,authorships,abstract_inverted_index,cited_by_count,biblio")


def openalex_records(dois: list[str], workers: int = 3, select: str = OPENALEX_SELECT) -> dict[str, dict]:
    """DOI -> OpenAlex work, for the DOIs OpenAlex has."""
    safe = [d for d in dois if not re.search(r"[,|]", d)]      # either character would change the filter
    parts = [safe[i:i + 50] for i in range(0, len(safe), 50)]

    def read(part):
        return openalex("works", filter="doi:" + "|".join(part), select=select, **{"per-page": 200})["results"]
    with ThreadPoolExecutor(workers) as ex:
        return {w["doi"].lower().split("doi.org/", 1)[-1]: w for works in ex.map(read, parts) for w in works}


# ── the journals and their ISSNs ─────────────────────────────────────────────

def config_journals() -> list[dict]:
    """One entry per journal: name, disciplines ([] for a name only JOURNAL_ISSNS holds), source ids."""
    out: dict[str, dict] = {}
    for slug, journals in JOURNALS_BY_DISCIPLINE.items():
        for sid, name in journals.items():
            j = out.setdefault(name.lower(), {"name": name, "disciplines": [], "sources": []})
            if slug not in j["disciplines"]:
                j["disciplines"].append(slug)
            if sid not in j["sources"]:
                j["sources"].append(sid)
    for name in JOURNAL_ISSNS:
        out.setdefault(name.lower(), {"name": name, "disciplines": [], "sources": []})
    return list(out.values())


def refresh_issns() -> None:
    """journal_issn_map.json: OpenAlex source id -> its title and every ISSN, for the configured sources."""
    sids = sorted({s for j in config_journals() for s in j["sources"]})
    found = {}
    for i in range(0, len(sids), 50):
        data = openalex("sources", filter="ids.openalex:" + "|".join(sids[i:i + 50]), select="id,display_name,issn",
                         **{"per-page": 50})
        for s in data["results"]:
            found[s["id"].rsplit("/", 1)[1]] = {"title": s["display_name"], "issn": sorted(s.get("issn") or [])}
    ISSN_MAP.write_text(json.dumps(found, indent=1, sort_keys=True, ensure_ascii=False) + "\n", encoding="utf-8", newline="")
    print(f"{ISSN_MAP.name}: {len(found)} of {len(sids)} sources; without a record: {[s for s in sids if s not in found]}")


def attach_issns(journals: list[dict]) -> None:
    known = json.loads(ISSN_MAP.read_text(encoding="utf-8"))
    by_name = {k.lower(): v for k, v in JOURNAL_ISSNS.items()}
    for j in journals:
        issns = {i for s in j["sources"] for i in known.get(s, {}).get("issn", [])}
        if not issns and by_name.get(j["name"].lower()):
            issns = {by_name[j["name"].lower()]}
        j["issns"] = sorted(issns)


# ── Crossref ─────────────────────────────────────────────────────────────────

def month_spans(start: str, end: str) -> list[tuple[str, str]]:
    """[start, end] cut at month ends."""
    out, at, stop = [], date.fromisoformat(start), date.fromisoformat(end)
    while at <= stop:
        last = min((at.replace(day=1) + timedelta(days=32)).replace(day=1) - timedelta(days=1), stop)
        out.append((at.isoformat(), last.isoformat()))
        at = last + timedelta(days=1)
    return out


def crossref_items(where: str, start: str, end: str, select: str = CROSSREF_SELECT, cache: bool = True) -> list[dict]:
    """The period's records, from CACHE when an earlier run read them less than CACHE_HOURS ago, so a run that failed
    part-way, or a second run after a backfill, asks Crossref only for what is left."""
    key = CACHE / (hashlib.sha1(f"{where}|{start}|{end}|{select}".encode()).hexdigest() + ".json")
    if cache and key.exists() and time.time() - key.stat().st_mtime < CACHE_HOURS * 3600:
        return json.loads(key.read_text(encoding="utf-8"))
    if not cache:       # the crawl: it reads the same 30 days at every run, so a short answer is made up for by the next
        return _crossref_read(where, start, end, select)
    items = crossref_whole(where, start, end, select)
    CACHE.mkdir(parents=True, exist_ok=True)
    part = key.with_suffix(".part")
    part.write_text(json.dumps(items), encoding="utf-8")
    part.replace(key)
    return items


def _filter(where: str, start: str, end: str) -> str:
    floor = max(CORPUS_START, (date.fromisoformat(start) - timedelta(days=366)).isoformat())
    return f"{where},from-created-date:{start},until-created-date:{end},from-pub-date:{floor}"


def _crossref_read(where: str, start: str, end: str, select: str) -> list[dict]:
    params = {"filter": _filter(where, start, end), "select": select, "rows": 1000, "cursor": "*"}
    if mail():
        params["mailto"] = mail()
    items: list[dict] = []
    while True:
        m = get_json("https://api.crossref.org/works", params)["message"]
        items += m["items"]
        if not m["items"] or len(items) >= m["total-results"]:
            return items
        params["cursor"] = m["next-cursor"]


def crossref_count(where: str, start: str, end: str) -> int:
    params = {"filter": _filter(where, start, end), "rows": 0}
    if mail():
        params["mailto"] = mail()
    return get_json("https://api.crossref.org/works", params)["message"]["total-results"]


def crossref_whole(where: str, start: str, end: str, select: str, tries: int = 4) -> list[dict]:
    """The period's records, checked. Crossref sometimes answers 200 with part of the records left out and a total that
    agrees with the short list (2026-12-29: 438 of 460, then 460 five times), so the total is asked for again and the
    list is read again until it is as long; the reads are joined by DOI."""
    got: dict[str, dict] = {}
    for _ in range(tries):
        got.update({it["DOI"].lower(): it for it in _crossref_read(where, start, end, select)})
        total = crossref_count(where, start, end)
        if len(got) >= total:
            return list(got.values())
    raise RuntimeError(f"Crossref lists {total} records for {start} to {end} and returned {len(got)} in {tries} reads")


def read_crossref(journals: list[dict], start: str, end: str, workers: int = 3, select: str = CROSSREF_SELECT,
                  cache: bool = True) -> dict[str, dict]:
    """DOI -> {item, journal}."""
    owner = {i: j for j in journals for i in j["issns"]}
    issns = sorted(owner)
    reads = [("type:journal-article," + ",".join(f"issn:{i}" for i in issns[k:k + 60]), None) for k in range(0, len(issns), 60)]
    nber = next((j for j in journals if NBER_SOURCE in j["sources"]), None)
    if nber:
        reads.append(("type:report,prefix:10.3386", nber))
    jobs = [(where, fixed, a, b) for a, b in month_spans(start, end) for where, fixed in reads]
    out: dict[str, dict] = {}
    with ThreadPoolExecutor(workers) as ex:
        for n, ((_, fixed, _, _), items) in enumerate(zip(jobs, ex.map(lambda x: crossref_items(x[0], x[2], x[3], select, cache), jobs)), 1):
            if n % 20 == 0:
                print(f"  Crossref {n}/{len(jobs)}", flush=True)
            for it in items:
                j = fixed or next((owner[i] for i in it.get("ISSN") or [] if i in owner), None)
                if j:
                    out[it["DOI"].lower()] = {"item": it, "journal": j}
    return out


def title_of(item: dict) -> str:
    return re.sub(r"\s+", " ", re.sub(r"<[^>]+>", "", (item.get("title") or [""])[0])).strip()


def created(item: dict) -> str:
    return "%04d-%02d-%02d" % tuple(item["created"]["date-parts"][0])


def published(item: dict) -> str:
    """The publisher's date, a missing month or day read as the first one, as OpenAlex and the crawl read it."""
    return "%04d-%02d-%02d" % tuple((item["published"]["date-parts"][0] + [1, 1])[:3])


def feed_date(item: dict) -> str:
    """The day a late paper is dated on the site: the day its DOI was registered, or the publisher's own full date when
    that is earlier (a DOI registered long after the article went online)."""
    exact = len(item["published"]["date-parts"][0]) == 3
    return min(created(item), published(item)) if exact else created(item)


# Short titles that name a part of the issue, not a paper; the 20-character minimum used to drop them with the real ones
SHORT_FURNITURE = re.compile(r"^(\w+: )?introduction$|\beditorial\b|\beditors?\b|^(counter)?point$|^policy brief$|^poetry$|^comments?$"
                             r"|^(reply|response|rejoinder)$|^(book|media) notes?$|^announcements?$|^erratum$", re.I)


def is_article(item: dict, journal: str) -> bool:
    """A paper of any title length: a title that is no notice, front matter or book review, an author and a date."""
    raw = (item.get("title") or [""])[0]       # with its markup: a book review's title can open with ": <i>"
    if record_kind(raw) in HIDDEN_KINDS or (len(title_of(item)) < 20 and SHORT_FURNITURE.search(title_of(item))):
        return False
    return normalize_crossref(item, journal, min_title=1) is not None


def repair_date(paper: dict, day: str) -> None:
    """Replaces a publication date that only stands for a year or a month (the 1st, more than a week before the paper's
    feed_date `day`) with that day: OpenAlex dates every Econometrica paper 1 January."""
    stored = str(paper.get("published_date") or "")
    if stored.endswith("-01") and date.fromisoformat(stored) < date.fromisoformat(day) - timedelta(days=7):
        paper["published_date"], paper["published_year"] = day, int(day[:4])
