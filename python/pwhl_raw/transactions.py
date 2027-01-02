"""The league's own transactions pages and roster-status news posts (thepwhl.com).

HockeyTech has neither: its ``transactions`` view lists a few signings and no injured reserve. Two files a season:

* ``pwhl/json/transactions/transactions_{end_year}.json``: every table of that season's transactions page (signings,
  trades, expansion) as printed, with each row's links (a player link holds the HockeyTech player id).
* ``pwhl/json/transactions/news_{end_year}.json``: every dated news post of the season with the sentences that speak
  of injured reserve, the reserve list or day-to-day players. Only those sentences are kept, never the article. A
  post without any stays in the list with none, so the next run reads only the posts it has not seen.

The 2024-25 page has lost its signings table (only the two trades are left), and the Wayback Machine has no copy.
"""

from __future__ import annotations

import calendar
import json
import re
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import requests
from lxml import html

SITE = "https://www.thepwhl.com/en"
OUT = "json/transactions"
FIRST_SEASON = 2024
HEADERS = {"User-Agent": "Mozilla/5.0"}
WORKERS = 4
MONTHS = {
    m: i
    for i, m in enumerate(
        "january february march april may june july august september october november december".split(), 1
    )
}
# Typed by hand, so in many shapes: /en/news/2026/january/09/slug, /en/teams/<team>/news/2026/...,
# /en/news/teams/<team>/2026/..., and a few with no slash after the day.
POST_URL = re.compile(r"/en/(?=.*\bnews/).*?/(\d{4})/([a-z]+)/(\d{1,2})(?=[/A-Z])")
STATUS = re.compile(
    r"\bLTIR\b|injur(?:ed|y)[\s-]+reserve|reserve player|day[\s-]to[\s-]day|activat(?:ed|es|ion)\b.*\b(?:roster|reserve)",
    re.I,
)


def season_label(season: int) -> str:
    return f"{season - 1}-{season % 100:02d}"


def _get(url: str, tries: int = 3) -> requests.Response:
    """The answer, whatever its status below 500; a dead connection or a 5xx/429 is tried again, then raised."""
    for i in range(tries):
        try:
            r = requests.get(url, headers=HEADERS, timeout=40)
            if r.status_code < 500 and r.status_code != 429:
                return r
            error: Exception = requests.HTTPError(f"HTTP {r.status_code} {url}")
        except requests.RequestException as exc:
            error = exc
        time.sleep(2 * (i + 1))
    raise error


def _text(el) -> str:
    """Text of an element, one line per ``<br>``."""
    for br in el.xpath(".//br"):
        br.tail = "\n" + (br.tail or "")
    lines = (re.sub(r"[^\S\n]+", " ", line).strip() for line in el.text_content().split("\n"))
    return "\n".join(line for line in lines if line)


def _document(page: str):
    doc = html.fromstring(page)
    for el in doc.xpath("//script|//style|//nav|//header|//footer"):
        el.drop_tree()
    return doc


def parse_tables(page: str) -> list[dict]:
    """Every table: the h2 above it, the last heading above it, the column names, the rows as printed and their links."""
    tables = []
    for table in _document(page).xpath("//table"):
        rows = [[_text(cell) for cell in tr.xpath("./th|./td")] for tr in table.xpath(".//tr")]
        links = [[str(a) for a in tr.xpath(".//a/@href")] for tr in table.xpath(".//tr")]
        heads = [_text(h) for h in table.xpath("preceding::h2|preceding::h3|preceding::h4|preceding::h5")]
        h2 = [_text(h) for h in table.xpath("preceding::h2")]
        if len(rows) > 1:
            tables.append(
                {
                    "section": next((h for h in reversed(h2) if h), None),
                    "heading": next((h for h in reversed(heads) if h), None),
                    "columns": rows[0],
                    "rows": rows[1:],
                    "links": links[1:],
                }
            )
    return tables


def fetch_transactions(season: int) -> dict:
    """The season's page: its own address, or the undated one while it is the current season."""
    label = season_label(season)
    url = f"{SITE}/transactions-{label}"
    r = _get(url)
    if r.status_code == 404:
        url = f"{SITE}/transactions"
        r = _get(url)
        if label not in html.fromstring(r.text).text_content():
            raise ValueError(f"{url} is not about {label}")
    r.raise_for_status()
    tables = parse_tables(r.text)
    if not tables:
        raise ValueError(f"no table on {url}")
    return {"season": season, "url": url, "tables": tables}


def post_date(url: str) -> str | None:
    """The date in a post's address; a day past the month's end (one says June 31) is its last day."""
    m = POST_URL.search(url)
    if not m or m[2] not in MONTHS:
        return None
    year, month = int(m[1]), MONTHS[m[2]]
    return f"{year}-{month:02d}-{min(int(m[3]), calendar.monthrange(year, month)[1]):02d}"


def season_of(date: str) -> int:
    """END year; a season's news starts in July."""
    return int(date[:4]) + (int(date[5:7]) >= 7)


def _sentences(text: str) -> list[str]:
    """Sentences and lines, but a roster list ("LTIR (2):" and the names under it) stays one piece."""
    out = []
    for block in re.split(r"\n(?=[A-Za-z ]+\(\d+\))", text):
        if re.match(r"[A-Za-z ]+\(\d+\)", block):
            out.append(block.replace("\n", "; "))
        else:
            out += re.split(r"(?<=[.!?”\"])\s+(?=[A-ZÀ-Ž“\"])|\n", block)
    return out


def parse_post(page: str) -> dict:
    doc = _document(page)
    title = next((t for t in map(_text, doc.xpath("//h1")) if t), None)
    sentences = []
    for p in doc.xpath("//p|//li"):
        for s in _sentences(_text(p)):
            if STATUS.search(s) and s not in sentences:
                sentences.append(s)
    return {"title": title, "sentences": sentences}


def fetch_posts(season: int, seen: list[dict]) -> tuple[list[dict], list[str]]:
    """Every post of the season, reading only the new ones, and the addresses that failed."""
    sitemap = _get(f"{SITE}/sitemap.xml")
    sitemap.raise_for_status()
    dated = {u: d for u in re.findall(r"<loc>([^<]+)</loc>", sitemap.text) if (d := post_date(u))}
    if not dated:
        raise ValueError("no news post in the sitemap")
    known = {p["url"] for p in seen}
    todo = sorted(u for u, d in dated.items() if season_of(d) == season and u not in known)

    def read(url: str) -> dict | None:
        try:
            r = _get(url)
            if r.status_code == 404:  # the sitemap lists a few posts that are gone
                return {"url": url, "date": dated[url], "title": None, "sentences": []}
            r.raise_for_status()
            return {"url": url, "date": dated[url], **parse_post(r.text)}
        except Exception as exc:  # noqa: BLE001 - named, counted, and read again on the next run
            print(f"FAILED {url}: {type(exc).__name__}: {exc}")
            return None

    with ThreadPoolExecutor(WORKERS) as pool:
        new = list(pool.map(read, todo))
    failed = [u for u, p in zip(todo, new) if p is None]
    return sorted([*seen, *filter(None, new)], key=lambda p: (p["date"], p["url"])), failed


def capture(season: int, out: str | Path = "pwhl") -> int:
    """Write both files of a season; return how many parts failed. What was saved before is never removed."""
    folder = Path(out) / OUT
    folder.mkdir(parents=True, exist_ok=True)
    failed = 0
    path = folder / f"transactions_{season}.json"
    try:
        page = fetch_transactions(season)
        rows = sum(len(t["rows"]) for t in page["tables"])
        before = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {"tables": []}
        if rows < 0.9 * (had := sum(len(t["rows"]) for t in before["tables"])):
            raise ValueError(f"the page has {rows} rows, {had} are saved; keeping those")
        _write(path, page)
        print(f"{season}: {len(page['tables'])} tables, {rows} rows")
    except Exception as exc:  # noqa: BLE001 - the posts are still read
        failed += 1
        print(f"::error ::{season} transactions page: {type(exc).__name__}: {exc}")
    path = folder / f"news_{season}.json"
    try:
        seen = json.loads(path.read_text(encoding="utf-8")) if path.exists() else []
        posts, bad = fetch_posts(season, seen)
        _write(path, posts)
        failed += len(bad)
        print(f"{season}: {len(posts)} posts ({len(posts) - len(seen)} new, {len(bad)} failed)")
    except Exception as exc:  # noqa: BLE001
        failed += 1
        print(f"::error ::{season} news posts: {type(exc).__name__}: {exc}")
    return failed


def _write(path: Path, body) -> None:
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(body, ensure_ascii=False, indent=1) + "\n", encoding="utf-8", newline="\n")
    tmp.replace(path)
