#!/usr/bin/env python3
"""Download CISA Cybersecurity Advisories (AAyy-ddd) and build the report corpus.

Two phases, so parsing can be re-run without hitting the website again:

1. download: the advisories listed in data/cisa_reports.tsv (committed) are
   downloaded; --update-list takes the list from the CISA sitemap instead and
   rewrites that file. Each page
   is stored as raw HTML in data/raw/cisa/<id>.html.gz with a sidecar
   <id>.meta.json (URL, HTTP status, download time). Pages already on disk are
   skipped unless --refresh is given.
2. build: the article body of every stored page is converted to plain text
   (paragraphs separated by blank lines, list items prefixed with "- ", table
   rows joined by " | ") and written to data/corpus/reports.jsonl, one report
   per line, together with data/corpus/manifest.json.

Usage:
    python scripts/data/download_cisa.py                 # download + build
    python scripts/data/download_cisa.py --limit 20      # first 20 only (testing)
    python scripts/data/download_cisa.py --build-only    # re-parse stored HTML
"""
from __future__ import annotations

import argparse
import datetime as dt
import gzip
import hashlib
import json
import re
import sys
import time
import urllib.robotparser
from pathlib import Path

import requests
from bs4 import BeautifulSoup, Comment, NavigableString, Tag

BASE = "https://www.cisa.gov"
SITEMAP_INDEX = f"{BASE}/sitemap.xml"
ADVISORY_RE = re.compile(r"^https://www\.cisa\.gov/news-events/cybersecurity-advisories/(aa\d{2}-\d{3}[a-z])$")
# CISA's firewall rejects custom browser-like agents but accepts the default python-requests one
USER_AGENT = f"python-requests/{requests.__version__} research-corpus-downloader/1.0"
SCRIPT_VERSION = "1.0"

ROOT = Path(__file__).resolve().parents[2]
RAW_DIR = ROOT / "data" / "raw" / "cisa"
CORPUS_DIR = ROOT / "data" / "corpus"
PINNED_LIST = ROOT / "data" / "cisa_reports.tsv"   # committed: which advisories make up the corpus
ADVISORY_URL = f"{BASE}/news-events/cybersecurity-advisories"


def now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat()


# --------------------------------------------------------------------------- download

class Client:
    def __init__(self, delay: float, retries: int = 4):
        self.session = requests.Session()
        self.session.headers["User-Agent"] = USER_AGENT
        self.delay = delay
        self.retries = retries
        self._last = 0.0
        self.robots = urllib.robotparser.RobotFileParser(f"{BASE}/robots.txt")
        self.robots.read()

    def get(self, url: str) -> requests.Response:
        if not self.robots.can_fetch(USER_AGENT, url):
            raise PermissionError(f"robots.txt disallows {url}")
        for attempt in range(self.retries + 1):
            wait = self.delay - (time.monotonic() - self._last)
            if wait > 0:
                time.sleep(wait)
            self._last = time.monotonic()
            try:
                r = self.session.get(url, timeout=30)
            except requests.RequestException as e:
                err = e
            else:
                if r.status_code not in (429, 500, 502, 503, 504):
                    return r
                err = RuntimeError(f"HTTP {r.status_code}")
            backoff = 2 ** attempt * 2
            print(f"  ! {url}: {err}, retry in {backoff}s", file=sys.stderr)
            time.sleep(backoff)
        raise RuntimeError(f"giving up on {url}: {err}")


def list_advisories(client: Client) -> list[tuple[str, str]]:
    """Return sorted [(report_id, url)] of all Cybersecurity Advisories in the sitemap."""
    index = client.get(SITEMAP_INDEX)
    index.raise_for_status()
    sitemaps = re.findall(r"<loc>([^<]+)</loc>", index.text)
    found: dict[str, str] = {}
    for sm in sitemaps:
        page = 1
        while True:
            url = sm if page == 1 else f"{sm}?page={page}"
            r = client.get(url)
            if r.status_code != 200:
                break
            locs = re.findall(r"<loc>([^<]+)</loc>", r.text)
            # a sitemap may itself be an index of pages
            if "<sitemapindex" in r.text:
                sitemaps.extend(locs)
                break
            for loc in locs:
                m = ADVISORY_RE.match(loc.strip())
                if m:
                    found[m.group(1)] = m.group(0)
            if 'page=' not in r.text or not locs:
                break
            page += 1
    return sorted(found.items())


def download(client: Client, items: list[tuple[str, str]], refresh: bool) -> list[dict]:
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    failures = []
    for i, (rid, url) in enumerate(items, 1):
        html_path = RAW_DIR / f"{rid}.html.gz"
        meta_path = RAW_DIR / f"{rid}.meta.json"
        if html_path.exists() and meta_path.exists() and not refresh:
            continue
        print(f"[{i}/{len(items)}] {url}")
        try:
            r = client.get(url)
        except Exception as e:  # noqa: BLE001 - keep going, report at the end
            failures.append({"id": rid, "url": url, "error": str(e)})
            continue
        if r.status_code != 200:
            failures.append({"id": rid, "url": url, "error": f"HTTP {r.status_code}"})
            continue
        html_path.write_bytes(gzip.compress(r.content))
        meta_path.write_text(json.dumps({
            "id": rid,
            "url": url,
            "final_url": r.url,
            "http_status": r.status_code,
            "downloaded_at": now_iso(),
            "html_sha256": hashlib.sha256(r.content).hexdigest(),
        }, indent=2))
    return failures


# --------------------------------------------------------------------------- parsing

BLOCK_TAGS = {
    "address", "article", "aside", "blockquote", "dd", "details", "div", "dl", "dt",
    "figcaption", "figure", "footer", "h1", "h2", "h3", "h4", "h5", "h6", "header",
    "hr", "li", "main", "nav", "ol", "p", "section", "summary", "table", "tbody",
    "thead", "tfoot", "ul", "caption",
}
SKIP_TAGS = {"script", "style", "noscript", "svg", "button", "form", "iframe", "img"}
WS_RE = re.compile(r"\s+")


def _norm(s: str) -> str:
    return WS_RE.sub(" ", s.replace("\xa0", " ")).strip()


class TextExtractor:
    """Turn an HTML subtree into paragraphs, keeping inline text intact.

    Inline elements (links, <strong>, ...) are concatenated without inserting
    separators, so sentences stay verbatim; this matters for the validator's
    "evidence must appear verbatim in the chunk" check.
    """

    def __init__(self):
        self.lines: list[str] = []
        self.buf: list[str] = []

    def flush(self):
        text = _norm("".join(self.buf))
        self.buf = []
        if text:
            self.lines.append(text)

    def walk(self, el: Tag):
        for child in el.children:
            if isinstance(child, Comment):
                continue
            if isinstance(child, NavigableString):
                self.buf.append(str(child))
                continue
            if not isinstance(child, Tag) or child.name in SKIP_TAGS:
                continue
            name = child.name
            if name == "br":
                self.flush()
            elif name == "tr":
                self.flush()
                cells = [_norm(c.get_text(" ")) for c in child.find_all(["td", "th"], recursive=False)]
                if any(cells):
                    self.lines.append(" | ".join(cells))
            elif name == "pre":
                self.flush()
                text = child.get_text().strip("\n")
                if text.strip():
                    self.lines.append(text)
            elif name in BLOCK_TAGS or re.fullmatch(r"h[1-6]", name):
                self.flush()
                start = len(self.lines)
                self.walk(child)
                self.flush()
                if len(self.lines) > start:
                    if name == "li":
                        self.lines[start] = "- " + self.lines[start]
                    elif re.fullmatch(r"h[1-6]", name):
                        self.lines[start] = "#" * int(name[1]) + " " + self.lines[start]
            else:
                self.walk(child)

    @classmethod
    def extract(cls, el: Tag) -> str:
        ex = cls()
        ex.walk(el)
        ex.flush()
        return "\n\n".join(ex.lines)


DISCLAIMER_RE = re.compile(r"This product is provided subject to this", re.I)


def parse_advisory(html: str) -> dict:
    soup = BeautifulSoup(html, "html.parser")

    title_el = soup.select_one(".c-page-title__title") or soup.select_one("h1")
    title = _norm(title_el.get_text()) if title_el else ""

    def field(name: str) -> Tag | None:
        return soup.select_one(f".c-page-title .c-field--name-field-{name} .c-field__content")

    revised_el = field("last-updated")
    revised_time = revised_el.find("time") if revised_el else None
    code_el = field("alert-code")
    kind_el = soup.select_one(".c-page-title__meta")
    topics = [_norm(a.get_text()) for a in soup.select(".c-page-title__topic a")]

    main = soup.select_one(".l-full__main")
    if main is None:
        raise ValueError("article body (.l-full__main) not found")
    for sec in main.find_all(class_="l-page-section--rich-text"):
        if DISCLAIMER_RE.search(sec.get_text()) and len(sec.get_text()) < 500:
            sec.decompose()

    links = [a["href"] for a in main.select("a[href]")]
    abs_links = [BASE + h if h.startswith("/") else h for h in links]
    own = lambda ext: next((u for u in abs_links if "cisa.gov/sites/default/files/" in u and u.lower().split("?")[0].endswith(ext)), None)  # noqa: E731

    return {
        "title": title,
        "advisory_type": _norm(kind_el.get_text()) if kind_el else None,
        "alert_code": _norm(code_el.get_text()) if code_el else None,
        "last_revised": revised_time["datetime"][:10] if revised_time and revised_time.has_attr("datetime") else None,
        "topics": topics,
        "pdf_url": own(".pdf"),
        "stix_url": own(".xml") or own(".json"),
        "text": TextExtractor.extract(main),
    }


def release_date_from_code(rid: str) -> str | None:
    """AA23-025A -> 2023-01-25 (CISA alert codes encode year and day of year)."""
    m = re.match(r"aa(\d{2})-(\d{3})", rid)
    if not m:
        return None
    year, doy = 2000 + int(m.group(1)), int(m.group(2))
    try:
        return (dt.date(year, 1, 1) + dt.timedelta(days=doy - 1)).isoformat()
    except ValueError:
        return None


def read_pinned() -> dict[str, str]:
    """report_id -> text_sha256 from the committed list (empty if missing)."""
    if not PINNED_LIST.exists():
        return {}
    pinned = {}
    for line in PINNED_LIST.read_text().splitlines():
        if line.startswith("#") or line.startswith("report_id") or not line.strip():
            continue
        rid, sha, *_ = line.split("\t")
        pinned[rid] = sha
    return pinned


def write_pinned(reports: list[dict]) -> None:
    lines = [
        "# Pinned CISA advisory list (scripts/data/download_cisa.py). text_sha256 = hash of the extracted text at download time;",
        "# a different hash on re-download means CISA revised the page.",
        "report_id\ttext_sha256\tdownloaded_at",
        *(f"{r['report_id']}\t{r['text_sha256']}\t{r['downloaded_at']}" for r in reports),
    ]
    PINNED_LIST.write_text("\n".join(lines) + "\n")
    print(f"pinned list updated: {PINNED_LIST.relative_to(ROOT)} ({len(reports)} reports)")


def build(min_chars: int, limit: int | None, failures: list[dict], only: dict | None = None) -> list[dict]:
    CORPUS_DIR.mkdir(parents=True, exist_ok=True)
    metas = sorted(RAW_DIR.glob("*.meta.json"))
    reports, skipped = [], []
    for meta_path in metas:
        meta = json.loads(meta_path.read_text())
        rid = meta["id"]
        if only and rid not in only:
            continue
        html = gzip.decompress((RAW_DIR / f"{rid}.html.gz").read_bytes()).decode("utf-8", "replace")
        try:
            parsed = parse_advisory(html)
        except Exception as e:  # noqa: BLE001
            skipped.append({"id": rid, "reason": f"parse error: {e}"})
            continue
        if len(parsed["text"]) < min_chars:
            skipped.append({"id": rid, "reason": f"text shorter than {min_chars} chars ({len(parsed['text'])})"})
            continue
        text = parsed.pop("text")
        reports.append({
            "report_id": rid,
            **parsed,
            "release_date": release_date_from_code(rid),
            "source_url": meta["url"],
            "downloaded_at": meta["downloaded_at"],
            "html_sha256": meta["html_sha256"],
            "text_sha256": hashlib.sha256(text.encode()).hexdigest(),
            "n_chars": len(text),
            "text": text,
        })
    if limit:
        reports = reports[:limit]

    out = CORPUS_DIR / "reports.jsonl"
    with out.open("w", encoding="utf-8") as f:
        for r in reports:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")

    dates = sorted(r["downloaded_at"] for r in reports)
    manifest = {
        "source": "CISA Cybersecurity Advisories",
        "source_index": SITEMAP_INDEX,
        "terms_of_use": "https://www.cisa.gov/privacy-policy (public U.S. government information)",
        "script": "scripts/data/download_cisa.py",
        "script_version": SCRIPT_VERSION,
        "built_at": now_iso(),
        "downloaded_from": dates[0] if dates else None,
        "downloaded_to": dates[-1] if dates else None,
        "n_reports": len(reports),
        "total_chars": sum(r["n_chars"] for r in reports),
        "min_chars": min_chars,
        "skipped": skipped,
        "download_failures": failures,
        "reports": [{k: r[k] for k in ("report_id", "alert_code", "title", "release_date", "source_url", "downloaded_at", "text_sha256", "n_chars")} for r in reports],
    }
    (CORPUS_DIR / "manifest.json").write_text(json.dumps(manifest, indent=2, ensure_ascii=False))
    print(f"wrote {len(reports)} reports ({manifest['total_chars']:,} chars) to {out.relative_to(ROOT)}; "
          f"skipped {len(skipped)}, download failures {len(failures)}")
    return reports


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--limit", type=int, help="keep at most N advisories (newest first are NOT preferred; ordered by code)")
    ap.add_argument("--since-year", type=int, default=2018, help="only advisories from this year on (default 2018)")
    ap.add_argument("--delay", type=float, default=1.5, help="seconds between requests (default 1.5)")
    ap.add_argument("--min-chars", type=int, default=1500, help="drop pages with less body text (default 1500)")
    ap.add_argument("--refresh", action="store_true", help="re-download pages already on disk")
    ap.add_argument("--build-only", action="store_true", help="do not download, only rebuild the corpus")
    ap.add_argument("--update-list", action="store_true",
                    help=f"take the advisory list from the CISA sitemap instead of {PINNED_LIST.name}, "
                         "and rewrite the pinned list afterwards")
    args = ap.parse_args()

    pinned = read_pinned()
    failures: list[dict] = []
    if not args.build_only:
        client = Client(delay=args.delay)
        if args.update_list or not pinned:
            items = list_advisories(client)
            items = [(rid, url) for rid, url in items if 2000 + int(rid[2:4]) >= args.since_year]
            print(f"sitemap lists {len(items)} advisories since {args.since_year}")
        else:
            items = [(rid, f"{ADVISORY_URL}/{rid}") for rid in pinned]
            print(f"{len(items)} advisories from {PINNED_LIST.relative_to(ROOT)}")
        if args.limit:
            items = items[:args.limit]
        failures = download(client, items, args.refresh)
    reports = build(args.min_chars, args.limit, failures, None if args.update_list else pinned)

    if args.update_list or not pinned:
        write_pinned(reports)
    else:
        changed = [r["report_id"] for r in reports if pinned.get(r["report_id"]) not in (None, r["text_sha256"])]
        if changed:
            print(f"WARNING: {len(changed)} reports differ from the pinned text hash (page revised by CISA "
                  f"or extraction changed): {', '.join(changed)}", file=sys.stderr)


if __name__ == "__main__":
    main()
