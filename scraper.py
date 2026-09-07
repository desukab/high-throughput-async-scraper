#!/usr/bin/env python3
"""
High-Throughput Async Web Scraper
=================================
Production-grade async scraper using httpx + BeautifulSoup (lxml).
Features: concurrency limiting, retry with backoff, regex extraction,
currency normalization, date parsing, and multi-format output.

Target: https://quotes.toscrape.com/ (demo)
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import io
import json
import logging
import random
import re
import sys
import time
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

import httpx
from bs4 import BeautifulSoup, Tag

# HTML parser: prefer lxml (fast C-based) with graceful fallback
try:
    import lxml  # noqa: F401
    HTML_PARSER: str = "lxml"
except ImportError:
    HTML_PARSER = "html.parser"

# Can we receive/compress brotli responses? httpx only auto-decodes "br"
# when the optional `brotli` dependency is present.
try:
    import brotli  # type: ignore  # noqa: F401
    SUPPORTS_BROTLI: bool = True
except ImportError:
    SUPPORTS_BROTLI = False

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("scraper")

if HTML_PARSER == "html.parser" or not SUPPORTS_BROTLI:
    log.warning(
        "Optional deps missing (lxml/brotli) — using built-in fallbacks. "
        "Install requirements.txt for maximum throughput."
    )

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

USER_AGENTS: list[str] = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:126.0) Gecko/20100101 Firefox/126.0",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10.15; rv:126.0) Gecko/20100101 Firefox/126.0",
    "Mozilla/5.0 (X11; Linux x86_64; rv:126.0) Gecko/20100101 Firefox/126.0",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36 Edg/125.0.0.0",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.4 Safari/605.1.15",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36 OPR/110.0.0.0",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Mozilla/5.0 (X11; Ubuntu; Linux x86_64; rv:126.0) Gecko/20100101 Firefox/126.0",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/123.0.0.0 Safari/537.36",
]

DEFAULT_BASE_URL = "https://quotes.toscrape.com"
DEFAULT_LIMIT = 0  # 0 = no limit
DEFAULT_CONCURRENCY = 5
DEFAULT_RETRY_ATTEMPTS = 4
DEFAULT_RETRY_BASE_DELAY = 1.0

# Regex patterns
RE_EMAIL = re.compile(
    r"[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}",
)
RE_PHONE = re.compile(
    r"(?:\+?\d{1,3}[\s\-]?)?"
    r"(?:\(?\d{2,4}\)?[\s\-]?)"
    r"\d{3,4}[\s\-]?\d{3,4}",
)
RE_URL = re.compile(
    r"https?://[^\s<>\"']+",
    re.IGNORECASE,
)
RE_SOCIAL = re.compile(
    r"(?:https?://)?(?:www\.)?"
    r"(?:twitter\.com|x\.com|facebook\.com|linkedin\.com|instagram\.com|"
    r"github\.com|youtube\.com|tiktok\.com)/[^\s<>\"']+",
    re.IGNORECASE,
)
RE_PRICE = re.compile(
    r"(?:[$\u20ac\u00a3\u00a5])\s*[\d,]+(?:\.\d+)?"
    r"(?:[kKmM])?"
    r"|"
    r"[\d,]+(?:\.\d+)?\s*(?:USD|EUR|GBP|JPY)"
    r"|"
    r"(?:[$\u20ac\u00a3\u00a5])\s*[\d,]+(?:\.\d+)?",
)

# Messy date patterns (month names, slashes, dashes, ordinals, etc.)
RE_MONTH_TOKEN = re.compile(
    r"Jan(?:uary)?|Feb(?:ruary)?|Mar(?:ch)?|Apr(?:il)?|May|"
    r"Jun(?:e)?|Jul(?:y)?|Aug(?:ust)?|Sep(?:tember)?|Oct(?:ober)?|"
    r"Nov(?:ember)?|Dec(?:ember)?",
    re.IGNORECASE,
)

RE_DATE_MESSY = re.compile(
    r"(?:\d{1,2}[\s/\-\.]?"
    r"(?:Jan(?:uary)?|Feb(?:ruary)?|Mar(?:ch)?|Apr(?:il)?|May|"
    r"Jun(?:e)?|Jul(?:y)?|Aug(?:ust)?|Sep(?:tember)?|Oct(?:ober)?|"
    r"Nov(?:ember)?|Dec(?:ember)?)"
    r"[\s/\-\.]?\d{2,4})"
    r"|"
    r"(?:(?:Jan(?:uary)?|Feb(?:ruary)?|Mar(?:ch)?|Apr(?:il)?|May|"
    r"Jun(?:e)?|Jul(?:y)?|Aug(?:ust)?|Sep(?:tember)?|Oct(?:ober)?|"
    r"Nov(?:ember)?|Dec(?:ember)?)"
    r"[\s/\-\.]?\d{1,2}[\s/\-\.]?\d{2,4})",
    re.IGNORECASE,
)

MONTH_MAP: dict[str, int] = {
    "jan": 1, "feb": 2, "mar": 3, "apr": 4,
    "may": 5, "jun": 6, "jul": 7, "aug": 8,
    "sep": 9, "oct": 10, "nov": 11, "dec": 12,
}

# ---------------------------------------------------------------------------
# Data model
# ---------------------------------------------------------------------------

@dataclass
class ScrapedRecord:
    """Single extracted record from a page."""
    url: str = ""
    page_number: int = 0
    title: str = ""
    author: str = ""
    text: str = ""
    tags: List[str] = field(default_factory=list)
    emails: List[str] = field(default_factory=list)
    phones: List[str] = field(default_factory=list)
    prices: List[str] = field(default_factory=list)
    prices_normalized: List[Optional[float]] = field(default_factory=list)
    social_links: List[str] = field(default_factory=list)
    all_links: List[str] = field(default_factory=list)
    dates_found: List[str] = field(default_factory=list)
    dates_normalized: List[str] = field(default_factory=list)
    scraped_at: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)

# ---------------------------------------------------------------------------
# Extraction helpers
# ---------------------------------------------------------------------------

def normalize_currency(raw: str) -> Optional[float]:
    """Normalize a currency string into a float.

    Handles: $1,234.56, €5K, £1.2M, 49.99 USD, etc.
    """
    s = raw.strip()

    # Determine multiplier suffix
    multiplier = 1.0
    if s.upper().endswith("K"):
        multiplier = 1_000.0
        s = s[:-1]
    elif s.upper().endswith("M"):
        multiplier = 1_000_000.0
        s = s[:-1]

    # Strip currency symbols and codes
    s = re.sub(r"[$\u20ac\u00a3\u00a5]|USD|EUR|GBP|JPY", "", s, flags=re.IGNORECASE)
    s = s.strip()

    # Remove commas and parse
    s = s.replace(",", "")
    try:
        return float(s) * multiplier
    except ValueError:
        return None


def _parse_month_name(word: str) -> Optional[int]:
    """Map a month name/number to an integer (1-12)."""
    word = word.strip("., ").lower()
    if word.isdigit():
        m = int(word)
        return m if 1 <= m <= 12 else None
    return MONTH_MAP.get(word[:3])


def normalize_date(raw: str) -> Optional[str]:
    """Normalize messy date strings into ISO-8601 (YYYY-MM-DD).

    Handles numeric (12/25/1995, 2024-08-07, 25.12.1990) and
    month-name (May 2nd 2024, March 15, 2023, 25 Dec 1990) forms.
    """
    s = raw.strip().rstrip(".,;:!")
    if not s:
        return None

    # Strip ordinal suffixes (1st, 2nd, 3rd, 4th ...)
    s = re.sub(r"(\d+)(?:st|nd|rd|th)\b", r"\1", s, flags=re.IGNORECASE)

    # --- Numeric formats ---
    m = re.match(r"^(\d{1,4})[/\-\.](\d{1,2})[/\-\.](\d{1,4})$", s)
    if m:
        a, b, c = m.group(1), m.group(2), m.group(3)
        try:
            if len(a) == 4:          # YYYY-M-D (year first)
                year, month, day = int(a), int(b), int(c)
            elif len(c) == 4:        # M-D-YYYY or D-M-YYYY
                year = int(c)
                month, day = int(a), int(b)
                if month > 12:       # EU style D-M-YYYY
                    month, day = day, month
                if month > 12 or day > 31:
                    raise ValueError
            else:                    # 2-digit year, e.g. M-D-YY
                y = int(c)
                year = 2000 + y if y < 70 else 1900 + y
                month, day = int(a), int(b)
                if month > 12:
                    month, day = day, month
            d = datetime(year, month, day)
        except (ValueError, TypeError):
            return None
        return d.strftime("%Y-%m-%d")

    # Extract components: month name, day, year
    month_match = RE_MONTH_TOKEN.search(s)
    if not month_match:
        return None
    month = _parse_month_name(month_match.group(0))
    rest = s[:month_match.start()] + s[month_match.end():]
    if month is None:
        return None

    nums = re.findall(r"\d{1,4}", rest)
    if len(nums) < 2:
        return None

    # One number is the day, the other is the year
    n1, n2 = int(nums[0]), nums[1]
    if len(nums) >= 2 and len(str(n2)) == 4:
        day, year = n1, int(n2)
    elif len(str(n1)) == 4:
        year, day = n1, int(nums[1])
    else:
        # year = the 4-digit token if present, else assume current decade
        y = max(n1, int(n2))
        day = min(n1, int(n2))
        year = y if len(str(y)) == 4 else 2000 + y if y < 70 else 1900 + y

    try:
        d = datetime(year, month, day)
    except ValueError:
        return None
    return d.strftime("%Y-%m-%d")


def extract_emails(text: str) -> List[str]:
    """Extract unique email addresses from text."""
    return list({m.group(0) for m in RE_EMAIL.finditer(text)})


def extract_phones(text: str) -> List[str]:
    """Extract potential phone numbers from text."""
    return list({m.group(0).strip() for m in RE_PHONE.finditer(text) if len(m.group(0).strip()) >= 7})


def extract_prices(text: str) -> List[str]:
    """Extract price/currency strings from text."""
    return list({m.group(0).strip() for m in RE_PRICE.finditer(text)})


def extract_social_links(text: str, html: str) -> List[str]:
    """Extract social media URLs from text and href attributes."""
    from_text = RE_SOCIAL.findall(text)
    from_href = RE_SOCIAL.findall(html)
    combined = list({re.sub(r"[\"'>]", "", u) for u in from_text + from_href})
    return combined


def extract_dates(text: str) -> List[str]:
    """Extract messy date strings from text."""
    return list({m.group(0).strip() for m in RE_DATE_MESSY.finditer(text)})


def build_request_headers() -> dict[str, str]:
    """Build realistic browser request headers with rotated User-Agent."""
    ua = random.choice(USER_AGENTS)
    return {
        "User-Agent": ua,
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
        "Accept-Language": random.choice([
            "en-US,en;q=0.9",
            "en-GB,en;q=0.9",
            "en-US,en;q=0.9,fr;q=0.8",
            "en;q=0.9",
        ]),
        # Only advertise "br" when the transport can actually decode it.
        "Accept-Encoding": (
            "gzip, deflate, br" if SUPPORTS_BROTLI else "gzip, deflate"
        ),
        "Connection": "keep-alive",
        "Upgrade-Insecure-Requests": "1",
        "Sec-Fetch-Dest": "document",
        "Sec-Fetch-Mode": "navigate",
        "Sec-Fetch-Site": "none",
        "Sec-Fetch-User": "?1",
        "Cache-Control": random.choice(["no-cache", "max-age=0"]),
        "DNT": "1",
    }

# ---------------------------------------------------------------------------
# Parser
# ---------------------------------------------------------------------------

def parse_quotes_page(url: str, page_number: int, html: str) -> List[ScrapedRecord]:
    """Parse a quotes.toscrape.com page and return structured records."""
    soup = BeautifulSoup(html, HTML_PARSER)
    records: List[ScrapedRecord] = []
    now = datetime.now(timezone.utc).isoformat()

    for quote_div in soup.select("div.quote"):
        # Title / text
        text_el = quote_div.select_one("span.text")
        text = text_el.get_text(strip=True) if text_el else ""

        # Author
        author_el = quote_div.select_one("small.author")
        author = author_el.get_text(strip=True) if author_el else ""

        # Tags
        tag_els = quote_div.select("div.tags a.tag")
        tags = [t.get_text(strip=True) for t in tag_els]

        # Build plain-text version for regex extraction
        full_text = f"{text} {author} {' '.join(tags)}"

        # Regex-based extraction
        emails = extract_emails(html)
        phones = extract_phones(full_text)
        prices_raw = extract_prices(full_text)
        prices_normalized = [normalize_currency(p) for p in prices_raw]
        social_links = extract_social_links(full_text, html)
        all_links = list({a["href"] for a in soup.select("a[href]") if a.get("href", "").startswith("http")})
        dates_raw = extract_dates(full_text)
        dates_iso = [normalize_date(d) for d in dates_raw if normalize_date(d)]

        record = ScrapedRecord(
            url=url,
            page_number=page_number,
            title=author,
            author=author,
            text=text,
            tags=tags,
            emails=emails,
            phones=phones,
            prices=prices_raw,
            prices_normalized=prices_normalized,
            social_links=social_links,
            all_links=all_links,
            dates_found=dates_raw,
            dates_normalized=dates_iso,
            scraped_at=now,
        )
        records.append(record)

    return records

# ---------------------------------------------------------------------------
# Async scraper engine
# ---------------------------------------------------------------------------

class ScraperEngine:
    """Async scraper with concurrency limiting, retries, and progress tracking."""

    def __init__(
        self,
        base_url: str = DEFAULT_BASE_URL,
        concurrency: int = DEFAULT_CONCURRENCY,
        retry_attempts: int = DEFAULT_RETRY_ATTEMPTS,
        retry_base_delay: float = DEFAULT_RETRY_BASE_DELAY,
        limit: int = DEFAULT_LIMIT,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.concurrency = concurrency
        self.retry_attempts = retry_attempts
        self.retry_base_delay = retry_base_delay
        self.limit = limit
        self._semaphore: Optional[asyncio.Semaphore] = None
        self._records: List[ScrapedRecord] = []
        self._progress_count: int = 0
        self._total_pages: int = 0
        self._start_time: float = 0.0

    async def _fetch(self, client: httpx.AsyncClient, url: str) -> Optional[str]:
        """Fetch a URL with exponential backoff retry."""
        for attempt in range(1, self.retry_attempts + 1):
            try:
                headers = build_request_headers()
                response = await client.get(url, headers=headers, follow_redirects=True)
                if response.status_code == 429:
                    delay = self.retry_base_delay * (2 ** (attempt - 1)) + random.uniform(0, 1)
                    log.warning("429 rate-limited on %s, backing off %.1fs (attempt %d)", url, delay, attempt)
                    await asyncio.sleep(delay)
                    continue
                response.raise_for_status()
                return response.text
            except (httpx.HTTPStatusError, httpx.RequestError) as exc:
                delay = self.retry_base_delay * (2 ** (attempt - 1)) + random.uniform(0, 0.5)
                log.warning("Fetch error %s (attempt %d/%d): %s — retrying in %.1fs", url, attempt, self.retry_attempts, exc, delay)
                await asyncio.sleep(delay)

        log.error("Failed to fetch %s after %d attempts", url, self.retry_attempts)
        return None

    async def _fetch_and_parse(self, client: httpx.AsyncClient, url: str, page_num: int) -> List[ScrapedRecord]:
        """Fetch a page, parse it, and return records (respecting semaphore)."""
        async with self._semaphore:  # type: ignore
            html = await self._fetch(client, url)
            if html is None:
                return []
            records = parse_quotes_page(url, page_num, html)
            self._progress_count += 1
            elapsed = time.monotonic() - self._start_time
            rate = (self._progress_count / elapsed * 60) if elapsed > 0 else 0
            log.info(
                "Page %d fetched — %d records (total: %d, %.0f pages/min)",
                page_num, len(records), len(self._records) + len(records), rate,
            )
            return records

    def _get_next_page_url(self, html: str) -> Optional[str]:
        """Extract the 'next' page URL from the page."""
        soup = BeautifulSoup(html, HTML_PARSER)
        next_link = soup.select_one("li.next a[href]")
        if next_link and next_link.get("href"):
            href = next_link["href"]
            if href.startswith("http"):
                return href
            return f"{self.base_url}{href}"
        return None

    async def _discover_pages(self, client: httpx.AsyncClient) -> List[str]:
        """Discover all page URLs by following 'next' links (unless limit set)."""
        urls: List[str] = []
        current = f"{self.base_url}/"
        page = 1

        while current:
            if self.limit and page > self.limit:
                break
            urls.append(current)
            log.info("Discovered page %d: %s", page, current)

            html = await self._fetch(client, current)
            if html is None:
                break
            current = self._get_next_page_url(html)
            page += 1

        return urls

    async def run(self) -> List[ScrapedRecord]:
        """Execute the full scraping pipeline."""
        self._semaphore = asyncio.Semaphore(self.concurrency)
        self._start_time = time.monotonic()
        self._records = []
        self._progress_count = 0

        timeout = httpx.Timeout(30.0, connect=10.0)
        async with httpx.AsyncClient(timeout=timeout) as client:
            log.info("Discovering pages at %s ...", self.base_url)
            page_urls = await self._discover_pages(client)
            self._total_pages = len(page_urls)

            if not page_urls:
                log.error("No pages discovered.")
                return []

            log.info("Scraping %d pages with concurrency=%d ...", self._total_pages, self.concurrency)

            tasks = [
                self._fetch_and_parse(client, url, idx + 1)
                for idx, url in enumerate(page_urls)
            ]
            results = await asyncio.gather(*tasks, return_exceptions=True)

            for result in results:
                if isinstance(result, Exception):
                    log.error("Task exception: %s", result)
                elif isinstance(result, list):
                    self._records.extend(result)

        elapsed = time.monotonic() - self._start_time
        pages_per_min = (self._total_pages / elapsed * 60) if elapsed > 0 else 0
        records_per_min = (len(self._records) / elapsed * 60) if elapsed > 0 else 0

        log.info("=" * 60)
        log.info("Scraping complete!")
        log.info("  Total records : %d", len(self._records))
        log.info("  Total pages   : %d", self._total_pages)
        log.info("  Elapsed       : %.2fs", elapsed)
        log.info("  Pages/min     : %.0f", pages_per_min)
        log.info("  Records/min   : %.0f", records_per_min)
        log.info("=" * 60)

        return self._records

# ---------------------------------------------------------------------------
# Output writers
# ---------------------------------------------------------------------------

def write_json(records: List[ScrapedRecord], path: Path) -> None:
    """Write records to a JSON file."""
    data = [r.to_dict() for r in records]
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(data, fh, indent=2, ensure_ascii=False)
    log.info("Wrote %d records to %s", len(records), path)


def write_csv(records: List[ScrapedRecord], path: Path) -> None:
    """Write records to a CSV file. List fields are joined with '|'. """
    if not records:
        log.warning("No records to write to CSV.")
        return

    fieldnames = list(ScrapedRecord.__dataclass_fields__.keys())
    with open(path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        for record in records:
            row = record.to_dict()
            for key, value in row.items():
                if isinstance(value, list):
                    row[key] = "|".join(str(v) for v in value)
                elif value is None:
                    row[key] = ""
            writer.writerow(row)
    log.info("Wrote %d records to %s", len(records), path)

# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def build_parser() -> argparse.ArgumentParser:
    """Build the CLI argument parser."""
    parser = argparse.ArgumentParser(
        prog="scraper",
        description="High-Throughput Async Web Scraper",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "Examples:\n"
            "  python scraper.py --url https://quotes.toscrape.com --format json\n"
            "  python scraper.py --limit 3 --format csv --output results.csv\n"
            "  python scraper.py --url https://quotes.toscrape.com --format json --limit 10\n"
        ),
    )
    parser.add_argument(
        "--url",
        default=DEFAULT_BASE_URL,
        help=f"Base URL to scrape (default: {DEFAULT_BASE_URL})",
    )
    parser.add_argument(
        "--format",
        choices=["json", "csv"],
        default="json",
        help="Output format (default: json)",
    )
    parser.add_argument(
        "--output", "-o",
        default=None,
        help="Output file path (default: stdout if json, auto-generated if csv)",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=DEFAULT_LIMIT,
        help="Maximum number of pages to scrape (0 = unlimited)",
    )
    parser.add_argument(
        "--concurrency",
        type=int,
        default=DEFAULT_CONCURRENCY,
        help=f"Max concurrent requests (default: {DEFAULT_CONCURRENCY})",
    )
    parser.add_argument(
        "--retries",
        type=int,
        default=DEFAULT_RETRY_ATTEMPTS,
        help=f"Max retry attempts per request (default: {DEFAULT_RETRY_ATTEMPTS})",
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Enable verbose debug logging",
    )
    return parser


async def main_async(args: argparse.Namespace) -> int:
    """Async entry point."""
    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)

    engine = ScraperEngine(
        base_url=args.url,
        concurrency=args.concurrency,
        retry_attempts=args.retries,
        limit=args.limit,
    )

    records = await engine.run()

    if not records:
        log.warning("No records scraped.")
        return 1

    # Determine output path
    if args.output:
        out_path = Path(args.output)
    elif args.format == "csv":
        out_path = Path("scraper_output.csv")
    else:
        out_path = None  # stdout

    if out_path:
        if args.format == "json":
            write_json(records, out_path)
        else:
            write_csv(records, out_path)
    else:
        # Dump JSON to stdout
        data = [r.to_dict() for r in records]
        json.dump(data, sys.stdout, indent=2, ensure_ascii=False)
        sys.stdout.write("\n")

    return 0


def main() -> None:
    """Synchronous entry point."""
    parser = build_parser()
    args = parser.parse_args()
    exit_code = asyncio.run(main_async(args))
    sys.exit(exit_code)


if __name__ == "__main__":
    main()
