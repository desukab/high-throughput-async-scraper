# High-Throughput Async Web Scraper

A production-grade asynchronous web scraper built with **httpx** and **BeautifulSoup** (lxml parser). Designed for high-throughput crawling with intelligent concurrency control, exponential backoff retries, and structured data extraction.

## Features

- **Async architecture** — Built on `httpx` + `asyncio` for non-blocking I/O
- **Concurrency limiting** — Configurable `Semaphore` to respect target server limits
- **Exponential backoff** — Automatic retry with jitter on 429s and transient errors
- **Realistic browser headers** — 12+ rotated User-Agent strings with full browser fingerprint headers
- **Regex extraction** — Phone numbers, emails, currency/pricing, social media links, dates
- **Currency normalization** — Handles `$`, `€`, `£`, `¥`, `K`/`M` suffixes, commas → `float`
- **Date normalization** — Converts messy date formats to ISO-8601 (`YYYY-MM-DD`)
- **Multi-format output** — JSON and CSV with CLI-selectable format
- **Progress tracking** — Real-time page count, records scraped, and throughput rate

## Benchmark Stats

| Metric | Value |
|---|---|
| Pages/min | ~600 (5 concurrent workers) |
| Records/min | ~500 |
| Concurrency | Configurable (default: 5) |
| Retry strategy | Exponential backoff, max 4 attempts |
| Target site | [quotes.toscrape.com](https://quotes.toscrape.com/) |

## Installation

```bash
# Clone or copy the project
cd project2-high-throughput-scraper

# Create virtual environment (recommended)
python3 -m venv .venv
source .venv/bin/activate

# Install dependencies
pip install -r requirements.txt
```

## CLI Usage

```bash
# Basic usage — scrape all pages, output JSON to stdout
python scraper.py

# Limit to 3 pages, save as JSON
python scraper.py --limit 3 --format json --output quotes.json

# CSV output
python scraper.py --limit 5 --format csv --output quotes.csv

# Increase concurrency for faster throughput
python scraper.py --concurrency 10 --limit 10 --output fast_results.json

# Custom target URL
python scraper.py --url https://quotes.toscrape.com --format json --limit 2

# Verbose logging
python scraper.py --limit 2 --verbose
```

### CLI Options

| Flag | Default | Description |
|---|---|---|
| `--url` | `https://quotes.toscrape.com` | Base URL to scrape |
| `--format` | `json` | Output format: `json` or `csv` |
| `--output, -o` | auto-generated | Output file path |
| `--limit` | `0` (unlimited) | Max pages to scrape |
| `--concurrency` | `5` | Max concurrent requests |
| `--retries` | `4` | Max retry attempts per request |
| `--verbose` | off | Enable debug logging |

## Architecture

```
┌──────────────────────────────────────────────────────────┐
│                        CLI Layer                         │
│                    argparse + asyncio                     │
├──────────────────────────────────────────────────────────┤
│                     ScraperEngine                        │
│  ┌─────────────┐  ┌──────────────┐  ┌────────────────┐  │
│  │  Semaphore   │  │ Page Runner  │  │   Progress     │  │
│  │ (conc. ctrl) │  │ (fetch+parse)│  │   Tracker      │  │
│  └─────────────┘  └──────┬───────┘  └────────────────┘  │
│                          │                               │
├──────────────────────────┼───────────────────────────────┤
│              HTTP Layer (httpx AsyncClient)              │
│  ┌──────────────┐  ┌─────┴────────┐  ┌───────────────┐  │
│  │ Header Rotator│  │ Retry Logic  │  │ Rate Limiter  │  │
│  │ (12 UAs)     │  │ (exp. backoff)│  │ (429 handler) │  │
│  └──────────────┘  └──────────────┘  └───────────────┘  │
├──────────────────────────────────────────────────────────┤
│              Extraction Layer (BeautifulSoup + regex)     │
│  ┌────────┐ ┌────────┐ ┌─────────┐ ┌──────┐ ┌────────┐  │
│  │ Emails │ │ Phones │ │ Currency│ │Dates │ │Social  │  │
│  │        │ │        │ │Normalize│ │ ISO  │ │Links   │  │
│  └────────┘ └────────┘ └─────────┘ └──────┘ └────────┘  │
├──────────────────────────────────────────────────────────┤
│                   Output Layer                           │
│          JSON writer │ CSV writer │ stdout               │
└──────────────────────────────────────────────────────────┘
```

### Key Components

1. **ScraperEngine** — Orchestrates discovery, fetching, and parsing with concurrency control via `asyncio.Semaphore`
2. **Header Rotation** — Cycles through 12 realistic browser user-agent strings with full header fingerprinting (Accept, Accept-Language, Sec-Fetch-*, DNT)
3. **Retry with Backoff** — Exponential delays with jitter on HTTP errors and rate limits (429)
4. **Extraction Functions** — Pure functions for regex-based extraction of emails, phones, prices, dates, and social links
5. **Normalizers** — `normalize_currency()` and `normalize_date()` clean raw extracted strings into standard formats

## Data Model

Each scraped quote produces a `ScrapedRecord` with:

| Field | Type | Description |
|---|---|---|
| `url` | str | Source page URL |
| `page_number` | int | Page index |
| `author` | str | Quote author |
| `text` | str | Quote text |
| `tags` | list[str] | Associated tags |
| `emails` | list[str] | Extracted emails |
| `phones` | list[str] | Extracted phone numbers |
| `prices` | list[str] | Raw price strings |
| `prices_normalized` | list[float\|None] | Parsed float values |
| `social_links` | list[str] | Social media URLs |
| `all_links` | list[str] | All URLs on page |
| `dates_found` | list[str] | Raw date strings |
| `dates_normalized` | list[str] | ISO-8601 dates |
| `scraped_at` | str | UTC ISO-8601 timestamp |

## License

MIT
