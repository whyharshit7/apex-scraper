# APEX Scraper

APEX is an async web scraper built for high-throughput, polite crawling and text corpus collection.

It is designed for cases where you want to:

- crawl a seed site with per-domain rate limiting
- collect cleaned page text for ML training or evaluation
- deduplicate pages by URL and content fingerprint
- export corpus-ready JSONL records with metadata

## Features

- Async crawling with `aiohttp`
- Per-domain token-bucket rate limiting
- Adaptive per-domain concurrency control
- Robots.txt support
- URL normalization and tracking-parameter stripping
- Content fingerprinting to skip duplicate pages
- Same-domain crawling mode
- Corpus-oriented JSONL export with full text and provenance metadata
- Default Wikipedia namespace filtering for non-article pages like `Wikipedia:` and `Category:`

## Install

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## Quick Start

Run the script directly:

```bash
python3 apex_scraper.py https://quotes.toscrape.com
```

That writes:

- `apex_results.json`: compact crawl summary
- `apex_corpus.jsonl`: corpus records with full text

## Use As A Corpus Collector

```python
from apex_scraper import ApexScraper

scraper = ApexScraper(
    ["https://en.wikipedia.org/wiki/Hinduism"],
    max_pages=500,
    max_depth=2,
    same_domain=True,
    respect_robots=True,
    min_words=200,
)

pages_written = scraper.scrape_to_jsonl("corpora/hinduism.jsonl")
print("pages written:", pages_written)
```

Each JSONL line includes:

- `url`
- `domain`
- `title`
- `status`
- `depth`
- `word_count`
- `link_count`
- `elapsed_ms`
- `content_id`
- `fetched_at`
- `text`

## Tuning Tips

- Raise `min_words` to drop navigation-heavy or thin pages.
- Keep `same_domain=True` when you want a focused corpus.
- Use `exclude_url_patterns` for site-specific junk pages or admin paths.
- Use `scrape_to_jsonl()` for larger crawls so you do not hold the whole corpus in memory.

## Notes For ML Use

- This scraper gives you text plus provenance metadata, but you are still responsible for checking licensing, terms of use, and dataset rights before training on collected content.
- Different sites need different filtering rules. Good corpus quality usually comes from tight domain selection plus a few custom URL filters.

## Requirements

- Python 3.10+
- `aiohttp`
- `lxml`
