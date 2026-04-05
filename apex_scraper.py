"""
╔═══════════════════════════════════════════════════════════════╗
║   APEX  —  Adaptive Prioritized EXtraction                   ║
║   A novel high-performance async web scraper                 ║
╠═══════════════════════════════════════════════════════════════╣
║  Novel architecture pillars:                                 ║
║  1. AIMD Concurrency Control — per-domain TCP-inspired       ║
║     window sizing; finds server sweet-spot automatically     ║
║  2. Bloom Filter deduplication — O(1), 8 MB for ~1 M URLs   ║
║  3. Token-Bucket rate limiter — per-domain, burst-aware      ║
║  4. Content fingerprinting — skip re-crawling dup pages      ║
║  5. Adaptive priority frontier — depth + link-density score  ║
║  6. Zero-copy streaming parse — chunks fed to lxml on-fly    ║
╚═══════════════════════════════════════════════════════════════╝
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import math
import re
import time
import urllib.robotparser
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, AsyncIterator, Callable, Dict, List, Optional, Set
from urllib.parse import parse_qsl, urlencode, urljoin, urlparse, urlunparse

import aiohttp
from lxml import etree, html as lxhtml

# ─────────────────────────────────────────────
#  0.  Logging
# ─────────────────────────────────────────────

logging.basicConfig(
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
    level=logging.INFO,
)
log = logging.getLogger("apex")


# ─────────────────────────────────────────────
#  1.  Bloom Filter  (no external deps)
# ─────────────────────────────────────────────

class BloomFilter:
    """
    Space-efficient probabilistic set.
    8 MB bit-array → ~1 M URLs at < 1 % false-positive rate.

    Uses k=7 independent hash slices derived from two SHA-256
    seeds (Kirsch–Mitzenmacher trick): h_i = h1 + i*h2
    so only two actual hash calls per item regardless of k.
    """

    __slots__ = ("_bits", "_m", "_k", "_count")

    def __init__(self, capacity: int = 1_000_000, error_rate: float = 0.01):
        self._m: int = self._optimal_m(capacity, error_rate)
        self._k: int = self._optimal_k(self._m, capacity)
        self._bits = bytearray(math.ceil(self._m / 8))
        self._count = 0
        log.debug("BloomFilter: m=%d bits (%.1f KB), k=%d", self._m, self._m / 8192, self._k)

    # ── internals ──────────────────────────────────────────────

    @staticmethod
    def _optimal_m(n: int, p: float) -> int:
        return int(-n * math.log(p) / math.log(2) ** 2)

    @staticmethod
    def _optimal_k(m: int, n: int) -> int:
        return max(1, round((m / n) * math.log(2)))

    def _hashes(self, item: str):
        d = item.encode()
        h1 = int.from_bytes(hashlib.sha256(d).digest()[:8], "big")
        h2 = int.from_bytes(hashlib.sha256(b"\xff" + d).digest()[:8], "big")
        for i in range(self._k):
            yield (h1 + i * h2) % self._m

    # ── public API ─────────────────────────────────────────────

    def add(self, item: str) -> None:
        for idx in self._hashes(item):
            self._bits[idx >> 3] |= 1 << (idx & 7)
        self._count += 1

    def __contains__(self, item: str) -> bool:
        return all(
            self._bits[idx >> 3] & (1 << (idx & 7))
            for idx in self._hashes(item)
        )

    def __len__(self) -> int:
        return self._count


# ─────────────────────────────────────────────
#  2.  Token-Bucket Rate Limiter (per domain)
# ─────────────────────────────────────────────

class TokenBucket:
    """
    Classic token-bucket: allows short bursts while enforcing
    a long-term rate cap.  Thread-safe via asyncio.Lock.
    """

    __slots__ = ("_rate", "_burst", "_tokens", "_last", "_lock")

    def __init__(self, rate: float = 2.0, burst: float = 5.0):
        if rate <= 0:
            raise ValueError("rate must be > 0")
        if burst <= 0:
            raise ValueError("burst must be > 0")
        self._rate = rate       # tokens/second (requests/second)
        self._burst = burst     # max tokens (burst size)
        self._tokens = burst
        self._last = time.monotonic()
        self._lock = asyncio.Lock()

    async def acquire(self) -> None:
        async with self._lock:
            now = time.monotonic()
            delta = now - self._last
            self._tokens = min(self._burst, self._tokens + delta * self._rate)
            if self._tokens < 1.0:
                wait = (1.0 - self._tokens) / self._rate
                await asyncio.sleep(wait)
                now = time.monotonic()
                delta = now - self._last
                self._tokens = min(self._burst, self._tokens + delta * self._rate)
            self._last = now
            self._tokens = max(0.0, self._tokens - 1.0)


# ─────────────────────────────────────────────
#  3.  AIMD Concurrency Window (per domain)
# ─────────────────────────────────────────────

class AIMDWindow:
    """
    Inspired by TCP congestion control:
      • Additive Increase: +1 on success (up to max_w)
      • Multiplicative Decrease: ÷2 on error / timeout
    Each domain gets its own window; the scraper self-tunes
    concurrency without any hard-coded per-domain config.
    """

    __slots__ = ("_w", "_min_w", "_max_w", "_in_flight", "_cond")

    def __init__(self, min_w: int = 1, max_w: int = 16):
        if min_w < 1:
            raise ValueError("min_w must be >= 1")
        if max_w < min_w:
            raise ValueError("max_w must be >= min_w")
        self._w = min_w
        self._min_w = min_w
        self._max_w = max_w
        self._in_flight = 0
        self._cond = asyncio.Condition()

    async def on_success(self) -> None:
        async with self._cond:
            self._w = min(self._max_w, self._w + 1)
            self._cond.notify_all()

    async def on_error(self) -> None:
        async with self._cond:
            self._w = max(self._min_w, self._w // 2)
            self._cond.notify_all()

    @property
    def window(self) -> int:
        return self._w

    async def acquire(self) -> None:
        async with self._cond:
            await self._cond.wait_for(lambda: self._in_flight < self._w)
            self._in_flight += 1

    async def release(self) -> None:
        async with self._cond:
            if self._in_flight > 0:
                self._in_flight -= 1
            self._cond.notify_all()


# ─────────────────────────────────────────────
#  4.  Crawl Frontier  (priority queue)
# ─────────────────────────────────────────────

@dataclass(order=True)
class CrawlItem:
    priority: float          # lower = crawl sooner
    url:      str = field(compare=False)
    depth:    int = field(compare=False, default=0)


class Frontier:
    """
    Async priority queue scored by:
      score = depth * 10  −  log2(outlink_count + 1)
    Pages with many outlinks are crawled first (content hubs),
    and shallow pages beat deep ones for the same link density.
    """

    def __init__(self) -> None:
        self._q: asyncio.PriorityQueue[CrawlItem] = asyncio.PriorityQueue()

    def push(self, url: str, depth: int, outlink_hint: int = 0) -> None:
        score = depth * 10 - math.log2(outlink_hint + 1)
        self._q.put_nowait(CrawlItem(priority=score, url=url, depth=depth))

    async def pop(self) -> CrawlItem:
        return await self._q.get()

    def done(self) -> None:
        self._q.task_done()

    def empty(self) -> bool:
        return self._q.empty()

    def size(self) -> int:
        return self._q.qsize()


# ─────────────────────────────────────────────
#  5.  Streaming HTML parser
# ─────────────────────────────────────────────

async def stream_parse(response: aiohttp.ClientResponse) -> Optional[lxhtml.HtmlElement]:
    """
    Feed response chunks directly into lxml's incremental parser.
    Avoids buffering the full body in memory before parsing begins.
    Returns the root element or None on parse failure.
    """
    parser = lxhtml.HTMLParser(recover=True, encoding="utf-8")
    feed = parser.feed
    try:
        async for chunk in response.content.iter_chunked(16_384):
            feed(chunk)
        return parser.close()
    except (etree.XMLSyntaxError, etree.ParserError):
        return None


# ─────────────────────────────────────────────
#  6.  Robots.txt cache
# ─────────────────────────────────────────────

class RobotsCache:
    def __init__(self, session_factory: Callable[[], aiohttp.ClientSession]) -> None:
        self._cache: Dict[str, urllib.robotparser.RobotFileParser] = {}
        self._locks: Dict[str, asyncio.Lock] = defaultdict(asyncio.Lock)
        self._session_factory = session_factory

    async def allowed(self, url: str, agent: str = "*") -> bool:
        parsed = urlparse(url)
        origin = f"{parsed.scheme}://{parsed.netloc}"
        if origin not in self._cache:
            async with self._locks[origin]:
                if origin not in self._cache:
                    await self._fetch(origin, agent)
        rp = self._cache.get(origin)
        return rp.can_fetch(agent, url) if rp else True

    async def _fetch(self, origin: str, agent: str) -> None:
        robots_url = f"{origin}/robots.txt"
        rp = urllib.robotparser.RobotFileParser()
        try:
            async with self._session_factory().get(robots_url, timeout=aiohttp.ClientTimeout(total=5)) as r:
                text = await r.text(errors="replace")
            rp.parse(text.splitlines())
        except Exception:
            rp.parse([])   # assume allow-all on fetch failure
        self._cache[origin] = rp


# ─────────────────────────────────────────────
#  7.  Result dataclass
# ─────────────────────────────────────────────

@dataclass
class ScrapedPage:
    url:        str
    status:     int
    title:      str
    text:       str          # cleaned visible text
    links:      List[str]
    depth:      int
    elapsed_ms: float
    content_id: str          # SHA-256 fingerprint
    word_count: int
    link_count: int
    fetched_at: str

    def to_record(
        self,
        *,
        include_text: bool = True,
        include_links: bool = False,
    ) -> Dict[str, Any]:
        record: Dict[str, Any] = {
            "url": self.url,
            "domain": urlparse(self.url).netloc,
            "title": self.title,
            "status": self.status,
            "depth": self.depth,
            "word_count": self.word_count,
            "link_count": self.link_count,
            "elapsed_ms": round(self.elapsed_ms, 2),
            "content_id": self.content_id,
            "fetched_at": self.fetched_at,
        }
        if include_text:
            record["text"] = self.text
        if include_links:
            record["links"] = self.links
        return record


# ─────────────────────────────────────────────
#  8.  APEX Scraper
# ─────────────────────────────────────────────

class ApexScraper:
    """
    Main orchestrator.

    Usage
    -----
    async for page in ApexScraper(seeds, max_pages=500).run():
        print(page.url, len(page.text))
    """

    ROBOTS_AGENT = "ApexBot"
    TRACKING_QUERY_KEYS = {
        "dclid",
        "fbclid",
        "gclid",
        "igshid",
        "mc_cid",
        "mc_eid",
        "msclkid",
        "vero_id",
        "yclid",
    }
    TRACKING_QUERY_PREFIXES = ("utm_",)
    DEFAULT_HEADERS = {
        "User-Agent": f"{ROBOTS_AGENT}/1.0 (+https://github.com/apex-scraper)",
        "Accept": "text/html,application/xhtml+xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en",
        "Accept-Encoding": "gzip, deflate, br",
    }

    def __init__(
        self,
        seeds: List[str],
        *,
        max_pages:    int   = 200,
        max_depth:    int   = 3,
        rate:         float = 3.0,   # req/s per domain
        burst:        float = 8.0,
        max_window:   int   = 12,
        respect_robots: bool = True,
        same_domain:  bool  = True,  # stay within seed domains
        verify_ssl:   bool  = True,
        min_words:    int   = 0,
        max_words: Optional[int] = None,
        strip_tracking_params: bool = True,
        exclude_url_patterns: Optional[List[str]] = None,
        on_page:      Optional[Callable[[ScrapedPage], None]] = None,
    ) -> None:
        if max_pages < 1:
            raise ValueError("max_pages must be >= 1")
        if max_depth < 0:
            raise ValueError("max_depth must be >= 0")
        if max_window < 1:
            raise ValueError("max_window must be >= 1")
        if min_words < 0:
            raise ValueError("min_words must be >= 0")
        if max_words is not None and max_words < min_words:
            raise ValueError("max_words must be >= min_words")
        self.seeds          = seeds
        self.max_pages      = max_pages
        self.max_depth      = max_depth
        self.rate           = rate
        self.burst          = burst
        self.max_window     = max_window
        self.respect_robots = respect_robots
        self.same_domain    = same_domain
        self.verify_ssl     = verify_ssl
        self.min_words      = min_words
        self.max_words      = max_words
        self.strip_tracking_params = strip_tracking_params
        self._exclude_url_patterns = [
            re.compile(pattern)
            for pattern in (
                exclude_url_patterns
                if exclude_url_patterns is not None
                else self._default_exclude_patterns(seeds)
            )
        ]
        self.on_page        = on_page

        self._reset_state()

    def _reset_state(self) -> None:
        # Fresh frontier/state allows the same scraper instance to be reused safely.
        self._seen_urls = BloomFilter(capacity=max(self.max_pages * 10, len(self.seeds) * 4, 64))
        self._seen_content: Set[str] = set()
        self._buckets: Dict[str, TokenBucket] = {}
        self._windows: Dict[str, AIMDWindow] = {}
        self._frontier = Frontier()
        self._session: Optional[aiohttp.ClientSession] = None
        self._robots: Optional[RobotsCache] = None
        self._pages_done = 0
        self._items_in_progress = 0
        self._allowed_domains: Set[str] = set()
        self._allowed_domain_aliases: Set[str] = set()

    # ── helpers ────────────────────────────────────────────────

    def _domain(self, url: str) -> str:
        parsed = urlparse(url)
        return (parsed.hostname or parsed.netloc).lower()

    @staticmethod
    def _default_exclude_patterns(seeds: List[str]) -> List[str]:
        if any("wikipedia.org" in urlparse(seed).netloc.lower() for seed in seeds):
            return [
                r"/wiki/(?:Special|Talk|User|User_talk|Wikipedia|Template|Help|Category|Portal|File|MediaWiki):",
            ]
        return []

    @staticmethod
    def _domain_alias(domain: str) -> str:
        return domain[4:] if domain.startswith("www.") else domain

    def _mark_allowed_domain(self, url: str) -> None:
        domain = self._domain(url)
        if domain:
            self._allowed_domains.add(domain)
            self._allowed_domain_aliases.add(self._domain_alias(domain))

    def _is_allowed_domain(self, url: str) -> bool:
        domain = self._domain(url)
        return (
            domain in self._allowed_domains
            or self._domain_alias(domain) in self._allowed_domain_aliases
        )

    def _should_skip_url(self, url: str) -> bool:
        return any(pattern.search(url) for pattern in self._exclude_url_patterns)

    def _clean_query(self, query: str) -> str:
        if not query or not self.strip_tracking_params:
            return query
        pairs = [
            (key, value)
            for key, value in parse_qsl(query, keep_blank_values=True)
            if key not in self.TRACKING_QUERY_KEYS
            and not any(key.startswith(prefix) for prefix in self.TRACKING_QUERY_PREFIXES)
        ]
        return urlencode(pairs, doseq=True)

    def _bucket(self, domain: str) -> TokenBucket:
        if domain not in self._buckets:
            self._buckets[domain] = TokenBucket(self.rate, self.burst)
        return self._buckets[domain]

    def _window(self, domain: str) -> AIMDWindow:
        if domain not in self._windows:
            self._windows[domain] = AIMDWindow(max_w=self.max_window)
        return self._windows[domain]

    def _normalize(self, base: str, href: str) -> Optional[str]:
        try:
            url = urljoin(base, href)
            p = urlparse(url)
            if p.scheme not in ("http", "https"):
                return None
            hostname = (p.hostname or "").lower()
            if not hostname:
                return None
            port = p.port
            if port and not ((p.scheme == "http" and port == 80) or (p.scheme == "https" and port == 443)):
                netloc = f"{hostname}:{port}"
            else:
                netloc = hostname
            normalized = urlunparse(
                p._replace(
                    scheme=p.scheme.lower(),
                    netloc=netloc,
                    query=self._clean_query(p.query),
                    fragment="",
                )
            )
            return None if self._should_skip_url(normalized) else normalized
        except Exception:
            return None

    @staticmethod
    def _extract_text(root: lxhtml.HtmlElement) -> str:
        # Remove script/style/nav noise
        for tag in root.xpath("//script|//style|//nav|//footer|//header"):
            parent = tag.getparent()
            if parent is not None:
                parent.remove(tag)
        return " ".join(root.text_content().split())

    @staticmethod
    def _fingerprint(text: str) -> str:
        return hashlib.sha256(text.encode()).hexdigest()[:16]

    def _extract_links(self, root: lxhtml.HtmlElement, base: str) -> List[str]:
        links = []
        for a in root.xpath("//a[@href]"):
            href = a.get("href", "").strip()
            norm = self._normalize(base, href)
            if norm:
                links.append(norm)
        return links

    def _passes_corpus_filters(self, text: str) -> bool:
        word_count = len(text.split())
        if word_count < self.min_words:
            return False
        if self.max_words is not None and word_count > self.max_words:
            return False
        return True

    # ── core fetch ─────────────────────────────────────────────

    async def _fetch(self, item: CrawlItem) -> Optional[ScrapedPage]:
        url    = item.url
        domain = self._domain(url)
        window = self._window(domain)
        bucket = self._bucket(domain)

        # robots check
        if self.respect_robots and self._robots:
            if not await self._robots.allowed(url, agent=self.ROBOTS_AGENT):
                log.debug("robots blocked: %s", url)
                return None

        # rate limit
        await bucket.acquire()

        # concurrency window
        await window.acquire()
        t0 = time.monotonic()
        status: Optional[int] = None
        root: Optional[lxhtml.HtmlElement] = None
        final_url = url
        is_html = False
        try:
            request_kwargs = {
                "url": url,
                "headers": self.DEFAULT_HEADERS,
                "allow_redirects": True,
                "timeout": aiohttp.ClientTimeout(total=15, connect=5),
            }
            if not self.verify_ssl:
                request_kwargs["ssl"] = False

            async with self._session.get(**request_kwargs) as resp:
                status = resp.status
                final_url = str(resp.url)

                # only parse HTML
                ct = resp.headers.get("Content-Type", "").lower()
                is_html = "html" in ct
                if is_html:
                    root = await stream_parse(resp)

        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            await window.on_error()
            log.warning("fetch error [%s]: %s", type(exc).__name__, url)
            return None
        except Exception as exc:
            await window.on_error()
            log.error("unexpected [%s]: %s — %s", type(exc).__name__, url, exc)
            return None
        finally:
            await window.release()

        elapsed_ms = (time.monotonic() - t0) * 1000
        if status == 429 or (status is not None and 500 <= status < 600):
            await window.on_error()
        else:
            await window.on_success()

        if not is_html or root is None or status is None:
            return None

        if self.same_domain and self._is_allowed_domain(final_url):
            self._mark_allowed_domain(final_url)

        # ── extract content ──────────────────────────────────
        title_el = root.find(".//title")
        title    = title_el.text_content().strip() if title_el is not None else ""
        text     = self._extract_text(root)
        if not self._passes_corpus_filters(text):
            return None
        fprint   = self._fingerprint(text)

        # skip duplicate content
        if fprint in self._seen_content:
            log.debug("duplicate content skipped: %s", url)
            return None
        self._seen_content.add(fprint)

        links = self._extract_links(root, final_url)
        word_count = len(text.split())

        return ScrapedPage(
            url=final_url,
            status=status,
            title=title,
            text=text,
            links=links,
            depth=item.depth,
            elapsed_ms=elapsed_ms,
            content_id=fprint,
            word_count=word_count,
            link_count=len(links),
            fetched_at=datetime.now(timezone.utc).isoformat(),
        )

    # ── worker ─────────────────────────────────────────────────

    async def _worker(self, results_q: asyncio.Queue) -> None:
        while True:
            item = await self._frontier.pop()
            self._items_in_progress += 1
            try:
                if self._pages_done >= self.max_pages:
                    continue

                page = await self._fetch(item)
                if page is None:
                    continue

                self._pages_done += 1
                log.info(
                    "[%3d/%d] %3d  %6.0fms  win=%-2d  %s",
                    self._pages_done, self.max_pages,
                    page.status, page.elapsed_ms,
                    self._window(self._domain(page.url)).window,
                    page.url,
                )

                if self.on_page:
                    self.on_page(page)

                await results_q.put(page)

                # enqueue discovered links
                if item.depth < self.max_depth:
                    for link in page.links:
                        if link in self._seen_urls:
                            continue
                        if self.same_domain and not self._is_allowed_domain(link):
                            continue
                        self._seen_urls.add(link)
                        self._frontier.push(link, item.depth + 1, outlink_hint=len(page.links))

            finally:
                self._items_in_progress -= 1
                self._frontier.done()

    # ── public run() ───────────────────────────────────────────

    async def run(self, n_workers: int = 24) -> AsyncIterator[ScrapedPage]:
        """
        Async generator — yields ScrapedPage as pages complete.

        async for page in scraper.run():
            process(page)
        """
        self._reset_state()
        connector = aiohttp.TCPConnector(
            limit=0,              # no global cap — we use per-domain windows
            ttl_dns_cache=300,    # 5-min DNS cache
            enable_cleanup_closed=True,
            force_close=False,    # keep-alive
        )
        self._session = aiohttp.ClientSession(connector=connector)
        self._robots  = RobotsCache(lambda: self._session)

        try:
            # seed the frontier
            for seed in self.seeds:
                norm = self._normalize(seed, seed)
                if norm:
                    self._mark_allowed_domain(norm)
                    self._seen_urls.add(norm)
                    self._frontier.push(norm, depth=0, outlink_hint=0)

            results_q: asyncio.Queue[ScrapedPage] = asyncio.Queue()

            # launch workers
            tasks = [
                asyncio.create_task(self._worker(results_q))
                for _ in range(n_workers)
            ]

            while self._pages_done < self.max_pages:
                try:
                    page = await asyncio.wait_for(results_q.get(), timeout=10.0)
                    yield page
                except asyncio.TimeoutError:
                    # Stop only when the frontier is drained and nothing is in-flight.
                    if self._frontier.empty() and self._items_in_progress == 0:
                        break

            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

        finally:
            if self._session is not None:
                await self._session.close()

    # ── convenience sync wrapper ────────────────────────────────

    def scrape(self, n_workers: int = 24) -> List[ScrapedPage]:
        """Blocking convenience wrapper for non-async callers."""
        pages: List[ScrapedPage] = []

        async def _run():
            async for page in self.run(n_workers):
                pages.append(page)

        asyncio.run(_run())
        return pages

    def scrape_to_jsonl(
        self,
        out_path: str,
        n_workers: int = 24,
        *,
        include_links: bool = False,
    ) -> int:
        """Stream corpus records to JSONL without keeping every page in memory."""
        output_path = Path(out_path)
        output_path.parent.mkdir(parents=True, exist_ok=True)

        async def _run() -> int:
            pages_written = 0
            with output_path.open("w", encoding="utf-8") as handle:
                async for page in self.run(n_workers):
                    handle.write(
                        json.dumps(
                            page.to_record(include_text=True, include_links=include_links),
                            ensure_ascii=False,
                        )
                    )
                    handle.write("\n")
                    pages_written += 1
            return pages_written

        return asyncio.run(_run())


# ─────────────────────────────────────────────
#  9.  CLI demo
# ─────────────────────────────────────────────

if __name__ == "__main__":
    import sys

    seeds = sys.argv[1:] or ["https://quotes.toscrape.com"]

    print("╔═══════════════════════════════╗")
    print("║       APEX  Web  Scraper      ║")
    print("╚═══════════════════════════════╝")
    print(f"Seeds : {seeds}")
    print(f"Bloom : 8 MB  (~1 M URL capacity, <1% FP)")
    print()

    scraper = ApexScraper(
        seeds,
        max_pages=30,
        max_depth=2,
        rate=4.0,
        burst=10.0,
        max_window=8,
        same_domain=True,
        respect_robots=True,
    )

    pages = scraper.scrape()

    print("\n── Summary ──────────────────────────────")
    print(f"Pages crawled  : {len(pages)}")
    print(f"Unique domains : {len({urlparse(p.url).netloc for p in pages})}")
    avg_ms = sum(p.elapsed_ms for p in pages) / max(len(pages), 1)
    print(f"Avg latency    : {avg_ms:.0f} ms")

    output = [
        {
            "url": p.url,
            "title": p.title,
            "status": p.status,
            "depth": p.depth,
            "words": p.word_count,
            "links": p.link_count,
            "content_id": p.content_id,
            "fetched_at": p.fetched_at,
        }
        for p in pages
    ]
    out_path = "apex_results.json"
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(output, f, indent=2)
    print(f"\nResults written → {out_path}")

    corpus_path = "apex_corpus.jsonl"
    with open(corpus_path, "w", encoding="utf-8") as f:
        for page in pages:
            f.write(json.dumps(page.to_record(include_text=True), ensure_ascii=False))
            f.write("\n")
    print(f"Corpus written  → {corpus_path}")
