"""News and SEC earnings for a clicked ticker, fetched before any model runs.

Nothing is fetched in the background: main.py calls fetch_for_click() when you click a ticker and
waits for it, then the news and earnings analysts read the cached data in their prompt step (see
agent_personas/news_analyst.py and earnings_analyst.py). A fetch is reused for a while (the TTLs
below), so clicking the same ticker again soon doesn't fetch twice.

When the feed is replaying a past day, news is cut off at the end of that day, so the agents
don't read about things that hadn't happened yet.

Each finished fetch is announced on NATS agents.prefetched, so the UI can mark ready tickers.
"""
import asyncio
import json
import logging
import os
import time
from collections import defaultdict
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Awaitable, Callable, Optional
from zoneinfo import ZoneInfo

from agent_tools.earnings import get_earnings_report
from agent_tools.news import fetch_stock_news

logger = logging.getLogger("Prefetch")

NY = ZoneInfo("America/New_York")
NEWS_LIMIT = 5                                                    # same as the news analyst
NEWS_TTL_S = float(os.getenv("PREFETCH_NEWS_TTL_MIN", "10")) * 60
EARNINGS_TTL_S = float(os.getenv("PREFETCH_EARNINGS_TTL_HOURS", "6")) * 3600
WORKERS = int(os.getenv("PREFETCH_WORKERS", "3"))                 # SEC allows 10 req/s; stay well under
MAX_QUEUE = int(os.getenv("PREFETCH_MAX_QUEUE", "500"))
# Off by default: the live chart's desk (watcher) fetches news every 15 minutes instead.
SCANNER_NEWS = os.getenv("SCANNER_NEWS", "false").strip().lower() == "true"


def news_cutoff(session_date: Optional[str]) -> str:
    """End of a replayed day (ET) as a UTC timestamp for the news API; '' for today's live session."""
    if not session_date:
        return ""
    today = datetime.now(NY).date().isoformat()
    if session_date >= today:
        return ""
    end = datetime.fromisoformat(session_date).replace(hour=23, minute=59, tzinfo=NY)
    return end.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


@dataclass
class Entry:
    sym: str
    session_date: Optional[str] = None
    news: Optional[str] = None            # JSON string, exactly what the analyst gets
    news_at: float = 0.0
    news_count: int = 0
    news_how: str = ""                    # "prefetched" or "fetched on click"
    earnings: Optional[str] = None
    earnings_at: float = 0.0
    earnings_ok: bool = False
    earnings_period: Optional[str] = None  # newest reported period, e.g. "10-Q Q3 ending 2026-09-27"
    earnings_how: str = ""

    def news_fresh(self, session_date: Optional[str]) -> bool:
        return (self.news is not None and self.session_date == session_date
                and time.time() - self.news_at < NEWS_TTL_S)

    def earnings_fresh(self) -> bool:
        return self.earnings is not None and time.time() - self.earnings_at < EARNINGS_TTL_S

    def public(self) -> dict:
        d = asdict(self)
        d.pop("news")
        d.pop("earnings")
        return d


def _count_news(text: str) -> int:
    try:
        data = json.loads(text)
        return len(data.get("news") or []) if data.get("status") == "success" else 0
    except ValueError:
        return 0


def _earnings_summary(text: str) -> tuple[bool, Optional[str]]:
    try:
        data = json.loads(text)
    except ValueError:
        return False, None
    if data.get("status") != "success":
        return False, None
    periods = (data.get("financials") or {}).get("revenue") or (data.get("financials") or {}).get("net_income") or []
    if not periods:
        return True, None
    p = periods[0]
    return True, " ".join(x for x in (p.get("form"), p.get("fiscal_period"), f"ending {p.get('period_end')}") if x)


def _ago(ts: float) -> str:
    s = max(0, time.time() - ts)
    return f"{s:.0f} s" if s < 90 else f"{s / 60:.0f} min"


class Prefetcher:
    def __init__(self):
        self.cache: dict[str, Entry] = {}
        self._locks: defaultdict[str, asyncio.Lock] = defaultdict(asyncio.Lock)
        self._queue: asyncio.PriorityQueue = asyncio.PriorityQueue()
        self._queued: set[str] = set()
        self._seq = 0
        self._workers: list[asyncio.Task] = []
        self.publish: Optional[Callable[[dict], Awaitable[None]]] = None

    # ------------------------------------------------------------------ background queue
    def start(self):
        self._workers = [asyncio.create_task(self._worker()) for _ in range(WORKERS)]

    async def stop(self):
        for t in self._workers:
            t.cancel()
        await asyncio.gather(*self._workers, return_exceptions=True)

    def want(self, sym: str, session_date: Optional[str], priority: int = 2):
        """Queue a background fetch unless the ticker is already fresh or waiting."""
        sym = sym.upper()
        e = self.cache.get(sym)
        if e and (e.news_fresh(session_date) or not SCANNER_NEWS) and e.earnings_fresh():
            return
        if sym in self._queued or self._queue.qsize() >= MAX_QUEUE:
            return
        self._queued.add(sym)
        self._seq += 1
        self._queue.put_nowait((priority, self._seq, sym, session_date))

    async def _worker(self):
        while True:
            _, _, sym, session_date = await self._queue.get()
            try:
                await self._fill(sym, session_date, how="prefetched")
            except Exception:
                logger.exception("Prefetch %s failed", sym)
            finally:
                self._queued.discard(sym)
                self._queue.task_done()

    # ------------------------------------------------------------------ fetching
    async def _fill(self, sym: str, session_date: Optional[str], how: str) -> Entry:
        """Fetch whatever is stale for this ticker. One fetch per ticker at a time: a click that
        lands while the prefetch is running waits for it instead of fetching twice."""
        async with self._locks[sym]:
            e = self.cache.setdefault(sym, Entry(sym))
            jobs = {}
            if SCANNER_NEWS and not e.news_fresh(session_date):
                jobs["news"] = fetch_stock_news(sym, NEWS_LIMIT, news_cutoff(session_date))
            if not e.earnings_fresh():
                jobs["earnings"] = get_earnings_report(sym)
            if not jobs:
                return e
            results = dict(zip(jobs, await asyncio.gather(*jobs.values(), return_exceptions=True)))
            now = time.time()
            news = results.get("news")
            if isinstance(news, str):
                e.news, e.news_at, e.news_count, e.news_how = news, now, _count_news(news), how
                e.session_date = session_date
            elif isinstance(news, BaseException):
                logger.warning("News for %s failed: %s", sym, news)
            earnings = results.get("earnings")
            if isinstance(earnings, str):
                e.earnings, e.earnings_at, e.earnings_how = earnings, now, how
                e.earnings_ok, e.earnings_period = _earnings_summary(earnings)
            elif isinstance(earnings, BaseException):
                logger.warning("Earnings for %s failed: %s", sym, earnings)
        if self.publish:
            try:
                await self.publish(e.public())
            except Exception as ex:
                logger.warning("Publishing prefetch for %s failed: %s", sym, ex)
        return e

    async def fetch_for_click(self, sym: str, session_date: Optional[str]) -> str:
        """Make sure news and SEC filings are cached for this ticker (fetching what's stale), and
        return a one-line summary of what the model will be given."""
        e = await self._fill(sym.upper(), session_date, how="fetched on click")
        news = (f"{e.news_count} news article{'s' if e.news_count != 1 else ''}" if e.news is not None
                else "no news (fetch failed)")
        if e.earnings is None:
            sec = "no SEC filings (fetch failed)"
        elif not e.earnings_ok:
            sec = "no SEC financials for this company"
        else:
            sec = f"SEC filings{f' ({e.earnings_period})' if e.earnings_period else ''}"
        return f"Ready for the model: {news}, {sec}." if SCANNER_NEWS else f"Ready for the model: {sec}."

    async def news(self, sym: str, session_date: Optional[str]) -> str:
        e = self.cache.get(sym.upper())
        if not (e and e.news_fresh(session_date)):
            e = await self._fill(sym.upper(), session_date, how="fetched on click")
        return e.news or json.dumps({"status": "error", "message": "news unavailable"})

    async def earnings(self, sym: str, session_date: Optional[str] = None) -> str:
        e = self.cache.get(sym.upper())
        if not (e and e.earnings_fresh()):
            e = await self._fill(sym.upper(), session_date, how="fetched on click")
        return e.earnings or json.dumps({"status": "error", "message": "SEC report unavailable"})

    # ------------------------------------------------------------------ labels for the UI log
    def news_label(self, sym: str) -> str:
        e = self.cache.get(sym.upper())
        if not e or e.news is None:
            return "Read the latest news"
        when = f"prefetched {_ago(e.news_at)} ago" if e.news_how == "prefetched" else "fetched on click"
        n = e.news_count
        return f"Read {n} news article{'s' if n != 1 else ''} ({when})" if n else f"No recent news found ({when})"

    def earnings_label(self, sym: str) -> str:
        e = self.cache.get(sym.upper())
        if not e or e.earnings is None:
            return "Read the SEC earnings filings"
        when = f"prefetched {_ago(e.earnings_at)} ago" if e.earnings_how == "prefetched" else "fetched on click"
        if not e.earnings_ok:
            return f"No SEC financials for this company ({when})"
        period = f", latest {e.earnings_period}" if e.earnings_period else ""
        return f"Read the SEC earnings filings{period} ({when})"

    def status(self) -> dict:
        return {"cached": len(self.cache), "queued": len(self._queued),
                "tickers": [e.public() for e in self.cache.values()]}


PREFETCH = Prefetcher()
