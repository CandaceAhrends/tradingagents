"""One running news cache for the ticker currently on screen.

- Fetches when the viewed ticker is first seen, then again every
  NEWS_REFRESH_SEC (15 minutes) while the same ticker stays on screen.
- When the ticker on screen changes, the old ticker's news is dropped.
- refresh() returns only articles not already in the cache (the diff),
  so the news agent runs only when something new arrived.
"""

import os
import time

from news.massive import NewsError, fetch_news
from news.technicals import TechnicalsError, fetch_technicals

NEWS_REFRESH_SEC = float(os.getenv("NEWS_REFRESH_SEC", "900"))
NEWS_RETRY_SEC = float(os.getenv("NEWS_RETRY_SEC", "60"))
NEWS_LIMIT = int(os.getenv("NEWS_LIMIT", "10"))
# A new ticker must show up on this many frames in a row before we switch,
# so one misread frame doesn't wipe the cache.
TICKER_CONFIRM_FRAMES = int(os.getenv("TICKER_CONFIRM_FRAMES", "2"))


class NewsCache:
    def __init__(self):
        self.ticker: str | None = None
        self.articles: dict[str, dict] = {}
        self.summary: str = ""
        self.next_fetch_at: float = 0.0
        # Higher-timeframe trend, fetched once per ticker (see technicals.py).
        self.technicals: dict | None = None
        self.next_technicals_at: float = 0.0
        self._candidate: str | None = None
        self._candidate_count = 0

    def clear(self) -> None:
        self.articles.clear()
        self.summary = ""
        self.next_fetch_at = 0.0
        self.technicals = None
        self.next_technicals_at = 0.0

    def observe(self, ticker: str | None) -> bool:
        """Record the ticker seen on this frame. Return True if it switched."""
        if not ticker or ticker == self.ticker:
            self._candidate, self._candidate_count = None, 0
            return False
        if self.ticker is None:
            self.ticker = ticker
            return True
        if ticker == self._candidate:
            self._candidate_count += 1
        else:
            self._candidate, self._candidate_count = ticker, 1
        if self._candidate_count >= TICKER_CONFIRM_FRAMES:
            self.ticker = ticker
            self._candidate, self._candidate_count = None, 0
            self.clear()
            return True
        return False

    def due(self, now: float | None = None) -> bool:
        return self.ticker is not None and (now or time.time()) >= self.next_fetch_at

    async def refresh(self, now: float | None = None) -> list[dict]:
        """Fetch if due; return articles not seen before for this ticker."""
        now = now or time.time()
        if not self.due(now):
            return []
        try:
            fetched = await fetch_news(self.ticker, limit=NEWS_LIMIT)
        except NewsError as e:
            print(f"[news] {self.ticker}: {e}; retrying in {NEWS_RETRY_SEC:g}s")
            self.next_fetch_at = now + NEWS_RETRY_SEC
            return []
        self.next_fetch_at = now + NEWS_REFRESH_SEC
        new = [a for a in fetched if a["id"] and a["id"] not in self.articles]
        for a in new:
            self.articles[a["id"]] = a
        return new

    def technicals_due(self, now: float | None = None) -> bool:
        return (self.ticker is not None and self.technicals is None
                and (now or time.time()) >= self.next_technicals_at)

    async def load_technicals(self, now: float | None = None) -> bool:
        """One-time fetch of the year / 4-hour EMA trend. True if loaded."""
        now = now or time.time()
        try:
            self.technicals = await fetch_technicals(self.ticker)
            return True
        except TechnicalsError as e:
            print(f"[technicals] {self.ticker}: {e}; retrying in {NEWS_RETRY_SEC:g}s")
            self.next_technicals_at = now + NEWS_RETRY_SEC
            return False
