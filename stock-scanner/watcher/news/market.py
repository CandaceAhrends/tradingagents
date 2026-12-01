"""The hourly market summary, shared with the watcher's agents.

ai-agents makes the summary once an hour (ai-agents/market_summary.py: market status, index and
sector ETFs from Massive, summarized by the model) and serves it at GET /api/market-summary. The
watcher reads it from there, at most every MARKET_POLL_SEC, and the Chart Analyst, News Analyst and
Final Reasoner each get it in their system message. If ai-agents isn't running they just go
without it.

Settings (.env): MARKET_SUMMARY_URL (default http://127.0.0.1:8002/api/market-summary),
MARKET_POLL_SEC (300).
"""

import os
import time
from datetime import datetime

import httpx

MARKET_SUMMARY_URL = os.getenv("MARKET_SUMMARY_URL", "http://127.0.0.1:8002/api/market-summary")
MARKET_POLL_SEC = float(os.getenv("MARKET_POLL_SEC", "300"))


class MarketContext:
    def __init__(self):
        self.summary = ""
        self.at_ms: int | None = None
        self._next_poll = 0.0
        self._warned = False

    async def refresh(self) -> bool:
        """Poll ai-agents if due. True when a newer summary arrived."""
        now = time.time()
        if now < self._next_poll:
            return False
        self._next_poll = now + MARKET_POLL_SEC
        try:
            async with httpx.AsyncClient(timeout=3.0) as http:
                r = await http.get(MARKET_SUMMARY_URL)
                r.raise_for_status()
                body = r.json()
        except (httpx.HTTPError, ValueError) as e:
            if not self._warned:
                print(f"[market] no market summary from {MARKET_SUMMARY_URL} ({type(e).__name__}); "
                      "the agents run without it", flush=True)
                self._warned = True
            return False
        self._warned = False
        if body.get("summary") and body.get("at") != self.at_ms:
            self.summary, self.at_ms = body["summary"], body.get("at")
            print(f"[market] market summary updated:\n{self.summary}", flush=True)
            return True
        return False

    def note(self) -> str:
        """Text for an agent's system message, or '' when there's no summary yet."""
        if not self.summary:
            return ""
        made = datetime.fromtimestamp(self.at_ms / 1000).strftime("%H:%M") if self.at_ms else "?"
        return ("MARKET CONTEXT (overall market, refreshed hourly, made at " + made + " local time). "
                "Use it to judge whether this ticker moves with or against the market:\n" + self.summary)


MARKET = MarketContext()
