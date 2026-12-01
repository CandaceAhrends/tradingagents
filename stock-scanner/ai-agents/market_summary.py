"""Hourly market pre-fetch: overall market conditions, summarized once an hour for every analyst.

Runs inside the ai-agents service (started in main.py's lifespan, so scanner.py starts and restarts
it with the agents piece). Every MARKET_SUMMARY_EVERY_MIN minutes (60) it:
  1. fetches from Massive the market status (/v1/marketstatus/now) and a snapshot of the major
     index ETFs (SPY, QQQ, DIA, IWM) and the SPDR sector ETFs (/v2/snapshot/.../tickers),
  2. asks the local model for a short plain-text summary (tone, leaders and laggards, risk),
  3. keeps it in memory and in .run/market_summary.json, so a restart within the hour reuses it.

Who reads it:
  - every persona in the trading graph and the spike-news persona (with_market() adds it to their
    system message),
  - the watcher's Chart Analyst, News Analyst and Final Reasoner, over GET /api/market-summary.

ETFs here are only market gauges; the scanner itself still hides ETFs.

Settings (.env, all optional): MARKET_SUMMARY_EVERY_MIN (60), MARKET_SUMMARY_MODEL (the graph's
model), MARKET_INDEX_TICKERS, MARKET_SECTOR_TICKERS (comma lists).
"""
import asyncio
import json
import logging
import os
import time
from contextlib import suppress
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import httpx
from ollama import AsyncClient

logger = logging.getLogger("MarketSummary")

NY = ZoneInfo("America/New_York")
API = "https://api.massive.com"
EVERY_SEC = float(os.getenv("MARKET_SUMMARY_EVERY_MIN", "60")) * 60
RETRY_SEC = 120
MODEL = os.getenv("MARKET_SUMMARY_MODEL", "qwen3.8:27b")
STORE = Path(__file__).resolve().parent.parent / ".run" / "market_summary.json"

INDEXES = {
    "SPY": "S&P 500", "QQQ": "Nasdaq 100", "DIA": "Dow 30", "IWM": "Russell 2000 small caps",
}
SECTORS = {
    "XLK": "Technology", "XLF": "Financials", "XLE": "Energy", "XLV": "Health care",
    "XLY": "Consumer discretionary", "XLP": "Consumer staples", "XLI": "Industrials",
    "XLB": "Materials", "XLU": "Utilities", "XLRE": "Real estate", "XLC": "Communication services",
    "SMH": "Semiconductors",
}


def _pick(env: str, default: dict[str, str]) -> dict[str, str]:
    raw = os.getenv(env, "").strip()
    if not raw:
        return default
    return {t.strip().upper(): default.get(t.strip().upper(), t.strip().upper()) for t in raw.split(",") if t.strip()}


INDEXES = _pick("MARKET_INDEX_TICKERS", INDEXES)
SECTORS = _pick("MARKET_SECTOR_TICKERS", SECTORS)

SYSTEM_PROMPT = """You are the Market Desk for an intraday stock trading team.
Once an hour you get the overall market: whether it is open, and today's move for the major index
ETFs and the sector ETFs. Write a short plain-text market summary that every analyst on the team will
read before looking at a single stock. At most 7 short lines, in this shape:
SESSION: open / pre-market / after-hours / closed, and the time (ET)
TONE: risk-on, risk-off or mixed, with the main index moves in percent
BREADTH: whether small caps (IWM) confirm or diverge from the large caps
LEADERS: the 2-3 strongest sectors with percent
LAGGARDS: the 2-3 weakest sectors with percent
TAKEAWAY: one sentence on what this means for single-stock moves today (e.g. a tailwind for tech names)
Use only the numbers given. No markdown bold. Do not give buy/sell instructions."""


class MarketSummary:
    def __init__(self):
        self.summary: str = ""
        self.data: dict | None = None
        self.at: float = 0.0          # unix time the summary was made
        self.error: str | None = None
        self.task: asyncio.Task | None = None
        self.client = AsyncClient(host=os.getenv("OLLAMA_HOST") or "http://localhost:11434")
        self._load()

    # ---- persistence ---------------------------------------------------------------------------
    def _load(self) -> None:
        with suppress(Exception):
            saved = json.loads(STORE.read_text())
            self.summary, self.data, self.at = saved["summary"], saved.get("data"), float(saved["at"])

    def _save(self) -> None:
        with suppress(Exception):
            STORE.parent.mkdir(exist_ok=True)
            STORE.write_text(json.dumps({"summary": self.summary, "data": self.data, "at": self.at}))

    # ---- fetch ---------------------------------------------------------------------------------
    async def fetch(self) -> dict:
        key = os.getenv("MASSIVE_API_KEY")
        if not key:
            raise RuntimeError("MASSIVE_API_KEY is not set")
        headers = {"Authorization": f"Bearer {key}"}
        tickers = ",".join([*INDEXES, *SECTORS])
        async with httpx.AsyncClient(timeout=10.0, headers=headers) as http:
            status_r, snap_r = await asyncio.gather(
                http.get(f"{API}/v1/marketstatus/now"),
                http.get(f"{API}/v2/snapshot/locale/us/markets/stocks/tickers", params={"tickers": tickers}),
            )
        status_r.raise_for_status()
        snap_r.raise_for_status()
        status = status_r.json()
        rows = {}
        for t in snap_r.json().get("tickers") or []:
            day, prev = t.get("day") or {}, t.get("prevDay") or {}
            last = (t.get("lastTrade") or {}).get("p") or day.get("c") or prev.get("c")
            pct = t.get("todaysChangePerc")
            rows[t["ticker"]] = {
                "price": round(last, 2) if last else None,
                "pct": round(pct, 2) if isinstance(pct, (int, float)) else None,
                "prev_close": prev.get("c"),
                "day_high": day.get("h") or None, "day_low": day.get("l") or None,
            }
        session = ("open" if status.get("market") == "open" else
                   "pre-market" if status.get("earlyHours") else
                   "after-hours" if status.get("afterHours") else "closed")

        def table(names: dict[str, str]) -> list[dict]:
            return [{"ticker": t, "name": n, **rows[t]} for t, n in names.items() if t in rows]

        return {
            "session": session,
            "time_et": datetime.now(NY).strftime("%a %b %-d, %-I:%M %p ET"),
            "indexes": table(INDEXES),
            "sectors": sorted(table(SECTORS), key=lambda r: r["pct"] if r["pct"] is not None else 0, reverse=True),
        }

    async def summarize(self, data: dict) -> str:
        resp = await self.client.chat(
            model=MODEL,
            messages=[{"role": "system", "content": SYSTEM_PROMPT},
                      {"role": "user", "content": json.dumps(data, indent=1)}],
            think=False, keep_alive="30m",
        )
        return (resp.message.content or "").strip()

    async def refresh(self) -> None:
        data = await self.fetch()
        text = await self.summarize(data)
        if not text:
            raise RuntimeError("the model returned an empty summary")
        self.data, self.summary, self.at, self.error = data, text, time.time(), None
        self._save()
        logger.info("Market summary updated (%s):\n%s", data["session"], text)

    # ---- hourly loop ---------------------------------------------------------------------------
    async def _loop(self) -> None:
        while True:
            wait = self.at + EVERY_SEC - time.time()
            if wait > 0:
                await asyncio.sleep(wait)
            try:
                await self.refresh()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                self.error = f"{type(e).__name__}: {e}"
                logger.warning("Market summary failed (%s); retrying in %ds", self.error, RETRY_SEC)
                await asyncio.sleep(RETRY_SEC)

    def start(self) -> None:
        if self.at:
            logger.info("Market summary from %s reused; next refresh in %.0f min",
                        time.strftime("%H:%M", time.localtime(self.at)),
                        max(0, self.at + EVERY_SEC - time.time()) / 60)
        self.task = asyncio.create_task(self._loop())

    async def stop(self) -> None:
        if self.task:
            self.task.cancel()
            with suppress(asyncio.CancelledError):
                await self.task

    def alive(self) -> bool:
        """False when the hourly task died (the health check then fails and scanner.py restarts us)."""
        return self.task is not None and not self.task.done()

    def status(self) -> dict:
        age = (time.time() - self.at) / 60 if self.at else None
        return {
            "summary": self.summary, "data": self.data,
            "at": int(self.at * 1000) if self.at else None,
            "age_min": round(age, 1) if age is not None else None,
            "next_in_min": round(max(0.0, self.at + EVERY_SEC - time.time()) / 60, 1) if self.at else 0,
            "running": self.alive(), "error": self.error,
        }

    def note(self) -> str:
        """The block added to every analyst's system message, or '' before the first summary."""
        if not self.summary:
            return ""
        made = datetime.fromtimestamp(self.at, NY).strftime("%-I:%M %p ET")
        return (f"\n\nMARKET CONTEXT (overall market, refreshed hourly, as of {made}). Use it to judge "
                f"whether this ticker is moving with or against the market:\n{self.summary}")


MARKET = MarketSummary()


def with_market(messages: list[dict]) -> list[dict]:
    """Add the hourly market summary to the first system message (a copy; the input is untouched)."""
    note = MARKET.note()
    if not note or not messages:
        return messages
    out = [dict(m) for m in messages]
    for m in out:
        if m.get("role") == "system":
            if "MARKET CONTEXT (" not in (m.get("content") or ""):
                m["content"] = (m.get("content") or "") + note
            return out
    # no system message (a chat follow-up turn): the first turn's system message already has it
    return messages
