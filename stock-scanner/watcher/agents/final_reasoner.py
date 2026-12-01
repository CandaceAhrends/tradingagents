"""Agent 4: Final Reasoner.

The Chart Analyst reads the live chart every minute and nothing else. This agent runs much less
often and does the reasoning that pulls everything together:
  - the Chart Analyst's latest read (and the one before it, for direction),
  - the higher-timeframe EMA trend (1-year daily, 4-hour),
  - the News Analyst's summary (news is fetched every 15 minutes),
  - the scanner desk's latest call from ai-agents (fundamentals from SEC filings and the judge).
It runs when the news summary or the desk's call changes, and at least every FINAL_EVERY_MIN
minutes while the chart is live.
"""

import json
import os
import time

from news.market import MARKET
from agents.config import ANALYST_MODEL, ANALYST_THINK, EMA_LEGEND, NUM_CTX, analyst_client as client

FINAL_EVERY_MIN = float(os.getenv("FINAL_EVERY_MIN", "15"))

SYSTEM_PROMPT = f"""You are the Final Reasoner on an intraday trading desk.
You do not see the chart. You get:
1. CHART: the Chart Analyst's latest read of the live chart (refreshed every minute), and the read before it,
2. HIGHER TF: the 5/9/21 EMA trend on 1-year daily and 4-hour bars,
3. NEWS: the News Analyst's summary of the ticker's recent news (refreshed every 15 minutes),
   and MARKET CONTEXT (when given): the overall market summary, refreshed hourly,
4. DESK: the scanner desk's latest call: the fundamentals analyst's read of the SEC filings and the judge's
   BUY / SELL / HOLD with reasoning. It may be older than the chart; say so if it is stale.
{EMA_LEGEND}
Reply in this shape, briefly:
BIAS: bullish, bearish or neutral, with confidence (low / medium / high)
CHART: what the live chart says right now, in one or two sentences
NEWS: whether the news supports, conflicts with, or doesn't explain the chart
FUNDAMENTALS: whether the desk's fundamentals and call agree with the chart
MARKET: whether the ticker is moving with or against the overall market, or "not available"
CONFLICTS: anything that disagrees, or "none"
WATCH: the level or event that would confirm or invalidate this read
Rules:
- Weigh the inputs; don't just repeat them. Missing inputs are "not available", not evidence.
- Give price levels in dollars and cents.
- Plain text only, no markdown bold.
Describe the setup objectively. Do not give buy/sell instructions."""


class FinalReasoner:
    name = "Final Reasoner"

    def __init__(self, model: str = ANALYST_MODEL, num_ctx: int = NUM_CTX):
        self.model = model
        self.num_ctx = num_ctx
        self.last_at = 0.0
        self.last_inputs: tuple = ()
        self.text = ""

    def reset(self) -> None:
        self.last_at = 0.0
        self.last_inputs = ()
        self.text = ""

    def due(self, news_summary: str, desk: dict | None, now: float | None = None) -> str | None:
        """Why the final reasoning should run now, or None."""
        now = now or time.time()
        if not self.last_at:
            return "first read on this ticker"
        news_key, desk_key = self.last_inputs or ("", None)
        if news_summary and news_summary != news_key:
            return "news changed"
        if desk and desk.get("at") != desk_key:
            return "the scanner desk made a new call"
        if now - self.last_at >= FINAL_EVERY_MIN * 60:
            return f"{FINAL_EVERY_MIN:g} minutes since the last one"
        return None

    async def reason(self, ticker: str, chart_reads: list[str], technicals: dict | None,
                     news_summary: str, desk: dict | None) -> tuple[str, str]:
        """Return (final reasoning, thinking)."""
        parts = [f"Ticker: {ticker}"]
        latest = chart_reads[-1] if chart_reads else "not available"
        parts.append(f"CHART (latest):\n{latest}")
        if len(chart_reads) > 1:
            parts.append(f"CHART (previous read):\n{chart_reads[-2]}")
        parts.append(f"HIGHER TF:\n{json.dumps(technicals) if technicals else 'not available'}")
        parts.append(f"NEWS:\n{news_summary or 'not available (no news fetched yet, or none found)'}")
        if desk:
            age_min = max(0, (time.time() * 1000 - (desk.get("at") or 0)) / 60000)
            parts.append(
                f"DESK (scanner agents, {age_min:.0f} min ago, feed {desk.get('feed')}):\n"
                f"Judge call: {desk.get('verdict')}\n{desk.get('judge') or ''}\n\n"
                f"Fundamentals analyst:\n{desk.get('fundamentals') or 'not available'}")
        else:
            parts.append("DESK:\nnot available (click the ticker in the scanner to run the desk)")

        resp = await client.chat(
            model=self.model,
            messages=[{"role": "system", "content": SYSTEM_PROMPT + ("\n\n" + MARKET.note() if MARKET.note() else "")},
                      {"role": "user", "content": "\n\n".join(parts)}],
            think=ANALYST_THINK,
            options={"num_ctx": self.num_ctx},
            keep_alive="30m",
        )
        self.text = (resp.message.content or "").strip()
        self.last_at = time.time()
        self.last_inputs = (news_summary, desk.get("at") if desk else None)
        return self.text, (resp.message.thinking or "").strip()
