"""Agent 3: News Analyst.

Called only when the news cache has new articles for the ticker on screen.
1. summarize(): folds the new articles into a running summary for that ticker.
2. triage(): right after, decides whether the new articles are worth the trader's attention:
   "alert" (likely to move the stock now), "look" (worth a look, not urgent) or "none". An alert
   or a look shows as a banner on the live chart in massive-ui, with the headline and a one-line
   reason. Articles older than NEWS_ALERT_MAX_AGE_H hours are never an "alert", so the first
   fetch for a ticker (which returns old articles too) doesn't ring the bell on stale news.
Both get the hourly market summary (news/market.py) in their system message.
"""

import json
import os
from datetime import datetime, timezone

from agents.config import NEWS_MODEL, NEWS_THINK, news_client
from news.market import MARKET

NEWS_ALERT_MAX_AGE_H = float(os.getenv("NEWS_ALERT_MAX_AGE_H", "12"))
LEVELS = ("alert", "look", "none")

SYSTEM_PROMPT = """You are the News Analyst for an intraday stock trader.
You get NEW articles for one ticker, plus your previous summary (if any).
Write an updated summary in plain text, at most 8 short lines:
HEADLINE: the single most important item, with its time
CATALYST: what could move the stock today, or "none found"
SENTIMENT: positive / negative / mixed / neutral, and why in a few words
NEW: what the new articles add or change vs. the previous summary
Older items that are no longer relevant can be dropped. Use only the
articles given; do not invent facts. Do not give buy/sell instructions."""

TRIAGE_PROMPT = """You are the News Analyst for an intraday stock trader who is watching this
ticker's live chart. New articles just arrived. Decide whether they deserve the trader's attention
right now. Reply with JSON only:
{"level": "alert" | "look" | "none", "article": <index of the most important new article>,
 "title": "<that article's title, copied exactly>",
 "reason": "<one sentence, at most 25 words: why it matters for the stock today>"}
Levels:
- alert: fresh, company-specific news likely to move the stock today: earnings or guidance, M&A,
  FDA or regulatory decision, offering or dilution, major analyst up/downgrade, lawsuit or probe,
  executive change, contract win or loss, trading halt.
- look: relevant to the company but not urgent (sector news naming it, a smaller rating change,
  follow-up coverage of a known story).
- none: market recaps, listicles, "stocks to watch", promotional pieces, or news only mentioning it.
Each article shows how many hours ago it was published. Old news is not an alert. Opinion pieces and price predictions are at most a look.
Use only the articles given; do not invent facts. Do not give buy/sell instructions."""


def _system(prompt: str) -> str:
    note = MARKET.note()
    return prompt + ("\n\n" + note if note else "")


def _hours_ago(published_utc: str | None) -> float | None:
    try:
        t = datetime.fromisoformat((published_utc or "").replace("Z", "+00:00"))
    except ValueError:
        return None
    return max(0.0, (datetime.now(timezone.utc) - t).total_seconds() / 3600)


class NewsAnalyst:
    name = "News Analyst"

    def __init__(self, model: str = NEWS_MODEL):
        self.model = model

    async def summarize(self, ticker: str, new_articles: list[dict], previous: str) -> str:
        articles = [
            {k: a.get(k) for k in (
                "published_utc", "publisher", "title", "description",
                "sentiment", "sentiment_reasoning")}
            for a in new_articles
        ]
        prompt = (
            f"Ticker: {ticker}\n"
            f"Previous summary:\n{previous or '(none yet)'}\n\n"
            f"New articles (newest first):\n{json.dumps(articles, indent=1)}"
        )
        resp = await news_client.chat(
            model=self.model,
            messages=[
                {"role": "system", "content": _system(SYSTEM_PROMPT)},
                {"role": "user", "content": prompt},
            ],
            think=NEWS_THINK,
            keep_alive="30m",
        )
        return (resp.message.content or "").strip()

    async def triage(self, ticker: str, new_articles: list[dict], summary: str) -> dict | None:
        """Is any of the new news worth an alert on the chart? Returns
        {level, headline, reason, url, publisher, published_utc} for "alert" or "look", else None."""
        if not new_articles:
            return None
        listed = []
        for i, a in enumerate(new_articles):
            age = _hours_ago(a.get("published_utc"))
            listed.append({
                "index": i, "hours_ago": round(age, 1) if age is not None else None,
                **{k: a.get(k) for k in ("publisher", "title", "description", "sentiment", "sentiment_reasoning")},
            })
        prompt = (
            f"Ticker: {ticker}\n"
            f"Your current news summary:\n{summary or '(none)'}\n\n"
            f"New articles:\n{json.dumps(listed, indent=1)}"
        )
        resp = await news_client.chat(
            model=self.model,
            messages=[
                {"role": "system", "content": _system(TRIAGE_PROMPT)},
                {"role": "user", "content": prompt},
            ],
            think=False,
            format="json",
            keep_alive="30m",
        )
        try:
            out = json.loads(resp.message.content or "{}")
        except json.JSONDecodeError:
            print(f"[news] triage reply wasn't JSON: {(resp.message.content or '')[:200]!r}")
            return None
        level = str(out.get("level", "none")).strip().lower()
        if level not in LEVELS or level == "none":
            return None
        try:
            idx = int(out.get("article", 0))
        except (TypeError, ValueError):
            idx = 0
        # the copied title wins over the index (small models sometimes count from 1)
        title = str(out.get("title") or "").strip().lower()
        by_title = next((a for a in new_articles if title and (a.get("title") or "").strip().lower() == title), None)
        article = by_title or (new_articles[idx] if 0 <= idx < len(new_articles) else new_articles[0])
        age = _hours_ago(article.get("published_utc"))
        if level == "alert" and (age is None or age > NEWS_ALERT_MAX_AGE_H):
            level = "look"  # stale news can be worth a look, never an alert
        return {
            "level": level,
            "headline": article.get("title") or "",
            "reason": str(out.get("reason") or "").strip(),
            "url": article.get("url"),
            "publisher": article.get("publisher"),
            "published_utc": article.get("published_utc"),
        }
