"""Agent 3: News Analyst.

Called only when the news cache has new articles for the ticker on screen.
Folds the new articles into a running summary for that ticker.
"""

import json

from agents.config import NEWS_MODEL, NEWS_THINK, news_client

SYSTEM_PROMPT = """You are the News Analyst for an intraday stock trader.
You get NEW articles for one ticker, plus your previous summary (if any).
Write an updated summary in plain text, at most 8 short lines:
HEADLINE: the single most important item, with its time
CATALYST: what could move the stock today, or "none found"
SENTIMENT: positive / negative / mixed / neutral, and why in a few words
NEW: what the new articles add or change vs. the previous summary
Older items that are no longer relevant can be dropped. Use only the
articles given; do not invent facts. Do not give buy/sell instructions."""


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
                {"role": "system", "content": SYSTEM_PROMPT},
                {"role": "user", "content": prompt},
            ],
            think=NEWS_THINK,
            keep_alive="30m",
        )
        return (resp.message.content or "").strip()
