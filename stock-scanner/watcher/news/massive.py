"""Fetch recent news for one ticker from the Massive API."""

import os

import httpx

NEWS_URL = "https://api.massive.com/v2/reference/news"


class NewsError(Exception):
    pass


async def fetch_news(ticker: str, limit: int = 10) -> list[dict]:
    """Newest-first articles for `ticker`, condensed to what the agents need."""
    api_key = os.getenv("MASSIVE_API_KEY")
    if not api_key:
        raise NewsError("MASSIVE_API_KEY is not set")

    params = {
        "ticker": ticker.upper(),
        "limit": limit,
        "order": "desc",
        "sort": "published_utc",
    }
    # Key goes in a header so it never appears in a logged URL or error.
    headers = {"Authorization": f"Bearer {api_key}"}
    try:
        async with httpx.AsyncClient() as client:
            resp = await client.get(NEWS_URL, params=params, headers=headers, timeout=10.0)
            resp.raise_for_status()
            data = resp.json()
    except httpx.HTTPStatusError as e:
        raise NewsError(f"Massive news returned HTTP {e.response.status_code}") from None
    except httpx.RequestError as e:
        raise NewsError(f"Massive news request failed: {type(e).__name__}") from None

    articles = []
    for a in data.get("results", []):
        insight = next(
            (i for i in a.get("insights") or [] if i.get("ticker") == ticker.upper()),
            {},
        )
        articles.append(
            {
                "id": a.get("id") or a.get("article_url"),
                "title": a.get("title"),
                "published_utc": a.get("published_utc"),
                "publisher": (a.get("publisher") or {}).get("name"),
                "description": a.get("description"),
                "sentiment": insight.get("sentiment"),
                "sentiment_reasoning": insight.get("sentiment_reasoning"),
                "url": a.get("article_url"),
            }
        )
    return articles
