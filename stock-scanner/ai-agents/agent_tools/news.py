import json
import logging
import os
import httpx
import redis.asyncio as redis
from datetime import datetime, timezone

logger = logging.getLogger("AgentTools")

# Create a module-level Redis connection for your tools
cache_client = redis.Redis(host="localhost", port=6379, decode_responses=True)

# MUST be async def to use await inside


async def get_stock_news(ticker: str, limit: int = 5) -> str:
    """
    Retrieve the most recent news articles and sentiment analysis for a specific stock ticker.

    Args:
        ticker: Stock ticker symbol, for example AAPL
        limit: Maximum number of articles to return

    Returns:
        JSON string with the news articles and their sentiment insights
    """
    # The model-facing tool has no date argument: models fill one in from their own idea of
    # "today" (Gemini sent 2026-03-31) and quietly read stale news. A cutoff, when one is
    # needed (the spike-news read), is set by code through fetch_stock_news.
    return await fetch_stock_news(ticker, limit)


async def fetch_stock_news(ticker: str, limit: int = 5, published_before: str = "") -> str:
    """get_stock_news plus an optional cutoff (UTC, e.g. 2026-11-13T23:59:00Z): only articles
    published at or before it. For code only; never handed to a model as a tool."""
    ticker = ticker.upper()
    today_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    published_before = (published_before or "").strip()
    cache_key = f"news_cache:{ticker}:{today_str}:{limit}:{published_before}"
    print("Fetching news for", ticker, "with cache key", cache_key)
    print("-------NEWS TOOL LOG START-------")
    try:
        # This await requires the function to be async
        cached_data = await cache_client.get(cache_key)
        if cached_data:
            logger.info(f"[CACHE HIT] Returning cached news for {ticker}")
            return cached_data
    except Exception as e:
        logger.warning(f"Redis cache read failed: {e}")

    logger.info(
        f"[CACHE MISS] Fetching live news for {ticker} from Massive API...")
    url = "https://api.massive.com/v2/reference/news"
    params = {
        "ticker": ticker,
        "limit": limit,
        "order": "desc",
        "sort": "published_utc",
    }
    if published_before:
        params["published_utc.lte"] = published_before
    # Key goes in a header, not the query string, so it never shows up in logged URLs or errors.
    # Read at call time; main.py runs load_dotenv() before the agent starts.
    headers = {"Authorization": f"Bearer {os.getenv('MASSIVE_API_KEY')}"}

    try:
        # This async context manager requires the function to be async
        async with httpx.AsyncClient() as client:
            response = await client.get(url, params=params, headers=headers, timeout=10.0)
            response.raise_for_status()
            data = response.json()

        condensed_news = []
        for article in data.get("results", []):
            condensed_news.append({
                "title": article.get("title"),
                "published_utc": article.get("published_utc"),
                "description": article.get("description"),
                "url": article.get("article_url"),
                "publisher": (article.get("publisher") or {}).get("name"),
                "insights": article.get("insights", [])
            })

        result_json = json.dumps({"status": "success", "news": condensed_news})

        try:
            # This await requires the function to be async
            await cache_client.setex(cache_key, 86400, result_json)
        except Exception as e:
            logger.warning(f"Redis cache write failed: {e}")

        return result_json

    except httpx.HTTPStatusError as e:
        # Report only the status code: the error text contains the URL, which includes the API key.
        logger.error(
            f"News request for {ticker} failed with HTTP {e.response.status_code}")
        return json.dumps({"status": "error", "message": f"news API returned HTTP {e.response.status_code}"})
    except httpx.RequestError as e:
        logger.error(f"Error fetching news for {ticker}: {type(e).__name__}")
        return json.dumps({"status": "error", "message": f"news request failed: {type(e).__name__}"})
