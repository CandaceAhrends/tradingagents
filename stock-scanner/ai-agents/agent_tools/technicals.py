import os  # <-- ADDED
import json
import logging
import httpx
import redis.asyncio as redis
from datetime import datetime, timezone

logger = logging.getLogger("AgentTools")
# Create a module-level Redis connection for your tools
cache_client = redis.Redis(host="localhost", port=6379, decode_responses=True)


async def fetch_technical_data(ticker: str, window: int = 50, limit: int = 5) -> str:
    """
    REQUIRED TOOL. Get the daily Exponential Moving Average (EMA) for a stock ticker.
    Call this before making any trading decision, to judge the trend and support/resistance:
    price above a rising 50 or 200 day EMA is an uptrend, below a falling one is a downtrend.

    Args:
        ticker: Stock ticker symbol, for example NVDA
        window: Number of trading days in the EMA, usually 50 or 200
        limit: Number of most recent EMA values to return, newest first

    Returns:
        JSON string with the most recent daily EMA values
    """
    logger.info(f"Agent fetching daily EMA for {ticker} (Window: {window})")
    ticker = ticker.upper()
    today_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    # <-- ADDED: Window and Limit in cache key to prevent collisions
    cache_key = f"ema_cache:{ticker}:{window}:{limit}:{today_str}"

    try:
        # This await requires the function to be async
        cached_data = await cache_client.get(cache_key)
        if cached_data:
            logger.info(f"[CACHE HIT] Returning cached EMA for {ticker}")
            return cached_data
    except Exception as e:
        logger.warning(f"Redis cache read failed: {e}")

    logger.info(
        f"[CACHE MISS] Fetching live EMA for {ticker} from Massive API...")
    url = f"https://api.massive.com/v1/indicators/ema/{ticker}"

    # Daily bars: a yearly timespan needs `window` years of history and returns no values.
    params = {
        "timespan": "day",
        "window": window,
        "series_type": "close",
        "limit": limit
    }

    # Key goes in a header, not the query string, so it never shows up in logged URLs or errors.
    # Read at call time; main.py runs load_dotenv() before the agent starts.
    headers = {"Authorization": f"Bearer {os.getenv('MASSIVE_API_KEY')}"}

    try:
        async with httpx.AsyncClient() as client:
            response = await client.get(url, params=params, headers=headers, timeout=10.0)
            response.raise_for_status()
            data = response.json()

            # The API returns values nested under results -> values
            ema_values = []
            for point in data.get("results", {}).get("values", []):
                ema_values.append({
                    "timestamp": point.get("timestamp"),
                    "value": round(point["value"], 2) if point.get("value") is not None else None
                })

            result_json = json.dumps({
                "status": "success",
                "timespan": "day",
                "window": window,
                "ema": ema_values
            })

            # <-- ADDED: Save the fetched data to Redis so the next call is a cache hit
            try:
                await cache_client.setex(cache_key, 86400, result_json)
            except Exception as e:
                logger.warning(f"Redis cache write failed: {e}")

            return result_json

    except httpx.HTTPStatusError as e:
        logger.error(
            f"EMA request for {ticker} failed with HTTP {e.response.status_code}")
        return json.dumps({"status": "error", "message": f"EMA API returned HTTP {e.response.status_code}"})
    except httpx.RequestError as e:
        logger.error(f"Error fetching EMA for {ticker}: {type(e).__name__}")
        return json.dumps({"status": "error", "message": f"EMA request failed: {type(e).__name__}"})
