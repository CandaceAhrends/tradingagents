import json

import redis.asyncio as redis

from market_clock import replay_label, resolve_mode

STREAM_NAME = "top50:stream"
cache_client = redis.Redis(host="localhost", port=6379, decode_responses=True)


async def get_live_quote(ticker: str) -> str:
    """
    Get the latest live bar for a ticker from the scanner feed: price, open, high, low,
    VWAP, day volume, % change and rank. Use this to see how the stock has moved since
    the analysis was written.

    Args:
        ticker: Stock ticker symbol, for example NVDA

    Returns:
        JSON string with the latest bar and the feed it came from ("live" or "sim" =
        simulated while the market is closed), or an error if the ticker is not in the feed
    """
    ticker = ticker.strip().upper()
    try:
        latest = await cache_client.xrevrange(STREAM_NAME, count=1)
    except Exception as e:
        return json.dumps({"status": "error", "message": f"feed unavailable: {type(e).__name__}"})
    if not latest:
        return json.dumps({"status": "error", "message": "no snapshot in the feed yet"})

    fields = latest[0][1]
    feed = await resolve_mode(fields)
    bars = json.loads(fields["data"])
    bar = next((b for b in bars if b.get("sym") == ticker), None)
    if bar is None:
        return json.dumps({"status": "error", "message": f"{ticker} is not in the current top-50 snapshot"})
    result = {"status": "success", "feed": feed, "bar": bar}
    if feed == "sim":
        day = replay_label()
        result["note"] = (f"REPLAYED price from the real {day} session (market closed); not a live quote."
                          if day else "SIMULATED price from the mock feed (market closed); not a real quote.")
    return json.dumps(result)
