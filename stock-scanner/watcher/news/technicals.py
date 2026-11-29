"""Higher-timeframe trend for the ticker on screen, fetched once per ticker.

Pulls bars from Massive and computes the 5, 9 and 21 EMAs on:
  - year_ema:       daily bars over the last year
  - four_hour_ema:  4-hour bars over the last ~60 days
Each is labeled:
  uptrend    5 > 9 > 21 and all three EMAs rising
  downtrend  5 < 9 < 21 and all three EMAs falling
  neither    anything else
"""

import datetime as dt
import os

import httpx

AGGS_URL = "https://api.massive.com/v2/aggs/ticker/{ticker}/range/{mult}/{span}/{start}/{end}"
EMA_PERIODS = (5, 9, 21)
SLOPE_BARS = int(os.getenv("TREND_SLOPE_BARS", "3"))  # "rising" = higher than N bars ago

TIMEFRAMES = {
    "year_ema": (1, "day", 365),
    "four_hour_ema": (4, "hour", 60),
}


class TechnicalsError(Exception):
    pass


def ema(values: list[float], period: int) -> list[float]:
    k = 2 / (period + 1)
    out = [sum(values[:period]) / period]  # seed with the simple average
    for v in values[period:]:
        out.append(v * k + out[-1] * (1 - k))
    return out


def classify(closes: list[float]) -> dict:
    if len(closes) < max(EMA_PERIODS) + SLOPE_BARS:
        return {"trend": "neither", "reason": f"only {len(closes)} bars"}
    lines = {p: ema(closes, p) for p in EMA_PERIODS}
    now = {p: lines[p][-1] for p in EMA_PERIODS}
    before = {p: lines[p][-1 - SLOPE_BARS] for p in EMA_PERIODS}
    e5, e9, e21 = (now[p] for p in EMA_PERIODS)
    rising = all(now[p] > before[p] for p in EMA_PERIODS)
    falling = all(now[p] < before[p] for p in EMA_PERIODS)
    if e5 > e9 > e21 and rising:
        trend = "uptrend"
    elif e5 < e9 < e21 and falling:
        trend = "downtrend"
    else:
        trend = "neither"
    return {
        "trend": trend,
        "close": round(closes[-1], 2),
        "ema5": round(e5, 2),
        "ema9": round(e9, 2),
        "ema21": round(e21, 2),
    }


async def _closes(client: httpx.AsyncClient, ticker: str, mult: int, span: str, days: int) -> list[float]:
    end = dt.date.today()
    url = AGGS_URL.format(ticker=ticker, mult=mult, span=span,
                          start=end - dt.timedelta(days=days), end=end)
    try:
        resp = await client.get(url, params={"adjusted": "true", "sort": "asc", "limit": 50000})
        resp.raise_for_status()
    except httpx.HTTPStatusError as e:
        raise TechnicalsError(f"Massive bars returned HTTP {e.response.status_code}") from None
    except httpx.RequestError as e:
        raise TechnicalsError(f"Massive bars request failed: {type(e).__name__}") from None
    return [bar["c"] for bar in resp.json().get("results", [])]


async def fetch_technicals(ticker: str) -> dict:
    """e.g. {"year_ema": {"trend": "uptrend", ...}, "four_hour_ema": {...}}"""
    api_key = os.getenv("MASSIVE_API_KEY")
    if not api_key:
        raise TechnicalsError("MASSIVE_API_KEY is not set")
    headers = {"Authorization": f"Bearer {api_key}"}
    out = {}
    async with httpx.AsyncClient(headers=headers, timeout=15.0) as client:
        for name, (mult, span, days) in TIMEFRAMES.items():
            out[name] = classify(await _closes(client, ticker.upper(), mult, span, days))
    return out


def trend_summary(technicals: dict) -> dict:
    """Just the labels: {"year_ema": "uptrend", "four_hour_ema": "neither"}."""
    return {name: t.get("trend") for name, t in technicals.items()}
