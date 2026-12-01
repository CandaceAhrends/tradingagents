"""OHLCV candles from Massive's REST aggregates, for any timeframe and span.

fetch_candles() feeds the Alerts page chart (GET /api/candles); get_candles() is the same data
as an agent tool. Works for live spikes (Massive data is ~15 min delayed on this plan) and for
replayed days (their spike times are that day's real times). The random mock has no real history.
"""
import json
import logging
import os
import re
import time
from datetime import datetime
from zoneinfo import ZoneInfo

import httpx

logger = logging.getLogger("AgentTools")
NY = ZoneInfo("America/New_York")
API = "https://api.massive.com"

UNIT_MS = {"minute": 60_000, "hour": 3_600_000, "day": 86_400_000}
_TF_RE = re.compile(r"^(\d{1,3})\s*(m|min|minute|h|hour|d|day)s?$")
MAX_CANDLES = 500
MAX_SPAN_MIN = 60 * 24 * 400   # ~a year and a bit

# (sym, mult, unit, from, to) -> (expires_at, payload)
_CACHE: dict[tuple, tuple[float, dict]] = {}


def parse_timeframe(tf: str) -> tuple[int, str]:
    """'5m' -> (5, 'minute'), '1h' -> (1, 'hour'), '1d' -> (1, 'day')."""
    m = _TF_RE.match(str(tf).strip().lower())
    if not m:
        raise ValueError(f"timeframe must look like 1m, 5m, 15m, 1h or 1d (got {tf!r})")
    mult = int(m.group(1))
    unit = {"m": "minute", "min": "minute", "minute": "minute", "h": "hour", "hour": "hour",
            "d": "day", "day": "day"}[m.group(2)]
    if mult < 1:
        raise ValueError("timeframe must be at least 1")
    return mult, unit


def _et(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, NY).strftime("%Y-%m-%d %H:%M")


async def fetch_candles(ticker: str, timeframe: str = "5m", span_minutes: int = 60,
                        around_ms: int | None = None, end_ms: int | None = None) -> dict:
    """Candles covering `span_minutes`: centred on `around_ms`, else ending at `end_ms` (default now).

    Returns {sym, timeframe, from_ms, to_ms, candles: [{t, o, h, l, c, v, vw, n}]}; t is the
    candle's start (ms). Raises ValueError for bad input and RuntimeError when Massive fails.
    """
    sym = ticker.strip().upper()
    if not re.match(r"^[A-Z][A-Z0-9.\-]{0,9}$", sym):
        raise ValueError(f"not a ticker: {ticker!r}")
    mult, unit = parse_timeframe(timeframe)
    tf_ms = mult * UNIT_MS[unit]
    span_ms = max(5, min(int(span_minutes), MAX_SPAN_MIN)) * 60_000
    if span_ms // tf_ms > MAX_CANDLES:
        raise ValueError(f"{span_minutes} min of {timeframe} candles is more than {MAX_CANDLES}; "
                         "use a bigger timeframe or a shorter span")

    if around_ms:
        start, end = int(around_ms) - span_ms // 2, int(around_ms) + span_ms // 2
    else:
        end = int(end_ms or time.time() * 1000)
        start = end - span_ms
    if unit != "day":
        start -= start % tf_ms   # whole candles (ET offsets are whole hours, so this lines up)

    key = (sym, mult, unit, start, end)
    hit = _CACHE.get(key)
    if hit and hit[0] > time.time():
        return hit[1]

    key_env = os.getenv("MASSIVE_API_KEY")
    if not key_env:
        raise RuntimeError("MASSIVE_API_KEY is not set")
    url = f"{API}/v2/aggs/ticker/{sym}/range/{mult}/{unit}/{start}/{end}"
    async with httpx.AsyncClient(timeout=20) as client:
        r = await client.get(url, params={"adjusted": "true", "sort": "asc", "limit": 50000},
                             headers={"Authorization": f"Bearer {key_env}"})
    if r.status_code != 200:
        raise RuntimeError(f"Massive aggregates returned HTTP {r.status_code}")
    rows = r.json().get("results") or []
    candles = [{"t": b["t"], "o": b["o"], "h": b["h"], "l": b["l"], "c": b["c"],
                "v": round(b.get("v", 0)), "vw": b.get("vw"), "n": b.get("n")}
               for b in rows if start <= b["t"] <= end]
    payload = {"sym": sym, "timeframe": f"{mult}{unit[0]}", "from_ms": start, "to_ms": end,
               "candles": candles}
    # Recent windows can still fill in (delayed data); history doesn't change.
    recent = end > time.time() * 1000 - 30 * 60_000
    _CACHE[key] = (time.time() + (30 if recent else 3600), payload)
    if len(_CACHE) > 500:
        for k in sorted(_CACHE, key=lambda k: _CACHE[k][0])[:100]:
            _CACHE.pop(k, None)
    return payload


async def get_candles(ticker: str, timeframe: str = "5m", span_minutes: int = 60,
                      center_time: str = "") -> str:
    """
    Get OHLCV candlesticks for a stock over a chosen window, for example 5-minute candles for the
    last 60 minutes, or 15-minute candles for the day. Use it to read the recent price structure:
    trend, ranges, breakouts, and which candles carried the volume.

    Args:
        ticker: Stock ticker symbol, for example NVDA
        timeframe: Candle size: 1m, 5m, 15m, 30m, 1h or 1d (default 5m)
        span_minutes: How many minutes the window covers, for example 60 or 390 for a full day (default 60)
        center_time: Optional New York time to centre the window on, as "YYYY-MM-DD HH:MM" (for example the time of a price spike); empty means the window ends now

    Returns:
        JSON with each candle (time in New York, open, high, low, close, volume) and a short summary
    """
    around = None
    if center_time.strip():
        try:
            around = int(datetime.strptime(center_time.strip(), "%Y-%m-%d %H:%M")
                         .replace(tzinfo=NY).timestamp() * 1000)
        except ValueError:
            return json.dumps({"status": "error", "message": "center_time must be 'YYYY-MM-DD HH:MM' (New York)"})
    try:
        data = await fetch_candles(ticker, timeframe, span_minutes, around_ms=around)
    except (ValueError, RuntimeError) as e:
        return json.dumps({"status": "error", "message": str(e)})
    except httpx.HTTPError as e:
        return json.dumps({"status": "error", "message": f"Massive unavailable: {type(e).__name__}"})

    c = data["candles"]
    if not c:
        return json.dumps({"status": "error", "message": f"No {timeframe} candles for {data['sym']} "
                           f"between {_et(data['from_ms'])} and {_et(data['to_ms'])} ET (market closed?)"})
    biggest = max(c, key=lambda x: x["v"])
    return json.dumps({
        "status": "success", "ticker": data["sym"], "timeframe": data["timeframe"],
        "from": _et(c[0]["t"]), "to": _et(c[-1]["t"]), "count": len(c),
        "summary": {
            "open": c[0]["o"], "close": c[-1]["c"],
            "change_pct": round((c[-1]["c"] - c[0]["o"]) / c[0]["o"] * 100, 2) if c[0]["o"] else None,
            "high": max(x["h"] for x in c), "low": min(x["l"] for x in c),
            "volume": sum(x["v"] for x in c),
            "biggest_volume_candle": {"time": _et(biggest["t"]), "volume": biggest["v"]},
        },
        # [time ET, open, high, low, close, volume]; at most the last 120 to keep the reply small
        "candles": [[_et(x["t"])[11:] if data["timeframe"][-1] != "d" else _et(x["t"])[:10],
                     x["o"], x["h"], x["l"], x["c"], x["v"]] for x in c[-120:]],
    })
