"""Snapshot price chart for the chat agent.

The agent calls draw_price_chart with the levels it wants to show (entry, stop, targets...).
The tool reads the ticker's recent prices from the scanner's Redis stream (one top-50 snapshot
per second, live or simulated), builds a chart spec, and parks it here under an id. The model
only gets a short summary back; run_chat pops the full spec and sends it to the UI to draw.
"""
import json
import time
import uuid

import redis.asyncio as redis

from market_clock import resolve_mode

STREAM_NAME = "top50:stream"
cache_client = redis.Redis(host="localhost", port=6379, decode_responses=True)

MAX_MINUTES = 60          # the stream keeps ~1 hour
MAX_POINTS = 180          # one point per 5s over 15 minutes
MAX_LEVELS = 12
MAX_ZONES = 6
LEVEL_KINDS = {"entry", "stop", "target", "resistance", "support", "other"}

# chart_id -> spec, waiting for run_chat to deliver it. Dropped after 10 minutes if never sent.
_PENDING: dict[str, tuple[float, dict]] = {}
_PENDING_TTL_S = 600


def pop_chart(chart_id: str) -> dict | None:
    now = time.time()
    for k in [k for k, (t, _) in _PENDING.items() if now - t > _PENDING_TTL_S]:
        _PENDING.pop(k, None)
    item = _PENDING.pop(chart_id, None)
    return item[1] if item else None


def _as_list(value) -> list:
    """Models sometimes send arrays as JSON strings."""
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return []
    return value if isinstance(value, list) else []


def _num(v) -> float | None:
    try:
        f = float(v)
        return f if f == f and abs(f) < 1e9 else None   # drop NaN / absurd values
    except (TypeError, ValueError):
        return None


def _clean_levels(levels) -> list[dict]:
    out = []
    for lv in _as_list(levels)[:MAX_LEVELS]:
        if not isinstance(lv, dict) or (price := _num(lv.get("price"))) is None:
            continue
        kind = str(lv.get("kind", "other")).lower()
        out.append({"price": price, "label": str(lv.get("label", ""))[:40],
                    "kind": kind if kind in LEVEL_KINDS else "other"})
    return out


def _clean_zones(zones) -> list[dict]:
    out = []
    for z in _as_list(zones)[:MAX_ZONES]:
        if not isinstance(z, dict):
            continue
        low, high = _num(z.get("low")), _num(z.get("high"))
        if low is None or high is None:
            continue
        kind = str(z.get("kind", "other")).lower()
        out.append({"low": min(low, high), "high": max(low, high), "label": str(z.get("label", ""))[:40],
                    "kind": kind if kind in LEVEL_KINDS else "other"})
    return out


async def draw_price_chart(ticker: str, minutes: int = 15, levels: list[dict] | None = None,
                           zones: list[dict] | None = None, title: str = "") -> str:
    """
    Draw a price chart for the user: the ticker's last few minutes of price and VWAP from the
    scanner feed, with the levels and zones you choose drawn on top. Call this whenever the user
    asks for a chart, or when levels (entries, stops, targets, support, resistance) are easier to
    see than to read. The chart is shown to the user next to your reply, so refer to it instead of
    explaining how to plot it.

    Args:
        ticker: Stock ticker symbol, for example NVDA
        minutes: How many minutes of history to show, 5 to 60 (default 15)
        levels: Horizontal price lines, each {"price": 51.40, "label": "Stop", "kind": "stop"}; kind is one of entry, stop, target, resistance, support, other
        zones: Shaded price bands, each {"low": 51.10, "high": 51.20, "label": "Short entry", "kind": "entry"}
        title: Short chart title, for example "INTC short entry map"

    Returns:
        JSON summary of the drawn chart (points, time range, high/low/last), or an error
    """
    ticker = ticker.strip().upper()
    minutes = max(5, min(int(_num(minutes) or 15), MAX_MINUTES))
    start_ms = int((time.time() - minutes * 60) * 1000)

    try:
        entries = await cache_client.xrange(STREAM_NAME, min=f"{start_ms}-0", max="+")
    except Exception as e:
        return json.dumps({"status": "error", "message": f"feed unavailable: {type(e).__name__}"})

    # One point per bucket (the last snapshot in it) keeps the chart light.
    bucket_ms = max(1000, minutes * 60 * 1000 // MAX_POINTS)
    by_bucket: dict[int, dict] = {}
    for entry_id, fields in entries:
        ts = int(entry_id.split("-")[0])
        bucket = ts // bucket_ms
        # Cheap pre-check before parsing 50 rows of JSON.
        if f'"sym":"{ticker}"' not in fields.get("data", ""):
            continue
        row = next((b for b in json.loads(fields["data"]) if b.get("sym") == ticker), None)
        if row and _num(row.get("close")) is not None:
            by_bucket[bucket] = {"t": ts, "price": row["close"], "vwap": row.get("vwap")}

    points = [by_bucket[k] for k in sorted(by_bucket)]
    if len(points) < 2:
        return json.dumps({"status": "error",
                           "message": f"Not enough recent data for {ticker} in the last {minutes} minutes "
                                      "(it may have dropped out of the top-50 feed)."})

    feed = await resolve_mode(entries[-1][1])
    prices = [p["price"] for p in points]
    spec = {
        "id": uuid.uuid4().hex[:12],
        "sym": ticker,
        "title": str(title)[:80] or f"{ticker} · last {minutes} min",
        "feed": feed,
        "minutes": minutes,
        "points": points,
        "levels": _clean_levels(levels),
        "zones": _clean_zones(zones),
        "created_ms": int(time.time() * 1000),
    }
    _PENDING[spec["id"]] = (time.time(), spec)

    return json.dumps({
        "status": "success",
        "chart_id": spec["id"],
        "shown_to_user": True,
        "feed": feed,
        "points": len(points),
        "from": time.strftime("%H:%M:%S", time.localtime(points[0]["t"] / 1000)),
        "to": time.strftime("%H:%M:%S", time.localtime(points[-1]["t"] / 1000)),
        "last": prices[-1], "high": max(prices), "low": min(prices),
        "levels_drawn": len(spec["levels"]), "zones_drawn": len(spec["zones"]),
    })
