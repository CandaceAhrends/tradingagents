"""US equity market clock for the header: open/closed, next open/close, and which feed is running.

Massive is the source of truth for "is it open right now" (/v1/marketstatus/now) and for holidays
and early closes (/v1/marketstatus/upcoming). If Massive can't be reached, it falls back to the
regular weekday schedule, 9:30-16:00 New York time.
"""
import json
import logging
import os
import time
from datetime import date, datetime, timedelta
from datetime import time as dtime
from zoneinfo import ZoneInfo

import httpx

logger = logging.getLogger("MarketClock")

NY = ZoneInfo("America/New_York")
REGULAR_OPEN = dtime(9, 30)
REGULAR_CLOSE = dtime(16, 0)
PRE_MARKET_START = dtime(4, 0)
AFTER_HOURS_END = dtime(20, 0)
API = "https://api.massive.com/v1/marketstatus"
NOW_TTL_S = 30           # the live status changes at most a few times a day
CALENDAR_TTL_S = 6 * 3600
FEED_STALE_S = 15        # no stream entry for this long = the Rust feed isn't running
FRESH_BAR_S = 120        # bars newer than this while the market is shut can't be real trades

# The real trading day the sim feed is replaying (YYYY-MM-DD), from the newest stream entry's
# replay_date tag; None for live data or the random mock. Kept here so the agent prompts can say
# which day they're looking at without threading it through the graph state.
_replay_date: str | None = None


def replay_date() -> str | None:
    return _replay_date


def set_replay_date(day: str | None):
    """Set by the caller that knows the feed is replaying a past day (ai-agents main.py)."""
    global _replay_date
    _replay_date = day or None


def replay_label(day: str | None = None) -> str:
    """'Fri Nov 13, 2026' for a replay date, or '' when there is none."""
    day = day or _replay_date
    if not day:
        return ""
    try:
        return date.fromisoformat(day).strftime("%a %b %-d, %Y")
    except ValueError:
        return day


def _note_replay(fields: dict, mode: str | None):
    global _replay_date
    _replay_date = (fields.get("replay_date") or None) if mode == "sim" else None


class MarketClock:
    def __init__(self):
        self._now: tuple[float, dict | None] = (0.0, None)
        self._calendar: tuple[float, dict[date, dict]] = (0.0, {})

    async def _get(self, path: str):
        headers = {"Authorization": f"Bearer {os.getenv('MASSIVE_API_KEY')}"}
        async with httpx.AsyncClient(timeout=5.0) as client:
            r = await client.get(f"{API}/{path}", headers=headers)
            r.raise_for_status()
            return r.json()

    async def live_status(self) -> dict | None:
        fetched, value = self._now
        if time.monotonic() - fetched > NOW_TTL_S:
            try:
                value = await self._get("now")
            except Exception as e:
                logger.warning("Market status unavailable: %s", type(e).__name__)
                value = None
            self._now = (time.monotonic(), value)
        return value

    async def calendar(self) -> dict[date, dict]:
        """NYSE holidays and early closes, keyed by date."""
        fetched, value = self._calendar
        if time.monotonic() - fetched > CALENDAR_TTL_S or not value:
            try:
                rows = await self._get("upcoming")
                value = {date.fromisoformat(r["date"]): r for r in rows if r.get("exchange") == "NYSE"}
            except Exception as e:
                logger.warning("Market calendar unavailable: %s", type(e).__name__)
            self._calendar = (time.monotonic(), value)
        return value

    async def status(self, now: datetime | None = None) -> dict:
        now = (now or datetime.now(NY)).astimezone(NY)
        return build_status(now, await self.calendar(), await self.live_status())


def session(day: date, calendar: dict[date, dict]) -> tuple[datetime, datetime] | None:
    """Regular-session open and close for a day, or None if the market is shut all day."""
    if day.weekday() >= 5:
        return None
    special = calendar.get(day)
    if special and special.get("status") == "closed":
        return None
    if special and special.get("status") == "early-close" and special.get("open") and special.get("close"):
        parse = lambda s: datetime.fromisoformat(s.replace("Z", "+00:00")).astimezone(NY)
        return parse(special["open"]), parse(special["close"])
    return (datetime.combine(day, REGULAR_OPEN, NY), datetime.combine(day, REGULAR_CLOSE, NY))


def build_status(now: datetime, calendar: dict[date, dict], live: dict | None) -> dict:
    today = session(now.date(), calendar)
    in_session = bool(today and today[0] <= now < today[1])

    if live and isinstance(live.get("market"), str):
        is_open = live["market"] == "open"
        if is_open:
            phase = "open"
        elif live.get("earlyHours"):
            phase = "pre-market"
        elif live.get("afterHours"):
            phase = "after-hours"
        else:
            phase = "closed"
        source = "massive"
    else:
        is_open = in_session
        if is_open:
            phase = "open"
        elif today and datetime.combine(now.date(), PRE_MARKET_START, NY) <= now < today[0]:
            phase = "pre-market"
        elif today and today[1] <= now < datetime.combine(now.date(), AFTER_HOURS_END, NY):
            phase = "after-hours"
        else:
            phase = "closed"
        source = "schedule"

    next_open = None
    for i in range(15):
        s = session(now.date() + timedelta(days=i), calendar)
        if s and s[0] > now:
            next_open = s[0]
            break

    holiday = calendar.get(now.date())
    upcoming = calendar.get(next_open.date()) if next_open else None
    return {
        "phase": phase,                    # open | pre-market | after-hours | closed
        "is_open": is_open,
        "now": now.isoformat(),
        "next_open": next_open.isoformat() if next_open else None,
        "next_close": today[1].isoformat() if is_open and today else None,
        "early_close": bool(is_open and calendar.get(now.date(), {}).get("status") == "early-close"),
        "holiday": holiday["name"] if holiday and holiday.get("status") == "closed" else None,
        "next_open_note": f"{upcoming['name']} early close" if upcoming and upcoming.get("status") == "early-close" else None,
        "source": source,                  # massive | schedule (fallback)
    }


def infer_mode(data: str | None, market_phase: str | None) -> str:
    """For feed builds that don't tag entries: guess sim when the market is shut but the bars are
    brand new (the mock stamps bars with the current time; real bars stop at the close and the
    delayed feed runs ~15 min behind). Anything else stays 'unknown'."""
    if not data or market_phase in (None, "open"):
        return "unknown"
    try:
        newest = max((row.get("bar_end_ms") or 0) for row in json.loads(data))
    except (ValueError, TypeError):
        return "unknown"
    return "sim" if newest and time.time() - newest / 1000 < FRESH_BAR_S else "unknown"


async def feed_status(redis_client, stream: str, market_phase: str | None = None) -> dict:
    """Which feed the Rust scanner is publishing (live/sim), from its newest stream entry."""
    try:
        latest = await redis_client.xrevrange(stream, count=1)
    except Exception:
        return {"mode": "offline", "age_seconds": None}
    if not latest:
        return {"mode": "offline", "age_seconds": None}
    fields = latest[0][1]
    try:
        age = max(0.0, time.time() - int(fields.get("ts", 0)) / 1000)
    except ValueError:
        age = None
    mode = fields.get("mode")
    inferred = mode is None   # older feed builds don't write the mode field
    if inferred:
        mode = infer_mode(fields.get("data"), market_phase)
    if age is None or age > FEED_STALE_S:
        mode = "offline"
    _note_replay(fields, mode)
    return {"mode": mode, "inferred": inferred, "age_seconds": round(age, 1) if age is not None else None,
            # set when the sim feed is replaying a real session
            "replay_date": _replay_date}


# One shared clock (its Massive lookups are cached), used by the API and the agent tools.
CLOCK = MarketClock()


async def resolve_mode(fields: dict) -> str:
    """live / sim / unknown for one stream entry: its own mode tag, or inferred for older feed builds."""
    if fields.get("mode"):
        _note_replay(fields, fields["mode"])
        return fields["mode"]
    phase = (await CLOCK.status())["phase"]
    return infer_mode(fields.get("data"), phase)
