"""Spike news reader: why did this stock just spike? Reads the news and nothing else.

Runs on its own for the Alerts page (agent_graph/spike_news.py), not in the ticker analysis graph:
no checkpoint, no verdict, one short summary per spike alert.
"""
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from agent_tools.news import get_stock_news

from .base import Persona

NY = ZoneInfo("America/New_York")


def news_cutoff(alert: dict) -> str:
    """Only news up to the end of the spike's day (UTC); matters for replays of past days."""
    t = alert.get("bar_end_ms") or alert.get("ts")
    if not t:
        return ""
    day_end = datetime.fromtimestamp(t / 1000, NY).replace(hour=23, minute=59, second=0, microsecond=0)
    return day_end.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def spike_time(alert: dict) -> str:
    t = alert.get("bar_end_ms") or alert.get("ts")
    if not t:
        return "just now"
    return datetime.fromtimestamp(t / 1000, NY).strftime("%a %b %-d, %Y at %-I:%M:%S %p ET")


def prompt(alert: dict) -> list[dict]:
    sym = alert["sym"]
    roc = alert.get("roc_1m") or 0
    move = "jumped" if alert.get("dir") == "up" else "dropped"
    when = spike_time(alert)
    replay = alert.get("replay_date")
    context = (f"This spike is from a REPLAY of the {replay} session, so treat it as a past event. "
               if replay else "")
    return [
        {"role": "system", "content":
            "You are a news desk analyst. A stock just had a sharp one-minute price spike on heavy "
            "volume. Your only job: read its news and say whether a headline explains the move. "
            f"Call get_stock_news exactly once with ticker '{sym}', limit 8 "
            "(it returns news up to the end of the spike's day). Do not guess at news you were not given. If nothing in the articles plausibly "
            "explains a move at that time, say so plainly: many spikes have no news behind them.\n\n"
            "Reply in exactly this format, nothing before it:\n"
            "CATALYST: <one sentence: the headline that most likely explains the spike, or 'No clear news catalyst'>\n"
            "SENTIMENT: <POSITIVE, NEGATIVE, MIXED or NONE>\n"
            "TIMING: <one short sentence: was the news published before the spike, after it, or days earlier>\n"
            "- <2 to 4 short bullet points summarizing the relevant news, newest first>"},
        {"role": "user", "content":
            f"{context}{sym} {move} {roc:+.2f}% in one minute on {alert.get('rvol_1m') or 0:.1f}x its usual "
            f"volume, at {when}, trading near {alert.get('close')}. What news, if any, is behind it?"},
    ]


SPIKE_NEWS = Persona(
    name="spike_news",
    channel="spike_messages",
    tools=[get_stock_news],
    prompt=prompt,
    output="summary",
    label="Spike news",
)
