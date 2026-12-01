"""Senior trader: weighs both analysts against the technicals and the desk's history, makes the call."""
import os
import re

from agent_tools.memory import get_prev_reasoning
from agent_tools.technicals import fetch_technical_data

from .base import Persona, describe_bar, sim_note


# same switch as agent_personas/__init__.py (read here too to avoid a circular import)
SCANNER_NEWS = os.getenv("SCANNER_NEWS", "false").strip().lower() == "true"


def prompt(state: dict) -> list[dict]:
    feed = state.get("feed_mode")
    reviewing = ("two junior analysts: a momentum/news analyst and a fundamentals analyst who read "
                 "the company's earnings. " if SCANNER_NEWS else
                 "a fundamentals analyst who read the company's earnings. News is covered "
                 "separately by the live chart desk, so don't guess at it. ")
    analysts = (f"News analyst:\n{state.get('news_thoughts') or '(none)'}\n\n" if SCANNER_NEWS else "")
    return [
        {"role": "system", "content":
            "You are a senior trader reviewing " + reviewing +
            "Call fetch_technical_data to check the EMA trend, and get_prev_reasoning to see "
            "the desk's earlier calls on this ticker. "
            "Decide whether the analysts' reasoning holds up against the technicals. "
            "Reply in this format:\n"
            "AGREE or DISAGREE: <one sentence why>\n"
            "EMA: <one sentence on the trend>\n"
            "FUNDAMENTALS: <one sentence on whether the earnings support the call>\n"
            "Current PRICE: <the latest price, if you checked it>\n"
            "CHANGE: <what changed since the last call and why, or 'First call on this ticker'>\n"
            "FINAL: BUY, SELL, or HOLD"
            "\nIgnore earlier calls whose indicators say feed 'sim' when judging what changed in "
            "the real market; they were made on simulated prices."
            + sim_note(feed)},
        {"role": "user", "content":
            f"{describe_bar(state['bar'], feed)}\n\n"
            f"{analysts}"
            f"Fundamentals analyst:\n{state.get('earnings_thoughts') or '(none)'}"},
    ]


def parse_verdict(text: str) -> str:
    m = re.search(r"FINAL:\s*(BUY|SELL|HOLD)", text, re.IGNORECASE)
    if m:
        return m.group(1).upper()
    found = re.findall(r"\b(BUY|SELL|HOLD)\b", text.upper())
    return found[-1] if found else "HOLD"


JUDGE = Persona(
    name="judge",
    channel="judge_messages",
    tools=[fetch_technical_data, get_prev_reasoning],
    prompt=prompt,
    output="judge_thoughts",
    label="Judge",
)
