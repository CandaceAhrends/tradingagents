"""The only questions the chat accepts while typed input is locked.

The UI sends a preset id ({"action": "chat", "sym": "NVDA", "preset": "risk_reward"}) and the
bridge turns it into the question text here, so nothing the browser sends reaches the model as
free text. Set CHAT_FREE_TEXT=true in .env to accept typed questions again.
"""
import os
import re
from dataclasses import dataclass
from typing import Callable

# Tickers like NVDA, BRK.B, BF-B. Anything else is rejected before it reaches the graph.
SYMBOL_RE = re.compile(r"^[A-Z][A-Z0-9.\-]{0,9}$")


def free_text_enabled() -> bool:
    return os.getenv("CHAT_FREE_TEXT", "false").strip().lower() in ("1", "true", "yes")


def valid_symbol(sym: str) -> bool:
    return bool(SYMBOL_RE.match(sym))


@dataclass(frozen=True)
class Preset:
    id: str
    label: str                              # button text
    question: Callable[[str, str | None], str]  # (sym, verdict) -> question sent to the model
    chart: bool = False                     # draws a chart (styled differently in the UI)


def _chart_entry(sym: str, verdict: str | None) -> str:
    what = {
        "BUY": "a good entry point for your BUY (long) call",
        "SELL": "a good entry point for your SELL (short) call",
        "HOLD": "where a good entry would be if your HOLD turns into a trade (long or short), and what would trigger it",
    }.get(verdict or "", "a good entry point for your call")
    return (f"Draw a chart of {sym}'s last 15 minutes showing {what}: mark the entry zone, the stop, "
            "and one or two targets, then explain the entry in 2-3 sentences.")


PRESETS: list[Preset] = [
    Preset("chart_entry", "Chart my entry", _chart_entry, chart=True),
    Preset("chart_levels", "Chart support / resistance", lambda s, v: (
        "Draw a chart of the last 15 minutes marking the key support and resistance levels (kinds "
        "'support' and 'resistance'), and say in 2 sentences which level matters most right now."), chart=True),
    Preset("why_verdict", "Why this verdict?", lambda s, v:
           "Why this verdict? Walk me through the main reasons in order of importance."),
    Preset("risk_reward", "Risk / reward?", lambda s, v:
           "What's the risk/reward on your call right now? Give the entry, stop and target prices and the ratio."),
    Preset("price_now", "Price now?", lambda s, v:
           "What is the price now, and how has it moved since your analysis?"),
    Preset("earnings", "Latest earnings?", lambda s, v:
           "Summarize the latest earnings: revenue and EPS trend, margins and guidance, and whether they support your call."),
    Preset("news", "News catalyst?", lambda s, v:
           "What news is driving the stock today, and is the catalyst likely to last?"),
    Preset("vs_last_call", "vs. last call?", lambda s, v:
           "How does this call compare with the desk's earlier calls on this ticker, and what changed?"),
    Preset("change_mind", "What would change your mind?", lambda s, v:
           "What would change your mind? Name the price levels or events that would flip the call."),
]
BY_ID = {p.id: p for p in PRESETS}


def listing() -> dict:
    """What the UI needs to draw the buttons (question shown as a tooltip)."""
    return {
        "free_text": free_text_enabled(),
        "presets": [{"id": p.id, "label": p.label, "chart": p.chart, "question": p.question("this stock", None)}
                    for p in PRESETS],
    }
