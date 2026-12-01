"""Fundamentals analyst: do the company's reported earnings support the move?

The SEC report is handed over in the prompt, so this persona has no tools and answers in a single
model call. It comes from the prefetch cache (prefetch.py), usually fetched before the click."""
from prefetch import PREFETCH

from .base import Persona, describe_bar, sim_note


async def prompt(state: dict) -> list[dict]:
    feed = state.get("feed_mode")
    sym = state["bar"]["sym"]
    report = await PREFETCH.earnings(sym, state.get("session_date"))
    return [
        {"role": "system", "content":
            "You are a fundamentals analyst on a trading desk. The company's SEC filings "
            "(financials and the latest earnings press release) are given below. From the last few periods assess: revenue "
            "and diluted EPS trend (growth or decline, accelerating or slowing), net margin "
            "(net income / revenue), and what the latest earnings press release says about "
            "guidance and the main drivers. Then say whether the fundamentals support today's move. "
            "Quote the key numbers (with the period) so the desk can check them. If the company has "
            "no SEC financials (e.g. a foreign filer), say so plainly instead of guessing. "
            "Reply in 3-4 sentences, then a final line: FUNDAMENTALS: STRONG, MIXED, or WEAK."
            + sim_note(feed)},
        {"role": "user", "content":
            f"{describe_bar(state['bar'], feed)}\n\n"
            f"SEC earnings report for {sym} (JSON):\n{report}\n\n"
            "What do the latest earnings say about this company, and do they support the move?"},
    ]


EARNINGS_ANALYST = Persona(
    name="earnings",
    channel="earnings_messages",
    tools=[],                 # report is pre-fetched in prompt(): one model call, no tool loop
    prompt=prompt,
    output="earnings_thoughts",
    label="Fundamentals",       # model not set: uses the default Ollama MODEL
)
