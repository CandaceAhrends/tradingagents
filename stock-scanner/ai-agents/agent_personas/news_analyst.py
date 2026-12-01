"""Momentum analyst: is today's move backed by a catalyst?

The news is handed over in the prompt, so this persona has no tools and answers in a single
model call. It comes from the prefetch cache (prefetch.py), usually fetched before the click."""
from prefetch import NEWS_LIMIT, PREFETCH

from .base import Persona, describe_bar, sim_note

async def prompt(state: dict) -> list[dict]:
    feed = state.get("feed_mode")
    sym = state["bar"]["sym"]
    news = await PREFETCH.news(sym, state.get("session_date"))
    return [
        {"role": "system", "content":
            "You are a momentum analyst for intraday stocks. "
            "The latest news for the ticker is given below; use it to check for catalysts. "
            "Give 2-3 sentences of reasoning and a recommendation: BUY, SELL, or HOLD."
            + sim_note(feed)},
        {"role": "user", "content":
            f"{describe_bar(state['bar'], feed)}\n\n"
            f"Latest news for {sym} (JSON from the news API):\n{news}\n\n"
            "Is this move likely to continue? Why?"},
    ]


NEWS_ANALYST = Persona(
    name="news",
    channel="news_messages",
    tools=[],                 # news is pre-fetched in prompt(): one model call, no tool loop
    prompt=prompt,
    output="news_thoughts",
    label="Analyst",            # model not set: uses the default Ollama MODEL
)
