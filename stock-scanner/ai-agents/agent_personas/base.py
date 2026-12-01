"""What every persona shares: the Persona shape, the bar summary, and the simulated-data warning."""
from dataclasses import dataclass, field
from typing import Awaitable, Callable, Optional

from market_clock import replay_label


@dataclass(frozen=True)
class Persona:
    """One agent role in the graph.

    name     - node prefix in the graph: <name>_prompt, <name>_agent, <name>_tools, <name>_done
    channel  - state key holding this persona's own conversation (personas never see each
               other's raw messages, only the conclusions passed along in prompts)
    tools    - the only tools this persona may call
    prompt   - builds the opening system + user messages from the ticker state; may be async,
               so a persona can fetch the data it always needs up front instead of
               spending a model call asking for it
    output   - state key where the persona's final answer is stored
    """
    name: str
    channel: str
    tools: list[Callable]
    prompt: Callable[[dict], list[dict] | Awaitable[list[dict]]]
    output: str
    label: str = ""                      # shown in the UI log, e.g. "Analyst"
    extra: dict = field(default_factory=dict)
    model: str | None = None


SIM_NOTE = (
    "IMPORTANT: the market is closed, so this ticker's price, volume and % change come from a "
    "SIMULATED mock feed, not real trading. The news, EMA and SEC earnings tools still return "
    "real data, which will not match these prices. Treat this as a practice run: begin your reply "
    "with 'SIMULATED DATA:' and do not present the call as a real trading signal."
)


def replay_note(day: str) -> str:
    return (
        f"IMPORTANT: the market is closed, so this ticker's price, volume and % change are a REPLAY of "
        f"the real trading session on {day}, played back second by second at that day's times. They "
        "are real past prices, not live trading. The news, EMA and SEC earnings tools return today's "
        "data, which may be newer than the replayed prices. Treat this as a practice run: begin your "
        f"reply with 'REPLAYED DATA ({day}):' and do not present the call as a live trading signal."
    )


def sim_note(feed: Optional[str]) -> str:
    """Extra system-prompt text when the prices are simulated or replayed; empty otherwise."""
    if feed != "sim":
        return ""
    day = replay_label()
    return f"\n\n{replay_note(day) if day else SIM_NOTE}"


def describe_bar(b: dict, feed: Optional[str] = None) -> str:
    vs_vwap = "above" if b["close"] > b["vwap"] else "below"
    day = replay_label() if feed == "sim" else ""
    source = (f"REPLAY of the real {day} session (mock feed, market closed)" if day
              else "SIMULATED (mock feed, market closed)" if feed == "sim"
              else "live market feed" if feed == "live" else "scanner feed")
    return (
        f"Data source: {source}\n"
        f"Ticker: {b['sym']} (#{b['rank']} by day volume)\n"
        f"Price: {b['close']} vs previous close {b['prev_close']} ({b['pct_change']:+.2f}%)\n"
        f"Trading {vs_vwap} VWAP ({b['vwap']})\n"
        f"Day volume: {b['day_volume']:,} shares"
    )
