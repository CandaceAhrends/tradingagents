import json
from typing import TypedDict


class Bar(TypedDict):
    rank: int
    sym: str
    close: float
    open: float
    high: float
    low: float
    vwap: float
    volume: int
    day_volume: int
    bar_end_ms: int
    prev_close: float
    pct_change: float


def parse_bars(raw) -> list[Bar]:
    if isinstance(raw, bytes):
        raw = raw.decode()
    data = json.loads(raw)
    while isinstance(data, str):      # your sample had escaped quotes -> double-encoded
        data = json.loads(data)
    return data


def init_states(bars: list[Bar]) -> list[dict]:
    return [
        {
            "bar": b,
            "signals": {},
            "interesting": False,
            "messages": [],
            "emaDay": None
        }
        for b in bars
    ]


def init_state_graph(raw: str | bytes | None) -> list[dict]:
    bars = parse_bars(raw)
    states = init_states(bars)

    return states
