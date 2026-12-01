"""The fake publisher must send what the ingester sends: raw events, routed by the bucket map."""
from __future__ import annotations

import random
import sys
from pathlib import Path

import orjson

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))

from fake_publisher import HOT_SYMBOLS, BucketBuffers, EventMaker, Universe  # noqa: E402

from workers.buckets import bucket_for_symbol, parse_buckets  # noqa: E402

BUCKETS = parse_buckets(None, 3, "trades.raw", "calc")


def test_universe_has_hot_symbols_and_unique_tickers() -> None:
    u = Universe.make(3000, random.Random(1))
    assert len(u.symbols) == len(set(u.symbols)) == 3000
    assert u.symbols[: len(HOT_SYMBOLS)] == HOT_SYMBOLS
    assert all(s.isalpha() and s.isupper() and 1 <= len(s) <= 5 for s in u.symbols)
    picks = u.pick(20_000)
    assert picks.count("AAPL") > 20_000 / 3000 * 10   # hot names are much busier


def test_trade_events_have_the_massive_fields() -> None:
    maker = EventMaker(Universe.make(50, random.Random(2)), "T")
    ev = maker.make("AAPL", 1_763_660_400_123)
    assert set(ev) == {"ev", "sym", "x", "i", "z", "p", "s", "c", "t", "q"}
    assert ev["ev"] == "T" and ev["sym"] == "AAPL" and ev["t"] == 1_763_660_400_123
    assert isinstance(ev["p"], float) and ev["p"] > 0 and isinstance(ev["s"], int) and ev["s"] > 0
    assert isinstance(ev["c"], list) and isinstance(ev["i"], str)
    assert maker.make("NVDA", 1)["q"] == ev["q"] + 1


def test_aggregate_events_have_the_massive_fields() -> None:
    maker = EventMaker(Universe.make(50, random.Random(3)), "A")
    ev = maker.make("SPY", 1_763_660_400_123)
    assert set(ev) == {"ev", "sym", "v", "av", "op", "vw", "o", "c", "h", "l", "a", "z", "s", "e"}
    assert ev["ev"] == "A" and ev["s"] == 1_763_660_400_000 and ev["e"] == ev["s"] + 1000
    assert ev["l"] <= min(ev["o"], ev["c"]) and ev["h"] >= max(ev["o"], ev["c"])


def test_batches_are_routed_like_the_ingester() -> None:
    u = Universe.make(500, random.Random(4))
    maker = EventMaker(u, "T")
    buffers = BucketBuffers(BUCKETS, batch=50)
    batches = []
    for sym in u.pick(5000):
        full = buffers.add(maker.make(sym, 0))
        if full:
            batches.append(full)
    batches += buffers.drain()

    assert sum(len(evs) for _, evs in batches) == 5000
    for bucket, events in batches:
        assert 1 <= len(events) <= 50
        assert all(bucket_for_symbol(e["sym"], BUCKETS) is bucket for e in events)
        # the wire format: one JSON array of the raw events
        assert orjson.loads(orjson.dumps(events)) == events
    assert buffers.drain() == []
