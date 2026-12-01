"""Stand-in for the Rust ingester during tests.

Publishes micro-batches in the ingester's exact format: a JSON array of raw Massive events,
routed by the first letter of `sym` with the same bucket map, to `{SUBJECT_PREFIX}.{bucket}`,
using a core `nc.publish` (no JetStream ack), like the ingester. Batches go out when a bucket
reaches --batch events or every --flush-ms, also like the ingester (FLUSH_MAX_MSGS /
FLUSH_MAX_MS).

    python tools/fake_publisher.py --env .env --rate 50000 --duration 60
    python tools/fake_publisher.py --ev A          # per-second aggregates, like the live feed

Run `workers-setup` first so the TRADES stream exists and stores what this sends.
"""
from __future__ import annotations

import argparse
import asyncio
import random
import signal
import string
import sys
import time
from collections import Counter
from dataclasses import dataclass, field
from typing import Any

import orjson

from workers.buckets import Bucket, bucket_for_symbol, load_buckets
from workers.config import add_env_argument, load_settings
from workers.natsconn import NatsUnreachable, connect_or_fail

# Hot names get HOT_WEIGHT times the traffic of an ordinary random ticker.
HOT_SYMBOLS = ["AAPL", "NVDA", "TSLA", "SPY", "QQQ", "AMD", "MSFT", "AMZN", "META", "PLTR"]
HOT_WEIGHT = 60.0
CONDITIONS = [0, 12, 14, 37, 41]   # common sale conditions (regular, form T, odd lot, ...)


@dataclass
class Universe:
    """The symbols to trade, their pick weights, and a random-walk price per symbol."""

    rng: random.Random
    symbols: list[str]
    weights: list[float]
    price: dict[str, float] = field(default_factory=dict)

    @classmethod
    def make(cls, count: int, rng: random.Random) -> Universe:
        symbols = list(HOT_SYMBOLS[: min(count, len(HOT_SYMBOLS))])
        seen = set(symbols)
        while len(symbols) < count:
            sym = "".join(rng.choices(string.ascii_uppercase, k=rng.choice((1, 2, 3, 3, 4, 4, 4, 5))))
            if sym not in seen:
                seen.add(sym)
                symbols.append(sym)
        weights = [HOT_WEIGHT if s in HOT_SYMBOLS else 1.0 for s in symbols]
        price = {s: round(rng.lognormvariate(3.5, 1.0), 2) + 1 for s in symbols}
        return cls(rng, symbols, weights, price)

    def pick(self, k: int) -> list[str]:
        return self.rng.choices(self.symbols, weights=self.weights, k=k)

    def step(self, sym: str) -> float:
        p = self.price[sym] * (1 + self.rng.gauss(0, 0.0004))
        p = max(0.01, round(p, 2 if p >= 1 else 4))
        self.price[sym] = p
        return p


class EventMaker:
    """Builds raw Massive events: trades (`T`, the plan's format) or per-second aggregates
    (`A`, what the live ingester subscribes to)."""

    def __init__(self, universe: Universe, ev: str) -> None:
        self.u = universe
        self.ev = ev
        self.seq = 0
        self.day_volume: Counter[str] = Counter()

    def trade(self, sym: str, now_ms: int) -> dict[str, Any]:
        rng = self.u.rng
        self.seq += 1
        size = rng.choice((1, 5, 10, 25, 50, 100, 100, 100, 200, 300, 500, 1000))
        return {
            "ev": "T",
            "sym": sym,
            "x": rng.randint(1, 21),
            "i": str(self.seq),
            "z": rng.randint(1, 3),
            "p": self.u.step(sym),
            "s": size,
            "c": rng.sample(CONDITIONS, k=rng.choice((0, 1, 1, 2))),
            "t": now_ms,
            "q": self.seq,
        }

    def aggregate(self, sym: str, now_ms: int) -> dict[str, Any]:
        rng = self.u.rng
        start = now_ms - now_ms % 1000
        o = self.u.price[sym]
        c = self.u.step(sym)
        h, l = max(o, c) * (1 + rng.random() * 0.0005), min(o, c) * (1 - rng.random() * 0.0005)
        v = rng.choice((100, 200, 500, 1000, 2500, 5000))
        self.day_volume[sym] += v
        return {
            "ev": "A", "sym": sym, "v": v, "av": self.day_volume[sym], "op": o,
            "vw": round((o + c) / 2, 4), "o": o, "c": c, "h": round(h, 4), "l": round(l, 4),
            "a": round((o + c) / 2, 4), "z": rng.randint(50, 500), "s": start, "e": start + 1000,
        }

    def make(self, sym: str, now_ms: int) -> dict[str, Any]:
        return self.trade(sym, now_ms) if self.ev == "T" else self.aggregate(sym, now_ms)


class BucketBuffers:
    """Per-bucket batches, flushed at --batch events or on the flush timer."""

    def __init__(self, buckets: list[Bucket], batch: int) -> None:
        self.buckets = buckets
        self.batch = batch
        self.by_name = {b.name: b for b in buckets}
        self.pending: dict[str, list[dict[str, Any]]] = {b.name: [] for b in buckets}

    def add(self, event: dict[str, Any]) -> tuple[Bucket, list[dict[str, Any]]] | None:
        """Add an event; returns (bucket, full batch) when that bucket reached --batch."""
        bucket = bucket_for_symbol(event.get("sym"), self.buckets)
        buf = self.pending[bucket.name]
        buf.append(event)
        if len(buf) >= self.batch:
            self.pending[bucket.name] = []
            return bucket, buf
        return None

    def drain(self) -> list[tuple[Bucket, list[dict[str, Any]]]]:
        out = []
        for name, events in self.pending.items():
            if events:
                out.append((self.by_name[name], events))
                self.pending[name] = []
        return out


def parse_args(argv: list[str] | None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    add_env_argument(p)
    p.add_argument("--rate", type=float, default=50_000, help="events per second (default 50000)")
    p.add_argument("--batch", type=int, default=500, help="max events per batch (default 500)")
    p.add_argument("--symbols", type=int, default=3000, help="number of tickers (default 3000)")
    p.add_argument("--duration", type=float, default=0, help="seconds to run (default: until Ctrl-C)")
    p.add_argument("--flush-ms", type=float, default=5, help="flush partial batches this often (default 5)")
    p.add_argument("--ev", choices=("T", "A"), default="T",
                   help="T = trades (default), A = per-second aggregates like the live feed")
    p.add_argument("--report-sec", type=float, default=5, help="print rates this often (default 5)")
    p.add_argument("--seed", type=int, default=None, help="random seed, for repeatable runs")
    args = p.parse_args(argv)
    if args.rate <= 0 or args.batch < 1 or args.symbols < 1 or args.flush_ms <= 0:
        p.error("--rate, --batch, --symbols and --flush-ms must be positive")
    return args


def report(counts: Counter[str], buckets: list[Bucket], seconds: float, label: str) -> None:
    total = sum(counts.values())
    parts = "  ".join(f"{b.name}={counts[b.name] / seconds:,.0f}" for b in buckets)
    print(f"[{label}] {total / seconds:,.0f} ev/s total | {parts}", flush=True)


async def run(args: argparse.Namespace) -> int:
    settings = load_settings(args.env)
    buckets = load_buckets(settings)
    rng = random.Random(args.seed)
    universe = Universe.make(args.symbols, rng)
    maker = EventMaker(universe, args.ev)
    buffers = BucketBuffers(buckets, args.batch)

    try:
        nc = await connect_or_fail(settings.nats_url)
    except NatsUnreachable as e:
        print(f"fake_publisher: {e}", file=sys.stderr)
        return 1
    try:
        await nc.jetstream().stream_info(settings.stream_name)
    except Exception:  # noqa: BLE001
        print(f"warning: stream {settings.stream_name} doesn't exist; nothing will be stored "
              f"(run workers-setup first)", file=sys.stderr, flush=True)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)

    print(f"publishing {args.ev} events at {args.rate:,.0f}/s to {settings.subject_prefix}.<bucket> "
          f"({len(buckets)} buckets, {args.symbols} symbols, batch {args.batch}, flush {args.flush_ms:g} ms)",
          flush=True)

    async def send(bucket: Bucket, events: list[dict[str, Any]]) -> None:
        await nc.publish(bucket.subject, orjson.dumps(events))
        window[bucket.name] += len(events)
        total[bucket.name] += len(events)

    window: Counter[str] = Counter()
    total: Counter[str] = Counter()
    started = last_report = time.monotonic()
    made = 0
    tick = args.flush_ms / 1000
    while not stop.is_set():
        now = time.monotonic()
        if args.duration and now - started >= args.duration:
            break
        due = int((now - started) * args.rate) - made
        if due > 0:
            now_ms = time.time_ns() // 1_000_000
            for sym in universe.pick(due):
                full = buffers.add(maker.make(sym, now_ms))
                if full:
                    await send(*full)
            made += due
        for bucket, events in buffers.drain():   # the FLUSH_MAX_MS timer
            await send(bucket, events)

        if now - last_report >= args.report_sec:
            report(window, buckets, now - last_report, "sent")
            window.clear()
            last_report = now
        # Sleep what's left of the tick; if generating took longer, the next pass catches up.
        await asyncio.sleep(max(0.0, tick - (time.monotonic() - now)))

    for bucket, events in buffers.drain():
        await send(bucket, events)
    await nc.flush()
    elapsed = time.monotonic() - started
    report(total, buckets, elapsed, f"total {sum(total.values()):,} events in {elapsed:.1f}s")
    if sum(total.values()) < 0.95 * args.rate * elapsed:
        print(f"note: sent {sum(total.values()) / elapsed:,.0f}/s, below the requested "
              f"{args.rate:,.0f}/s (this process can't generate events any faster)", flush=True)
    await nc.drain()
    return 0


def main(argv: list[str] | None = None) -> None:
    sys.exit(asyncio.run(run(parse_args(argv))))


if __name__ == "__main__":
    main()
