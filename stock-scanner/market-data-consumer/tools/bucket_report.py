"""Load check and bucket balance report.

Listens to the workers' `metrics.worker.*` messages for --minutes and prints, per bucket:
average and peak events/s, max pending, worst p99 latency, and whether it fell behind. Then it
suggests a BUCKET_MAP that keeps every bucket under --target events/s: letters stay in A-Z
order and are packed greedily into contiguous buckets, which splits heavy buckets and merges
light neighbours in one pass. A single letter above the target is flagged; it can't be split,
because the ingester routes by first letter only.

    python tools/bucket_report.py --env .env --minutes 2 --target 40000

Run it while workers-launch is running (and the ingester or tools/fake_publisher.py is
publishing). Change the map outside market hours: stop the ingester and workers, edit .env,
run `workers-setup --prune`, then restart both.
"""
from __future__ import annotations

import argparse
import asyncio
import signal
import string
import sys
import time
from dataclasses import dataclass, field
from statistics import mean
from typing import Any

import orjson

from workers.buckets import OTHER, Bucket, load_buckets
from workers.config import Settings, add_env_argument, load_settings
from workers.natsconn import NatsUnreachable, connect_or_fail

LETTERS = string.ascii_uppercase


# ---------------------------------------------------------------------------
# collecting
# ---------------------------------------------------------------------------

@dataclass
class BucketSamples:
    events_per_sec: list[float] = field(default_factory=list)
    pending: list[int] = field(default_factory=list)
    p99: list[float] = field(default_factory=list)
    pids: set[int] = field(default_factory=set)
    # first letter -> highest events/s seen in any one report
    letter_peak: dict[str, float] = field(default_factory=dict)
    letter_sum: dict[str, float] = field(default_factory=dict)

    def add(self, m: dict[str, Any]) -> None:
        if m.get("events_per_sec") is not None:
            self.events_per_sec.append(float(m["events_per_sec"]))
        if m.get("pending") is not None:
            self.pending.append(int(m["pending"]))
        if m.get("latency_ms_p99") is not None:
            self.p99.append(float(m["latency_ms_p99"]))
        if m.get("pid"):
            self.pids.add(int(m["pid"]))
        for letter, rate in (m.get("letters_per_sec") or {}).items():
            self.letter_peak[letter] = max(self.letter_peak.get(letter, 0.0), float(rate))
            self.letter_sum[letter] = self.letter_sum.get(letter, 0.0) + float(rate)


@dataclass
class BucketRow:
    name: str
    reports: int
    avg: float | None
    peak: float | None
    max_pending: int | None
    worst_p99: float | None
    over_target: bool
    behind: bool
    why: str


def falling_behind(pending: list[int], limit: int) -> tuple[bool, str]:
    """Behind if pending ever passed `limit` messages, or kept growing over the run."""
    if not pending:
        return False, ""
    if max(pending) > limit:
        return True, f"pending reached {max(pending):,} (> {limit:,})"
    third = max(1, len(pending) // 3)
    early, late = mean(pending[:third]), mean(pending[-third:])
    if len(pending) >= 6 and late > 100 and late > 2 * max(early, 1):
        return True, f"pending growing ({early:,.0f} -> {late:,.0f})"
    return False, ""


def summarize(buckets: list[Bucket], samples: dict[str, BucketSamples], target: float,
              pending_limit: int) -> list[BucketRow]:
    rows = []
    for b in buckets:
        s = samples.get(b.name, BucketSamples())
        avg = mean(s.events_per_sec) if s.events_per_sec else None
        peak = max(s.events_per_sec) if s.events_per_sec else None
        behind, why = falling_behind(s.pending, pending_limit)
        over = peak is not None and peak > target
        if over:
            why = "; ".join(x for x in (why, f"peak above target {target:,.0f}/s") if x)
        rows.append(BucketRow(b.name, len(s.events_per_sec), avg, peak,
                              max(s.pending) if s.pending else None, max(s.p99) if s.p99 else None,
                              over, behind, why))
    return rows


# ---------------------------------------------------------------------------
# the suggested map
# ---------------------------------------------------------------------------

@dataclass
class Suggestion:
    bucket_map: str
    groups: list[tuple[str, float]]     # (bucket name, planned peak events/s)
    too_hot: list[tuple[str, float]]    # single letters above target


def letter_loads(buckets: list[Bucket], samples: dict[str, BucketSamples]) -> dict[str, float]:
    """Peak events/s per first letter. Uses the workers' per-letter numbers; for a bucket
    without them (an older worker) its peak is spread evenly over its letters."""
    load = {c: 0.0 for c in LETTERS}
    for b in buckets:
        if b.name == OTHER:
            continue
        s = samples.get(b.name)
        if s is None:
            continue
        if s.letter_peak:
            for c in b.letters:
                load[c] = s.letter_peak.get(c, 0.0)
        elif s.events_per_sec:
            for c in b.letters:
                load[c] = max(s.events_per_sec) / len(b.letters)
    return load


def suggest_map(load: dict[str, float], target: float) -> Suggestion:
    """Pack letters A-Z, in order, into contiguous buckets whose summed load stays <= target."""
    groups: list[list[str]] = []
    sums: list[float] = []
    too_hot = [(c, load[c]) for c in LETTERS if load[c] > target]
    for c in LETTERS:
        if groups and sums[-1] + load[c] <= target:
            groups[-1].append(c)
            sums[-1] += load[c]
        else:
            groups.append([c])
            sums.append(load[c])
    names = [g[0] if len(g) == 1 else f"{g[0]}-{g[-1]}" for g in groups]
    return Suggestion(",".join(names), list(zip(names, sums)), too_hot)


def current_map(settings: Settings, buckets: list[Bucket]) -> str:
    if settings.bucket_map:
        return settings.bucket_map
    return ",".join(b.name for b in buckets if b.name != OTHER)


# ---------------------------------------------------------------------------
# printing
# ---------------------------------------------------------------------------

def fmt(v: float | int | None, unit: str = "") -> str:
    return "-" if v is None else f"{v:,.0f}{unit}"


def render(settings: Settings, buckets: list[Bucket], rows: list[BucketRow], sug: Suggestion,
           seconds: float, target: float) -> str:
    head = ("bucket", "reports", "avg ev/s", "peak ev/s", "max pending", "worst p99", "status")
    table = [head] + [
        (r.name, str(r.reports), fmt(r.avg), fmt(r.peak), fmt(r.max_pending), fmt(r.worst_p99, " ms"),
         ("BEHIND: " if r.behind else "OVER: " if r.over_target else "ok") + (r.why if (r.behind or r.over_target) else ""))
        for r in rows
    ]
    widths = [max(len(t[i]) for t in table) for i in range(len(head) - 1)]
    lines = []
    for t in table:
        cells = [t[0].ljust(widths[0])] + [c.rjust(w) for c, w in zip(t[1:-1], widths[1:])]
        lines.append("  ".join(cells + [t[-1]]))

    total_avg = sum(r.avg or 0 for r in rows)
    out = [f"bucket report: {seconds / 60:.1f} min of metrics.worker.*, target {target:,.0f} ev/s per bucket",
           "", *lines, "", f"total average: {total_avg:,.0f} ev/s across {len(rows)} buckets"]
    flagged = [r.name for r in rows if r.behind or r.over_target]
    out.append(f"flagged: {', '.join(flagged)}" if flagged else "flagged: none")
    out += ["", f"current  BUCKET_MAP={current_map(settings, buckets)}",
            f"suggested BUCKET_MAP={sug.bucket_map}",
            "  planned peak per bucket: " + ", ".join(f"{n} {v:,.0f}" for n, v in sug.groups)]
    for c, v in sug.too_hot:
        out.append(f"  warning: letter {c} alone peaks at {v:,.0f} ev/s (> target); it can't be split "
                   f"further because the ingester routes by first letter")
    if sug.bucket_map == current_map(settings, buckets):
        out.append("  (same as the current map: no change needed)")
    return "\n".join(out)


# ---------------------------------------------------------------------------
# main
# ---------------------------------------------------------------------------

async def collect(settings: Settings, seconds: float, quiet: bool) -> dict[str, BucketSamples]:
    nc = await connect_or_fail(settings.nats_url, max_reconnect_attempts=-1)
    samples: dict[str, BucketSamples] = {}
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)

    async def on_msg(msg: Any) -> None:
        try:
            m = orjson.loads(msg.data)
        except orjson.JSONDecodeError:
            return
        name = m.get("bucket")
        if name:
            samples.setdefault(name, BucketSamples()).add(m)

    await nc.subscribe("metrics.worker.*", cb=on_msg)
    started = time.monotonic()
    if not quiet:
        print(f"listening to metrics.worker.* for {seconds / 60:.1f} min (Ctrl-C to stop early)...",
              file=sys.stderr, flush=True)
    try:
        await asyncio.wait_for(stop.wait(), timeout=seconds)
    except asyncio.TimeoutError:
        pass
    await nc.drain()
    if not samples:
        print(f"no metrics arrived in {time.monotonic() - started:.0f}s; is workers-launch running?",
              file=sys.stderr)
    return samples


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    add_env_argument(p)
    p.add_argument("--minutes", type=float, default=2.0, help="how long to listen (default 2)")
    p.add_argument("--target", type=float, default=40_000, help="max events/s per bucket (default 40000)")
    p.add_argument("--pending-limit", type=int, default=1_000,
                   help="pending messages that count as falling behind (default 1000)")
    args = p.parse_args(argv)

    settings = load_settings(args.env)
    buckets = load_buckets(settings)
    try:
        samples = asyncio.run(collect(settings, args.minutes * 60, quiet=False))
    except NatsUnreachable as e:
        sys.exit(f"bucket_report: {e}")
    rows = summarize(buckets, samples, args.target, args.pending_limit)
    sug = suggest_map(letter_loads(buckets, samples), args.target)
    print(render(settings, buckets, rows, sug, args.minutes * 60, args.target))


if __name__ == "__main__":
    main()
