"""Per-bucket consumer; CLI `workers-worker --bucket A-C [--env PATH]`.

Binds to the bucket's existing durable pull consumer (workers-setup / workers-launch create
it; the worker never does), fetches batches, parses each message's JSON array of raw events,
hands the events to `process_events` (Phase 2 fills it in), and acks the message afterwards.

Every METRICS_INTERVAL_SEC it logs and publishes (core) to `metrics.worker.{bucket}`:
    bucket, pid, msgs_per_sec, events_per_sec, pending, latency_ms_p50, latency_ms_p99,
    symbols_seen, uptime_sec, bad_msgs, msgs, events, ts,
    letters_per_sec ({first letter of sym: events/s}, so tools/bucket_report.py can suggest splits)
Latency is now minus the event's `t` (trades), or `e` (end of an aggregate bar) when there's
no `t`, from a bounded sample of the last LATENCY_SAMPLE events.

SIGTERM / SIGINT: stop fetching, finish and ack the current batch, drain, exit 0.
A message that doesn't parse is logged (rate-limited), counted in bad_msgs and still acked,
so bad data never stops the worker.
"""
from __future__ import annotations

import argparse
import asyncio
import logging
import os
import signal
import sys
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Any

import nats
import orjson
from nats.aio.msg import Msg
from nats.js.errors import NotFoundError

from workers.buckets import Bucket, BucketError, load_buckets
from workers.config import Settings, SettingsError, add_env_argument, load_settings

LATENCY_SAMPLE = 10_000
BAD_MSG_LOG_EVERY_SEC = 10.0
ERROR_LOG_EVERY_SEC = 5.0

log = logging.getLogger("workers.worker")


# ---------------------------------------------------------------------------
# Phase 2 hook
# ---------------------------------------------------------------------------

def process_events(bucket: Bucket, events: list[dict[str, Any]]) -> None:
    """PHASE 2 HOOK: condition filter, 1 s / 1 m bars, EMA / rVol / % change, publishing
    bars.* and stats.*. Called once per message with its events, in stream order; the message
    is acked only after this returns. Does nothing in Phase 1."""
    return None


# ---------------------------------------------------------------------------
# logging with the bucket in every line
# ---------------------------------------------------------------------------

class _BucketFilter(logging.Filter):
    def __init__(self, bucket: str) -> None:
        super().__init__()
        self.bucket = bucket

    def filter(self, record: logging.LogRecord) -> bool:
        record.bucket = getattr(record, "bucket", self.bucket)
        return True


def setup_logging(bucket: str, level: int = logging.INFO) -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.addFilter(_BucketFilter(bucket))
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s [%(bucket)s] %(message)s"))
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(level)
    logging.getLogger("nats").setLevel(logging.WARNING)


class RateLimited:
    """Lets a log line through at most once per `every` seconds; counts what it held back."""

    def __init__(self, every: float) -> None:
        self.every = every
        self.last = -float("inf")
        self.held = 0

    def ready(self) -> int | None:
        """Number of suppressed occurrences since the last one let through, or None to skip."""
        now = time.monotonic()
        if now - self.last < self.every:
            self.held += 1
            return None
        held, self.held, self.last = self.held, 0, now
        return held


# ---------------------------------------------------------------------------
# metrics
# ---------------------------------------------------------------------------

def percentile(sorted_values: list[float], q: float) -> float | None:
    if not sorted_values:
        return None
    i = min(len(sorted_values) - 1, max(0, round(q * (len(sorted_values) - 1))))
    return sorted_values[i]


@dataclass
class Stats:
    started: float = field(default_factory=time.monotonic)
    msgs: int = 0
    events: int = 0
    bad_msgs: int = 0
    pending: int | None = None
    symbols: set[str] = field(default_factory=set)
    # events per first letter since the last report, for bucket_report's split suggestions
    letters: dict[str, int] = field(default_factory=dict)
    latency_ms: deque[float] = field(default_factory=lambda: deque(maxlen=LATENCY_SAMPLE))
    # values at the last report, for per-interval rates
    _last_at: float = field(default_factory=time.monotonic)
    _last_msgs: int = 0
    _last_events: int = 0

    def snapshot(self, bucket: str) -> dict[str, Any]:
        now = time.monotonic()
        span = max(now - self._last_at, 1e-9)
        lat = sorted(self.latency_ms)
        p50, p99 = percentile(lat, 0.50), percentile(lat, 0.99)
        out = {
            "bucket": bucket,
            "pid": os.getpid(),
            "msgs_per_sec": round((self.msgs - self._last_msgs) / span, 1),
            "events_per_sec": round((self.events - self._last_events) / span, 1),
            "pending": self.pending,
            "latency_ms_p50": None if p50 is None else round(p50, 1),
            "latency_ms_p99": None if p99 is None else round(p99, 1),
            "symbols_seen": len(self.symbols),
            "letters_per_sec": {k: round(v / span, 1) for k, v in sorted(self.letters.items())},
            "uptime_sec": round(now - self.started, 1),
            "bad_msgs": self.bad_msgs,
            "msgs": self.msgs,
            "events": self.events,
            "ts": time.time(),
        }
        self._last_at, self._last_msgs, self._last_events = now, self.msgs, self.events
        self.letters = {}
        return out


# ---------------------------------------------------------------------------
# the worker
# ---------------------------------------------------------------------------

class ConsumerMissing(RuntimeError):
    """The bucket's durable consumer doesn't exist (run workers-setup or workers-launch)."""


class Worker:
    def __init__(self, settings: Settings, bucket: Bucket) -> None:
        self.settings = settings
        self.bucket = bucket
        self.stats = Stats()
        self.metrics_subject = f"metrics.worker.{bucket.name}"
        self._bad_log = RateLimited(BAD_MSG_LOG_EVERY_SEC)
        self._err_log = RateLimited(ERROR_LOG_EVERY_SEC)
        self._closing = False   # set while draining on shutdown, so that isn't logged as a drop

    # -- connection --

    async def connect(self) -> nats.NATS:
        async def disconnected() -> None:
            if not self._closing:
                log.warning("disconnected from NATS; reconnecting")

        async def reconnected() -> None:
            log.info("reconnected to NATS")

        async def error(e: Exception) -> None:
            if self._err_log.ready() is not None:
                log.warning("nats: %s", e)

        log.info("connecting to %s", self.settings.nats_url)
        # max_reconnect_attempts=-1: keep trying forever, the first connect included.
        return await nats.connect(
            self.settings.nats_url,
            name=f"worker-{self.bucket.name}-{os.getpid()}",
            max_reconnect_attempts=-1,
            reconnect_time_wait=1,
            disconnected_cb=disconnected,
            reconnected_cb=reconnected,
            error_cb=error,
        )

    # -- message handling --

    def handle(self, msg: Msg) -> None:
        """Parse one message and count its events. Raises nothing for bad data."""
        try:
            events = orjson.loads(msg.data)
            if not isinstance(events, list):
                raise ValueError(f"payload is {type(events).__name__}, not a JSON array")
        except (orjson.JSONDecodeError, ValueError) as e:
            self._bad(msg, e)
            return

        stats = self.stats
        now_ms = time.time() * 1000
        symbols = stats.symbols
        letters = stats.letters
        latency = stats.latency_ms
        good: list[dict[str, Any]] = []
        for ev in events:
            if not isinstance(ev, dict):
                continue
            good.append(ev)
            sym = ev.get("sym")
            if sym:
                symbols.add(sym)
                first = sym[0]
                letters[first] = letters.get(first, 0) + 1
            t = ev.get("t") or ev.get("e")
            if isinstance(t, (int, float)):
                latency.append(now_ms - t)
        if len(good) != len(events):
            self._bad(msg, ValueError(f"{len(events) - len(good)} entries are not JSON objects"))

        stats.events += len(good)
        stats.msgs += 1
        process_events(self.bucket, good)

    def _bad(self, msg: Msg, err: Exception) -> None:
        self.stats.bad_msgs += 1
        held = self._bad_log.ready()
        if held is not None:
            seq = msg.metadata.sequence.stream if msg.reply else "?"
            more = f" (+{held} more since the last report)" if held else ""
            log.warning("bad message at stream seq %s: %s; acked and skipped%s", seq, err, more)

    # -- main loop --

    async def run(self, stop: asyncio.Event, nc: nats.NATS | None = None) -> Stats:
        """Consume until `stop` is set. Uses `nc` if given (tests), else its own connection,
        drained on the way out."""
        own = nc is None
        if nc is None:
            nc = await self.connect()
        js = nc.jetstream()
        try:
            await js.consumer_info(self.settings.stream_name, self.bucket.consumer)
        except NotFoundError:
            raise ConsumerMissing(
                f"consumer {self.bucket.consumer} doesn't exist on stream {self.settings.stream_name}; "
                f"run workers-setup (or workers-launch) first"
            ) from None

        sub = await js.pull_subscribe_bind(durable=self.bucket.consumer, stream=self.settings.stream_name)
        log.info("bound to %s on %s (%s), fetch %d / %d ms", self.bucket.consumer, self.settings.stream_name,
                 self.bucket.subject, self.settings.fetch_batch, self.settings.fetch_timeout_ms)
        reporter = asyncio.create_task(self._report_loop(nc, stop))
        try:
            while not stop.is_set():
                try:
                    msgs = await sub.fetch(self.settings.fetch_batch, timeout=self.settings.fetch_timeout_sec)
                except asyncio.TimeoutError:
                    continue      # nothing waiting
                except Exception as e:  # noqa: BLE001 - disconnects etc.: log, back off, retry
                    held = self._err_log.ready()
                    if held is not None:
                        log.warning("fetch failed: %s: %s", type(e).__name__, e)
                    await asyncio.sleep(0.5)
                    continue
                # A whole batch is finished and acked even if stop is set meanwhile.
                for msg in msgs:
                    self.handle(msg)
                    await msg.ack()
                if msgs and msgs[-1].reply:
                    self.stats.pending = msgs[-1].metadata.num_pending
                elif msgs:
                    self.stats.pending = 0
        finally:
            reporter.cancel()
            try:
                await reporter
            except asyncio.CancelledError:
                pass
            await self._report(nc)   # final numbers
            try:
                await sub.unsubscribe()
            except Exception:  # noqa: BLE001 - connection may already be gone
                pass
            if own:
                self._closing = True
                await nc.drain()
        log.info("stopped: %d msgs, %d events, %d bad", self.stats.msgs, self.stats.events, self.stats.bad_msgs)
        return self.stats

    async def _report_loop(self, nc: nats.NATS, stop: asyncio.Event) -> None:
        while not stop.is_set():
            try:
                await asyncio.wait_for(stop.wait(), timeout=self.settings.metrics_interval_sec)
            except asyncio.TimeoutError:
                await self._report(nc)

    async def _report(self, nc: nats.NATS) -> None:
        m = self.stats.snapshot(self.bucket.name)
        p50 = "-" if m["latency_ms_p50"] is None else f"{m['latency_ms_p50']:,.0f}"
        p99 = "-" if m["latency_ms_p99"] is None else f"{m['latency_ms_p99']:,.0f}"
        log.info("%s ev/s, %s msg/s, pending %s, latency p50 %s ms p99 %s ms, %d symbols, %d bad",
                 f"{m['events_per_sec']:,.0f}", f"{m['msgs_per_sec']:,.0f}",
                 "-" if m["pending"] is None else m["pending"], p50, p99, m["symbols_seen"], m["bad_msgs"])
        try:
            await nc.publish(self.metrics_subject, orjson.dumps(m))
        except Exception as e:  # noqa: BLE001 - metrics must never stop the worker
            log.debug("metrics publish failed: %s", e)


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="workers-worker", description="Consume one bucket's events.")
    parser.add_argument("--bucket", required=True, help="bucket name from the map, e.g. A-C or OTHER")
    add_env_argument(parser)
    args = parser.parse_args(argv)
    setup_logging(args.bucket)

    try:
        settings = load_settings(args.env)
        buckets = load_buckets(settings)
    except (SettingsError, BucketError) as e:
        log.error("%s", e)
        sys.exit(2)
    bucket = next((b for b in buckets if b.name == args.bucket), None)
    if bucket is None:
        log.error("bucket %r is not in the map; buckets are: %s", args.bucket, ", ".join(b.name for b in buckets))
        sys.exit(2)

    async def run() -> None:
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, lambda s=sig: (log.info("%s: finishing the current batch", s.name),
                                                      stop.set()))
        await Worker(settings, bucket).run(stop)

    try:
        asyncio.run(run())
    except ConsumerMissing as e:
        log.error("%s", e)
        sys.exit(3)
    sys.exit(0)


if __name__ == "__main__":
    main()
