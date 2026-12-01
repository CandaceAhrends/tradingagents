"""A worker reads only its bucket, counts every event, acks everything (needs a nats-server)."""
from __future__ import annotations

import asyncio
from collections.abc import Callable

import nats
import orjson

from workers.buckets import Bucket, load_buckets
from workers.config import Settings
from workers.jsadmin import ensure_jetstream
from workers.worker import ConsumerMissing, Worker


def trades(syms: list[str], n: int, start: int = 0) -> list[dict]:
    return [{"ev": "T", "sym": syms[i % len(syms)], "p": 100.0 + i, "s": 100, "c": [], "t": 1_000 + start + i,
             "x": 4, "i": str(start + i), "z": 3, "q": start + i} for i in range(n)]


def by_name(buckets: list[Bucket], name: str) -> Bucket:
    return next(b for b in buckets if b.name == name)


async def publish_batches(nc: nats.NATS, subject: str, events: list[dict], batch: int) -> int:
    for i in range(0, len(events), batch):
        await nc.publish(subject, orjson.dumps(events[i:i + batch]))   # core, like the ingester
    return -(-len(events) // batch)


async def wait_stream(nc: nats.NATS, stream: str, count: int) -> None:
    js = nc.jetstream()
    async with asyncio.timeout(5):
        while (await js.stream_info(stream)).state.messages < count:
            await asyncio.sleep(0.02)


async def run_until(worker: Worker, nc: nats.NATS, done: Callable[[], bool], timeout: float = 10.0) -> None:
    stop = asyncio.Event()
    task = asyncio.create_task(worker.run(stop, nc=nc))
    try:
        async with asyncio.timeout(timeout):
            while not done():
                if task.done():
                    task.result()   # surface a crash
                await asyncio.sleep(0.02)
    finally:
        stop.set()
        await task


async def test_worker_reads_only_its_bucket_and_acks_everything(
    nc: nats.NATS, make_settings: Callable[..., Settings]
) -> None:
    s = make_settings(metrics_interval_sec=0.2)
    buckets = load_buckets(s)
    await ensure_jetstream(s, buckets, nc=nc)
    ac, su = by_name(buckets, "A-C"), by_name(buckets, "S-U")

    ac_events = trades(["AAPL", "AMD", "BRK.B", "CSCO"], 2_345)
    su_events = trades(["SPY", "TSLA", "UBER"], 1_111, start=10_000)
    n_ac = await publish_batches(nc, ac.subject, ac_events, 500)
    n_su = await publish_batches(nc, su.subject, su_events, 300)
    await nc.flush()
    await wait_stream(nc, s.stream_name, n_ac + n_su)

    metrics: list[dict] = []
    async def collect(msg) -> None:
        metrics.append(orjson.loads(msg.data))

    msub = await nc.subscribe(f"metrics.worker.{ac.name}", cb=collect)

    worker = Worker(s, ac)
    await run_until(worker, nc, lambda: worker.stats.events >= len(ac_events))
    await asyncio.sleep(0.3)     # nothing more should arrive
    await msub.unsubscribe()

    assert worker.stats.events == len(ac_events)
    assert worker.stats.msgs == n_ac
    assert worker.stats.symbols == {"AAPL", "AMD", "BRK.B", "CSCO"}   # nothing from S-U
    assert worker.stats.bad_msgs == 0

    js = nc.jetstream()
    info = await js.consumer_info(s.stream_name, ac.consumer)
    assert info.num_pending == 0 and info.num_ack_pending == 0
    assert info.ack_floor.stream_seq >= n_ac
    other = await js.consumer_info(s.stream_name, su.consumer)
    assert other.num_pending == n_su            # S-U's messages are untouched

    assert metrics, "no metrics.worker.A-C message arrived"
    m = metrics[-1]
    assert {"bucket", "pid", "msgs_per_sec", "events_per_sec", "pending", "latency_ms_p50",
            "latency_ms_p99", "symbols_seen", "uptime_sec"} <= set(m)
    assert m["bucket"] == "A-C" and m["symbols_seen"] == 4 and m["events"] == len(ac_events)


async def test_bad_messages_are_counted_and_acked(nc: nats.NATS, make_settings: Callable[..., Settings]) -> None:
    s = make_settings()
    buckets = load_buckets(s)
    await ensure_jetstream(s, buckets, nc=nc)
    ac = by_name(buckets, "A-C")

    await nc.publish(ac.subject, b"not json")
    await nc.publish(ac.subject, b'{"ev":"T","sym":"AAPL"}')          # an object, not an array
    await nc.publish(ac.subject, orjson.dumps(trades(["AAPL"], 10)))
    await nc.flush()
    await wait_stream(nc, s.stream_name, 3)

    worker = Worker(s, ac)
    await run_until(worker, nc, lambda: worker.stats.msgs + worker.stats.bad_msgs >= 3)

    assert worker.stats.bad_msgs == 2
    assert worker.stats.events == 10
    info = await nc.jetstream().consumer_info(s.stream_name, ac.consumer)
    assert info.num_pending == 0 and info.num_ack_pending == 0


async def test_resumes_where_it_stopped(nc: nats.NATS, make_settings: Callable[..., Settings]) -> None:
    s = make_settings(fetch_batch=1)
    buckets = load_buckets(s)
    await ensure_jetstream(s, buckets, nc=nc)
    ac = by_name(buckets, "A-C")
    await publish_batches(nc, ac.subject, trades(["AAPL"], 40), 1)   # 40 one-event messages
    await nc.flush()
    await wait_stream(nc, s.stream_name, 40)

    first = Worker(s, ac)
    await run_until(first, nc, lambda: first.stats.events >= 15)
    second = Worker(s, ac)
    await run_until(second, nc, lambda: first.stats.events + second.stats.events >= 40)
    assert first.stats.events + second.stats.events == 40    # no gaps, no repeats


async def test_missing_consumer_is_an_error(nc: nats.NATS, make_settings: Callable[..., Settings]) -> None:
    s = make_settings()
    buckets = load_buckets(s)
    await ensure_jetstream(s, buckets[:1], nc=nc)          # only A-C's consumer
    stop = asyncio.Event()
    try:
        await Worker(s, by_name(buckets, "S-U")).run(stop, nc=nc)
    except ConsumerMissing as e:
        assert "workers-setup" in str(e)
    else:
        raise AssertionError("expected ConsumerMissing")
