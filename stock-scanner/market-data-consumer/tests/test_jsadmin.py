"""ensure_jetstream against a real nats-server (skipped when none is reachable)."""
from __future__ import annotations

import asyncio
from collections.abc import Callable

import nats
from nats.js.api import DeliverPolicy, StorageType, StreamConfig

from workers.buckets import load_buckets
from workers.config import Settings
from workers.jsadmin import ensure_jetstream, list_consumers

SIZE3 = ["A-C", "D-F", "G-I", "J-L", "M-O", "P-R", "S-U", "V-X", "Y-Z", "OTHER"]


def calc(*names: str) -> list[str]:
    return [f"calc-{n}" for n in names]


async def wait_for_messages(js, stream: str, count: int, timeout: float = 5.0) -> None:
    async with asyncio.timeout(timeout):
        while (await js.stream_info(stream)).state.messages < count:
            await asyncio.sleep(0.02)


async def test_creates_stream_and_one_consumer_per_bucket(nc: nats.NATS, make_settings: Callable[..., Settings]) -> None:
    s = make_settings()
    summary = await ensure_jetstream(s, load_buckets(s), nc=nc)
    assert summary.stream == "created"
    assert summary.created == calc(*SIZE3)
    assert summary.updated == summary.unchanged == summary.orphaned == summary.pruned == []

    js = nc.jetstream()
    info = await js.stream_info(s.stream_name)
    assert info.config.subjects == [f"{s.subject_prefix}.>"]
    assert info.config.storage == StorageType.FILE
    assert abs(info.config.max_age - 24 * 3600) < 1e-3

    consumers = await list_consumers(js, s.stream_name)
    assert sorted(consumers) == sorted(calc(*SIZE3))
    c = consumers["calc-S-U"].config
    assert c.filter_subject == f"{s.subject_prefix}.S-U"
    assert c.deliver_policy == DeliverPolicy.NEW
    assert c.max_ack_pending == 1000 and abs(c.ack_wait - 30) < 1e-3


async def test_second_run_is_all_unchanged(nc: nats.NATS, make_settings: Callable[..., Settings]) -> None:
    s = make_settings()
    await ensure_jetstream(s, load_buckets(s), nc=nc)
    again = await ensure_jetstream(s, load_buckets(s), nc=nc)
    assert again.stream == "unchanged"
    assert again.unchanged == calc(*SIZE3)
    assert again.created == again.updated == again.orphaned == again.pruned == []


async def test_changed_settings_update_stream_and_consumers(nc: nats.NATS, make_settings: Callable[..., Settings]) -> None:
    s = make_settings()
    await ensure_jetstream(s, load_buckets(s), nc=nc)
    s2 = make_settings(stream_max_age_hours=2, consumer_max_ack_pending=50, consumer_ack_wait_sec=10)
    summary = await ensure_jetstream(s2, load_buckets(s2), nc=nc)
    assert summary.stream == "updated"
    assert summary.updated == calc(*SIZE3)

    js = nc.jetstream()
    assert abs((await js.stream_info(s.stream_name)).config.max_age - 2 * 3600) < 1e-3
    c = (await js.consumer_info(s.stream_name, "calc-A-C")).config
    assert c.max_ack_pending == 50 and abs(c.ack_wait - 10) < 1e-3


async def test_new_bucket_map_orphans_old_consumers_and_prune_deletes_them(
    nc: nats.NATS, make_settings: Callable[..., Settings]
) -> None:
    s = make_settings()
    await ensure_jetstream(s, load_buckets(s), nc=nc)

    s2 = make_settings(bucket_map="A-M,N-Z", bucket_size=None)
    kept = await ensure_jetstream(s2, load_buckets(s2), nc=nc)
    old = sorted(calc(*SIZE3[:-1]))  # OTHER is still in the new map
    assert kept.created == calc("A-M", "N-Z")
    assert kept.unchanged == calc("OTHER")
    assert kept.orphaned == old
    assert kept.pruned == []
    js = nc.jetstream()
    assert set(old) <= set(await list_consumers(js, s.stream_name))  # still there without --prune

    pruned = await ensure_jetstream(s2, load_buckets(s2), prune=True, nc=nc)
    assert pruned.orphaned == old and pruned.pruned == old
    assert sorted(await list_consumers(js, s.stream_name)) == sorted(calc("A-M", "N-Z", "OTHER"))


async def test_orphans_only_count_our_prefix(nc: nats.NATS, make_settings: Callable[..., Settings]) -> None:
    s = make_settings()
    await ensure_jetstream(s, load_buckets(s), nc=nc)
    js = nc.jetstream()
    # e.g. the Rust ingester's own bucket_* consumers on the same stream
    await js.add_consumer(s.stream_name, durable_name="bucket_A-C", filter_subject=f"{s.subject_prefix}.A-C")
    summary = await ensure_jetstream(s, load_buckets(s), prune=True, nc=nc)
    assert summary.orphaned == summary.pruned == []
    assert "bucket_A-C" in await list_consumers(js, s.stream_name)


async def test_update_keeps_consumer_position(nc: nats.NATS, make_settings: Callable[..., Settings]) -> None:
    s = make_settings()
    await ensure_jetstream(s, load_buckets(s), nc=nc)
    js = nc.jetstream()

    subject = f"{s.subject_prefix}.A-C"
    for i in range(10):
        await nc.publish(subject, b'[{"ev":"A","sym":"AAPL","i":%d}]' % i)  # core publish, like the ingester
    await nc.flush()
    await wait_for_messages(js, s.stream_name, 10)

    sub = await js.pull_subscribe_bind("calc-A-C", stream=s.stream_name)
    msgs = await sub.fetch(4, timeout=2)
    assert len(msgs) == 4
    for m in msgs:
        await m.ack_sync()
    await sub.unsubscribe()

    before = await js.consumer_info(s.stream_name, "calc-A-C")
    assert before.ack_floor.stream_seq == 4 and before.num_pending == 6

    s2 = make_settings(consumer_max_ack_pending=77)
    summary = await ensure_jetstream(s2, load_buckets(s2), nc=nc)
    assert "calc-A-C" in summary.updated

    after = await js.consumer_info(s.stream_name, "calc-A-C")
    assert after.config.max_ack_pending == 77
    assert after.config.deliver_policy == DeliverPolicy.NEW
    assert after.ack_floor.stream_seq == before.ack_floor.stream_seq == 4
    assert after.delivered.stream_seq == before.delivered.stream_seq
    assert after.num_pending == 6

    # and it carries on from message 5
    sub = await js.pull_subscribe_bind("calc-A-C", stream=s.stream_name)
    nxt = await sub.fetch(1, timeout=2)
    assert nxt[0].metadata.sequence.stream == 5
    await nxt[0].ack_sync()
    await sub.unsubscribe()


async def test_unchangeable_stream_difference_is_logged_not_fatal(
    nc: nats.NATS, make_settings: Callable[..., Settings]
) -> None:
    s = make_settings()
    js = nc.jetstream()
    await js.add_stream(StreamConfig(name=s.stream_name, subjects=[f"{s.subject_prefix}.>"],
                                     storage=StorageType.MEMORY, max_age=24 * 3600))
    summary = await ensure_jetstream(s, load_buckets(s), nc=nc)
    assert summary.stream == "unchanged"
    assert any("storage" in w for w in summary.warnings)
    assert summary.created == calc(*SIZE3)
    assert (await js.stream_info(s.stream_name)).config.storage == StorageType.MEMORY
