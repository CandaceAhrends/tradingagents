"""Stream and consumer setup for the workers; CLI `workers-setup [--env PATH] [--prune]`.

`ensure_jetstream` makes the JetStream side match the .env:

* stream STREAM_NAME on `{SUBJECT_PREFIX}.>`, file storage, max_age STREAM_MAX_AGE_HOURS,
  discard old. An existing stream gets the changeable fields updated; differences that
  JetStream can't change in place (storage, retention) are logged, not fixed.
* one durable pull consumer per bucket, `{CONSUMER_PREFIX}-{bucket}`, filtered to that
  bucket's subject, explicit acks. deliver_policy=new only on creation; an existing consumer
  keeps its deliver policy and position, only ack_wait / max_ack_pending / filter are updated.
* consumers named `{CONSUMER_PREFIX}-*` that aren't in the bucket list are orphans: logged,
  and deleted only with prune=True.
"""
from __future__ import annotations

import argparse
import asyncio
import logging
import math
import sys
from dataclasses import dataclass, field

import nats
from nats.js import JetStreamContext
from nats.js.api import (
    AckPolicy,
    ConsumerConfig,
    ConsumerInfo,
    DeliverPolicy,
    DiscardPolicy,
    RetentionPolicy,
    StorageType,
    StreamConfig,
)
from nats.js.errors import NotFoundError

from workers.buckets import Bucket, load_buckets
from workers.config import Settings, add_env_argument, load_settings
from workers.natsconn import NatsUnreachable, connect_or_fail

log = logging.getLogger("workers.jsadmin")


@dataclass
class SetupSummary:
    stream: str = ""                 # created | updated | unchanged
    created: list[str] = field(default_factory=list)
    updated: list[str] = field(default_factory=list)
    unchanged: list[str] = field(default_factory=list)
    orphaned: list[str] = field(default_factory=list)
    pruned: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)

    def as_text(self, stream_name: str) -> str:
        def row(label: str, items: list[str]) -> str:
            return f"  {label:<10} {len(items):>3}  {', '.join(items) if items else '-'}"

        lines = [
            f"stream {stream_name}: {self.stream}",
            "consumers:",
            row("created", self.created),
            row("updated", self.updated),
            row("unchanged", self.unchanged),
            row("orphaned", self.orphaned),
            row("pruned", self.pruned),
        ]
        lines += [f"warning: {w}" for w in self.warnings]
        return "\n".join(lines)


# ---------- stream ----------

def _wanted_stream(settings: Settings) -> StreamConfig:
    return StreamConfig(
        name=settings.stream_name,
        subjects=[f"{settings.subject_prefix}.>"],
        storage=StorageType.FILE,
        retention=RetentionPolicy.LIMITS,
        max_age=settings.stream_max_age_hours * 3600,
        discard=DiscardPolicy.OLD,
    )


def _same_seconds(a: float | None, b: float | None) -> bool:
    return math.isclose(a or 0.0, b or 0.0, abs_tol=1e-3)


async def _ensure_stream(js: JetStreamContext, settings: Settings, summary: SetupSummary) -> None:
    wanted = _wanted_stream(settings)
    try:
        info = await js.stream_info(settings.stream_name)
    except NotFoundError:
        await js.add_stream(wanted)
        summary.stream = "created"
        log.info("stream %s created on %s", wanted.name, wanted.subjects[0])
        return

    have = info.config
    # Can't be changed on an existing stream: report and keep what's there.
    for attr in ("storage", "retention"):
        if getattr(have, attr) != getattr(wanted, attr):
            msg = (f"stream {have.name} {attr} is {getattr(have, attr)}, wanted {getattr(wanted, attr)}; "
                   f"JetStream can't change it in place (delete and recreate the stream to change it)")
            summary.warnings.append(msg)
            log.warning(msg)

    changes = {}
    if sorted(have.subjects or []) != sorted(wanted.subjects or []):
        changes["subjects"] = wanted.subjects
    if not _same_seconds(have.max_age, wanted.max_age):
        changes["max_age"] = wanted.max_age
    if have.discard != wanted.discard:
        changes["discard"] = wanted.discard

    if not changes:
        summary.stream = "unchanged"
        log.info("stream %s unchanged", have.name)
        return
    await js.update_stream(have.evolve(**changes))
    summary.stream = "updated"
    log.info("stream %s updated: %s", have.name, ", ".join(sorted(changes)))


# ---------- consumers ----------

def _consumer_changes(bucket: Bucket, settings: Settings, have: ConsumerConfig) -> dict[str, object]:
    """Changeable fields that differ. deliver_policy and the position are never touched."""
    changes: dict[str, object] = {}
    if have.filter_subject != bucket.subject:
        changes["filter_subject"] = bucket.subject
    if not _same_seconds(have.ack_wait, settings.consumer_ack_wait_sec):
        changes["ack_wait"] = settings.consumer_ack_wait_sec
    if have.max_ack_pending != settings.consumer_max_ack_pending:
        changes["max_ack_pending"] = settings.consumer_max_ack_pending
    return changes


async def _ensure_consumer(
    js: JetStreamContext,
    settings: Settings,
    bucket: Bucket,
    existing: dict[str, ConsumerInfo],
    summary: SetupSummary,
) -> None:
    name = bucket.consumer
    info = existing.get(name)
    if info is None:
        await js.add_consumer(
            settings.stream_name,
            ConsumerConfig(
                # name + durable_name: the create-or-update API, filtered to this bucket.
                name=name,
                durable_name=name,
                filter_subject=bucket.subject,
                ack_policy=AckPolicy.EXPLICIT,
                ack_wait=settings.consumer_ack_wait_sec,
                max_ack_pending=settings.consumer_max_ack_pending,
                deliver_policy=DeliverPolicy.NEW,
            ),
        )
        summary.created.append(name)
        log.info("bucket=%s consumer %s created on %s", bucket.name, name, bucket.subject)
        return

    have = info.config
    if have.ack_policy != AckPolicy.EXPLICIT:
        msg = f"consumer {name} ack_policy is {have.ack_policy}, wanted explicit; it can't be changed in place"
        summary.warnings.append(msg)
        log.warning("bucket=%s %s", bucket.name, msg)

    changes = _consumer_changes(bucket, settings, have)
    if not changes:
        summary.unchanged.append(name)
        log.info("bucket=%s consumer %s unchanged", bucket.name, name)
        return
    # Start from the server's own config so deliver_policy and start options stay as they are.
    await js.add_consumer(settings.stream_name, have.evolve(name=name, durable_name=name, **changes))
    summary.updated.append(name)
    log.info("bucket=%s consumer %s updated: %s", bucket.name, name, ", ".join(sorted(changes)))


async def list_consumers(js: JetStreamContext, stream: str) -> dict[str, ConsumerInfo]:
    """Every consumer on the stream (the list API pages at 256)."""
    out: dict[str, ConsumerInfo] = {}
    offset = 0
    while True:
        page = await js.consumers_info(stream, offset=offset)
        for info in page:
            out[info.name] = info
        if not page:
            return out
        offset += len(page)


async def ensure_jetstream(settings: Settings, buckets: list[Bucket], prune: bool = False,
                           nc: nats.NATS | None = None) -> SetupSummary:
    """Create or update the stream and the bucket consumers; see the module docstring.
    Uses `nc` if given, else opens (and closes) its own connection."""
    own = nc is None
    if nc is None:
        nc = await connect_or_fail(settings.nats_url)
    try:
        js = nc.jetstream()
        summary = SetupSummary()
        await _ensure_stream(js, settings, summary)

        existing = await list_consumers(js, settings.stream_name)
        for bucket in buckets:
            await _ensure_consumer(js, settings, bucket, existing, summary)

        wanted = {b.consumer for b in buckets}
        ours = f"{settings.consumer_prefix}-"
        for name in sorted(n for n in existing if n.startswith(ours) and n not in wanted):
            summary.orphaned.append(name)
            if prune:
                await js.delete_consumer(settings.stream_name, name)
                summary.pruned.append(name)
                log.warning("consumer %s pruned (its bucket is no longer in the map)", name)
            else:
                log.warning("consumer %s is an orphan (not in the bucket map); run with --prune to delete it", name)
        return summary
    finally:
        if own:
            await nc.drain()


# ---------- CLI ----------

def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="workers-setup", description=__doc__.split("\n\n")[0])
    add_env_argument(parser)
    parser.add_argument("--prune", action="store_true",
                        help="delete consumers whose bucket is no longer in the map")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    settings = load_settings(args.env)
    buckets = load_buckets(settings)
    try:
        summary = asyncio.run(ensure_jetstream(settings, buckets, prune=args.prune))
    except NatsUnreachable as e:
        sys.exit(f"workers-setup: {e}")
    print(summary.as_text(settings.stream_name))


if __name__ == "__main__":
    main()
