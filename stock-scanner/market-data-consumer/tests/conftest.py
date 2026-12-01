"""Shared fixtures: a Settings factory and a NATS connection (tests skip without NATS)."""
from __future__ import annotations

import os
import uuid
from collections.abc import AsyncIterator, Callable
from dataclasses import replace
from pathlib import Path

import nats
import pytest

from workers.config import Settings
from workers.natsconn import NatsUnreachable, connect_or_fail

NATS_URL = os.getenv("TEST_NATS_URL", "nats://127.0.0.1:4222")


def base_settings() -> Settings:
    """The .env.example values, built directly so tests never depend on os.environ."""
    return Settings(
        env_file=Path(".env.example"),
        nats_url=NATS_URL,
        subject_prefix="trades.raw",
        bucket_size=3,
        bucket_map=None,
        stream_name="TRADES",
        stream_max_age_hours=24,
        consumer_prefix="calc",
        consumer_max_ack_pending=1000,
        consumer_ack_wait_sec=30,
        fetch_batch=200,
        fetch_timeout_ms=50,
        metrics_interval_sec=5,
        restart_backoff_sec=[1, 2, 5, 10, 30],
        max_restarts_per_10min=5,
    )


@pytest.fixture
async def nc() -> AsyncIterator[nats.NATS]:
    try:
        conn = await connect_or_fail(NATS_URL, timeout=2)
    except NatsUnreachable as e:
        pytest.skip(str(e))
    yield conn
    await conn.drain()


@pytest.fixture
async def make_settings(nc: nats.NATS) -> AsyncIterator[Callable[..., Settings]]:
    """Settings on a stream and subject prefix unique to this test; the stream is deleted after."""
    tag = uuid.uuid4().hex[:8]
    used: set[str] = set()

    def make(**overrides: object) -> Settings:
        s = replace(base_settings(), stream_name=f"TEST_{tag}", subject_prefix=f"test.{tag}.raw")
        s = replace(s, **overrides)
        used.add(s.stream_name)
        return s

    yield make
    js = nc.jetstream()
    for name in used:
        try:
            await js.delete_stream(name)
        except Exception:  # noqa: BLE001 - already gone
            pass
