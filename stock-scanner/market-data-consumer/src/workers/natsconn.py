"""Connecting to NATS with a hard deadline.

nats-py keeps retrying the *first* connection even with max_reconnect_attempts=0, so an
unreachable server would hang a CLI or a test instead of failing. `connect_or_fail` gives up
after `timeout` seconds with a NatsUnreachable error that names the URL.
"""
from __future__ import annotations

import asyncio
import logging
from typing import Any

import nats

log = logging.getLogger("workers.nats")


class NatsUnreachable(ConnectionError):
    """No NATS server answered at the URL in time."""


async def connect_or_fail(url: str, timeout: float = 5.0, **options: Any) -> nats.NATS:
    async def quiet_error(e: Exception) -> None:
        log.debug("nats: %s", e)

    options.setdefault("error_cb", quiet_error)
    options.setdefault("connect_timeout", min(timeout, 2.0))
    try:
        return await asyncio.wait_for(nats.connect(url, **options), timeout)
    except (asyncio.TimeoutError, OSError, nats.errors.NoServersError) as e:
        raise NatsUnreachable(f"can't reach NATS at {url} within {timeout:g}s") from e
