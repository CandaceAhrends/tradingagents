"""Supervisor: one worker process per bucket; CLI `workers-launch [--env PATH] [--prune] [--only A-C,S-U] [--force]`.

1. Loads the settings and bucket map, then runs ensure_jetstream (stream + consumers) before
   starting anything.
2. Starts `python -m workers.worker --bucket NAME --env PATH` per bucket and relays each
   child's stdout/stderr with a `[bucket]` prefix.
3. Never runs two children for one bucket. Before starting a worker it checks the consumer:
   if `num_waiting > 0` while no child of ours runs that bucket, another worker is probably
   attached elsewhere, so the bucket is skipped (warning) unless --force.
4. Restarts a child that exits unexpectedly after RESTART_BACKOFF_SEC delays, in order. More
   than MAX_RESTARTS_PER_10MIN restarts in 10 minutes: stop restarting that bucket, log ERROR
   and publish `alerts.worker.{bucket}`. Exit code 2 (bad settings / unknown bucket) is never
   retried, since a restart can't fix it.
5. SIGINT / SIGTERM: SIGTERM to every child, wait up to SHUTDOWN_GRACE_SEC, SIGKILL the rest,
   exit 0.
6. Every --status-sec (30) logs a table: bucket, pid, uptime, restarts, events/s and pending
   from the workers' `metrics.worker.*` messages.
"""
from __future__ import annotations

import argparse
import asyncio
import logging
import signal
import sys
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Any

import nats
import orjson
from nats.js.errors import NotFoundError

from workers.buckets import Bucket, BucketError, load_buckets
from workers.config import Settings, SettingsError, add_env_argument, load_settings
from workers.jsadmin import ensure_jetstream
from workers.natsconn import NatsUnreachable, connect_or_fail
from workers.worker import RateLimited

SHUTDOWN_GRACE_SEC = 10.0
RESTART_WINDOW_SEC = 600.0
NO_RETRY_EXIT_CODES = {2}            # settings / bucket-map errors: a restart can't fix them
WAITING_RECHECK_SEC = 1.0            # a dead worker's pull request can linger for a moment

log = logging.getLogger("workers.launch")


# ---------------------------------------------------------------------------
# logging: "[launcher]" by default, "[bucket]" when a record is about one bucket
# ---------------------------------------------------------------------------

class _BucketDefault(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        if not hasattr(record, "bucket"):
            record.bucket = "launcher"
        return True


def setup_logging(level: int = logging.INFO) -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.addFilter(_BucketDefault())
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s [%(bucket)s] %(message)s"))
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(level)
    logging.getLogger("nats").setLevel(logging.WARNING)


def blog(bucket: str) -> logging.LoggerAdapter[logging.Logger]:
    return logging.LoggerAdapter(log, {"bucket": bucket})


# ---------------------------------------------------------------------------
# restart policy
# ---------------------------------------------------------------------------

class RestartPolicy:
    """Backoff delays in order, and a cap on restarts per rolling 10-minute window."""

    def __init__(self, backoff: list[float], max_per_window: int, window: float = RESTART_WINDOW_SEC) -> None:
        self.backoff = backoff or [1.0]
        self.max_per_window = max_per_window
        self.window = window
        self.recent: deque[float] = deque()

    def _trim(self, now: float) -> None:
        while self.recent and now - self.recent[0] > self.window:
            self.recent.popleft()

    def next_delay(self, now: float) -> float | None:
        """Delay before the next restart, or None when the window's cap is used up.
        Call `record` when the restart actually happens."""
        self._trim(now)
        if len(self.recent) >= self.max_per_window:
            return None
        return self.backoff[min(len(self.recent), len(self.backoff) - 1)]

    def record(self, now: float) -> None:
        self.recent.append(now)


# ---------------------------------------------------------------------------
# per-bucket state
# ---------------------------------------------------------------------------

@dataclass
class Slot:
    bucket: Bucket
    policy: RestartPolicy
    proc: asyncio.subprocess.Process | None = None
    started_at: float | None = None
    restarts: int = 0
    state: str = "new"               # new | running | backoff | stopped | gave-up | skipped
    last_exit: int | None = None
    metrics: dict[str, Any] = field(default_factory=dict)
    task: asyncio.Task[None] | None = None

    @property
    def pid(self) -> int | None:
        return self.proc.pid if self.proc and self.proc.returncode is None else None


class Launcher:
    def __init__(self, settings: Settings, buckets: list[Bucket], force: bool = False,
                 status_sec: float = 30.0) -> None:
        self.settings = settings
        self.force = force
        self.status_sec = status_sec
        self.slots = {
            b.name: Slot(b, RestartPolicy(settings.restart_backoff_sec, settings.max_restarts_per_10min))
            for b in buckets
        }
        self.stopping = asyncio.Event()
        self.nc: nats.NATS | None = None

    # -- NATS side: consumer checks, metrics, alerts --

    async def other_worker_attached(self, slot: Slot) -> bool:
        """True if the bucket's consumer has pull requests waiting but no child of ours runs it."""
        assert self.nc is not None
        js = self.nc.jetstream()
        for attempt in range(2):
            try:
                info = await js.consumer_info(self.settings.stream_name, slot.bucket.consumer)
            except NotFoundError:
                return False      # the worker will report the missing consumer itself
            if not info.num_waiting:
                return False
            if attempt == 0:
                await asyncio.sleep(WAITING_RECHECK_SEC)   # let a dead child's request expire
        return True

    async def alert(self, slot: Slot, message: str) -> None:
        payload = {"bucket": slot.bucket.name, "message": message, "restarts": slot.restarts,
                   "last_exit": slot.last_exit, "ts": time.time()}
        try:
            assert self.nc is not None
            await self.nc.publish(f"alerts.worker.{slot.bucket.name}", orjson.dumps(payload))
        except Exception as e:  # noqa: BLE001
            blog(slot.bucket.name).warning("couldn't publish alert: %s", e)

    async def on_metrics(self, msg: Any) -> None:
        try:
            m = orjson.loads(msg.data)
        except orjson.JSONDecodeError:
            return
        slot = self.slots.get(m.get("bucket", ""))
        if slot is not None:
            slot.metrics = m

    # -- child processes --

    async def relay(self, name: str, stream: asyncio.StreamReader | None) -> None:
        if stream is None:
            return
        out = sys.stdout
        async for raw in stream:
            out.write(f"[{name}] {raw.decode(errors='replace').rstrip()}\n")
            out.flush()

    async def spawn(self, slot: Slot) -> None:
        name = slot.bucket.name
        slot.proc = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "workers.worker", "--bucket", name, "--env", str(self.settings.env_file),
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        slot.started_at = time.monotonic()
        slot.state = "running"
        slot.metrics = {}
        blog(name).info("worker started, pid %d", slot.proc.pid)

    async def supervise(self, slot: Slot) -> None:
        """Run one bucket's worker for the launcher's lifetime, restarting it per the policy."""
        name = slot.bucket.name
        lg = blog(name)
        first = True
        while not self.stopping.is_set():
            if slot.proc is None or slot.proc.returncode is not None:
                if await self.other_worker_attached(slot) and not self.force:
                    slot.state = "skipped"
                    lg.warning("consumer %s has a pull request waiting but no worker of ours runs it; "
                               "another worker may be attached elsewhere. Skipping this bucket "
                               "(use --force to start one anyway)", slot.bucket.consumer)
                    return
                if not first:
                    slot.restarts += 1
                    slot.policy.record(time.monotonic())
                await self.spawn(slot)
                first = False
                if self.stopping.is_set():      # shutdown began while it was starting
                    slot.proc.send_signal(signal.SIGTERM)  # type: ignore[union-attr]

            assert slot.proc is not None
            relays = [asyncio.create_task(self.relay(name, slot.proc.stdout)),
                      asyncio.create_task(self.relay(name, slot.proc.stderr))]
            code = await slot.proc.wait()
            await asyncio.gather(*relays, return_exceptions=True)
            slot.last_exit = code
            if self.stopping.is_set():
                slot.state = "stopped"
                return

            lg.warning("worker pid %d exited unexpectedly with code %s", slot.proc.pid, code)
            if code in NO_RETRY_EXIT_CODES:
                slot.state = "gave-up"
                lg.error("exit code %d means a settings or bucket-map problem; not restarting", code)
                await self.alert(slot, f"worker exited with code {code} (settings/bucket map); not restarted")
                return
            delay = slot.policy.next_delay(time.monotonic())
            if delay is None:
                slot.state = "gave-up"
                lg.error("more than %d restarts in 10 minutes; not restarting this bucket",
                         self.settings.max_restarts_per_10min)
                await self.alert(slot, f"gave up after {slot.restarts} restarts in 10 minutes "
                                       f"(last exit code {code})")
                return
            slot.state = "backoff"
            lg.info("restarting in %gs", delay)
            try:
                await asyncio.wait_for(self.stopping.wait(), timeout=delay)
                slot.state = "stopped"
                return            # shutting down during the backoff
            except asyncio.TimeoutError:
                pass

    async def stop_children(self) -> None:
        running = [s for s in self.slots.values() if s.pid is not None]
        if not running:
            return
        log.info("stopping %d workers (SIGTERM, up to %gs)", len(running), SHUTDOWN_GRACE_SEC)
        for s in running:
            try:
                s.proc.send_signal(signal.SIGTERM)  # type: ignore[union-attr]
            except ProcessLookupError:
                pass
        waits = [asyncio.create_task(s.proc.wait()) for s in running]  # type: ignore[union-attr]
        _, late = await asyncio.wait(waits, timeout=SHUTDOWN_GRACE_SEC)
        if late:
            for s in running:
                if s.pid is not None:
                    blog(s.bucket.name).warning("still running after %gs; killing pid %d", SHUTDOWN_GRACE_SEC, s.pid)
                    s.proc.kill()  # type: ignore[union-attr]
            await asyncio.wait(late, timeout=5)

    # -- status --

    def status_table(self) -> str:
        now = time.monotonic()
        rows = [("bucket", "pid", "state", "uptime", "restarts", "ev/s", "pending")]
        for s in self.slots.values():
            m = s.metrics
            up = f"{now - s.started_at:,.0f}s" if s.pid and s.started_at else "-"
            evs = f"{m['events_per_sec']:,.0f}" if m.get("events_per_sec") is not None else "-"
            pend = str(m["pending"]) if m.get("pending") is not None else "-"
            rows.append((s.bucket.name, str(s.pid or "-"), s.state, up, str(s.restarts), evs, pend))
        widths = [max(len(r[i]) for r in rows) for i in range(len(rows[0]))]
        lines = ["  ".join(c.rjust(w) if i >= 3 else c.ljust(w) for i, (c, w) in enumerate(zip(r, widths)))
                 for r in rows]
        return "status\n" + "\n".join("  " + line for line in lines)

    async def status_loop(self) -> None:
        while not self.stopping.is_set():
            try:
                await asyncio.wait_for(self.stopping.wait(), timeout=self.status_sec)
            except asyncio.TimeoutError:
                log.info(self.status_table())

    # -- main --

    async def run(self, prune: bool) -> None:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, lambda s=sig: (log.info("%s received; shutting down", s.name),
                                                      self.stopping.set()))

        err_log = RateLimited(5.0)

        async def nats_error(e: Exception) -> None:
            if err_log.ready() is not None:
                log.warning("nats: %s", e)

        self.nc = await connect_or_fail(self.settings.nats_url, max_reconnect_attempts=-1,
                                        error_cb=nats_error, name="workers-launch")
        try:
            all_buckets = load_buckets(self.settings)
            summary = await ensure_jetstream(self.settings, all_buckets, prune=prune, nc=self.nc)
            log.info("jetstream: stream %s %s; consumers created %d, updated %d, unchanged %d, orphaned %d, pruned %d",
                     self.settings.stream_name, summary.stream, len(summary.created), len(summary.updated),
                     len(summary.unchanged), len(summary.orphaned), len(summary.pruned))
            for w in summary.warnings:
                log.warning("%s", w)

            await self.nc.subscribe("metrics.worker.*", cb=self.on_metrics)
            log.info("starting %d workers: %s", len(self.slots), ", ".join(self.slots))
            for slot in self.slots.values():
                slot.task = asyncio.create_task(self.supervise(slot))
            status = asyncio.create_task(self.status_loop())

            await self.stopping.wait()
            await self.stop_children()
            await asyncio.gather(*(s.task for s in self.slots.values() if s.task), return_exceptions=True)
            status.cancel()
            log.info(self.status_table())
        finally:
            await self.nc.drain()
        log.info("all workers stopped")


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="workers-launch", description="Run one worker per bucket.")
    add_env_argument(parser)
    parser.add_argument("--prune", action="store_true", help="delete consumers whose bucket left the map")
    parser.add_argument("--only", metavar="A-C,S-U", help="start only these buckets")
    parser.add_argument("--force", action="store_true",
                        help="start a bucket's worker even if another one seems attached to its consumer")
    parser.add_argument("--status-sec", type=float, default=30.0, help="status table interval (default 30)")
    args = parser.parse_args(argv)
    setup_logging()

    try:
        settings = load_settings(args.env)
        buckets = load_buckets(settings)
    except (SettingsError, BucketError) as e:
        log.error("%s", e)
        sys.exit(2)

    if args.only:
        wanted = [n.strip() for n in args.only.split(",") if n.strip()]
        known = {b.name for b in buckets}
        unknown = [n for n in wanted if n not in known]
        if unknown:
            log.error("--only: %s not in the bucket map; buckets are: %s", ", ".join(unknown),
                      ", ".join(b.name for b in buckets))
            sys.exit(2)
        buckets = [b for b in buckets if b.name in wanted]

    try:
        asyncio.run(Launcher(settings, buckets, force=args.force, status_sec=args.status_sec).run(args.prune))
    except NatsUnreachable as e:
        log.error("%s", e)
        sys.exit(1)
    sys.exit(0)


if __name__ == "__main__":
    main()
