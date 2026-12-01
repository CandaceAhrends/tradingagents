"""Counts the model's tokens: per persona, per ticker, per run, for the current trading day.

Every model call goes through record_tokens(persona, resp, sym), which reads Ollama's counts off
the response (prompt_eval_count = tokens read, eval_count = tokens written, thinking included).
They land in two places:

- LEDGER: the day's running totals (ET date) by persona, by ticker and by kind of run, plus the
  last RECENT_RUNS runs. Saved to Redis as JSON so a bridge restart keeps the day's numbers;
  GET /api/tokens serves it to the Angular Tokens tab.
- the run being tracked, if any: `with track_tokens("analysis", sym) as t:` collects the calls
  made inside it (the ticker graph's nodes run in tasks that inherit the context), and
  t.summary() is what AGENT_DONE / CHAT_REPLY / the spike-news result carry.
"""
import asyncio
import contextvars
import json
import logging
import os
import time
from collections import deque
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from datetime import datetime
from zoneinfo import ZoneInfo

logger = logging.getLogger("Tokens")

NY = ZoneInfo("America/New_York")
REDIS_KEY = "tokens:day:{day}"
KEEP_DAYS = int(os.getenv("TOKENS_KEEP_DAYS", "14"))
RECENT_RUNS = 50

# Which kind of run each persona belongs to, for the by_kind totals.
PERSONA_KIND = {"news": "analysis", "earnings": "analysis", "judge": "analysis",
                "chat": "chat", "spike_news": "spike_news"}


@dataclass
class Usage:
    calls: int = 0
    prompt: int = 0        # tokens the model read (system prompt, history, tool results)
    completion: int = 0    # tokens it wrote, thinking included
    ms: int = 0            # model time (Ollama's total_duration)

    @property
    def total(self) -> int:
        return self.prompt + self.completion

    def add(self, other: "Usage"):
        self.calls += other.calls
        self.prompt += other.prompt
        self.completion += other.completion
        self.ms += other.ms

    def as_dict(self) -> dict:
        return {**asdict(self), "total": self.total}

    @classmethod
    def from_dict(cls, d: dict | None) -> "Usage":
        d = d or {}
        return cls(**{k: int(d.get(k) or 0) for k in ("calls", "prompt", "completion", "ms")})


def usage_of(resp) -> Usage:
    """Ollama's counts off a chat response (an ollama ChatResponse or a plain dict)."""
    get = resp.get if isinstance(resp, dict) else (lambda k: getattr(resp, k, None))
    return Usage(calls=1, prompt=int(get("prompt_eval_count") or 0),
                 completion=int(get("eval_count") or 0),
                 ms=int((get("total_duration") or 0) / 1_000_000))


class TokenTracker:
    """The calls made during one run (an analysis, a chat reply, a spike-news read)."""

    def __init__(self, kind: str, sym: str | None):
        self.kind, self.sym = kind, sym
        self.started = time.time()
        self.totals = Usage()
        self.by_node: dict[str, Usage] = {}

    def add(self, persona: str, u: Usage):
        self.totals.add(u)
        self.by_node.setdefault(persona, Usage()).add(u)

    def summary(self) -> dict:
        return {"totals": self.totals.as_dict(),
                "by_node": {k: v.as_dict() for k, v in self.by_node.items()}}


_current: contextvars.ContextVar[TokenTracker | None] = contextvars.ContextVar("token_tracker", default=None)


def _today() -> str:
    return datetime.now(NY).date().isoformat()


class TokenLedger:
    """The day's totals. One per bridge process; rolls over at midnight ET."""

    def __init__(self):
        self.redis = None
        self._reset(_today())
        self._save_task: asyncio.Task | None = None
        self._dirty = False

    def _reset(self, day: str):
        self.day = day
        self.since_ms = int(time.time() * 1000)
        self.totals = Usage()
        self.by_persona: dict[str, Usage] = {}
        self.by_sym: dict[str, Usage] = {}
        self.by_kind: dict[str, Usage] = {}
        self.recent: deque[dict] = deque(maxlen=RECENT_RUNS)
        self.models: dict[str, str] = {}      # persona -> the model it last ran on

    def _roll(self):
        if (day := _today()) != self.day:
            self._reset(day)

    def add_call(self, persona: str, sym: str | None, u: Usage):
        self._roll()
        self.totals.add(u)
        self.by_persona.setdefault(persona, Usage()).add(u)
        self.by_kind.setdefault(PERSONA_KIND.get(persona, persona), Usage()).add(u)
        if sym:
            self.by_sym.setdefault(sym, Usage()).add(u)
        self._schedule_save()

    def add_run(self, t: TokenTracker):
        if not t.totals.calls:
            return
        self._roll()
        self.recent.appendleft({"at_ms": int(time.time() * 1000), "kind": t.kind, "sym": t.sym,
                                "seconds": round(time.time() - t.started, 1), **t.summary()})
        self._schedule_save()

    def snapshot(self) -> dict:
        self._roll()
        as_d = lambda m: {k: v.as_dict() for k, v in sorted(m.items(), key=lambda kv: -kv[1].total)}
        return {"day": self.day, "since_ms": self.since_ms, "totals": self.totals.as_dict(),
                "by_persona": as_d(self.by_persona), "by_kind": as_d(self.by_kind),
                "by_sym": as_d(self.by_sym), "recent": list(self.recent), "models": dict(self.models)}

    # ------------------------------------------------------------ Redis persistence
    async def attach(self, redis_client):
        """Called at startup: load today's numbers saved by an earlier run of the bridge."""
        self.redis = redis_client
        try:
            raw = await redis_client.get(REDIS_KEY.format(day=self.day))
        except Exception as e:
            logger.warning("Couldn't load token totals from Redis: %s", e)
            return
        if not raw:
            return
        d = json.loads(raw)
        self.since_ms = d.get("since_ms") or self.since_ms
        self.totals = Usage.from_dict(d.get("totals"))
        for name in ("by_persona", "by_sym", "by_kind"):
            setattr(self, name, {k: Usage.from_dict(v) for k, v in (d.get(name) or {}).items()})
        self.recent = deque(d.get("recent") or [], maxlen=RECENT_RUNS)
        self.models = d.get("models") or {}
        logger.info("Token totals for %s loaded: %s tokens", self.day, self.totals.total)

    def _schedule_save(self):
        if self.redis is None:
            return
        self._dirty = True
        if self._save_task is None or self._save_task.done():
            try:
                self._save_task = asyncio.get_running_loop().create_task(self._save())
            except RuntimeError:
                pass                       # no event loop (a script); nothing to save to

    async def _save(self):
        while self._dirty:
            self._dirty = False
            snap = self.snapshot()
            try:
                await self.redis.set(REDIS_KEY.format(day=snap["day"]), json.dumps(snap),
                                     ex=KEEP_DAYS * 86400)
            except Exception as e:
                logger.warning("Couldn't save token totals to Redis: %s", e)
                return

    async def clear(self):
        self._reset(_today())
        if self.redis is not None:
            await self.redis.delete(REDIS_KEY.format(day=self.day))


LEDGER = TokenLedger()


def record_tokens(persona: str, resp, sym: str | None = None, model: str | None = None) -> Usage:
    """Count one model call: into the run being tracked (if any) and the day's ledger.
    resp is an Ollama response, or a dict with the same count fields (the Gemini path)."""
    u = usage_of(resp)
    if model:
        LEDGER.models[persona] = model
    if tracker := _current.get():
        tracker.add(persona, u)
        sym = sym or tracker.sym
    LEDGER.add_call(persona, sym, u)
    _tag_langsmith(u)
    return u


def current_summary() -> dict | None:
    """The tracked run's counts so far (None outside track_tokens)."""
    t = _current.get()
    return t.summary() if t else None


def _tag_langsmith(u: Usage):
    """When LangSmith tracing is on and a run is open, put the counts on it too."""
    try:
        from langsmith import get_current_run_tree
        if rt := get_current_run_tree():
            rt.add_metadata({"usage_metadata": {"input_tokens": u.prompt, "output_tokens": u.completion,
                                                "total_tokens": u.total}})
    except Exception:
        pass


@contextmanager
def track_tokens(kind: str = "analysis", sym: str | None = None):
    """Collect the calls made inside this block into one run; it's logged on the way out."""
    tracker = TokenTracker(kind, sym)
    prev = _current.get()
    _current.set(tracker)
    try:
        yield tracker
    finally:
        # set, not reset(token): an async generator can be closed from another context.
        _current.set(prev)
        LEDGER.add_run(tracker)
