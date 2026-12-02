"""Plays back a real trading day (downloaded by build_replay.py) as Massive A.* events.

Bars keep their real timestamps, so a spike at 10:42:13 on the replayed day is reported at
10:42:13 of that day. Each client gets its own playback, started when it subscribes:
  1. the bars before --start minus --warmup only build up the day totals (not sent),
  2. the --warmup minutes before --start are sent in a quick burst, so the listener's spike
     detector has a volume baseline from the first second,
  3. then the session plays from --start in real time (or --speed x faster) to the 16:00 close,
     and starts over.
"""
import asyncio
import gzip
import json
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

NY = ZoneInfo("America/New_York")
REPLAY_DIR = Path(__file__).resolve().parent / "replays"
BURST_SECONDS_PER_MESSAGE = 30


def find_day(which: str) -> Path | None:
    """'last' -> newest downloaded day; a date -> that day's folder. None if not downloaded."""
    if which == "last":
        days = sorted(p for p in REPLAY_DIR.glob("*/meta.json"))
        return days[-1].parent if days else None
    d = REPLAY_DIR / which
    return d if (d / "meta.json").exists() else None


def et_clock(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, NY).strftime("%H:%M:%S")


@dataclass
class ReplayConfig:
    day_dir: Path
    meta: dict
    start_ms: int
    warmup_ms: int
    speed: float

    @classmethod
    def load(cls, day_dir: Path, start: str, warmup_min: float, speed: float) -> "ReplayConfig":
        meta = json.loads((day_dir / "meta.json").read_text())
        day = datetime.fromisoformat(meta["date"])
        h, m = map(int, start.split(":"))
        start_ms = int(datetime(day.year, day.month, day.day, h, m, tzinfo=NY).timestamp() * 1000)
        if not meta["start_ms"] <= start_ms < meta["end_ms"]:
            raise SystemExit(f"--start {start} is outside the downloaded window "
                             f"({meta['from']}-{meta['to']} ET)")
        warmup_ms = min(int(warmup_min * 60_000), start_ms - meta["start_ms"])
        return cls(day_dir, meta, start_ms, warmup_ms, max(0.1, speed))

    @property
    def date(self) -> str:
        return self.meta["date"]

    def describe(self) -> str:
        m = self.meta
        return (f"replay of {m['date']} ({len(m['tickers'])} tickers, {m['bars']:,} bars), from "
                f"{et_clock(self.start_ms)} ET with {self.warmup_ms // 60_000} min warm-up, {self.speed:g}x speed")


class DayTotals:
    """Running day volume / dollar volume per ticker, for the av, a and dav fields."""

    def __init__(self, meta: dict):
        self.t = {s: [float(i["volume"]), float(i["dollar_volume"]), i.get("open")]
                  for s, i in meta["tickers"].items()}

    def event(self, t_ms: int, bar: list) -> dict:
        sym, o, h, l, c, v, vw, n = bar
        tot = self.t.setdefault(sym, [0.0, 0.0, None])
        tot[0] += v
        tot[1] += v * vw
        if tot[2] is None:
            tot[2] = o
        av, dav = tot[0], tot[1]
        return {
            "ev": "A", "sym": sym, "v": v, "av": int(av), "op": tot[2], "vw": vw,
            "o": o, "c": c, "h": h, "l": l, "a": round(dav / av, 4) if av else vw,
            # Massive sends large counts in float form; keep that quirk.
            "z": float(n) if n >= 1_000_000 else n,
            "s": t_ms, "e": t_ms + 1000,
            "dv": f"{v * vw:.2f}", "dav": f"{dav:.6f}",
        }


def _dumps(obj) -> str:
    return json.dumps(obj, separators=(",", ":"))


async def play(ws, subs: set, cfg: ReplayConfig, status):
    """Sends the replay to one client until it disconnects (the caller cancels this task)."""
    warm_from = cfg.start_ms - cfg.warmup_ms
    loop_no = 0
    while True:
        loop_no += 1
        totals = DayTotals(cfg.meta)
        burst, burst_secs = [], 0
        wall0 = t0 = None
        last_log_min = None
        sent = 0
        print(f"[replay] {'starting' if loop_no == 1 else 'restarting'} {cfg.describe()}", flush=True)
        with gzip.open(cfg.day_dir / "bars.jsonl.gz", "rt") as f:
            for line in f:
                t, bars = json.loads(line)
                wanted = "*" in subs
                events = [e for e in (totals.event(t, b) for b in bars) if wanted or e["sym"] in subs]
                if t < warm_from:
                    continue
                if t < cfg.start_ms:
                    # Warm-up: send fast, a chunk of seconds per message.
                    burst.extend(events)
                    burst_secs += 1
                    if burst_secs >= BURST_SECONDS_PER_MESSAGE:
                        await ws.send(_dumps(burst))
                        burst, burst_secs = [], 0
                    continue
                if burst:
                    await ws.send(_dumps(burst))
                    burst = []
                if wall0 is None:
                    wall0, t0 = time.monotonic(), t
                    print(f"[replay] warm-up sent; playing from {et_clock(t)} ET", flush=True)
                delay = wall0 + (t - t0) / 1000 / cfg.speed - time.monotonic()
                if delay > 0:
                    await asyncio.sleep(delay)
                if events:
                    await ws.send(_dumps(events))
                    sent += len(events)
                minute = t // 60_000
                if minute % 5 == 0 and minute != last_log_min:
                    last_log_min = minute
                    print(f"[replay] {cfg.date} {et_clock(t)} ET | {sent} bars sent", flush=True)
        # The close: say so, then play the session again from the start.
        await ws.send(status("replay_restart", f"{cfg.date} closed; replaying from {et_clock(cfg.start_ms)} ET"))
