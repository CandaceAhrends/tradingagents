"""Local stand-in for wss://delayed.massive.com/stocks: same auth/subscribe flow,
fake A.* per-second bars. Lets the listener run with the market closed.

Two kinds of data:
  random (default)   made-up prices for a fixed list of tickers, plus two scripted spikes
  --replay last      a real trading day downloaded by build_replay.py, played back second by
                     second (see replay.py). Falls back to random if nothing is downloaded.

Set DEBUG_MOCK=true in the listener's .env, then run this with a Python that has
websockets (rust-massive-socket/workers/bin/python).
"""

import argparse
import asyncio
import json
import random
import time

from websockets.asyncio.server import broadcast, serve
from websockets.exceptions import ConnectionClosed

import replay

# (symbol, rough price, typical day volume in millions). More than 50 tickers so
# the listener's top 50 cutoff has something to drop.
STOCKS = [
    ("NVDA", 183, 248), ("TSLA", 343, 67), ("AMD",
                                            414, 57), ("INTC", 54, 214), ("PLTR", 180, 55),
    ("AAPL", 260, 50), ("AMZN", 260, 68), ("MSFT",
                                           510, 22), ("GOOGL", 280, 35), ("META", 720, 14),
    ("F", 13, 75), ("T", 26, 40), ("BAC", 52, 38), ("PFE", 25, 42), ("C", 100, 15),
    ("SOFI", 16, 69), ("HOOD", 130, 30), ("COIN",
                                          340, 10), ("MARA", 19, 35), ("RIOT", 20, 28),
    ("UBER", 95, 18), ("SNAP", 5, 66), ("NIO",
                                        7, 48), ("RIVN", 14, 32), ("LCID", 21, 12),
    ("AAL", 12, 30), ("DAL", 60, 9), ("UAL",
                                      100, 6), ("CCL", 30, 24), ("NCLH", 24, 16),
    ("WFC", 85, 17), ("JPM", 310, 9), ("GS",
                                       790, 2), ("MS", 160, 7), ("V", 340, 6),
    ("XOM", 115, 15), ("CVX", 155, 8), ("OXY",
                                        42, 11), ("SLB", 36, 13), ("HAL", 26, 10),
    ("KO", 69, 13), ("PEP", 145, 7), ("WMT",
                                      105, 16), ("COST", 930, 2), ("TGT", 90, 5),
    ("NKE", 68, 11), ("SBUX", 85, 8), ("MCD",
                                       300, 3), ("DIS", 110, 9), ("NFLX", 1100, 4),
    ("ORCL", 280, 14), ("CRM", 245, 7), ("ADBE",
                                         340, 4), ("CSCO", 70, 19), ("IBM", 290, 4),
    ("MU", 671, 67), ("AVGO", 350, 21), ("QCOM",
                                         165, 8), ("TXN", 180, 6), ("ARM", 165, 5),
]

# The listener must drop all of these. Huge volume so a leak tops the list.
# (symbol, rough price, day volume in millions, otc)
FILTER_TRAPS = [
    ("SPY", 680, 900, False),  # ETF, excluded by the real reference API list
    ("QQQ", 610, 800, False),  # ETF
    ("PENY", 3, 700, False),  # under the $5 minimum close
    ("TCEHY", 80, 600, True),  # OTC
]

TOP_N = 50
SURGE_EVERY_SECONDS = 20

# Scripted price spikes for the listener's spike detector (1-minute ROC + RVOL).
# The detector needs ~7 minutes of history first (a partial first minute, then 5 full ones),
# so the first spike starts 7.5 minutes after the listener connects. The pair repeats every cycle.
# (seconds into the cycle, symbol, % move over the spike, volume multiple, seconds it lasts)
SCRIPTED_SPIKES = [
    (0, "NVDA", +3.0, 12.0, 30),    # up spike: +3% in 30s on heavy volume (~4-5x RVOL)
    (120, "TSLA", -2.5, 12.0, 30),   # down spike two minutes later
]
SPIKE_FIRST_AFTER_SECONDS = 450
SPIKE_CYCLE_SECONDS = 900
TRADE_CHANCE = 0.7
SECONDS_PER_DAY = 23400


class Ticker:
    def __init__(self, rng, sym, price, day_volume_m, otc=False):
        self.sym = sym
        self.otc = otc
        self.open = self.close = float(price)
        self.per_second = day_volume_m * 1_000_000 // SECONDS_PER_DAY
        # Start part way through a day, varied so the ranks aren't fixed by the table.
        self.day_volume = int(day_volume_m * 1_000_000 * rng.uniform(0.3, 0.7))
        self.dollar_volume = self.day_volume * self.close

    def bar(self, rng, start_ms, volume, drift=0.0):
        """Moves the price a little (plus `drift` per bar during a scripted spike),
        adds to the day totals, returns one A event."""
        open_ = self.close
        noise = rng.gauss(0, 0.0003 if drift else 0.001)
        self.close = round(max(0.01, open_ * (1 + drift + noise)), 2)
        high = max(open_, self.close)
        low = min(open_, self.close)
        vwap = round((high + low) / 2, 4)
        self.day_volume += volume
        self.dollar_volume += volume * vwap
        bar = {
            "ev": "A",
            "sym": self.sym,
            "v": volume,
            "av": self.day_volume,
            "op": self.open,
            "vw": vwap,
            "o": open_,
            "c": self.close,
            "h": high,
            "l": low,
            "a": round(self.dollar_volume / self.day_volume, 4),
            # Massive sends large counts in float form (e.g. "z":2.5e+06).
            "z": float(volume) if volume >= 1_000_000 else rng.randint(1, 500),
            "s": start_ms,
            "e": start_ms + 1000,
            "dv": f"{volume * vwap:.2f}",
            "dav": f"{self.dollar_volume:.6f}",
        }
        if self.otc:
            bar["otc"] = True
        return bar


class Market:
    def __init__(self, rng):
        self.rng = rng
        self.stocks = [Ticker(rng, *row) for row in STOCKS]
        self.traps = [Ticker(rng, *row) for row in FILTER_TRAPS]
        self.by_sym = {t.sym: t for t in self.stocks}
        # Reset when a listener logs in, so its detector has warmed up before the first spike.
        self.spike_clock_start = None
        self.spikes_enabled = True

    def active_spikes(self, now):
        """{sym: (drift per bar, volume multiple)} for scripted spikes running right now."""
        if not self.spikes_enabled or self.spike_clock_start is None:
            return {}
        elapsed = now - self.spike_clock_start - SPIKE_FIRST_AFTER_SECONDS
        if elapsed < 0:
            return {}
        phase = elapsed % SPIKE_CYCLE_SECONDS
        active = {}
        for offset, sym, pct, mult, length in SCRIPTED_SPIKES:
            if offset <= phase < offset + length and sym in self.by_sym:
                if phase - offset < 1:
                    print(f"[mock] scripted spike: {sym} {pct:+.1f}% over {length}s on {mult:.0f}x volume", flush=True)
                active[sym] = ((1 + pct / 100) ** (1 / length) - 1, mult)
        return active

    def surge_target(self):
        """A ticker outside the top N and the volume that lifts it just inside."""
        ranked = sorted(self.stocks, key=lambda t: t.day_volume, reverse=True)
        target = self.rng.choice(ranked[TOP_N:])
        needed = ranked[TOP_N - 1].day_volume - target.day_volume
        return target, needed + self.rng.randint(10_000, 500_000)

    def tick(self, start_ms, surge, now=None):
        """Bars for one second. Only some tickers trade, like the real feed."""
        spikes = self.active_spikes(time.monotonic() if now is None else now)
        forced, forced_volume = self.surge_target() if surge else (None, 0)
        if surge:
            print(
                f"[mock] surge: {forced.sym} +{forced_volume} shares", flush=True)
        bars = []
        for t in self.stocks + self.traps:
            if t is forced:
                bars.append(t.bar(self.rng, start_ms, forced_volume))
            elif t.sym in spikes:
                # Trades every second during the spike, on heavy volume, with a steady push.
                drift, mult = spikes[t.sym]
                volume = max(1, int(t.per_second * mult * self.rng.lognormvariate(0, 0.3)))
                bars.append(t.bar(self.rng, start_ms, volume, drift))
            elif self.rng.random() < TRADE_CHANCE:
                volume = max(
                    1, int(t.per_second * self.rng.lognormvariate(0, 0.8)))
                bars.append(t.bar(self.rng, start_ms, volume))
        return bars


def dumps(obj):
    # No spaces, same as Massive. The listener matches on "ev":"status".
    return json.dumps(obj, separators=(",", ":"))


def status(state, message):
    return dumps([{"ev": "status", "status": state, "message": message}])


def _report_replay_end(task):
    if not task.cancelled() and task.exception():
        print(f"[replay] stopped with an error: {task.exception()!r}", flush=True)


async def handle_client(ws, clients, market, replay_cfg=None):
    """Runs the login and subscribe conversation. market_loop sends the bars, or in replay
    mode a per-client replay task does (started on the first subscribe)."""
    peer = ws.remote_address
    replay_task = None
    print(f"[mock] client connected: {peer}", flush=True)
    await ws.send(status("connected", "Connected Successfully"))
    authed = False
    try:
        async for raw in ws:
            try:
                msg = json.loads(raw)
                action, params = msg["action"], msg.get("params", "")
            except (ValueError, KeyError, TypeError):
                await ws.send(status("error", "invalid message"))
                continue

            if action == "auth":
                if not params:
                    print(f"[mock] auth failed: {peer}", flush=True)
                    await ws.send(status("auth_failed", "authentication failed"))
                    return
                authed = True
                clients[ws] = set()
                market.spike_clock_start = time.monotonic()
                if market.spikes_enabled:
                    print(f"[mock] scripted spikes start in {SPIKE_FIRST_AFTER_SECONDS}s "
                          f"({', '.join(s[1] for s in SCRIPTED_SPIKES)}), then every {SPIKE_CYCLE_SECONDS}s", flush=True)
                print(f"[mock] authenticated: {peer}", flush=True)
                await ws.send(status("auth_success", "authenticated"))
                if replay_cfg:
                    # Tells the listener which day this is, so it uses that day's previous closes.
                    await ws.send(status("replay", replay_cfg.date))
            elif not authed:
                await ws.send(status("error", "not authenticated"))
            elif action in ("subscribe", "unsubscribe"):
                for channel in params.split(","):
                    ev, _, sym = channel.strip().partition(".")
                    if ev != "A" or not sym:
                        await ws.send(status("error", f"unsupported channel: {channel}"))
                    elif action == "subscribe":
                        clients[ws].add(sym)
                        await ws.send(status("success", f"subscribed to: {channel.strip()}"))
                    else:
                        clients[ws].discard(sym)
                        await ws.send(status("success", f"unsubscribed from: {channel.strip()}"))
                print(
                    f"[mock] {peer} subscriptions: {sorted(clients[ws])}", flush=True)
                if replay_cfg and clients[ws] and replay_task is None:
                    replay_task = asyncio.create_task(replay.play(ws, clients[ws], replay_cfg, status))
                    replay_task.add_done_callback(_report_replay_end)
            else:
                await ws.send(status("error", f"unknown action: {action}"))
    except ConnectionClosed:
        pass  # the listener exits without a close frame
    finally:
        if replay_task:
            replay_task.cancel()
        clients.pop(ws, None)
        print(f"[mock] client gone: {peer}", flush=True)


async def market_loop(market, clients, rate):
    ticks, sent, last_surge = 0, 0, time.monotonic()
    while True:
        await asyncio.sleep(rate)
        now = time.monotonic()
        surge = now - last_surge >= SURGE_EVERY_SECONDS
        if surge:
            last_surge = now
        bars = market.tick(int(time.time()) * 1000, surge, now)

        for ws, subs in clients.items():
            wanted = bars if "*" in subs else [
                b for b in bars if b["sym"] in subs]
            if wanted:
                broadcast([ws], dumps(wanted))
                sent += len(wanted)

        ticks += 1
        if ticks % 10 == 0:
            print(
                f"[mock] {len(clients)} clients | {sent / 10:.0f} bars/s sent", flush=True)
            sent = 0


async def main(args):
    market = Market(random.Random(args.seed))
    market.spikes_enabled = not args.no_spikes
    clients = {}

    replay_cfg = None
    if args.replay:
        day_dir = replay.find_day(args.replay)
        if day_dir:
            replay_cfg = replay.ReplayConfig.load(day_dir, args.start, args.warmup, args.speed)
            market.spikes_enabled = False
            print(f"[mock] {replay_cfg.describe()}", flush=True)
        else:
            print(f"[mock] no downloaded day for --replay {args.replay}; run `bin/python build_replay.py`. "
                  "Using random data instead.", flush=True)

    async def handler(ws):
        await handle_client(ws, clients, market, replay_cfg)

    # No keepalive pings: this only ever runs on the local machine.
    async with serve(handler, args.host, args.port, ping_interval=None, max_size=None):
        print(f"[mock] listening on ws://{args.host}:{args.port}", flush=True)
        if replay_cfg:
            await asyncio.Future()   # each client's replay task does the sending
        else:
            await market_loop(market, clients, args.rate)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Mock Massive stocks websocket server")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--rate", type=float, default=1.0,
                        help="seconds between batches of bars")
    parser.add_argument("--seed", type=int, default=None,
                        help="fixed seed for repeatable data")
    parser.add_argument("--no-spikes", action="store_true",
                        help="turn off the scripted NVDA / TSLA price spikes")
    parser.add_argument("--replay", metavar="DAY",
                        help="play back a downloaded trading day: 'last' or YYYY-MM-DD (see build_replay.py)")
    parser.add_argument("--start", default="09:30",
                        help="replay: ET time to start playing from (default 09:30)")
    parser.add_argument("--warmup", type=float, default=10,
                        help="replay: minutes before --start sent in a burst to warm up spike detection")
    parser.add_argument("--speed", type=float, default=1.0,
                        help="replay: 1 = real time, 5 = five seconds of the day per second")
    try:
        asyncio.run(main(parser.parse_args()))
    except KeyboardInterrupt:
        print("\nStopped.")
