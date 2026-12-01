#!/usr/bin/env python3
"""Start, stop, restart and watch every piece of the stock scanner from one place.

    ./scanner.py start [PIECE ...] [--feed auto|live|mock] [--no-watcher] [--no-watchdog]
    ./scanner.py stop [PIECE ...] [--force]
    ./scanner.py restart [PIECE ...]
    ./scanner.py status
    ./scanner.py logs PIECE [-n LINES] [-f]

Pieces, in start order: nats, workers, mock, ingester, agents, reader, ui, watcher.
(reader is the text-to-speech process behind the GUI's speak buttons, port 8003.)
The hourly market summary (ai-agents/market_summary.py) runs inside the agents piece: its /health
fails when that job has died, so the watchdog restarts agents, and `status` shows the summary's age.
With no PIECE, a command applies to all of them (stop goes in reverse order).

- Each piece runs in the background in its own process group. Its pid is in .run/<piece>.pid and
  its output in logs/<piece>.log. Stopping sends SIGTERM to the whole group, then SIGKILL after
  10 seconds.
- `start` also runs a watchdog (pid in .run/watchdog.pid, log in logs/watchdog.log). Every 15
  seconds it checks each piece; a piece that died, or failed its health check 3 times in a row,
  is restarted. More than 5 restarts of one piece in 10 minutes and it gives up on that piece.
  With --feed auto it also switches the ingester between the mock and the live (delayed) feed
  when the market opens or closes.
- --feed auto asks Massive whether the market is open: open = live delayed feed, otherwise the
  mock replays the last downloaded day. --feed live / --feed mock forces one.
- `stop PIECE` keeps that piece stopped (the watchdog leaves it alone) until `start PIECE`.
- `stop --force` also stops scanner processes that were started by hand in a terminal.

Postgres and Ollama are not started here; `start` and `status` only warn when they're down.
"""
from __future__ import annotations

import argparse
import fcntl
import json
import os
import signal
import socket
import subprocess
import sys
import time
import urllib.request
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parent

# python-dotenv lives in the ai-agents environment, not in the system Python: run from there.
VENV_PY = ROOT / "ai-agents" / ".venv" / "bin" / "python"
if Path(sys.prefix).resolve() != VENV_PY.parent.parent.resolve() and VENV_PY.exists():
    os.execv(str(VENV_PY), [str(VENV_PY), str(Path(__file__).resolve()), *sys.argv[1:]])

from dotenv import dotenv_values  # noqa: E402

RUN = ROOT / ".run"
LOGS = ROOT / "logs"
STATE = RUN / "state.json"
LOCK = RUN / "lock"

UI_PORT = int(os.getenv("UI_PORT", "3001"))
LIVE_WS_URL = "wss://delayed.massive.com/stocks"
MOCK_WS_URL = "ws://127.0.0.1:8080"

CHECK_EVERY_SEC = 15
FAILS_BEFORE_RESTART = 3
MAX_RESTARTS = 5
RESTART_WINDOW_SEC = 600
FEED_CHECK_SEC = 300
STOP_GRACE_SEC = 10


@dataclass
class Piece:
    name: str
    cwd: str
    cmd: list[str]
    match: str              # text that must be in the process's command line (guards pid reuse)
    health: str = ""        # "http://..." or "tcp:PORT"; empty = the process being alive is enough
    ready_sec: int = 5      # how long start waits for the health check to pass
    grace_sec: int = 30     # the watchdog ignores failed health checks this long after a start
    port: int | None = None


PIECES: dict[str, Piece] = {p.name: p for p in [
    Piece("nats", "market-data-consumer", ["nats-server", "-js", "-sd", ".nats-data", "-m", "8222"],
          "nats-server", "http://127.0.0.1:8222/healthz", 20, port=4222),
    Piece("workers", "market-data-consumer", [".venv/bin/workers-launch", "--env", ".env.example"],
          "workers-launch", "stream:TRADES", 40),
    Piece("mock", "mock", ["bin/python", "massive-socket.py", "--replay", "last"],
          "massive-socket.py", "tcp:8080", 20, port=8080),
    Piece("ingester", "rust-massive-socket", ["./target/release/ingester"], "target/release/ingester"),
    Piece("agents", "ai-agents", [".venv/bin/uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8002"],
          "uvicorn main:app", "http://127.0.0.1:8002/health", 90, 90, port=8002),
    Piece("reader", "reader", ["../ai-agents/.venv/bin/python", "reader.py"],
          "reader.py", "http://127.0.0.1:8003/health", 10, port=8003),
    Piece("ui", "massive-ui", ["npm", "run", "dev", "--", "-p", str(UI_PORT)],
          "npm run dev", f"http://127.0.0.1:{UI_PORT}/", 120, 120, port=UI_PORT),
    Piece("watcher", "watcher", [".video/bin/python", "main.py"], "main.py"),
]}
ORDER = list(PIECES)


# ---------------------------------------------------------------------------
# state, lock, pids
# ---------------------------------------------------------------------------

def load_state() -> dict:
    try:
        return json.loads(STATE.read_text())
    except (OSError, ValueError):
        return {}


def save_state(state: dict) -> None:
    STATE.write_text(json.dumps(state, indent=2))


class Lock:
    """One start/stop at a time, so the watchdog never restarts something mid-stop."""

    def __init__(self, wait: bool = True):
        self.wait = wait

    def __enter__(self):
        RUN.mkdir(exist_ok=True)
        self.f = open(LOCK, "w")
        try:
            fcntl.flock(self.f, fcntl.LOCK_EX | (0 if self.wait else fcntl.LOCK_NB))
            return True
        except BlockingIOError:
            return False

    def __exit__(self, *exc):
        fcntl.flock(self.f, fcntl.LOCK_UN)
        self.f.close()


def cmdline(pid: int) -> str:
    out = subprocess.run(["ps", "-o", "command=", "-p", str(pid)], capture_output=True, text=True)
    return out.stdout.strip()


def pid_of(name: str, match: str) -> int | None:
    """The live pid from .run/<name>.pid, or None (a stale file is removed)."""
    f = RUN / f"{name}.pid"
    try:
        pid = int(f.read_text().strip())
    except (OSError, ValueError):
        return None
    if match in cmdline(pid):
        return pid
    f.unlink(missing_ok=True)
    return None


def kill_group(pid: int) -> None:
    try:
        pgid = os.getpgid(pid)
    except ProcessLookupError:
        return
    for sig, wait in ((signal.SIGTERM, STOP_GRACE_SEC), (signal.SIGKILL, 3)):
        try:
            os.killpg(pgid, sig)
        except ProcessLookupError:
            return
        deadline = time.time() + wait
        while time.time() < deadline:
            # the group is gone once no process in it is left
            if subprocess.run(["pgrep", "-g", str(pgid)], capture_output=True).returncode != 0:
                return
            time.sleep(0.3)


def port_owner(port: int) -> int | None:
    out = subprocess.run(["lsof", "-nP", f"-iTCP:{port}", "-sTCP:LISTEN", "-t"],
                         capture_output=True, text=True).stdout.split()
    return int(out[0]) if out else None


# ---------------------------------------------------------------------------
# health
# ---------------------------------------------------------------------------

def http_ok(url: str, timeout: float = 5) -> bool:
    try:
        with urllib.request.urlopen(url, timeout=timeout) as r:
            return r.status < 500
    except urllib.error.HTTPError as e:
        return e.code < 500
    except Exception:
        return False


def healthy(p: Piece) -> bool:
    pid = pid_of(p.name, p.match)
    if pid is None:
        return False
    if not p.health:
        return True
    if p.health.startswith("http"):
        return http_ok(p.health)
    if p.health.startswith("tcp:"):
        with socket.socket() as s:
            s.settimeout(2)
            return s.connect_ex(("127.0.0.1", int(p.health[4:]))) == 0
    if p.health.startswith("stream:"):
        try:
            with urllib.request.urlopen("http://127.0.0.1:8222/jsz?streams=true", timeout=5) as r:
                jsz = json.load(r)
            names = [s["name"] for a in jsz.get("account_details", []) for s in a.get("stream_detail", [])]
            return p.health[7:] in names
        except Exception:
            return False
    return True


def market_summary_label() -> str:
    """One line on the hourly market summary job inside the agents piece."""
    try:
        with urllib.request.urlopen("http://127.0.0.1:8002/api/market-summary", timeout=5) as r:
            m = json.load(r)
    except Exception:
        return "market summary: not reachable"
    if not m.get("running"):
        return "market summary: job STOPPED"
    if m.get("age_min") is None:
        return f"market summary: first one pending{' (' + m['error'] + ')' if m.get('error') else ''}"
    err = f", last try failed: {m['error']}" if m.get("error") else ""
    return f"market summary: {m['age_min']:.0f} min old, next in {m['next_in_min']:.0f} min{err}"


def health_label(p: Piece) -> str:
    if not p.health:
        return "running"
    return "healthy" if healthy(p) else "NOT HEALTHY"


def market_open() -> bool | None:
    key = dotenv_values(ROOT / ".env").get("MASSIVE_API_KEY") or os.getenv("MASSIVE_API_KEY")
    if not key:
        return None
    req = urllib.request.Request("https://api.massive.com/v1/marketstatus/now",
                                 headers={"Authorization": f"Bearer {key}"})
    try:
        with urllib.request.urlopen(req, timeout=8) as r:
            return json.load(r).get("market") == "open"
    except Exception:
        return None


def pick_feed(feed: str) -> str:
    if feed != "auto":
        return feed
    is_open = market_open()
    if is_open is None:
        print("  Couldn't reach Massive's market status; using the mock feed.")
        return "mock"
    return "live" if is_open else "mock"


def check_outside_services() -> None:
    if subprocess.run(["pg_isready", "-q"], capture_output=True).returncode != 0:
        print("  warning: Postgres isn't answering (the agents still run, without past calls).")
    host = os.getenv("OLLAMA_HOST") or "localhost:11434"
    if not host.startswith("http"):
        host = "http://" + host
    if not http_ok(host.rstrip("/") + "/api/tags"):
        print(f"  warning: Ollama isn't answering at {host} (the agents and watcher need it).")


# ---------------------------------------------------------------------------
# start / stop
# ---------------------------------------------------------------------------

def wanted(state: dict) -> list[str]:
    """The pieces that should be running, per the last start."""
    names = state.get("pieces", ORDER)
    if state.get("feed") == "live":
        names = [n for n in names if n != "mock"]
    return [n for n in ORDER if n in names]


def start_piece(p: Piece, state: dict, quiet: bool = False) -> bool:
    if pid_of(p.name, p.match):
        if not quiet:
            print(f"  {p.name:9} already running")
        return True
    if p.port and (owner := port_owner(p.port)):
        print(f"  {p.name:9} NOT started: port {p.port} is in use by pid {owner} "
              f"({cmdline(owner)[:60]}). Stop it, or run ./scanner.py stop --force.")
        return False
    env = dict(os.environ)
    if p.name == "ingester":
        env["MASSIVE_WS_URL"] = LIVE_WS_URL if state.get("feed") == "live" else MOCK_WS_URL
    if p.name == "watcher":
        env.setdefault("CHART_SOURCE", "live")
        env.setdefault("LIVE_CHART_URL", f"http://localhost:{UI_PORT}/api/live-chart/frame")
    env["PYTHONUNBUFFERED"] = "1"
    LOGS.mkdir(exist_ok=True)
    log = open(LOGS / f"{p.name}.log", "a")
    log.write(f"\n===== {time.strftime('%Y-%m-%d %H:%M:%S')} start: {' '.join(p.cmd)} =====\n")
    log.flush()
    proc = subprocess.Popen(p.cmd, cwd=ROOT / p.cwd, env=env, stdout=log, stderr=subprocess.STDOUT,
                            stdin=subprocess.DEVNULL, start_new_session=True)
    (RUN / f"{p.name}.pid").write_text(str(proc.pid))
    state.setdefault("started", {})[p.name] = time.time()
    save_state(state)

    deadline = time.time() + p.ready_sec
    while time.time() < deadline:
        if proc.poll() is not None:
            print(f"  {p.name:9} FAILED (exited with code {proc.returncode}); see logs/{p.name}.log")
            (RUN / f"{p.name}.pid").unlink(missing_ok=True)
            return False
        if p.health and healthy(p):
            break
        time.sleep(1)
    if proc.poll() is not None:
        print(f"  {p.name:9} FAILED (exited with code {proc.returncode}); see logs/{p.name}.log")
        (RUN / f"{p.name}.pid").unlink(missing_ok=True)
        return False
    extra = f" ({state.get('feed')} feed)" if p.name == "ingester" else ""
    print(f"  {p.name:9} started, pid {proc.pid}{extra}, {health_label(p)}")
    return True


def stop_piece(p: Piece) -> None:
    pid = pid_of(p.name, p.match)
    if pid is None:
        print(f"  {p.name:9} not running")
        return
    kill_group(pid)
    (RUN / f"{p.name}.pid").unlink(missing_ok=True)
    print(f"  {p.name:9} stopped (pid {pid})")


FORCE_PATTERNS = {  # for processes started by hand in a terminal
    "nats": "nats-server -js", "workers": "workers-launch|workers.worker", "mock": "massive-socket.py",
    "ingester": "release/ingester", "agents": "uvicorn main:app", "reader": "python reader.py", "ui": "next dev|npm run dev",
    "watcher": "watcher.*main.py|\\.video/bin/python main.py",
}


def force_stop(names: list[str]) -> None:
    for name in reversed(names):
        pids = subprocess.run(["pgrep", "-f", FORCE_PATTERNS[name]], capture_output=True,
                              text=True).stdout.split()
        port = PIECES[name].port
        if port and (owner := port_owner(port)):
            pids.append(str(owner))
        pids = sorted({int(x) for x in pids} - {os.getpid()})
        for pid in pids:
            if name == "watcher" and "stock-scanner/watcher" not in cmdline(pid) \
                    and ".video/bin/python" not in cmdline(pid):
                continue
            try:
                os.kill(pid, signal.SIGTERM)
                print(f"  {name:9} sent SIGTERM to pid {pid} (started outside this script)")
            except ProcessLookupError:
                pass
    time.sleep(2)


def watchdog_pid() -> int | None:
    return pid_of("watchdog", "scanner.py _watchdog")


def start_watchdog() -> None:
    if watchdog_pid():
        return
    LOGS.mkdir(exist_ok=True)
    log = open(LOGS / "watchdog.log", "a")
    proc = subprocess.Popen([sys.executable, str(Path(__file__).resolve()), "_watchdog"], cwd=ROOT,
                            stdout=log, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
                            start_new_session=True)
    (RUN / "watchdog.pid").write_text(str(proc.pid))
    print(f"  watchdog  started, pid {proc.pid} (restarts pieces that die or stop answering)")


def stop_watchdog() -> None:
    if pid := watchdog_pid():
        kill_group(pid)
        (RUN / "watchdog.pid").unlink(missing_ok=True)
        print(f"  watchdog  stopped (pid {pid})")


# ---------------------------------------------------------------------------
# commands
# ---------------------------------------------------------------------------

def cmd_start(args) -> int:
    RUN.mkdir(exist_ok=True)
    with Lock():
        state = load_state()
        names = args.pieces or ORDER
        if not args.pieces:  # a full start decides the feed and which pieces belong
            state["feed"] = pick_feed(args.feed)
            state["feed_mode"] = args.feed
            state["pieces"] = [n for n in ORDER if not (n == "watcher" and args.no_watcher)]
        else:  # starting a piece by name puts it back under the watchdog's care
            if args.feed != "auto" or "feed" not in state:
                state["feed"] = pick_feed(args.feed)
            state["pieces"] = [n for n in ORDER if n in state.get("pieces", ORDER) or n in names]
        save_state(state)
        print(f"Starting ({state['feed']} feed)")
        check_outside_services()
        ok = True
        for name in names:
            if name not in wanted(state) and not args.pieces:
                continue
            if name == "mock" and state["feed"] == "live" and not args.pieces:
                continue
            ok = start_piece(PIECES[name], state) and ok
        if not args.no_watchdog:
            start_watchdog()
    if ok:
        print(f"Open http://localhost:{UI_PORT}")
    return 0 if ok else 1


def cmd_stop(args) -> int:
    names = args.pieces or ORDER
    with Lock():
        if not args.pieces:
            stop_watchdog()
        else:  # a piece stopped by name stays stopped: the watchdog leaves it alone
            state = load_state()
            state["pieces"] = [n for n in state.get("pieces", ORDER) if n not in names]
            save_state(state)
        for name in reversed(names):
            stop_piece(PIECES[name])
        if args.force:
            force_stop(names)
    return 0


def cmd_restart(args) -> int:
    names = args.pieces or ORDER
    with Lock():
        state = load_state()
        for name in reversed(names):
            stop_piece(PIECES[name])
        ok = True
        for name in names:
            if name in wanted(state) or args.pieces:
                ok = start_piece(PIECES[name], state) and ok
        if not args.pieces or watchdog_pid() is None:
            start_watchdog()
    return 0 if ok else 1


def cmd_status(args) -> int:
    state = load_state()
    print(f"Feed: {state.get('feed', 'unknown')} (chosen: {state.get('feed_mode', '-')})")
    now = time.time()
    for name in ORDER:
        p = PIECES[name]
        pid = pid_of(name, p.match)
        if pid is None:
            note = "" if name in wanted(state) else "  (left off)"
            print(f"  {name:9} stopped{note}")
            continue
        up = int(now - state.get("started", {}).get(name, now))
        print(f"  {name:9} pid {pid:<6} up {up // 3600}h{up % 3600 // 60:02d}m  {health_label(p)}")
        if name == "agents":
            print(f"  {'':9} {market_summary_label()}")
    wd = watchdog_pid()
    print(f"  {'watchdog':9} {'pid ' + str(wd) if wd else 'stopped'}")
    check_outside_services()
    return 0


def cmd_logs(args) -> int:
    f = LOGS / f"{args.piece}.log"
    if not f.exists():
        print(f"No log yet for {args.piece}")
        return 1
    os.execvp("tail", ["tail", f"-n{args.n}", *(["-f"] if args.f else []), str(f)])


def cmd_watchdog(args) -> int:
    fails: dict[str, int] = {}
    restarts: dict[str, list[float]] = {}
    last_feed_check = time.time()

    def say(msg: str) -> None:
        print(f"{time.strftime('%Y-%m-%d %H:%M:%S')} {msg}", flush=True)

    say("watchdog up")
    while True:
        time.sleep(CHECK_EVERY_SEC)
        with Lock(wait=False) as got:
            if not got:
                continue  # a start/stop/restart is running
            state = load_state()

            # follow the market: mock while closed, live while open
            if state.get("feed_mode") == "auto" and time.time() - last_feed_check > FEED_CHECK_SEC:
                last_feed_check = time.time()
                is_open = market_open()
                feed = None if is_open is None else ("live" if is_open else "mock")
                if feed and feed != state.get("feed"):
                    say(f"market is now {'open' if is_open else 'closed'}: switching to the {feed} feed")
                    state["feed"] = feed
                    save_state(state)
                    stop_piece(PIECES["ingester"])
                    if feed == "live":
                        stop_piece(PIECES["mock"])
                    else:
                        start_piece(PIECES["mock"], state)
                    start_piece(PIECES["ingester"], state)

            for name in wanted(state):
                p = PIECES[name]
                alive = pid_of(name, p.match) is not None
                age = time.time() - state.get("started", {}).get(name, 0)
                if alive and (healthy(p) or age < p.grace_sec):
                    fails[name] = 0
                    continue
                fails[name] = fails.get(name, 0) + 1
                if alive and fails[name] < FAILS_BEFORE_RESTART:
                    say(f"{name}: health check failed ({fails[name]}/{FAILS_BEFORE_RESTART})")
                    continue
                recent = [t for t in restarts.get(name, []) if time.time() - t < RESTART_WINDOW_SEC]
                restarts[name] = recent
                if len(recent) >= MAX_RESTARTS:
                    if fails[name] == FAILS_BEFORE_RESTART or not alive and fails[name] == 1:
                        say(f"{name}: restarted {MAX_RESTARTS} times in 10 minutes, giving up. "
                            f"See logs/{name}.log, then ./scanner.py restart {name}")
                    continue
                say(f"{name}: {'not answering' if alive else 'not running'}, restarting")
                if alive:
                    stop_piece(p)
                recent.append(time.time())
                if start_piece(p, state):
                    fails[name] = 0
                state = load_state()


def main() -> int:
    ap = argparse.ArgumentParser(description="Start, stop and watch the stock scanner.")
    sub = ap.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("start", help="start everything (or the pieces named) plus the watchdog")
    s.add_argument("pieces", nargs="*", metavar="PIECE")
    s.add_argument("--feed", choices=["auto", "live", "mock"], default="auto")
    s.add_argument("--no-watcher", action="store_true", help="leave the chart watcher off")
    s.add_argument("--no-watchdog", action="store_true", help="don't restart pieces automatically")
    s = sub.add_parser("stop", help="stop everything (or the pieces named)")
    s.add_argument("pieces", nargs="*", metavar="PIECE")
    s.add_argument("--force", action="store_true", help="also stop copies started by hand")
    s = sub.add_parser("restart", help="stop then start everything (or the pieces named)")
    s.add_argument("pieces", nargs="*", metavar="PIECE")
    sub.add_parser("status", help="show what's running and healthy")
    s = sub.add_parser("logs", help="show a piece's log")
    s.add_argument("piece", choices=ORDER + ["watchdog"])
    s.add_argument("-n", default=40, type=int)
    s.add_argument("-f", action="store_true", help="follow")
    sub.add_parser("_watchdog")
    args = ap.parse_args()
    bad = [n for n in getattr(args, "pieces", []) if n not in PIECES]
    if bad:
        ap.error(f"unknown piece {', '.join(bad)}; pieces are {', '.join(ORDER)}")
    return {"start": cmd_start, "stop": cmd_stop, "restart": cmd_restart, "status": cmd_status,
            "logs": cmd_logs, "_watchdog": cmd_watchdog}[args.cmd](args)


if __name__ == "__main__":
    sys.exit(main())
