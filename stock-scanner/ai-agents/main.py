# .env first: the tools read MASSIVE_API_KEY / REASONING_DSN / SEC_USER_AGENT when they're imported.
# ai-agents/.env (if any) wins over the repo-root .env, which has the Massive key.
from pathlib import Path

from dotenv import load_dotenv

load_dotenv(Path(__file__).with_name(".env"))
load_dotenv(Path(__file__).resolve().parent.parent / ".env")

import asyncio  # noqa: E402
import json  # noqa: E402
import logging  # noqa: E402
import os  # noqa: E402
import time  # noqa: E402
from collections import defaultdict  # noqa: E402
from contextlib import asynccontextmanager, suppress  # noqa: E402
from datetime import datetime  # noqa: E402
from zoneinfo import ZoneInfo  # noqa: E402

import nats  # noqa: E402
from fastapi import FastAPI, WebSocket, WebSocketDisconnect  # noqa: E402
from fastapi.responses import JSONResponse  # noqa: E402

import chat_presets  # noqa: E402
from agent_graph.build_graph import MODEL  # noqa: E402
from agent_graph.run_graph import run_graph  # noqa: E402
from agent_tools.memory import init_reasoning_db  # noqa: E402
from market_clock import set_replay_date  # noqa: E402
from market_summary import MARKET  # noqa: E402
from prefetch import PREFETCH, SCANNER_NEWS  # noqa: E402

"""
Agent service for massive-ui.

    ws  /ws/agents      {"action": "analyze", "sym": "NVDA", "row": {...scanner row...},
                         "session_date": "2026-11-13", "source": "scanner" | "alert", "fresh": false}
                        -> AGENT_QUEUED, AGENT_START, AGENT_STEP..., AGENT_DONE / AGENT_ERROR
                        {"action": "stop", "sym": "NVDA"} cancels that ticker's flow.
    get /api/prefetch   what's cached
    get /api/market-summary   the hourly market summary every analyst reads (market_summary.py)
    get /health         503 when the hourly market job has died, so scanner.py restarts the service

News and SEC filings are fetched only for a ticker you click. The flow waits for both before
any model runs, and the analysts get them in their prompts.

NATS (same server as the pipeline):
    agents.prefetched   published here after each fetch        -> the UI marks the ticker with a blue dot
"""

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("AiAgents")

NATS_URL = os.getenv("NATS_URL", "nats://127.0.0.1:4222")
# Flows that run at once across every browser; the rest wait in line. One local model = 1.
AGENT_WORKERS = int(os.getenv("AGENT_WORKERS", "1"))
NY = ZoneInfo("America/New_York")

run_slots = asyncio.Semaphore(AGENT_WORKERS)
# The graph's checkpointer is keyed by ticker: one flow per ticker at a time, across tabs.
thread_locks: defaultdict[str, asyncio.Lock] = defaultdict(asyncio.Lock)


# ---------------------------------------------------------------------------- NATS
async def nats_loop(app: FastAPI):
    """Connect (retrying until NATS is up), then announce each fetch on agents.prefetched."""
    while True:
        try:
            nc = await nats.connect(NATS_URL, name="ai-agents", max_reconnect_attempts=-1,
                                    connect_timeout=2, allow_reconnect=True)
            break
        except Exception as e:
            logger.warning("NATS not reachable at %s (%s); retrying", NATS_URL, type(e).__name__)
            await asyncio.sleep(3)
    app.state.nc = nc
    logger.info("NATS connected: %s", NATS_URL)

    async def publish(entry: dict):
        await nc.publish("agents.prefetched", json.dumps(entry).encode())
    PREFETCH.publish = publish



@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.nc = None
    if await init_reasoning_db():
        logger.info("Reasoning memory ready (Postgres).")
    PREFETCH.start()
    MARKET.start()          # hourly market pre-fetch + summary for every analyst
    nats_task = asyncio.create_task(nats_loop(app))
    yield
    nats_task.cancel()
    with suppress(asyncio.CancelledError):
        await nats_task
    await PREFETCH.stop()
    await MARKET.stop()
    if app.state.nc:
        await app.state.nc.drain()


app = FastAPI(title="ai-agents", version="1.0.0", lifespan=lifespan)

# Paper trading (../trader): in-memory account, routes under /api/paper. The UI's Buy/Sell strip uses it.
import sys  # noqa: E402

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "trader"))
from paper_api import router as paper_router  # noqa: E402

app.include_router(paper_router)


# ---------------------------------------------------------------------------- flows
def bar_from_row(row: dict) -> dict:
    """A massive-ui scanner row -> the bar shape the personas describe."""
    def num(k, default=0.0):
        v = row.get(k)
        return float(v) if isinstance(v, (int, float)) else default
    price = num("price")
    return {
        "sym": str(row.get("sym", "")).upper(),
        "rank": int(row.get("rank") or 0),
        "close": price,
        "open": num("open", price),
        "high": num("high", price),
        "low": num("low", price),
        "vwap": num("vwap", price),
        "volume": 0,
        "day_volume": int(num("volume")),
        "bar_end_ms": int(num("updated")),
        "prev_close": num("prevClose", num("open", price)),
        "pct_change": num("pct"),
    }


def feed_for(session_date: str | None) -> str:
    """'live' for today's session, 'sim' for a replayed day (the prompts then say so)."""
    if session_date and session_date < datetime.now(NY).date().isoformat():
        return "sim"
    return "live"


async def publish_result(sym: str, done: dict, fundamentals: str | None, feed: str) -> None:
    """Hand the scanner desk's finished call to the live chart (agents.result -> massive-ui ->
    the watcher's final reasoning step)."""
    nc = getattr(app.state, "nc", None)
    if not nc or not nc.is_connected:
        return
    body = {"sym": sym, "verdict": done.get("verdict"), "judge": done.get("thoughts"),
            "fundamentals": fundamentals, "feed": feed,
            "at": done.get("analyzed_at") or int(time.time() * 1000)}
    with suppress(Exception):
        await nc.publish("agents.result", json.dumps(body).encode())


@app.websocket("/ws/agents")
async def agents_ws(websocket: WebSocket):
    await websocket.accept()
    send_lock = asyncio.Lock()
    flows: dict[str, asyncio.Task] = {}

    async def send(payload: dict):
        async with send_lock:
            await websocket.send_json(payload)

    async def flow(sym: str, row: dict, session_date: str | None, fresh: bool, source: str):
        try:
            # Fetch this ticker's news and SEC filings before any model runs. The analysts read
            # them from the cache in their prompts, so the model always gets this data.
            await send({"event": "AGENT_STEP", "sym": sym, "source": source,
                        "message": "Fetching news and SEC filings…" if SCANNER_NEWS else "Fetching SEC filings…",
                        "id": "fetch", "pending": True})
            ready = await PREFETCH.fetch_for_click(sym, session_date)
            await send({"event": "AGENT_STEP_THOUGHTS", "sym": sym, "source": source, "id": "fetch",
                        "thoughts": ready})
            async with run_slots:
                async with thread_locks[sym]:
                    feed = feed_for(session_date)
                    set_replay_date(session_date if feed == "sim" else None)
                    raw = json.dumps([bar_from_row(row)])
                    fundamentals = None
                    async for event in run_graph(raw, sym, feed, fresh, session_date):
                        await send({**event, "source": source})
                        msg_text = event.get("message") or ""
                        if event.get("event") == "AGENT_STEP" and msg_text.startswith("Fundamentals: "):
                            fundamentals = msg_text.removeprefix("Fundamentals: ")
                        if event.get("event") == "AGENT_DONE":
                            await publish_result(sym, event, fundamentals, feed)
        except asyncio.CancelledError:
            with suppress(Exception):
                await send({"event": "AGENT_ERROR", "sym": sym, "message": "Stopped."})
            raise
        except Exception as e:
            logger.exception("Flow %s failed", sym)
            with suppress(Exception):
                await send({"event": "AGENT_ERROR", "sym": sym, "message": f"{type(e).__name__}: {e}"})
        finally:
            flows.pop(sym, None)

    await send({"event": "HELLO", "model": MODEL, "workers": AGENT_WORKERS})
    try:
        while True:
            msg = await websocket.receive_json()
            if not isinstance(msg, dict):
                continue
            sym = str(msg.get("sym") or "").strip().upper()
            if not chat_presets.valid_symbol(sym):
                continue
            action = msg.get("action")
            if action == "stop":
                if task := flows.get(sym):
                    task.cancel()
                continue
            if action != "analyze" or sym in flows:
                continue                      # one flow per ticker at a time
            row = msg.get("row") if isinstance(msg.get("row"), dict) else {"sym": sym}
            session_date = msg.get("session_date") if isinstance(msg.get("session_date"), str) else None
            source = msg.get("source") if msg.get("source") in ("scanner", "alert") else "scanner"
            await send({"event": "AGENT_QUEUED", "sym": sym, "source": source})
            flows[sym] = asyncio.create_task(
                flow(sym, row, session_date, msg.get("fresh") is True, source))
    except WebSocketDisconnect:
        pass
    except Exception:
        logger.exception("Agent socket error")
    finally:
        for t in list(flows.values()):
            t.cancel()
        await asyncio.gather(*flows.values(), return_exceptions=True)


@app.get("/api/prefetch")
async def prefetch_status():
    return PREFETCH.status()


@app.get("/api/market-summary")
async def market_summary():
    return MARKET.status()


@app.get("/health")
async def health():
    body = {"status": "ok", "model": MODEL, "nats": bool(app.state.nc and app.state.nc.is_connected),
            "market_summary": {"running": MARKET.alive(), "age_min": MARKET.status()["age_min"]}}
    if not MARKET.alive():
        return JSONResponse({**body, "status": "market summary job stopped"}, status_code=503)
    return body
