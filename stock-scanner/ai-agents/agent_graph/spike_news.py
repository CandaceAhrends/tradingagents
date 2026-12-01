"""Runs the spike-news persona for one alert and caches the result.

A small tool loop of its own (the persona only has get_stock_news) instead of the ticker graph:
nothing here needs a checkpoint, and the Alerts page should get its answer without waiting
behind the trading analyses' queue. One summary runs at a time so the Alerts page can't flood
the model; asking again for an alert that's already running waits for that same run.
"""
import asyncio
import inspect
import json
import logging
import re
import time
from collections import OrderedDict
from datetime import datetime

from agent_graph.build_graph import MODEL, ollama_client
from agent_graph.token_tracker import record_tokens, track_tokens
from agent_personas.spike_news import SPIKE_NEWS, news_cutoff
from agent_tools.news import fetch_stock_news
from market_summary import with_market

logger = logging.getLogger("SpikeNews")

THINK = False            # a short read of a few headlines; thinking only makes it slower
MAX_ROUNDS = 3
CACHE_SIZE = 300

_results: "OrderedDict[str, dict]" = OrderedDict()   # alert id -> finished result
_running: dict[str, asyncio.Task] = {}
_one_at_a_time = asyncio.Semaphore(1)

_FIELD_RE = {k: re.compile(rf"^\s*{k}\s*:\s*(.+)$", re.I | re.M) for k in ("CATALYST", "SENTIMENT", "TIMING")}


def parse_summary(text: str) -> dict:
    """CATALYST / SENTIMENT / TIMING lines plus '- ' bullets; the raw text is kept too."""
    out = {k.lower(): (m.group(1).strip() if (m := r.search(text)) else None) for k, r in _FIELD_RE.items()}
    sent = (out.get("sentiment") or "").upper().split()[0:1]
    out["sentiment"] = sent[0].strip(".,") if sent else None
    out["bullets"] = [b.strip()[2:].strip() for b in text.splitlines() if b.strip().startswith(("- ", "• ", "* "))][:5]
    out["text"] = text.strip()
    return out


def _articles(tool_output: str) -> list[dict]:
    try:
        news = json.loads(tool_output).get("news") or []
    except (ValueError, AttributeError):
        return []
    return [{"title": a.get("title"), "published_utc": a.get("published_utc"), "url": a.get("url"),
             "publisher": a.get("publisher")} for a in news if a.get("title")]


def _ago(minutes: float) -> str:
    m = abs(minutes)
    span = f"{m:.0f} min" if m < 90 else f"{m / 60:.1f} h" if m < 48 * 60 else f"{m / 1440:.0f} days"
    return f"{span} {'BEFORE' if minutes >= 0 else 'AFTER'} the spike"


def timing_note(alert: dict, articles: list[dict]) -> str:
    """Each article's publish time relative to the spike, worked out in code (models get
    time-zone arithmetic wrong), so the TIMING line can rely on it."""
    t = alert.get("bar_end_ms") or alert.get("ts")
    if not t or not articles:
        return ""
    lines = []
    for a in articles:
        try:
            pub = datetime.fromisoformat(a["published_utc"].replace("Z", "+00:00")).timestamp() * 1000
        except (KeyError, ValueError, AttributeError):
            continue
        a["minutes_before_spike"] = round((t - pub) / 60_000, 1)
        lines.append(f"- {a['title'][:90]}: published {_ago(a['minutes_before_spike'])}")
    return ("Timing check (computed from the publish times, use it as fact):\n" + "\n".join(lines)) if lines else ""


async def _news_for(alert: dict, args: dict) -> str:
    """The persona's get_stock_news call, run with the alert's ticker and the spike day's
    cutoff set here in code. The model only picks how many articles."""
    try:
        limit = max(1, min(int(args.get("limit") or 8), 20))
    except (TypeError, ValueError):
        limit = 8
    try:
        return await fetch_stock_news(alert["sym"], limit, news_cutoff(alert))
    except Exception as e:
        return json.dumps({"status": "error", "message": f"{type(e).__name__}: {e}"})


async def _run_tool(name: str, args: dict) -> str:
    fn = {f.__name__: f for f in SPIKE_NEWS.tools}.get(name)
    if fn is None:
        return json.dumps({"status": "error", "message": f"unknown tool {name}"})
    try:
        out = fn(**args)
        return await out if inspect.isawaitable(out) else out
    except Exception as e:
        return json.dumps({"status": "error", "message": f"{type(e).__name__}: {e}"})


async def _summarize(alert: dict) -> dict:
    started = time.time()
    msgs = with_market(SPIKE_NEWS.prompt(alert))
    articles: list[dict] = []
    text = ""
    async with _one_at_a_time:
        with track_tokens("spike_news", alert["sym"]) as tracker:
            for _ in range(MAX_ROUNDS):
                resp = await ollama_client.chat(model=MODEL, messages=msgs, tools=SPIKE_NEWS.tools,
                                                think=THINK, keep_alive="30m")
                record_tokens(SPIKE_NEWS.name, resp, alert["sym"], MODEL)
                msg = resp.message.model_dump(exclude_none=True)
                msgs.append(msg)
                calls = msg.get("tool_calls") or []
                if not calls:
                    if articles:
                        text = (msg.get("content") or "").strip()
                        break
                    # It answered without reading the news: fetch it for it and ask again.
                    out = await _news_for(alert, {"limit": 8})
                    articles = _articles(out)
                    msgs.append({"role": "tool", "tool_name": "get_stock_news", "content": out})
                    msgs.append({"role": "user", "content": "Those are the articles. "
                                 + timing_note(alert, articles) + "\nNow answer in the required format."})
                    continue
                for tc in calls:
                    name, args = tc["function"]["name"], dict(tc["function"].get("arguments") or {})
                    # never another ticker, and never a date the model made up
                    out = await (_news_for(alert, args) if name == "get_stock_news" else _run_tool(name, args))
                    new = not articles
                    articles = articles or _articles(out)
                    msgs.append({"role": "tool", "tool_name": name, "content": out})
                    if new and (note := timing_note(alert, articles)):
                        msgs.append({"role": "user", "content": note})
    if not text:
        text = (msgs[-1].get("content") or "").strip() if msgs[-1].get("role") == "assistant" else ""
    result = {
        "status": "done" if text else "error",
        "alert_id": alert["id"], "sym": alert["sym"],
        **parse_summary(text or ""),
        "articles": articles[:8],
        "model": MODEL, "seconds": round(time.time() - started, 1),
        "tokens": tracker.summary(),
        "created_ms": int(time.time() * 1000),
    }
    if not text:
        result["error"] = "The model didn't return a summary."
    logger.info("Spike news %s %s in %.1fs: %s", alert["sym"], alert["id"], result["seconds"], result.get("catalyst"))
    return result


async def spike_news(alert: dict, refresh: bool = False) -> dict:
    """The news summary for one alert: cached, joined if already running, else started."""
    aid = alert["id"]
    if not refresh and aid in _results:
        _results.move_to_end(aid)
        return _results[aid]
    task = _running.get(aid)
    if task is None:
        task = asyncio.create_task(_summarize(alert))
        _running[aid] = task
    try:
        result = await asyncio.shield(task)   # a closed page doesn't cancel the shared run
    finally:
        if task.done():
            _running.pop(aid, None)
    if result["status"] == "done":
        _results[aid] = result
        while len(_results) > CACHE_SIZE:
            _results.popitem(last=False)
    return result


def cached(alert_id: str) -> dict | None:
    return _results.get(alert_id)
