# agent_graph/run_graph.py
import json
import os
import re
import time
from typing import AsyncIterator
from agent_graph.token_tracker import track_tokens
from agent_graph.build_graph import GRAPH
from agent_personas import ANALYSTS
from agent_tools.chart import pop_chart
from prefetch import PREFETCH


def find_bar(raw: str | bytes | None, sym: str) -> dict | None:
    if not raw:
        return None
    bars = json.loads(raw)
    return next((b for b in bars if b["sym"] == sym), None)


TOOL_LABELS = {
    "get_live_quote": "Checking the live price...",
    "get_stock_news": "Checking news...",
    "fetch_technical_data": "Checking EMA...",
    "get_prev_reasoning": "Reviewing past calls...",
    "get_earnings_report": "Reading SEC earnings filings...",
    "draw_price_chart": "Drawing the chart...",
    "get_candles": "Reading the candles...",
}


# Prompt steps that hand the model prefetched data, and the line to show when done
# (it says how many articles / which period, and whether it was prefetched or fetched on click).
PREFETCH_LABELS = {
    "news_prompt": PREFETCH.news_label,
    "earnings_prompt": PREFETCH.earnings_label,
}


def charts_from(tool_messages: list[dict]) -> list[dict]:
    """Chart specs parked by draw_price_chart in this batch of tool results."""
    charts = []
    for m in tool_messages:
        if m.get("tool_name") != "draw_price_chart":
            continue
        try:
            chart_id = json.loads(m.get("content") or "{}").get("chart_id")
        except ValueError:
            continue
        if chart_id and (spec := pop_chart(chart_id)):
            charts.append(spec)
    return charts


# node name -> (message channel, label for its finished conclusion)
ANALYST_AGENTS = {f"{a.name}_agent": a.channel for a in ANALYSTS}
ANALYST_DONE = {f"{a.name}_done": (a.output, a.label) for a in ANALYSTS}


def tool_labels(message: dict) -> list[str]:
    """One progress line per tool the model just asked for."""
    return [TOOL_LABELS.get(tc["function"]["name"], f"Calling {tc['function']['name']}...")
            for tc in message.get("tool_calls") or []]


SUMMARY_CHARS = 420
REASONING_CHARS = 8000
_SENTENCE = re.compile(r"(?<=[.!?])\s+(?=[A-Z0-9\"'(*])")
# Sentences that only narrate the model's own process ("Let me write the answer.").
_FILLER = re.compile(
    r"^(ok(ay)?|alright|so,? (now|let me)|now,? (i'?ll|let me)|let me (write|draft|put|format|structure|"
    r"make sure|check (the|that) (format|length|rules))|i('ll| will| need to| should) (write|draft|format|"
    r"structure|output|now write)|wait\b|hmm\b|first,? let me|let'?s (write|draft))", re.I)


def thought_summary(message: dict) -> dict:
    """The model's own reasoning for one call: a short summary for the step line, plus the full
    text for an expander. The summary is the reasoning's closing sentences, where the model
    settles what it found and what it will do next, minus the 'let me write it' narration."""
    text = (message.get("thinking") or "").strip()
    if not text:
        return {}
    if len(text) <= SUMMARY_CHARS:
        return {"thoughts": " ".join(text.split()), "reasoning": text}
    sentences = [x.strip() for para in re.split(r"\n\s*\n", text)
                 for x in _SENTENCE.split(" ".join(para.split())) if x.strip()]
    picked: list[str] = []
    for sentence in reversed(sentences):
        if _FILLER.match(sentence) or len(sentence) < 25:
            continue
        if picked and sum(len(x) + 1 for x in picked) + len(sentence) > SUMMARY_CHARS:
            break
        picked.insert(0, sentence)
        if len(picked) == 3:
            break
    summary = " ".join(picked) or sentences[-1]
    if len(summary) > SUMMARY_CHARS:
        summary = summary[:SUMMARY_CHARS].rsplit(" ", 1)[0] + "…"
    reasoning = text if len(text) <= REASONING_CHARS else "…" + text[-REASONING_CHARS:]
    return {"thoughts": summary, "reasoning": reasoning}


def tool_steps(event: str, sym: str, message: dict) -> list[dict]:
    """Progress events for the tools a model call asked for. The call's reasoning rides on the
    first one, since one call can ask for several tools."""
    events = [{"event": event, "sym": sym, "message": label} for label in tool_labels(message)]
    if events:
        events[0].update(thought_summary(message))
    return events


def thread_config(sym: str) -> dict:
    # One checkpointed thread per ticker: the analysis and its follow-up chat share it.
    return {"recursion_limit": 20, "configurable": {"thread_id": sym}}


# A page load (not a Refresh) reuses an analysis younger than this instead of rerunning the LLMs.
REUSE_MAX_AGE_S = int(os.getenv("ANALYSIS_REUSE_MINUTES", "15")) * 60
FEED_TAG = re.compile(r"^\[Current data feed: [^\]]*\]\s*")


async def replay_recent(sym: str, feed: str) -> list[dict] | None:
    """Events that replay the ticker's last analysis (and its chat) if it is recent enough to reuse:
    finished, younger than REUSE_MAX_AGE_S, and made on the same feed (a sim call is never
    served once the live market is open, or the other way round). None means run a fresh one."""
    if REUSE_MAX_AGE_S <= 0:
        return None
    values = (await GRAPH.aget_state(thread_config(sym))).values
    analyzed_at = values.get("analyzed_at")
    if not values.get("verdict") or not analyzed_at:
        return None
    if time.time() - analyzed_at > REUSE_MAX_AGE_S or values.get("analysis_feed") != feed:
        return None

    at_ms = int(analyzed_at * 1000)
    events = [{"event": "AGENT_START", "sym": sym, "feed": values.get("analysis_feed"),
               "cached": True, "analyzed_at": at_ms}]
    for a in ANALYSTS:
        if values.get(a.output):
            events.append({"event": "AGENT_STEP", "sym": sym, "message": f"{a.label}: {values[a.output]}",
                           "cached": True, "at": at_ms})
    events.append({"event": "AGENT_DONE", "sym": sym, "thoughts": values.get("judge_thoughts"),
                   "verdict": values["verdict"], "cached": True, "analyzed_at": at_ms,
                   "tokens": values.get("analysis_tokens")})

    # Earlier follow-up questions on this thread, so the log matches what the agent remembers.
    history = []
    for m in values.get("chat_messages") or []:
        if m.get("role") == "user":
            history.append(
                {"role": "ask", "text": FEED_TAG.sub("", m.get("content") or "")})
        elif m.get("role") == "assistant" and not m.get("tool_calls") and m.get("content"):
            history.append({"role": "reply", "text": m["content"].strip()})
    if history:
        events.append({"event": "CHAT_HISTORY", "sym": sym, "items": history})
    return events


async def run_graph(raw: str | bytes | None, sym: str, feed: str = "unknown",
                    fresh: bool = True, session_date: str | None = None) -> AsyncIterator[dict]:
    """Run news + earnings analysts -> judge for one ticker, yielding progress events.

    fresh=False (a page load or first click) replays a recent analysis if there is one; see
    replay_recent. Otherwise the ticker's thread starts over: a new analysis replaces the old
    one and its chat, instead of piling a second set of prompts onto the message channels.
    """
    if not fresh and (events := await replay_recent(sym, feed)):
        for event in events:
            yield event
        return

    bar = find_bar(raw, sym)
    if bar is None:
        yield {"event": "AGENT_ERROR", "sym": sym, "message": f"{sym} not in current snapshot"}
        return

    config = thread_config(sym)
    await GRAPH.checkpointer.adelete_thread(sym)

    state = {"bar": bar, "news_messages": [], "earnings_messages": [], "judge_messages": [],
             "chat_messages": [], "news_thoughts": None, "earnings_thoughts": None,
             "judge_thoughts": None, "verdict": None,
             "question": None, "answer": None,
             # live / sim / unknown: the prompts warn the agents when prices are simulated
             "feed_mode": feed, "analysis_feed": feed, "analyzed_at": None, "analysis_tokens": None,
             "session_date": session_date}
    yield {"event": "AGENT_START", "sym": sym, "feed": feed}

    try:
        with track_tokens("analysis", sym) as tracker:
            async for step in GRAPH.astream(state, config=config, stream_mode="updates"):
                for node, update in step.items():
                    if node in PREFETCH_LABELS:
                        # The model hasn't read it yet: its thoughts follow as AGENT_STEP_THOUGHTS.
                        yield {"event": "AGENT_STEP", "sym": sym, "message": PREFETCH_LABELS[node](sym),
                               "id": node, "pending": True}
                    elif node in ANALYST_AGENTS or node == "judge_agent":
                        channel = ANALYST_AGENTS.get(node, "judge_messages")
                        message = update[channel][-1]
                        prefetch = node.removesuffix("_agent") + "_prompt"
                        if not message.get("tool_calls") and prefetch in PREFETCH_LABELS:
                            # Its answer: the reasoning is about the data the prompt step read.
                            yield {"event": "AGENT_STEP_THOUGHTS", "sym": sym, "id": prefetch,
                                   **thought_summary(message)}
                        for event in tool_steps("AGENT_STEP", sym, message):
                            yield event
                    elif node in ANALYST_DONE:
                        key, label = ANALYST_DONE[node]
                        yield {"event": "AGENT_STEP", "sym": sym, "message": f"{label}: {update[key]}"}
                    elif node == "judge_done":
                        tokens = tracker.summary()
                        print(
                            f"Tokens {sym}: {tokens['totals']} | by_node={tokens['by_node']}")
                        yield {"event": "AGENT_DONE", "sym": sym,
                               "thoughts": update["judge_thoughts"], "verdict": update["verdict"],
                               "analyzed_at": int(update["analyzed_at"] * 1000),
                               "tokens": tokens}
    except Exception as e:
        yield {"event": "AGENT_ERROR", "sym": sym, "message": f"{type(e).__name__}: {e}"}


async def run_chat(raw: str | bytes | None, sym: str, question: str,
                   feed: str = "unknown") -> AsyncIterator[dict]:
    """Answer one follow-up question on the ticker's thread, yielding CHAT_* events."""
    config = thread_config(sym)
    snapshot = await GRAPH.aget_state(config)
    if not snapshot.values.get("verdict"):
        yield {"event": "CHAT_ERROR", "sym": sym,
               "message": f"No finished analysis for {sym} yet. Run it first, then ask."}
        return
    # Build the partial input with the question, plus the fresh bar from Redis if available
    inputs: dict = {"question": question}
    bar = find_bar(raw, sym)
    if bar is not None:
        inputs["bar"] = bar
        inputs["feed_mode"] = feed   # the feed this fresh bar came from
    yield {"event": "CHAT_START", "sym": sym}
    try:
        # Only the question goes in; the checkpointer supplies the rest of the thread.
        with track_tokens("chat", sym) as tracker:
            async for step in GRAPH.astream(inputs, config=config, stream_mode="updates"):
                for node, update in step.items():
                    if node == "chat_agent":
                        for event in tool_steps("CHAT_STEP", sym, update["chat_messages"][-1]):
                            yield event
                    elif node == "chat_tools":
                        for chart in charts_from(update["chat_messages"]):
                            yield {"event": "CHAT_CHART", "sym": sym, "chart": chart}
                    elif node == "chat_done":
                        yield {"event": "CHAT_REPLY", "sym": sym, "text": update["answer"],
                               "tokens": tracker.summary()}
    except Exception as e:
        yield {"event": "CHAT_ERROR", "sym": sym, "message": f"{type(e).__name__}: {e}"}
