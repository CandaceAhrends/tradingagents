"""Wiring for the trading graph. The roles themselves (prompts + tools) live in agent_personas/.

Analysis run (no question):
    START -> news analyst  ─┐
          -> earnings analyst ┴-> judge -> END      (the two analysts run in parallel)
Chat turn (question set):
    START -> chat assistant -> END                  (same thread_id = sym, so it remembers)
"""
import inspect
import os
import json
import operator
import time
from typing import Annotated, Callable, Optional, TypedDict

from langgraph.checkpoint.memory import MemorySaver
from langgraph.graph import END, START, StateGraph
from ollama import AsyncClient

from agent_personas import ANALYSTS, CHAT_ASSISTANT, JUDGE, Persona, parse_verdict
from agent_tools.memory import record_reasoning
from market_summary import with_market

from langsmith import get_current_run_tree, traceable
from agent_graph.gemini_chat import gemini_chat, is_gemini
from agent_graph.token_tracker import current_summary, record_tokens

MODEL = "qwen3.8:27b"          # whatever `ollama list` shows
THINK = True                   # set False for much faster runs
# OLLAMA_HOST (e.g. 10.0.0.1:11434) when Ollama listens on a network address instead of localhost
ollama_client = AsyncClient(host=os.getenv("OLLAMA_HOST") or "http://localhost:11434")


class TickerState(TypedDict):
    bar: dict
    # One conversation per persona: the judge must not see the analysts' raw chats,
    # only their conclusions. operator.add appends what each node returns.
    news_messages: Annotated[list[dict], operator.add]
    earnings_messages: Annotated[list[dict], operator.add]
    judge_messages: Annotated[list[dict], operator.add]
    news_thoughts: Optional[str]
    earnings_thoughts: Optional[str]
    judge_thoughts: Optional[str]
    verdict: Optional[str]
    # Follow-up chat. Lives in the same checkpointed thread (thread_id = sym), so it
    # remembers the analysis and every earlier question for that ticker.
    chat_messages: Annotated[list[dict], operator.add]
    # set by the caller for a chat turn; None for an analysis run
    question: Optional[str]
    answer: Optional[str]
    # Which feed `bar` came from (live / sim / unknown), and which one the analysis ran on.
    feed_mode: Optional[str]
    analysis_feed: Optional[str]
    # Unix time the judge finished; lets a page load reuse a recent analysis instead of rerunning it.
    analyzed_at: Optional[float]
    # Tokens the analysis used (token_tracker summary), shown again when it's replayed.
    analysis_tokens: Optional[dict]
    # Trading day the prices belong to (ET, YYYY-MM-DD); a replayed day's news is cut off there.
    session_date: Optional[str]


# ---------------------------------------------------------------- Reusable node factories
# Every persona runs the same "call model -> maybe run tools -> loop" pattern,
# just on its own message channel with its own tools.

def make_prompt(p: Persona):
    async def prompt(state: TickerState) -> dict:
        messages = p.prompt(state)
        if inspect.isawaitable(messages):      # the analysts fetch their data here
            messages = await messages
        # every persona reads the hourly market summary (market_summary.py) in its system message
        return {p.channel: with_market(messages)}
    return prompt


def make_agent(persona: str, channel: str, tools: list[Callable], model: str = MODEL):
    """The persona's model call. A gemini-* model goes to Gemini; anything else to Ollama.
    Either way the reply comes back in Ollama's message shape, so the rest of the graph is the same."""
    async def agent(state: TickerState) -> dict:
        sym = (state.get("bar") or {}).get("sym")
        if is_gemini(model):
            message, usage = await gemini_chat(model, state[channel], tools)
            record_tokens(persona, usage, sym, model)
            return {channel: [message]}
        resp = await ollama_client.chat(
            model=model, messages=state[channel], tools=tools,
            think=THINK, keep_alive="30m",
        )
        record_tokens(persona, resp, sym, model)
        return {channel: [resp.message.model_dump(exclude_none=True)]}
    return agent


def make_tools(channel: str, tools: list[Callable]):
    router = {fn.__name__: fn for fn in tools}

    async def run_tools(state: TickerState) -> dict:
        results = []
        for tc in state[channel][-1]["tool_calls"]:
            name, args = tc["function"]["name"], tc["function"]["arguments"]
            print(f"[{channel}] calling {name} with {args}")
            try:
                out = router[name](**args)
                if inspect.isawaitable(out):
                    out = await out
            except Exception as e:
                out = f"Tool {name} failed: {type(e).__name__}: {e}"
            results.append({"role": "tool", "tool_name": name,
                            "content": out if isinstance(out, str) else json.dumps(out, default=str)})
        return {channel: results}
    return run_tools


def make_route(channel: str, tools_node: str, done_node: str):
    def route(state: TickerState) -> str:
        return tools_node if state[channel][-1].get("tool_calls") else done_node
    return route


def final_text(state: TickerState, p: Persona) -> str:
    return (state[p.channel][-1].get("content") or "").strip()


def make_done(p: Persona):
    def done(state: TickerState) -> dict:
        return {p.output: final_text(state, p)}
    return done


def add_persona(g: StateGraph, p: Persona, done: Callable | None = None):
    """Adds <name>_prompt -> <name>_agent <-> <name>_tools -> <name>_done for one persona."""
    n = p.name
    g.add_node(f"{n}_prompt", make_prompt(p))
    g.add_node(f"{n}_agent", make_agent(n, p.channel, p.tools, p.model or MODEL))
    g.add_node(f"{n}_tools", make_tools(p.channel, p.tools))
    g.add_node(f"{n}_done", done or make_done(p))
    g.add_edge(f"{n}_prompt", f"{n}_agent")
    g.add_conditional_edges(f"{n}_agent", make_route(p.channel, f"{n}_tools", f"{n}_done"),
                            [f"{n}_tools", f"{n}_done"])
    g.add_edge(f"{n}_tools", f"{n}_agent")


# ---------------------------------------------------------------- Custom finish steps
async def judge_done(state: TickerState) -> dict:
    text = final_text(state, JUDGE)
    verdict = parse_verdict(text)
    b = state["bar"]
    print(f"Judge {b['sym']}: {verdict}")
    # Saved by code, not left to the model, so every finished call lands in Postgres.
    await record_reasoning(
        b["sym"], text, verdict, b.get("close"),
        # feed: live or sim, so later lookups can tell real calls from practice runs
        {**{k: b.get(k) for k in ("pct_change", "vwap", "prev_close", "day_volume", "rank")},
         "feed": state.get("feed_mode") or "unknown"},
        MODEL,
    )
    return {"judge_thoughts": text, "verdict": verdict, "analyzed_at": time.time(),
            "analysis_tokens": current_summary()}


def chat_done(state: TickerState) -> dict:
    text = final_text(state, CHAT_ASSISTANT)
    return {"answer": text or "(no answer)", "question": None}


def route_start(state: TickerState) -> list[str]:
    """A run with a question is a chat turn; anything else is a full analysis (analysts in parallel)."""
    if state.get("question"):
        return [f"{CHAT_ASSISTANT.name}_prompt"]
    return [f"{a.name}_prompt" for a in ANALYSTS]


# ---------------------------------------------------------------- Graph
def build_graph():
    g = StateGraph(TickerState)

    for analyst in ANALYSTS:
        add_persona(g, analyst)
    add_persona(g, JUDGE, judge_done)
    add_persona(g, CHAT_ASSISTANT, chat_done)

    g.add_conditional_edges(START, route_start,
                            [f"{a.name}_prompt" for a in ANALYSTS] + [f"{CHAT_ASSISTANT.name}_prompt"])
    # Fan-in: the judge starts once every analyst has finished.
    g.add_edge([f"{a.name}_done" for a in ANALYSTS], f"{JUDGE.name}_prompt")
    g.add_edge(f"{JUDGE.name}_done", END)
    g.add_edge(f"{CHAT_ASSISTANT.name}_done", END)

    return g.compile(checkpointer=MemorySaver())


GRAPH = build_graph()
