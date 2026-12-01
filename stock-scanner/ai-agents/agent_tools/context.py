"""
Postgres-backed reasoning memory with tool calls for the stock agents.
 
    pip install "psycopg[binary,pool]" ollama
 
Tools exposed to the LLM:
    get_prev_reasoning(ticker, limit=3)   -> prior reasoning for one ticker
    save_reasoning(ticker, reasoning, decision, ...) -> store new reasoning
"""
from __future__ import annotations

import atexit
import json
import os
from typing import Any

from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

DSN = os.getenv("REASONING_DSN", "postgresql://localhost/trading")
# timeout: give up after 5s instead of psycopg's default 30s, so a down database doesn't stall the agent.
pool = ConnectionPool(DSN, min_size=1, max_size=5, open=True, timeout=5)
atexit.register(pool.close)  # clean shutdown of pool threads

# --------------------------------------------------------------------------
# Schema: append-only history, one row per reasoning pass.
# Keeping history (not one row per ticker) lets the agent see how its view
# changed, and lets you backtest decisions later.
# --------------------------------------------------------------------------
SCHEMA = """
CREATE TABLE IF NOT EXISTS stock_reasoning (
    id          BIGSERIAL PRIMARY KEY,
    ticker      TEXT        NOT NULL,
    reasoning   TEXT        NOT NULL,
    decision    TEXT        NOT NULL CHECK (decision IN ('BUY','SELL','SHORT','HOLD')),
    price       NUMERIC(12,4),
    indicators  JSONB       NOT NULL DEFAULT '{}'::jsonb,  -- ema50, ema200, rvol, sentiment...
    model       TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_stock_reasoning_ticker_time
    ON stock_reasoning (ticker, created_at DESC);
"""


def init_db() -> None:
    with pool.connection() as conn:
        conn.execute(SCHEMA)


# --------------------------------------------------------------------------
# Tool implementations
# --------------------------------------------------------------------------
MAX_LIMIT = 10
MAX_REASONING_CHARS = 1500   # keep stored entries terse so lookups stay cheap


def get_prev_reasoning(ticker: str, limit: int = 3) -> dict[str, Any]:
    ticker = ticker.strip().upper()
    limit = max(1, min(int(limit), MAX_LIMIT))
    with pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        cur.execute(
            """
            SELECT created_at, decision, price, indicators, reasoning
            FROM stock_reasoning
            WHERE ticker = %s
            ORDER BY created_at DESC
            LIMIT %s
            """,
            (ticker, limit),
        )
        rows = cur.fetchall()

    if not rows:
        return {"ticker": ticker, "found": 0,
                "message": "No prior reasoning for this ticker."}

    return {
        "ticker": ticker,
        "found": len(rows),
        "entries": [  # newest first
            {
                "when": r["created_at"].strftime("%Y-%m-%d %H:%M"),
                "decision": r["decision"],
                "price": float(r["price"]) if r["price"] is not None else None,
                "indicators": r["indicators"],
                "reasoning": r["reasoning"],
            }
            for r in rows
        ],
    }


def save_reasoning(
    ticker: str,
    reasoning: str,
    decision: str,
    price: float | None = None,
    indicators: dict | None = None,
    model: str | None = None,
) -> dict[str, Any]:
    ticker = ticker.strip().upper()
    decision = decision.strip().upper()
    reasoning = reasoning.strip()[:MAX_REASONING_CHARS]
    with pool.connection() as conn:
        row = conn.execute(
            """
            INSERT INTO stock_reasoning
                (ticker, reasoning, decision, price, indicators, model)
            VALUES (%s, %s, %s, %s, %s::jsonb, %s)
            RETURNING id
            """,
            (ticker, reasoning, decision, price,
             json.dumps(indicators or {}), model),
        ).fetchone()
    return {"saved": True, "id": row[0], "ticker": ticker}


# --------------------------------------------------------------------------
# Tool schemas (OpenAI/Ollama format — works with Qwen tool calling)
# --------------------------------------------------------------------------
TOOLS = [
    {
        "type": "function",
        "function": {
            "name": "get_prev_reasoning",
            "description": (
                "Look up your own prior reasoning and decisions for a stock "
                "ticker, newest first. Call this BEFORE analyzing a ticker so "
                "you can compare with your previous view and explain what changed."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "ticker": {"type": "string", "description": "Stock symbol, e.g. NVDA"},
                    "limit": {"type": "integer", "description": "How many past entries (1-10)", "default": 3},
                },
                "required": ["ticker"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "save_reasoning",
            "description": (
                "Save your final reasoning for a ticker after analysis. Keep "
                "reasoning to 2-4 short sentences: trend, sentiment, decision, "
                "and what would change your mind."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "ticker": {"type": "string"},
                    "reasoning": {"type": "string"},
                    "decision": {"type": "string", "enum": ["BUY", "SELL", "SHORT", "HOLD"]},
                    "price": {"type": "number"},
                    "indicators": {
                        "type": "object",
                        "description": "e.g. {ema50, ema200, rvol, pct_gain, sentiment}",
                    },
                },
                "required": ["ticker", "reasoning", "decision"],
            },
        },
    },
]

TOOL_REGISTRY = {
    "get_prev_reasoning": get_prev_reasoning,
    "save_reasoning": save_reasoning,
}


def dispatch_tool_call(name: str, args: dict | str) -> str:
    """Run a tool the model asked for; always return a JSON string."""
    if isinstance(args, str):
        args = json.loads(args or "{}")
    fn = TOOL_REGISTRY.get(name)
    if fn is None:
        return json.dumps({"error": f"unknown tool {name}"})
    try:
        return json.dumps(fn(**args), default=str)
    except Exception as e:  # return errors to the model instead of crashing the loop
        return json.dumps({"error": str(e)})


# --------------------------------------------------------------------------
# Agent loop with a local Qwen via Ollama
# --------------------------------------------------------------------------
SYSTEM_PROMPT = """You are a stock analysis agent.
For each ticker you analyze:
1. Call get_prev_reasoning(ticker) first.
2. Use the fresh indicators and news provided.
3. Say explicitly what changed since your last view (or that it's your first).
4. Call save_reasoning with a concise summary and decision.
"""


def run_agent(ticker: str, fresh_data: dict, model: str = "qwen3.6:27b") -> str:
    import ollama

    messages = [
        {"role": "system", "content": SYSTEM_PROMPT},
        {"role": "user",
            "content": f"Analyze {ticker}. Fresh data:\n{json.dumps(fresh_data)}"},
    ]
    for _ in range(6):  # cap tool-call rounds
        resp = ollama.chat(model=model, messages=messages, tools=TOOLS,
                           options={"num_ctx": 32768})
        msg = resp["message"]
        messages.append(msg)
        calls = msg.get("tool_calls") or []
        if not calls:
            return msg.get("content", "")
        for call in calls:
            fn = call["function"]
            args = fn["arguments"]
            if fn["name"] == "save_reasoning" and isinstance(args, dict):
                args.setdefault("model", model)
            messages.append({
                "role": "tool",
                "name": fn["name"],
                "content": dispatch_tool_call(fn["name"], args),
            })
    return "Stopped: too many tool-call rounds."


if __name__ == "__main__":
    init_db()
    save_reasoning(
        "NVDA",
        "Price 161.97 well below EMA50 216.23 and EMA200 205.28: strong downtrend. "
        "News mixed: AI leadership vs valuation reassessment. Holding; would revisit "
        "on a reclaim of the 200-day EMA.",
        "HOLD", 161.97,
        {"ema50": 216.23, "ema200": 205.28, "sentiment": "mixed"},
    )
    print(json.dumps(get_prev_reasoning("nvda"), indent=2, default=str))
