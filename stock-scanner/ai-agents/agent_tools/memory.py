"""Async tool wrappers over the Postgres reasoning store in agent_tools/context.py.

context.py uses a blocking psycopg pool, so every call runs in a worker thread to keep the
event loop (websockets, other tickers' analyses) responsive.
"""
import asyncio
import json
import logging

from agent_tools import context

logger = logging.getLogger("AgentTools")


async def get_prev_reasoning(ticker: str, limit: int = 3) -> str:
    """
    Look up the desk's own earlier calls on a ticker, newest first: when, the decision
    (BUY/SELL/HOLD), the price at the time, and the reasoning. Use it to say what changed
    since the last call, or whether this is the first one. Calls whose indicators have
    feed "sim" were made on simulated prices while the market was closed.

    Args:
        ticker: Stock ticker symbol, for example NVDA
        limit: How many past calls to return, 1 to 10

    Returns:
        JSON string with the past calls, or found=0 if there are none
    """
    try:
        result = await asyncio.to_thread(context.get_prev_reasoning, ticker, limit)
    except Exception as e:
        logger.warning("Reasoning lookup for %s failed: %s", ticker, e)
        return json.dumps({"status": "error", "message": f"reasoning memory unavailable: {type(e).__name__}"})
    return json.dumps(result, default=str)


async def record_reasoning(ticker: str, reasoning: str, decision: str,
                           price: float | None, indicators: dict, model: str) -> int | None:
    """Store a finished call. Not an LLM tool: the graph saves every verdict itself so none are missed."""
    try:
        saved = await asyncio.to_thread(context.save_reasoning, ticker, reasoning, decision,
                                        price, indicators, model)
        return saved["id"]
    except Exception as e:
        logger.warning("Saving reasoning for %s failed: %s", ticker, e)
        return None


async def init_reasoning_db() -> bool:
    """Create the table if needed. Returns False (and logs) if Postgres is unreachable."""
    try:
        await asyncio.to_thread(context.init_db)
        return True
    except Exception as e:
        logger.warning("Reasoning memory disabled, could not reach Postgres (%s): %s", context.DSN.split("@")[-1], e)
        return False
