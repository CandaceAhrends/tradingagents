"""Desk assistant: answers follow-up questions on a finished analysis (same checkpointed thread)."""
from agent_tools.candles import get_candles
from agent_tools.chart import draw_price_chart
from agent_tools.earnings import get_earnings_report
from agent_tools.memory import get_prev_reasoning
from agent_tools.news import get_stock_news
from agent_tools.quote import get_live_quote
from agent_tools.technicals import fetch_technical_data

from market_clock import replay_label
from .base import Persona, describe_bar


def prompt(state: dict) -> list[dict]:
    """Messages for one chat turn: a briefing on the first question, then the question itself."""
    msgs = []
    if not state.get("chat_messages"):
        sim_analysis = state.get("analysis_feed") == "sim"
        msgs.append({"role": "system", "content":
            "You are the trading desk's assistant answering follow-up questions about one stock. "
            "Below is the analysis your team already produced. Answer from it first; call tools "
            "only when the question needs fresher or extra data (get_live_quote for the current "
            "price, get_stock_news for catalysts, fetch_technical_data for EMAs, "
            "get_earnings_report for reported revenue, EPS and guidance from SEC filings, "
            "get_prev_reasoning for the desk's earlier calls on this ticker). "
            "You CAN show charts: when the user asks for a chart, or levels would be clearer drawn, "
            "call draw_price_chart with the key levels (entry, stop, targets, support, resistance) "
            "and any zones; it is displayed to the user beside your reply, so never say you can't "
            "chart and never give plotting instructions. "
            "Be concise: 2-5 sentences, plain text, no markdown tables."
            + ("\n\nThe analysis below was made on SIMULATED prices from the mock feed "
               "(market closed). Say so when it matters to the answer, and never present "
               "it as a real trading signal." if sim_analysis else "")
            + "\n\n"
            f"{describe_bar(state['bar'], state.get('feed_mode'))}\n\n"
            f"News analyst: {state.get('news_thoughts') or '(none)'}\n\n"
            f"Fundamentals analyst: {state.get('earnings_thoughts') or '(none)'}\n\n"
            f"Judge: {state.get('judge_thoughts') or '(none)'}\n"
            f"Verdict: {state.get('verdict') or '(none)'}"})
    # Each turn says which feed is current: it can flip between questions at the open/close.
    feed = state.get("feed_mode")
    day = replay_label() if feed == "sim" else ""
    prefix = (f"[Current data feed: REPLAY of {day}, market closed] " if day
              else "[Current data feed: SIMULATED, market closed] " if feed == "sim"
              else "[Current data feed: live] " if feed == "live" else "")
    msgs.append({"role": "user", "content": prefix + state["question"]})
    return msgs


CHAT_ASSISTANT = Persona(
    name="chat",
    channel="chat_messages",
    tools=[get_live_quote, get_stock_news, fetch_technical_data, get_earnings_report, get_prev_reasoning,
           draw_price_chart, get_candles],
    prompt=prompt,
    output="answer",
    label="Agent",
)
