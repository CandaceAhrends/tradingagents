"""Agent roles for the trading graph. Each module defines one Persona: its prompt and its tools.

    news_analyst      momentum / catalyst read from today's news
    earnings_analyst  fundamentals from SEC filings (revenue, EPS, margins, guidance)
    judge             weighs both against EMAs and past calls, makes the BUY/SELL/HOLD call
    chat_assistant    answers follow-up questions on the finished analysis
    spike_news        Alerts page only: reads a spiking stock's news and says what's behind it
"""
import os

from .base import Persona, SIM_NOTE, describe_bar, sim_note
from .chat_assistant import CHAT_ASSISTANT
from .earnings_analyst import EARNINGS_ANALYST
from .judge import JUDGE, parse_verdict
from .news_analyst import NEWS_ANALYST
from .spike_news import SPIKE_NEWS

# News now comes from the live chart's desk (the watcher fetches it every 15 minutes and hands
# it to the final reasoning step), so the scanner flow is fundamentals -> judge. SCANNER_NEWS=true
# puts the news analyst back next to the fundamentals analyst.
SCANNER_NEWS = os.getenv("SCANNER_NEWS", "false").strip().lower() == "true"
ANALYSTS = [NEWS_ANALYST, EARNINGS_ANALYST] if SCANNER_NEWS else [EARNINGS_ANALYST]

__all__ = [
    "Persona", "SIM_NOTE", "describe_bar", "sim_note", "parse_verdict",
    "NEWS_ANALYST", "EARNINGS_ANALYST", "JUDGE", "CHAT_ASSISTANT", "ANALYSTS", "SPIKE_NEWS", "SCANNER_NEWS",
]
