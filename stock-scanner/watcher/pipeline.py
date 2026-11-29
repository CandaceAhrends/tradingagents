"""Per-frame LangGraph pipeline.

    parse_frame ─┬─(new ticker)─> fetch_technicals ─┐
                 └──────────────────────────────────┴─> fetch_news ─┬─(new articles)─> summarize_news ─┐
                                                                    └──────────────────────────────────┴─> check_change ─┬─> analyze_chart ─> END
                                                                                                                          └─(nothing new)───> END

- parse_frame:     Frame Parser reads the image; the ticker comes from its SYMBOL line.
- fetch_technicals: once per ticker, 5/9/21 EMA trend on 1-year daily and 4-hour bars.
- fetch_news:      Massive news for the ticker on screen, at most every 15 min (NewsCache).
- summarize_news:  News Analyst runs ONLY when the fetch returned articles not seen before.
- check_change:    Chart Analyst is skipped when the chart's numbers are the same as the
                   last analyzed frame and there's no new news (it still runs at least
                   every MAX_SKIPPED frames).
"""

import os
import re
from typing import TypedDict

from langgraph.graph import END, START, StateGraph

from agents.analyzer import ChartAnalyst
from agents.news_agent import NewsAnalyst
from agents.video_agent import FrameParser, extract_ticker
from news.cache import NewsCache
from video.reader import Frame

SKIP_UNCHANGED = os.getenv("SKIP_UNCHANGED", "true").lower() == "true"
MAX_SKIPPED = int(os.getenv("MAX_SKIPPED", "5"))

NUMBER_RE = re.compile(r"\d+(?:\.\d+)?")


class FrameState(TypedDict, total=False):
    frame: Frame
    transcript: str
    dropped: int
    ticker: str | None
    switched: bool
    new_articles: list[dict]
    news_summary: str
    news_updated: bool
    technicals_updated: bool
    analysis: str
    thinking: str
    skipped: str


def chart_fingerprint(transcript: str) -> str:
    """The numbers and EMA order the analyst cares about, ignoring wording."""
    keep = []
    for line in transcript.splitlines():
        key = line.strip().lstrip("-* ").upper()
        if key.startswith(("PRICE", "EMAS")):
            keep.append(" ".join(NUMBER_RE.findall(line)))
    return "|".join(keep)


class FramePipeline:
    def __init__(self, parser: FrameParser, analyst: ChartAnalyst,
                 news_analyst: NewsAnalyst, cache: NewsCache):
        self.parser = parser
        self.analyst = analyst
        self.news_analyst = news_analyst
        self.cache = cache
        self._last_fingerprint = ""
        self._skipped_in_a_row = 0
        self.graph = self._build()

    # ---- nodes -------------------------------------------------------------
    async def parse_frame(self, state: FrameState) -> FrameState:
        transcript, dropped = await self.parser.parse(state["frame"])
        ticker = extract_ticker(transcript)
        switched = self.cache.observe(ticker)
        if switched and self.analyst.window.entries:
            # New ticker: earlier frames and analysis belong to the old one.
            self.parser.window.entries[:] = self.parser.window.entries[-1:]
            self.analyst.reset()
            self._last_fingerprint = ""
            print(f"[watcher] ticker on screen is now {self.cache.ticker}; cleared old news and history")
        return {"transcript": transcript, "dropped": dropped,
                "ticker": self.cache.ticker, "switched": switched}

    async def fetch_technicals(self, state: FrameState) -> FrameState:
        return {"technicals_updated": await self.cache.load_technicals()}

    async def fetch_news(self, state: FrameState) -> FrameState:
        return {"new_articles": await self.cache.refresh()}

    async def summarize_news(self, state: FrameState) -> FrameState:
        self.cache.summary = await self.news_analyst.summarize(
            self.cache.ticker, state["new_articles"], self.cache.summary)
        return {"news_summary": self.cache.summary, "news_updated": True}

    async def check_change(self, state: FrameState) -> FrameState:
        return {}

    async def analyze_chart(self, state: FrameState) -> FrameState:
        analysis, thinking = await self.analyst.analyze(
            state["frame"].index, state["transcript"],
            news_summary=self.cache.summary, ticker=self.cache.ticker or "",
            technicals=self.cache.technicals)
        self._last_fingerprint = chart_fingerprint(state["transcript"])
        self._skipped_in_a_row = 0
        return {"analysis": analysis, "thinking": thinking}

    # ---- routing -----------------------------------------------------------
    def route_ticker(self, state: FrameState) -> str:
        return "fetch_technicals" if self.cache.technicals_due() else "fetch_news"

    def route_news(self, state: FrameState) -> str:
        return "summarize_news" if state.get("new_articles") else "check_change"

    def route_chart(self, state: FrameState) -> str:
        if (not SKIP_UNCHANGED or state.get("news_updated") or state.get("switched")
                or state.get("technicals_updated")):
            return "analyze_chart"
        fp = chart_fingerprint(state["transcript"])
        if fp and fp == self._last_fingerprint and self._skipped_in_a_row < MAX_SKIPPED:
            self._skipped_in_a_row += 1
            return "skip"
        return "analyze_chart"

    def _build(self):
        g = StateGraph(FrameState)
        g.add_node("parse_frame", self.parse_frame)
        g.add_node("fetch_technicals", self.fetch_technicals)
        g.add_node("fetch_news", self.fetch_news)
        g.add_node("summarize_news", self.summarize_news)
        g.add_node("check_change", self.check_change)
        g.add_node("analyze_chart", self.analyze_chart)

        g.add_edge(START, "parse_frame")
        g.add_conditional_edges("parse_frame", self.route_ticker,
                                ["fetch_technicals", "fetch_news"])
        g.add_edge("fetch_technicals", "fetch_news")
        g.add_conditional_edges("fetch_news", self.route_news,
                                ["summarize_news", "check_change"])
        g.add_edge("summarize_news", "check_change")
        g.add_conditional_edges("check_change", self.route_chart,
                                {"analyze_chart": "analyze_chart", "skip": END})
        g.add_edge("analyze_chart", END)
        return g.compile()

    async def run(self, frame: Frame) -> FrameState:
        state = await self.graph.ainvoke({"frame": frame})
        if "analysis" not in state:
            state["skipped"] = "chart unchanged since the last analysis"
        return state
