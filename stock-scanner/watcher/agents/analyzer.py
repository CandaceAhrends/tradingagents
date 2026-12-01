"""Agent 2: Chart Analyst (the final analyst).

Never sees the images. For each frame it combines:
  - the Frame Parser's text for the live chart,
  - the higher-timeframe EMA trend (1-year daily, 4-hour),
  - the News Analyst's latest summary,
and keeps a rolling history of earlier frames' text.
"""

import json


from context_window import ContextWindow, Entry, text_tokens

from news.market import MARKET
from agents.config import (
    ANALYST_MODEL,
    ANALYST_THINK,
    EMA_LEGEND,
    NUM_CTX,
    REPLY_RESERVE,
    analyst_client as client,
)

NEWS_RESERVE = 1024  # room for the news summary in the system prompt

SYSTEM_PROMPT = f"""You are the Chart Analyst, a technical analyst for intraday stock charts.
You are the final analyst. For each frame you get:
1. the Frame Parser's text transcript of the live chart (you do not see the chart),
2. HIGHER TIMEFRAME technicals: 5/9/21 EMA trend on 1-year daily bars
   (year_ema) and 4-hour bars (four_hour_ema): uptrend, downtrend or neither,
3. the News Analyst's latest summary for the ticker.
Items 2 and 3 appear below the rules when available.
{EMA_LEGEND}
For each new frame, reply in this shape, briefly:
TREND: direction and strength
EMA STACK: order of 5/9/21/55/200, any crossovers or price reclaiming/losing an EMA
LEVELS: nearby support and resistance
VOLUME: confirming or diverging from price
CHANGE: what changed since the previous frame and why it matters
WATCH: the next level or event that would confirm or invalidate the read
HIGHER TF: whether the year and 4-hour trends agree with the live chart
NEWS: only if a news summary is given, whether it supports or conflicts with the chart
Rules:
- Take the EMA order exactly as the transcript lists it, top to bottom.
  A bearish stack has the 200/55/21 above price; do not call it bullish.
- The header Volume is the current bar while it forms and resets each bar,
  so do not compute percentage volume changes between frames from it.
- Give price moves in cents or dollars, not basis points.
- One frame is not a confirmed reversal. Say "possible" until the next
  frames agree, and don't flip the trend call on a single small move.
- Plain text only, no markdown bold.
Describe the setup objectively. Do not give buy/sell instructions."""


class ChartAnalyst:
    name = "Chart Analyst"

    def __init__(self, model: str = ANALYST_MODEL, num_ctx: int = NUM_CTX):
        self.model = model
        self.num_ctx = num_ctx
        self.system = {"role": "system", "content": SYSTEM_PROMPT}
        self.window = ContextWindow(
            max_tokens=num_ctx,
            reserved_tokens=text_tokens(SYSTEM_PROMPT) + NEWS_RESERVE + REPLY_RESERVE,
        )

    def reset(self) -> None:
        """Forget earlier frames (e.g. when the ticker on screen changes)."""
        self.window.entries.clear()

    async def analyze(
        self, frame_index: int, transcript: str, news_summary: str = "",
        ticker: str = "", technicals: dict | None = None,
    ) -> tuple[str, str]:
        """Return (analysis, thinking)."""
        extra = []
        if technicals:
            extra.append(f"Higher timeframe technicals for {ticker}:\n{json.dumps(technicals)}")
        if news_summary:
            extra.append(f"Latest news summary for {ticker}:\n{news_summary}")
        if MARKET.note():
            extra.append(MARKET.note())
        system = self.system
        if extra:
            system = {"role": "system", "content": SYSTEM_PROMPT + "\n\n" + "\n\n".join(extra)}
        user_msg = {
            "role": "user",
            "content": f"Frame #{frame_index} transcript:\n{transcript}",
        }
        self.window.make_room(text_tokens(user_msg["content"]))

        resp = await client.chat(
            model=self.model,
            messages=[system, *self.window.messages(), user_msg],
            think=ANALYST_THINK,
            options={"num_ctx": self.num_ctx},
            keep_alive="30m",
        )
        analysis = (resp.message.content or "").strip()
        thinking = (resp.message.thinking or "").strip()

        self.window.add(
            Entry(
                messages=[user_msg, {"role": "assistant", "content": analysis}],
                tokens=text_tokens(user_msg["content"]) + text_tokens(analysis),
                label=f"frame {frame_index}",
            )
        )
        return analysis, thinking
