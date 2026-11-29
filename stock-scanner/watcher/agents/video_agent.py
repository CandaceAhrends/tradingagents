"""Agent 1: Frame Parser.

Reads each video frame and extracts the text and values shown on the chart.
It keeps a rolling context of earlier frames so it can tell what changed.
"""

import re

from context_window import ContextWindow, Entry, image_tokens, text_tokens
from video.reader import Frame

from agents.config import (
    EMA_LEGEND,
    NUM_CTX,
    PARSER_MODEL,
    PARSER_THINK,
    REPLY_RESERVE,
    client,
)

SYSTEM_PROMPT = f"""You are the Frame Parser, an objective visual chart transcriber.
You receive chronological screenshots of a live stock chart, one at a time.
For the newest frame, extract exactly what is visible, as short labeled lines.
The FIRST line must be exactly "SYMBOL: <ticker>" (e.g. "SYMBOL: SMCI"), or
"SYMBOL: unknown" if no ticker is readable.
- TICKER / TIMEFRAME: symbol, interval, and any title text
- PRICE: last price, open/high/low/close if shown, price axis range
- TEXT: every other readable label, legend value, timestamp, or number
- CANDLES: color and direction of the last few candles, wicks, gaps
- EMAS: list the lines from TOP of the chart to BOTTOM at the right edge,
  with price included in that order (e.g. "200 > 55 > 21 > price > 9 > 5").
  Read each line's value from the colored price tag on the right axis when
  one matches its color. Order by vertical position only, never by period.
- VOLUME: latest volume bar and whether it is above or below recent bars.
  The Volume number in the header is the current, still-forming bar.
- CHANGE: what is different from the previous frame (or "first frame")
{EMA_LEGEND}
Report only what you can see. Write "unreadable" rather than guessing.
Do not analyze or give trading advice; another agent does the analysis."""


SYMBOL_RE = re.compile(r"^\W*SYMBOL[\s*:_]*\$?([A-Z][A-Z0-9.\-]{0,9})\b", re.M)


def extract_ticker(transcript: str) -> str | None:
    """The ticker from the parser's SYMBOL line, or None if unknown."""
    m = SYMBOL_RE.search(transcript)
    if not m or m.group(1) in {"UNKNOWN", "NONE", "NA"}:
        return None
    return m.group(1)


class FrameParser:
    name = "Frame Parser"

    def __init__(self, model: str = PARSER_MODEL, num_ctx: int = NUM_CTX):
        self.model = model
        self.num_ctx = num_ctx
        self.system = {"role": "system", "content": SYSTEM_PROMPT}
        self.window = ContextWindow(
            max_tokens=num_ctx,
            reserved_tokens=text_tokens(SYSTEM_PROMPT) + REPLY_RESERVE,
        )

    def reset(self) -> None:
        """Forget earlier frames (e.g. when the ticker on screen changes)."""
        self.window.entries.clear()

    async def parse(self, frame: Frame) -> tuple[str, int]:
        """Return (extracted text, number of old frames dropped)."""
        user_msg = {
            "role": "user",
            "content": f"Frame #{frame.index}. Extract the chart text.",
            "images": [frame.b64],
        }
        frame_cost = image_tokens(frame.width, frame.height) + text_tokens(
            user_msg["content"]
        )
        # Make sure the new frame fits before sending it.
        dropped = self.window.make_room(frame_cost)

        resp = await client.chat(
            model=self.model,
            messages=[self.system, *self.window.messages(), user_msg],
            think=PARSER_THINK,
            options={"num_ctx": self.num_ctx},
            keep_alive="30m",
        )
        text = (resp.message.content or "").strip()

        dropped += self.window.add(
            Entry(
                messages=[user_msg, {"role": "assistant", "content": text}],
                tokens=frame_cost + text_tokens(text),
                label=f"frame {frame.index}",
            )
        )
        return text, len(dropped)


# Kept for the original batch flow in older scripts.
async def summarize(frames: str | list[str]):
    images = [frames] if isinstance(frames, str) else frames
    return await client.chat(
        model=PARSER_MODEL,
        messages=[
            {"role": "system", "content": SYSTEM_PROMPT},
            {
                "role": "user",
                "content": "Describe these chronological frames.",
                "images": images,
            },
        ],
        options={"num_ctx": NUM_CTX},
        keep_alive="30m",
    )
