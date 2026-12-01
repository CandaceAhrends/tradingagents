"""Live chart frames from massive-ui, in place of screenshots of the TOS chart.

With CHART_SOURCE=live the watcher doesn't capture the screen or run the vision model. It asks
massive-ui's live chart (GET /api/live-chart/frame) for its newest frame. The UI server builds
that frame from the Massive stream, with the 5/9/21/55/200 EMAs seeded from Massive's recent
bars, and writes it in the same labeled lines the Frame Parser writes for a screenshot
(SYMBOL, TICKER / TIMEFRAME, PRICE, TEXT, CANDLES, EMAS, VOLUME, CHANGE). So the rest of the
pipeline (news, technicals, Chart Analyst) runs unchanged, minus one vision call per frame.

Settings (.env):
  LIVE_CHART_URL  default http://localhost:3001/api/live-chart/frame
  LIVE_SYMBOL     a ticker to follow; empty = whatever ticker is open in the massive-ui page
  LIVE_TF         1m, 5m, 15m, 30m or 1h (only with LIVE_SYMBOL; default 1m)
  POST_ANALYSIS   true (default) sends each Chart Analyst reply to the Chart Analyst section
                  above the live chart in massive-ui; false keeps it in the console only.
                  Works with CHART_SOURCE=screen too.
  ANALYSIS_URL    default: LIVE_CHART_URL with /frame changed to /analysis
"""

import asyncio
import os
import time
from dataclasses import dataclass

import httpx

from context_window import ContextWindow

LIVE_CHART_URL = os.getenv("LIVE_CHART_URL", "http://localhost:3001/api/live-chart/frame")
LIVE_SYMBOL = os.getenv("LIVE_SYMBOL", "").strip().upper()
LIVE_TF = os.getenv("LIVE_TF", "1m")
POST_ANALYSIS = os.getenv("POST_ANALYSIS", "true").strip().lower() == "true"
ANALYSIS_URL = os.getenv("ANALYSIS_URL") or LIVE_CHART_URL.rsplit("/frame", 1)[0] + "/analysis"


@dataclass
class LiveFrame:
    """Same fields the pipeline reads from a screenshot Frame, plus the ready-made transcript."""
    index: int
    timestamp: float
    transcript: str
    sym: str
    seq: int
    desk: dict | None = None  # the scanner agents' latest call for the ticker, for the final step
    b64: str = ""
    width: int = 0
    height: int = 0


class LiveParser:
    """Stands in for the Frame Parser: the transcript is already in the frame, so no model call."""
    name = "Live Chart"

    def __init__(self, num_ctx: int = 0):
        self.model = "massive-ui live chart"
        self.num_ctx = num_ctx
        self.window = ContextWindow(max_tokens=max(num_ctx, 1))

    def reset(self) -> None:
        self.window.entries.clear()

    async def parse(self, frame: LiveFrame) -> tuple[str, int]:
        return frame.transcript, 0


class LiveReader:
    """Polls the live chart and queues each new frame, like Reader.stream does with screenshots."""

    def __init__(self, interval_sec: float = 5):
        self.interval_sec = interval_sec
        self._count = 0
        self._last_key: tuple[str, int] | None = None
        self._last_note = ""

    def set_interval(self, interval_sec: float) -> None:
        self.interval_sec = interval_sec

    def _note(self, msg: str) -> None:
        if msg != self._last_note:
            print(f"[live] {msg}", flush=True)
            self._last_note = msg

    async def _poll(self, client: httpx.AsyncClient) -> LiveFrame | None:
        params = {"sym": LIVE_SYMBOL, "tf": LIVE_TF} if LIVE_SYMBOL else {}
        try:
            resp = await client.get(LIVE_CHART_URL, params=params)
            resp.raise_for_status()
            body = resp.json()
        except httpx.HTTPError as e:
            self._note(f"can't reach the live chart at {LIVE_CHART_URL} ({type(e).__name__}); is massive-ui running?")
            return None
        frame = body.get("frame")
        if not frame:
            status = body.get("status") or {}
            self._note(f"{body.get('sym') or 'no ticker'}: {status.get('detail', 'no frame yet')}")
            return None
        key = (frame["sym"] + "|" + frame["tf"], frame["seq"])
        if key == self._last_key:
            return None
        self._last_key = key
        self._last_note = ""
        self._count += 1
        return LiveFrame(index=self._count, timestamp=time.time(), transcript=frame["transcript"],
                         sym=frame["sym"], seq=frame["seq"], desk=body.get("desk"))

    async def stream(self, queue: asyncio.Queue, stop: asyncio.Event) -> None:
        async with httpx.AsyncClient(timeout=5.0) as client:
            while not stop.is_set():
                frame = await self._poll(client)
                if frame:
                    if queue.full():
                        queue.get_nowait()
                        queue.task_done()
                    queue.put_nowait(frame)
                try:
                    await asyncio.wait_for(stop.wait(), timeout=self.interval_sec)
                except asyncio.TimeoutError:
                    pass


class AnalysisPoster:
    """Sends each Chart Analyst reply to massive-ui (POST /api/live-chart/analysis)."""

    def __init__(self, source: str):
        self.source = source
        self.enabled = POST_ANALYSIS
        self._client = httpx.AsyncClient(timeout=5.0)
        self._warned = False

    async def post(self, sym: str | None, frame_index: int, analysis: str, skipped: str | None,
                   technicals: dict | None, news_summary: str | None, kind: str = "chart",
                   why: str | None = None, desk: dict | None = None, alert: dict | None = None) -> None:
        if not self.enabled or not sym:
            return
        body = {
            "sym": sym,
            "frame": frame_index,
            "source": self.source,
            "analysis": analysis,
            "skipped": skipped,
            "technicals": technicals,
            "news_summary": news_summary,
            "kind": kind,
            "why": why,
            "desk_verdict": (desk or {}).get("verdict"),
            "alert": alert,  # kind "news_alert": {level, headline, reason, url, publisher, published_utc}
        }
        try:
            resp = await self._client.post(ANALYSIS_URL, json=body)
            resp.raise_for_status()
            self._warned = False
        except httpx.HTTPError as e:
            if not self._warned:
                print(f"[live] couldn't post the analysis to {ANALYSIS_URL} ({type(e).__name__}); "
                      "it's still printed here", flush=True)
                self._warned = True
