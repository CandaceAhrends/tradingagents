"""Chart video watcher.

Streams the chart region of the screen, then runs each changed frame through
a LangGraph pipeline (see pipeline.py):
  1. Frame Parser (vision) extracts the text, values and ticker on the chart.
  2. News for that ticker is fetched from Massive every 15 minutes; the
     News Analyst runs only when there are articles it hasn't seen.
  3. Once per ticker, the 5/9/21 EMA trend on 1-year daily and 4-hour bars.
  4. Chart Analyst (final) combines the parser's text, those technicals and
     the news summary. It's skipped when nothing has changed.
Each frame's result prints to the console, separated by a divider line.
Stop with Ctrl+C.
"""

import asyncio
import os
import time

from dotenv import load_dotenv

load_dotenv()

from agents.analyzer import ChartAnalyst  # noqa: E402
from agents.config import (  # noqa: E402
    ANALYST_HOST, NEWS_HOST, OLLAMA_HOST, SHOW_THINKING,
    analyst_client, check_model, client,
)
from agents.news_agent import NewsAnalyst  # noqa: E402
from agents.video_agent import FrameParser  # noqa: E402
from news.cache import NewsCache  # noqa: E402
from news.technicals import trend_summary  # noqa: E402
from pipeline import FramePipeline, FrameState  # noqa: E402
from video.reader import Frame, Reader  # noqa: E402

CHART_REGION = {"top": 90, "left": 30, "width": 400, "height": 400}

INTERVAL_SEC = float(os.getenv("INTERVAL_SEC", "5"))
SLOW_INTERVAL_SEC = float(os.getenv("SLOW_INTERVAL_SEC", "10"))
DURATION_SEC = float(os.getenv("DURATION_SEC", "0"))  # 0 = run until Ctrl+C

DIVIDER = "=" * 80
SUB = "-" * 80


def slow_down(reader: Reader, why: str) -> None:
    if reader.interval_sec < SLOW_INTERVAL_SEC:
        reader.set_interval(SLOW_INTERVAL_SEC)
        print(f"[watcher] {why}; now sampling every {SLOW_INTERVAL_SEC:g}s")


def print_result(pipe: FramePipeline, state: FrameState, elapsed: float) -> None:
    frame: Frame = state["frame"]
    parser, analyst, cache = pipe.parser, pipe.analyst, pipe.cache
    stamp = time.strftime("%H:%M:%S", time.localtime(frame.timestamp))
    next_news = (
        time.strftime("%H:%M", time.localtime(cache.next_fetch_at))
        if cache.next_fetch_at else "-"
    )
    print(DIVIDER)
    print(
        f"FRAME #{frame.index}  {stamp}  ({elapsed:.1f}s)  ticker {cache.ticker or '?'}  "
        f"context: parser {parser.window.used:,}/{parser.window.budget:,} tok "
        f"[{len(parser.window.entries)} frames, {parser.window.evicted} dropped]  "
        f"analyst {analyst.window.used:,} tok  "
        f"news {len(cache.articles)} cached, next fetch {next_news}"
    )
    print(SUB)
    print(f"[{parser.name}]")
    print(state["transcript"])
    if state.get("news_updated"):
        print(SUB)
        print(f"[{pipe.news_analyst.name}] {len(state['new_articles'])} new article(s) for {cache.ticker}")
        print(state["news_summary"])
    if state.get("technicals_updated"):
        print(SUB)
        print(f"[Technicals] {cache.ticker} {trend_summary(cache.technicals)}")
    print(SUB)
    if state.get("skipped"):
        print(f"[{analyst.name}] skipped: {state['skipped']}")
    else:
        if SHOW_THINKING and state.get("thinking"):
            print(f"[{analyst.name} thinking]")
            print(state["thinking"])
            print(SUB)
        print(f"[{analyst.name}]")
        print(state["analysis"])
    print(DIVIDER, flush=True)


async def process(queue: asyncio.Queue, reader: Reader, pipe: FramePipeline) -> None:
    while True:
        frame: Frame = await queue.get()
        try:
            start = time.time()
            state = await pipe.run(frame)
            if state.get("dropped"):
                slow_down(reader, f"context full, dropped {state['dropped']} oldest frame(s)")
            print_result(pipe, state, time.time() - start)
            if queue.qsize() > 0:
                slow_down(reader, "agents are behind the stream")
        except Exception as exc:  # keep the stream alive on a bad frame
            print(f"[watcher] frame #{frame.index} failed: {exc!r}")
        finally:
            queue.task_done()


async def main() -> None:
    parser = FrameParser()
    analyst = ChartAnalyst()
    news_analyst = NewsAnalyst()
    pipe = FramePipeline(parser, analyst, news_analyst, NewsCache())

    for model, ollama in ((parser.model, client), (analyst.model, analyst_client)):
        for warning in await check_model(model, ollama):
            print(f"[watcher] warning: {warning}")

    print(
        f"[watcher] streaming {CHART_REGION} every {INTERVAL_SEC:g}s | "
        f"parser={parser.model}@{OLLAMA_HOST} analyst={analyst.model}@{ANALYST_HOST} "
        f"news={news_analyst.model}@{NEWS_HOST} "
        f"num_ctx={parser.num_ctx:,}"
    )

    reader = Reader(CHART_REGION, interval_sec=INTERVAL_SEC)
    # Hold only the newest waiting frame; older ones are replaced, so the
    # agents always work on the latest chart.
    queue: asyncio.Queue = asyncio.Queue(maxsize=1)
    stop = asyncio.Event()

    producer = asyncio.create_task(reader.stream(queue, stop))
    consumer = asyncio.create_task(process(queue, reader, pipe))
    try:
        if DURATION_SEC > 0:
            await asyncio.sleep(DURATION_SEC)
        else:
            await asyncio.Event().wait()
    finally:
        stop.set()
        await producer
        consumer.cancel()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n[watcher] stopped")
