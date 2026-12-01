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

CHART_SOURCE=live skips the screen and the vision model: frames come from massive-ui's live
chart (video/live_source.py), already written in the Frame Parser's labeled lines, with the
5/9/21/55/200 EMAs computed from the Massive stream. CHART_SOURCE=screen (the default) reads TOS.
Stop with Ctrl+C.
"""

import asyncio
import os
import time

from dotenv import load_dotenv

load_dotenv()

from agents.analyzer import ChartAnalyst  # noqa: E402
from agents.final_reasoner import FinalReasoner  # noqa: E402
from agents.config import (  # noqa: E402
    ANALYST_HOST, NEWS_HOST, NUM_CTX, OLLAMA_HOST, SHOW_THINKING,
    analyst_client, check_model, client,
)
from agents.news_agent import NewsAnalyst  # noqa: E402
from agents.video_agent import FrameParser  # noqa: E402
from news.cache import NewsCache  # noqa: E402
from news.technicals import trend_summary  # noqa: E402
from pipeline import FramePipeline, FrameState  # noqa: E402
from video.live_source import AnalysisPoster, LiveParser, LiveReader  # noqa: E402
from video.reader import Frame, Reader  # noqa: E402

CHART_REGION = {"top": 90, "left": 30, "width": 400, "height": 400}

INTERVAL_SEC = float(os.getenv("INTERVAL_SEC", "5"))
SLOW_INTERVAL_SEC = float(os.getenv("SLOW_INTERVAL_SEC", "10"))
DURATION_SEC = float(os.getenv("DURATION_SEC", "0"))  # 0 = run until Ctrl+C
CHART_SOURCE = os.getenv("CHART_SOURCE", "screen").strip().lower()  # screen | live
LIVE = CHART_SOURCE == "live"
# Live mode: the chart writes one frame a minute (massive-ui LIVE_FRAME_SEC); the watcher checks
# for a new one every LIVE_POLL_SEC and runs the Chart Analyst once per new frame. News and the
# The Chart Analyst reads only the chart each minute. News (fetched every 15 minutes, News Analyst
# only on new articles) and the scanner desk's call go to a separate Final Reasoner, which runs
# when they change and at least every FINAL_EVERY_MIN minutes. LIVE_NEWS=false turns news off.
LIVE_POLL_SEC = float(os.getenv("LIVE_POLL_SEC", "10"))
LIVE_NEWS = os.getenv("LIVE_NEWS", "true").strip().lower() == "true"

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
        if state.get("news_alert"):
            a = state["news_alert"]
            print(f"[News triage] {a['level'].upper()}: {a['headline']} -- {a['reason']}")
        else:
            print("[News triage] nothing worth an alert")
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
    if state.get("final"):
        print(SUB)
        print(f"[Final Reasoner] ({state.get('final_why')})")
        print(state["final"])
    print(DIVIDER, flush=True)


async def process(queue: asyncio.Queue, reader: Reader, pipe: FramePipeline,
                  poster: AnalysisPoster) -> None:
    while True:
        frame: Frame = await queue.get()
        try:
            start = time.time()
            state = await pipe.run(frame)
            if state.get("dropped"):
                slow_down(reader, f"context full, dropped {state['dropped']} oldest frame(s)")
            print_result(pipe, state, time.time() - start)
            trends = trend_summary(pipe.cache.technicals) if pipe.cache.technicals else None
            desk = getattr(state["frame"], "desk", None)
            await poster.post(
                pipe.cache.ticker, state["frame"].index, state.get("analysis", ""), state.get("skipped"),
                trends, None if pipe.final else (state.get("news_summary") if state.get("news_updated") else None),
            )
            if alert := state.get("news_alert"):
                # the News Analyst's triage: shows as a banner on the live chart
                await poster.post(
                    pipe.cache.ticker, state["frame"].index, alert["reason"], None, None, None,
                    kind="news_alert", why=alert["level"], alert=alert,
                )
            if state.get("final"):
                await poster.post(
                    pipe.cache.ticker, state["frame"].index, state["final"], None, trends,
                    pipe.cache.summary or None, kind="final", why=state.get("final_why"), desk=desk,
                )
            if queue.qsize() > 0:
                slow_down(reader, "agents are behind the stream")
        except Exception as exc:  # keep the stream alive on a bad frame
            print(f"[watcher] frame #{frame.index} failed: {exc!r}")
        finally:
            queue.task_done()


async def main() -> None:
    parser = LiveParser(NUM_CTX) if LIVE else FrameParser()
    analyst = ChartAnalyst()
    news_analyst = NewsAnalyst()
    pipe = FramePipeline(parser, analyst, news_analyst, NewsCache(), news=not LIVE or LIVE_NEWS,
                         final=FinalReasoner() if LIVE else None)

    checks = [(analyst.model, analyst_client)] if LIVE else [(parser.model, client), (analyst.model, analyst_client)]
    for model, ollama in checks:
        for warning in await check_model(model, ollama):
            print(f"[watcher] warning: {warning}")

    source = "massive-ui live chart" if LIVE else str(CHART_REGION)
    print(
        f"[watcher] streaming {source} every {LIVE_POLL_SEC if LIVE else INTERVAL_SEC:g}s | "
        f"parser={parser.model}@{OLLAMA_HOST} analyst={analyst.model}@{ANALYST_HOST} "
        f"news={news_analyst.model}@{NEWS_HOST} "
        f"num_ctx={parser.num_ctx:,}"
    )

    reader = LiveReader(interval_sec=LIVE_POLL_SEC) if LIVE else Reader(CHART_REGION, interval_sec=INTERVAL_SEC)
    # Hold only the newest waiting frame; older ones are replaced, so the
    # agents always work on the latest chart.
    queue: asyncio.Queue = asyncio.Queue(maxsize=1)
    stop = asyncio.Event()

    producer = asyncio.create_task(reader.stream(queue, stop))
    poster = AnalysisPoster("live" if LIVE else "screen")
    if poster.enabled:
        print("[watcher] posting each analysis to the Chart Analyst section in massive-ui (POST_ANALYSIS=false to stop)")
    consumer = asyncio.create_task(process(queue, reader, pipe, poster))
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
