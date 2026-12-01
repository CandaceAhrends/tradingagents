# ai-agents

The agent service behind massive-ui's agent panel. Clicking a ticker in the scanner, or a spike
alert, runs that one ticker's flow:

```
fundamentals -> judge (EMA trend + the desk's earlier calls) -> BUY / SELL / HOLD -> agents.result
```

News is no longer fetched here. The live chart's desk (the watcher, `CHART_SOURCE=live`) fetches
news every 15 minutes and gives it, with this flow's finished call (published on NATS
`agents.result`), to its Final Reasoner. `SCANNER_NEWS=true` puts the news fetch and the news
analyst back into this flow. The Alerts page's spike-news reader still reads news on its own.

Both analysts are handed their data in the prompt instead of calling tools for it. News
(Massive) and SEC filings (EDGAR financials plus the latest earnings press release) are fetched
by `prefetch.py` **only when you click a ticker** (or an alert). The flow waits for both fetches,
shows "Ready for the model: N news articles, SEC filings (...)" in the panel, and only then runs
the analysts. Nothing is fetched in the background for tickers you haven't clicked.

After each fetch the service publishes on `agents.prefetched`. The UI uses that to put a blue dot
next to tickers you've clicked and fetched, and to show news counts on alerts. When the feed is
replaying a past day, news is cut off at the end of that day.

## Run

NATS must be running, and so must Ollama with the model in `agent_graph/build_graph.py`
(`MODEL`, default `qwen3.8:27b`). Postgres (`REASONING_DSN`) holds the desk's earlier calls, and
the service still starts without it.

```bash
cd ai-agents
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/uvicorn main:app --host 0.0.0.0 --port 8002   # --host 0.0.0.0 so a page opened at 10.0.0.1 can reach it
```

Settings are read with python-dotenv from `ai-agents/.env`, then the repo-root `.env`, which has
`MASSIVE_API_KEY`.

| Setting | Default | |
|---|---|---|
| `NATS_URL` | `nats://127.0.0.1:4222` | same server as the pipeline |
| `AGENT_WORKERS` | `1` | flows that run at once; the rest wait (one local model) |
| `PREFETCH_NEWS_TTL_MIN` | `10` | news older than this is fetched again |
| `PREFETCH_EARNINGS_TTL_HOURS` | `6` | same for SEC filings |
| `ANALYSIS_REUSE_MINUTES` | `15` | a click reuses a finished call this recent; Rerun forces a new one |
| `SEC_USER_AGENT` | placeholder | SEC asks for "AppName contact@email" |

## API

- `ws /ws/agents`
  - Send `{"action": "analyze", "sym", "row", "session_date", "source", "fresh"}` to start a
    flow. Events stream back: `AGENT_QUEUED`, `AGENT_START`, `AGENT_STEP`,
    `AGENT_STEP_THOUGHTS`, then `AGENT_DONE` or `AGENT_ERROR`.
  - Send `{"action": "stop", "sym"}` to cancel a flow.
- `GET /api/prefetch` lists what's cached.
- `GET /health` reports the model and whether NATS is connected.

The bridge (`bridge/`, port 8000) still has its own copy of this code for the Angular app. The two
don't share state.
