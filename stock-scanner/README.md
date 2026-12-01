# Stock scanner

A live US stock scanner with an AI research desk. Everything lives in this folder.

```
Massive websocket (or the mock) -> Rust ingester -> NATS JetStream -> Python workers
                                                   \-> massive-ui (Next.js GUI, :3001) <-> ai-agents (FastAPI, :8002) <-> Ollama
```

| Folder | What it is | Port |
|---|---|---|
| `rust-massive-socket/` | Rust ingester (`src/top-by-vol-socket.rs`, binary `ingester`): reads Massive's websocket and publishes batches to NATS | none |
| `market-data-consumer/` | NATS JetStream setup plus one Python worker per ticker bucket | NATS 4222, monitor 8222 |
| `mock/` | Fake Massive websocket: random data, or a replay of a downloaded real day | 8080 |
| `ai-agents/` | Agent service: news and SEC prefetch, analysts, judge (BUY / SELL / HOLD) | 8002 |
| `reader/` | Text reader: macOS `say` text-to-speech behind the 🔊 buttons on agent comments | 8003 |
| `massive-ui/` | The GUI: Monitor and Scanner tabs, spike alerts, agent panel | 3001 |

`README.old-architecture.md` is the earlier README, which describes the older Redis / bridge / Angular design.

---

## One-time setup

You need Homebrew `nats-server`, the Rust toolchain, Python 3.13, Node and npm, Postgres (optional), and Ollama with the `qwen3.8:27b` model.

```bash
brew install nats-server
ollama pull qwen3.8:27b
```

Create the Python environments and install the GUI's packages. Each environment must be created in its current folder. If you move a folder, delete its `.venv` and run this again, because the environments store absolute paths.

```bash
cd market-data-consumer && python3 -m venv .venv && .venv/bin/pip install -e '.[dev]'
```
```bash
cd ai-agents && python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
```
```bash
cd mock && python3 -m venv . && bin/pip install -r requirements.txt
```
```bash
cd massive-ui && npm install
```
```bash
cd rust-massive-socket && cargo build --release
```

### .env files

Keys stay in `.env` files and never go in code or git. `.gitignore` in this folder ignores every `.env`.

| File | Read by | Variables |
|---|---|---|
| `.env` (this folder) | ai-agents (loaded after `ai-agents/.env`) | `MASSIVE_API_KEY`, and optionally `REASONING_DSN`, `SEC_USER_AGENT`, `GEMINI_API_KEY`, `NATS_URL`, `AGENT_WORKERS`, `ANALYSIS_REUSE_MINUTES`, `PREFETCH_WORKERS`, `PREFETCH_NEWS_TTL_MIN`, `PREFETCH_EARNINGS_TTL_HOURS` |
| `rust-massive-socket/.env` | Rust ingester | `MASSIVE_API_KEY`, `MASSIVE_WS_URL` (see the note below), optionally `NATS_URL`, `SUBJECT_PREFIX`, `BUCKET_SIZE` or `BUCKET_MAP`, `MASSIVE_SUBSCRIBE`, `FLUSH_MAX_MSGS`, `FLUSH_MAX_MS` |
| `market-data-consumer/.env.example` | workers (passed with `--env`) | `NATS_URL`, `SUBJECT_PREFIX`, `BUCKET_SIZE`, `STREAM_NAME`, `STREAM_MAX_AGE_HOURS`, `CONSUMER_PREFIX`, `CONSUMER_*`, `FETCH_*`, `METRICS_INTERVAL_SEC`, `RESTART_BACKOFF_SEC`, `MAX_RESTARTS_PER_10MIN`. No secrets. |
| `massive-ui/.env` | GUI | `NATS_URL`, `SUBJECT_PREFIX`, `STREAM_NAME`, `CONSUMER_PREFIX`, `TAP_TICK_MS`, `TAPE_SIZE`, `MASSIVE_API_KEY`, `MASSIVE_REST_URL`, `SPIKE_ROC_PCT`, `SPIKE_RVOL`, `SPIKE_MIN_DAY_VOLUME`, `SPIKE_COOLDOWN_SEC`, `PREFETCH_TOP`, `NEXT_PUBLIC_AGENTS_WS` |

`NATS_URL`, `SUBJECT_PREFIX` and `BUCKET_SIZE` / `BUCKET_MAP` must match in the ingester, the workers and the GUI. The defaults are `nats://127.0.0.1:4222`, `trades.raw` and `3`.

> **Pending:** the ingester reads `MASSIVE_WS_URL`, but `rust-massive-socket/.env` still has the older name `MASSIVE_WS_BASE_URL`, which the ingester ignores. Until that's changed, pass `MASSIVE_WS_URL` on the command line as shown in step 3.

---

## Starting everything with one command

`./scanner.py` starts, stops and watches every piece (NATS, workers, mock, ingester, agents, reader, GUI, watcher) in the background. Logs go to `logs/`, pids to `.run/`.

```bash
./scanner.py start
```
```bash
./scanner.py status
```
```bash
./scanner.py restart agents
```
```bash
./scanner.py stop
```

`start` picks the feed from Massive's market status (live delayed feed when open, the mock replay when closed); `--feed live` or `--feed mock` forces one, `--no-watcher` leaves the watcher off. A background watchdog restarts any piece that dies or fails its health check three times, and switches the feed when the market opens or closes. `./scanner.py stop agents` keeps that one piece off until `./scanner.py start agents`. `./scanner.py logs ui -f` follows a log. `./scanner.py stop --force` also stops copies started by hand in terminals. Postgres and Ollama are not started; `start` and `status` warn when they're down.

## Starting everything by hand

Start each step in its own terminal, from this folder, in this order.

**0. Check the services that should already be running.** Postgres holds the agents' earlier calls (the agents still start without it). Ollama runs the model.

```bash
pg_isready && curl -s localhost:11434/api/tags > /dev/null && echo ok
```

**1. NATS with JetStream.**

```bash
cd market-data-consumer && nats-server -js -sd .nats-data -m 8222
```

To check it's up, `curl localhost:8222/jsz` should print JSON.

**2. The workers.** They create the `TRADES` stream and its consumers, so start them before the ingester. A batch published before the stream exists is dropped.

```bash
cd market-data-consumer && .venv/bin/workers-launch --env .env.example
```

**3. The Rust ingester.** Choose the feed by market hours (see the next section).

Market open, live (delayed) Massive feed:

```bash
cd rust-massive-socket && MASSIVE_WS_URL=wss://delayed.massive.com/stocks ./target/release/ingester
```

Market closed: start the mock first, then point the ingester at it.

```bash
cd mock && bin/python massive-socket.py --replay last
```
```bash
cd rust-massive-socket && MASSIVE_WS_URL=ws://127.0.0.1:8080 ./target/release/ingester
```

**4. The agents** (needs NATS and Ollama).

```bash
cd ai-agents && .venv/bin/uvicorn main:app --host 0.0.0.0 --port 8002
```

`--host 0.0.0.0` lets a browser on another machine reach the agents. The agents talk to Ollama at `OLLAMA_HOST` (for example `10.0.0.1:11434`), falling back to `localhost:11434`.

To check it's up, `curl localhost:8002/health` should show `"nats": true`.

**5. The GUI.**

```bash
cd massive-ui && npm run dev -- -p 3001
```

Open http://localhost:3001, or this Mac's address (for example http://10.0.0.1:3001) from another machine. Addresses other than localhost must be listed in `allowedDevOrigins` in `massive-ui/next.config.ts`. The header should show "UI server connected" and "NATS 127.0.0.1:4222". The Scanner tab fills within a few seconds. Click a row to run the agents on that ticker. ETFs, ETNs, ETVs and ETSs are hidden. News and SEC filings are fetched only for the ticker you click, before the model runs; a blue dot marks tickers you've clicked and fetched.

**6. Optional: the watcher on the live chart instead of the TOS screen.** It reads the frames the
GUI's live chart writes for the ticker you clicked, so it skips the screenshot and the vision model.

```bash
cd watcher && CHART_SOURCE=live .video/bin/python main.py
```

Add `LIVE_SYMBOL=NVDA` (and `LIVE_TF=5m`) to follow one ticker instead of the one open in the page. The chart writes one frame a minute (`LIVE_FRAME_SEC=60` in `massive-ui/.env` changes it). The watcher's Chart Analyst reads each new frame (chart only). A separate Final Reasoner combines the chart reads, the higher-timeframe trend, the news (fetched every 15 minutes) and the scanner agents' latest call; it runs when the news or that call changes and at least every `FINAL_EVERY_MIN` minutes (default 15). Both show in the Chart desk section above the chart. `LIVE_NEWS=false` turns the news off.

**To stop:** press Ctrl-C in each terminal. Stop the ingester before the workers.

---

## Hourly market summary

Once an hour the agents service (`ai-agents/market_summary.py`) fetches the market status and today's move for the major index ETFs (SPY, QQQ, DIA, IWM) and the sector ETFs from Massive, and has the model write a short market summary. Every analyst reads it: the scanner desk's personas and the spike-news persona get it in their system message, and the watcher's News Analyst, Chart Analyst and Final Reasoner fetch it from `GET http://127.0.0.1:8002/api/market-summary`. It runs inside the `agents` piece, so `./scanner.py` starts and restarts it with everything else; `/health` fails if the job dies, so the watchdog restarts the agents, and `./scanner.py status` shows how old the summary is. The last summary is kept in `.run/market_summary.json`, so a restart within the hour reuses it. Optional `.env` settings: `MARKET_SUMMARY_EVERY_MIN` (60), `MARKET_SUMMARY_MODEL`, `MARKET_INDEX_TICKERS`, `MARKET_SECTOR_TICKERS`; in the watcher, `MARKET_SUMMARY_URL` and `MARKET_POLL_SEC` (300).

## News alerts on the live chart

When the watcher's 15-minute news fetch finds articles it hasn't seen, the News Analyst updates its summary and then triages them: "alert" (fresh company news likely to move the stock today), "look" (relevant, not urgent) or nothing. An alert or look shows as a banner across the top of the live chart with the headline (linked to the article), the one-line reason, a speak button and ×. Alerts are amber and pulse for a minute; looks are blue. Banners clear after two hours, and the Agents panel keeps them under "News alerts". Articles older than `NEWS_ALERT_MAX_AGE_H` (12) hours are never an alert.

## Paper trading

The Buy/Sell strip above the live chart is a paper account, in memory only (nothing is saved and nothing goes to a broker). The account is `trader/trade_execution.py`; ai-agents serves it at `/api/paper` (no extra service), and the GUI reaches it through `/api/trade`. Restarting ai-agents starts the account over.

- BUY and SELL fill at the chart's last price for the quantity in Qty. SELL with no position opens a short, BUY covers it, and an order bigger than the position flips it. FLAT closes the position, REV flips it to the same size.
- Every ticker keeps its own position, P&L Open and P&L Day, shown for the ticker on screen. Account Open and Day add up every ticker. "Positions and fills" lists them all.
- The ticker on screen is priced from the chart; other held tickers from the scanner's last price (not during a replay).
- `AGENTS_HTTP` in `massive-ui/.env` sets where ai-agents is (default `http://127.0.0.1:8002`).
- Every agent comment in the GUI has a 🔊 button: click to hear it, click again to stop. The speech is made by `reader/reader.py` (run by `./scanner.py` as `reader`, `../ai-agents/.venv/bin/python reader.py` by hand) and plays in the browser that clicked. `READER_VOICE` (any name from `say -v '?'`) and `READER_RATE` (words a minute, default 190) in `.env` change the voice; `READER_HTTP` in `massive-ui/.env` sets where the GUI finds it. If the reader is down, the browser's own voice is used.

## Market hours

- Regular session: 9:30 AM to 4:00 PM Eastern, weekdays. Massive closes on market holidays and closes early (1:00 PM Eastern) on some days, such as the day after Thanksgiving.
- To check right now, use `https://api.massive.com/v1/marketstatus/now` with your key. `"market":"open"` means use the live feed.
- **Pending:** the ingester doesn't check market hours yet, and it doesn't switch between the live feed and the mock on its own. You choose the feed in step 3. The only market-hours check in this folder is `ai-agents/market_clock.py`, which feeds the agents' clock and prompts.
- The live websocket on this plan is about 15 minutes delayed. The workers' latency of about 900,000 ms reflects that delay and is expected.
- During a replay, the agents label prices as simulated, and news is cut off at the end of the replayed day.

**Downloading a day to replay** (about 20 seconds and 40 MB, after the close):

```bash
cd mock && bin/python build_replay.py
```

---

## Troubleshooting

| Symptom | Cause |
|---|---|
| `bad interpreter` or `No such file` when running `.venv/bin/...` | The folder was moved. Delete `.venv` and recreate it (see One-time setup). |
| Ingester exits with `missing MASSIVE_WS_URL` | Pass `MASSIVE_WS_URL=...` as in step 3. |
| Ingester exits right away with a connection error | NATS isn't running (step 1). |
| Scanner stays empty | The ingester isn't running, or the market is closed and the mock isn't running. |
| Agents show no news, or Massive errors | `MASSIVE_API_KEY` is missing from `.env` in this folder. |
| `/health` shows `"nats": false` | NATS isn't running. The agents keep retrying every 3 seconds. |
