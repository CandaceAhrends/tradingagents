# massive-ui

Proof-of-concept live view of the Massive pipeline:

```
mock or Massive websocket -> Rust ingester -> NATS trades.raw.<bucket> -> JetStream TRADES -> one Python worker per bucket
```

The page has two tabs (the Scanner tab is at `/#scanner`):

- **Monitor**: each stage's status and rate, one card per bucket, and a live tape of events.
  Each bucket card has the wire rate, the worker's events/s, pending, latency and symbols.
- **Scanner**: the left side has two tabs:
  - **Scanner**: a Webull-style stock scanner. Last price, % change and volume each have a
    min/max range with a histogram, a two-thumb slider and a match count, above a sortable
    results table. Filters and sort are saved in the browser.
  - **Alerts**: spike alerts (a fast 1-minute move on heavy volume).

  The right side is the agent panel. Clicking a table row or an alert runs that one ticker's
  agents (from `ai-agents`, port 8002). Every flow lands in the panel, newest first. A blue dot
  next to a symbol means its news and SEC filings are already prefetched.

Browsers can't speak the NATS protocol, so a Next.js route handler does it on the server.
`lib/hub.ts` holds one NATS connection for the whole server. It:

- taps `{SUBJECT_PREFIX}.>` with a plain subscription, which doesn't consume from the workers'
  JetStream consumers;
- listens to `metrics.worker.*` and `alerts.worker.*`;
- polls the `TRADES` stream and its `calc-*` consumers every 2 s;
- keeps one row per symbol from the `A` (or `T`) events: price, today's open (`op`), day volume
  (`av`), VWAP (`a`), dollar volume, previous close, and % change. It sends the rows that changed once a second.

`app/api/stream/route.ts` sends all of that to the page as Server-Sent Events: the full symbol
table when a tab connects, then the changes. `app/dashboard.tsx` holds the tabs.
`app/monitor.tsx` and `app/scanner.tsx` render them.

For now the scanner filters in the browser, which works for a POC universe of a few hundred
to a few thousand symbols. With many users, the filtering would move to a server-side scanner
service that sends each tab only its matching rows.

Spike alerts are raised by the hub with the `SPIKE_*` settings:
- **Move:** price moved `SPIKE_ROC_PCT` % within a minute.
- **Volume:** that minute's volume is at least `SPIKE_RVOL` x the average minute's volume before
  it. That average needs about 6 minutes of history per ticker.
- **Size:** the stock has traded at least `SPIKE_MIN_DAY_VOLUME` shares on the day.
- **Cooldown:** one alert per ticker per `SPIKE_COOLDOWN_SEC`.

The hub publishes each alert on NATS `alerts.spike.<sym>`. ETFs, ETNs, ETVs and ETSs are left
out of the scanner and the alerts (`lib/etfs.ts` loads the list from Massive's reference tickers).

The agent service fetches news and SEC filings only for a ticker you click, then runs the model
on them. It reports each fetch on `agents.prefetched`, and the page marks that ticker with a blue dot.

% change is measured from the previous close, as on Webull. `lib/prevclose.ts` loads every
US stock's close in one call to Massive's grouped daily bars
(`/v2/aggs/grouped/locale/us/market/stocks/{date}`):

- The session date comes from the event times, so a replay of Nov 13 uses Nov 12's closes.
- Weekends and holidays are skipped.
- It reloads when the trading day rolls over.

Without `MASSIVE_API_KEY`, or while the load is still running or failing, % change falls back
to today's open. The scanner's footnote says which basis is in use.

## Run the whole chain

Run each command in its own terminal, starting at the `rust/` folder:

```bash
cd market-data-consumer && nats-server -js -sd .nats-data -m 8222       # NATS with JetStream
cd market-data-consumer && .venv/bin/workers-launch --env .env.example   # stream, consumers, 10 workers
cd mock && bin/python massive-socket.py --replay last                     # fake Massive on ws://127.0.0.1:8080
cd rust-massive-socket && MASSIVE_WS_URL=ws://127.0.0.1:8080 ./target/release/ingester
cd ai-agents && .venv/bin/uvicorn main:app --port 8002                     # agents + prefetch (needs Ollama)
cd massive-ui && npm install && npm run dev -- -p 3001                    # http://localhost:3001
```

To use the real feed, leave out the mock and run the ingester with
`MASSIVE_WS_URL=wss://delayed.massive.com/stocks`. Without the mock you can also use
`market-data-consumer/tools/fake_publisher.py`, which publishes straight to NATS and skips the
ingester.

## Live chart

The chart under the agent panel is a live, single-ticker chart with the 5, 9, 21, 55 and 200
EMAs drawn in the TOS chart's colors (`app/chart.tsx`, `lib/livechart.ts`). It replaced the old
five-timeframe candle chart, which only refreshed from Massive REST once a minute.

- **Seeding:** when you click a ticker, the server loads that ticker's recent bars for the chosen
  timeframe from Massive's aggregates (7 calendar days of 1m bars, up to 120 days of 1h bars), so
  the 200 EMA has enough history. Each EMA starts from the simple average of its first bars.
- **Live:** after seeding, every `A` event for that ticker from the ingester's stream updates the
  forming bar and its EMAs, which the page redraws once a second.
- **Replay:** when the stream's times are older than the seeded bars (the mock replaying a past
  day), the chart seeds again from the bars before the replay's time, so it lines up.
- **Frames:** every `LIVE_FRAME_SEC` seconds (default 60, so one a minute) the chart writes a frame: the same
  labeled lines the watcher's Frame Parser reads off a TOS screenshot (SYMBOL, TICKER / TIMEFRAME,
  PRICE, TEXT, CANDLES, EMAS listed top to bottom with price, VOLUME, CHANGE), plus the values as
  JSON. Click **Frame** above the chart to see it. Frames go to:
  - `GET /api/live-chart/frame` (the chart open in the page) or `?sym=NVDA&tf=1m` (any ticker),
    which the watcher reads with `CHART_SOURCE=live`;
  - NATS `chart.frame.<SYM>`.

**Market status and replay:** the header shows Massive's market status (`/api/market`, from
`/v1/marketstatus/now`). The bar under the Agents header picks the chart's feed: **Auto** uses the
live socket while the market is open (or in extended hours) and a replay when it's closed; **Live**
and **Replay** pin it. In replay you pick a day, a start time (ET) and a speed. Clicking a ticker then
downloads its 1m, 5m, 15m, 30m and 1h aggregates from Massive (progress shows at the top of the
Agents panel), seeds every timeframe's EMAs from the bars before the start time, and plays that
day's 1-minute bars into the chart one at a time (1x = one bar a minute). The watcher follows the
replay the same way it follows the live chart (`lib/replay.ts`).

**Order strip:** Sell / Buy buttons with a quantity, position, P&L Open and P&L Day sit between the
chart desk and the chart, TOS-style. They aren't connected to a broker yet.

**Chart Analyst section:** the watcher posts each Chart Analyst reply to
`POST /api/live-chart/analysis`, and it shows in a section just above the chart for that ticker:
the newest analysis, the 1-year and 4-hour trend labels, the news summary when it changed, and
the earlier replies (the last 20 per ticker, kept until the UI server restarts). The **Analyst**
button above the chart shows or hides it. `POST_ANALYSIS=false` in `watcher/.env` stops the posting.

`GET /api/live-chart?sym=NVDA&tf=1m` is the page's Server-Sent Events feed for the chart. A
chart is shared by every tab on the same ticker and timeframe, and closes 5 minutes after the
last tab or watcher stops using it.

## Settings (`.env`, see `.env.example`)

| Key | Default | |
|---|---|---|
| `NATS_URL` | `nats://127.0.0.1:4222` | |
| `SUBJECT_PREFIX` | `trades.raw` | same as the ingester and workers |
| `STREAM_NAME` | `TRADES` | |
| `CONSUMER_PREFIX` | `calc` | |
| `TAP_TICK_MS` | `500` | how often the page gets rates and the tape |
| `TAPE_SIZE` | `30` | rows in the live tape |
| `LIVE_FRAME_SEC` | `60` | how often the live chart writes a frame for the watcher |

Wire rates are averaged over 2 s, because the mock and Massive's aggregates arrive once a second.
Latency for a replayed day is the age of the replayed bars, so it reads in days.
