/** Shapes shared by the server hub and the page. */

/** One raw Massive event as the ingester publishes it (trade `T` or aggregate `A`). */
export interface RawEvent {
  ev: string;
  sym?: string;
  // trades
  p?: number;
  s?: number;
  t?: number;
  // aggregates (s = bar start ms, e = bar end ms)
  c?: number;
  v?: number;
  e?: number;
  status?: string;
  message?: string;
  [k: string]: unknown;
}

export interface TapeEvent extends RawEvent {
  bucket: string;
  seen: number; // ms when the UI server saw it
}

/** metrics.worker.{bucket}, published by each worker every METRICS_INTERVAL_SEC. */
export interface WorkerMetrics {
  bucket: string;
  pid: number;
  msgs_per_sec: number;
  events_per_sec: number;
  pending: number | null;
  latency_ms_p50: number | null;
  latency_ms_p99: number | null;
  symbols_seen: number;
  uptime_sec: number;
  bad_msgs: number;
  msgs: number;
  events: number;
  ts: number; // seconds
}

export interface WorkerAlert {
  bucket: string;
  message: string;
  restarts: number;
  last_exit: number | null;
  ts: number;
}

/** Every TAP_TICK_MS: what crossed trades.raw.> on the wire. */
export interface TapUpdate {
  ts: number;
  events_per_sec: Record<string, number>;
  msgs_per_sec: Record<string, number>;
  tape: TapeEvent[];
  feed_status: { status: string; message: string; at: number } | null;
}

export interface ConsumerSnap {
  name: string;
  bucket: string;
  num_pending: number;
  num_ack_pending: number;
  num_waiting: number;
  num_redelivered: number;
}

export interface JetStreamSnap {
  at: number;
  error?: string;
  stream?: { name: string; messages: number; bytes: number; first_seq: number; last_seq: number; subjects: string[] };
  consumers?: ConsumerSnap[];
}

export interface NatsState {
  connected: boolean;
  server: string;
  detail?: string;
}

export interface Hello {
  natsUrl: string;
  subjectPrefix: string;
  streamName: string;
  consumerPrefix: string;
  tapTickMs: number;
  spikeRules: string; // e.g. "≥2% in 1 min on ≥3x volume · ≥1M shares on the day"
}

/** One symbol's running state for the scanner, built by the hub from the raw events. */
export interface ScanRow {
  sym: string;
  bucket: string;
  price: number;
  open: number | null; // today's official open (op), else the first price seen
  high: number | null;
  low: number | null;
  volume: number; // today's accumulated volume (av)
  vwap: number | null; // today's VWAP (a)
  dollarVol: number | null;
  prevClose: number | null; // previous session's close, from Massive REST
  pct: number | null; // % change from prevClose; from today's open while closes aren't loaded
  updated: number; // event time, ms
  seen: number; // when the UI server last updated it, ms
}

/** `scan` event: the full table on connect (full: true), then only the rows that changed. */
export interface ScanUpdate {
  ts: number;
  full: boolean;
  rows: ScanRow[];
}

export type { PrevCloseState } from "./prevclose";

/** A spike alert from the hub: a fast 1-minute move on unusually heavy volume. */
export interface SpikeAlert {
  id: string;
  sym: string;
  bucket: string;
  dir: "up" | "down";
  price: number;
  roc_1m: number; // % change over the last minute
  rvol_1m: number; // last minute's volume / the average minute before it
  volume_1m: number;
  avg_volume_1m: number;
  day_volume: number;
  pct: number | null; // day % change at the time
  at: number; // event time, ms
  seen: number; // when the hub raised it, ms
  session_date: string | null;
}

/** agents.prefetched: news and SEC filings already fetched for a ticker by the agent service. */
export interface PrefetchInfo {
  sym: string;
  session_date: string | null;
  news_at: number; // seconds
  news_count: number;
  news_how: string;
  earnings_at: number;
  earnings_ok: boolean;
  earnings_period: string | null;
  earnings_how: string;
}

/** One OHLCV candle from Massive's aggregates (t = start, epoch ms). */
export interface Candle {
  t: number;
  o: number;
  h: number;
  l: number;
  c: number;
  v: number;
  vw?: number; // the bar's VWAP, when Massive gives it
}

/** The EMAs on the live chart, the same lines as the TOS chart. */
export type EmaPeriod = 5 | 9 | 21 | 55 | 200;

/** Live chart status: seeding from Massive REST, waiting for the first stream event, live, or failed. */
export interface ChartStatus {
  state: "seeding" | "waiting" | "live" | "ended" | "error"; // ended: a market-closed replay ran out of bars
  detail: string;
}

/** `snapshot` event of /api/live-chart: the recent bars with each EMA, index-aligned with the bars. */
export interface ChartSnapshot {
  sym: string;
  tf: string;
  bars: Candle[];
  emas: Record<EmaPeriod, (number | null)[]>;
  status: ChartStatus;
  frame: ChartFrame | null;
  mode: "live" | "replay"; // live socket, or a market-closed replay of Massive aggregates
  replay: { date: string; time: string; speed: number } | null;
  download: DownloadState | null; // replay only: how the bar downloads are going
}

/** Replay download progress per timeframe (1m, 5m, 15m, 30m, 1h). */
export type DownloadState = Record<"1m" | "5m" | "15m" | "30m" | "1h" | "1s", { state: "waiting" | "downloading" | "done" | "error"; bars: number; detail?: string }>;

/** Massive's market status: open (regular session), extended-hours (pre / after), closed. */
export interface MarketStatus {
  market: "open" | "extended-hours" | "closed" | "unknown";
  detail: string | null; // pre-market / after-hours, or why the status is unknown
  serverTime?: string | null;
  at: number;
}

/** `bar` event of /api/live-chart: a new or updated bar and its EMAs. */
export interface ChartBarUpdate {
  bar: Candle;
  emas: Record<EmaPeriod, number | null>;
}

/**
 * One chart frame: what the watcher's Frame Parser would read off a TOS screenshot, computed
 * from the stream instead. `transcript` has the parser's labeled lines; the rest is the same as JSON.
 */
export interface ChartFrame {
  seq: number;
  sym: string;
  tf: string;
  at: number; // event time of the newest stream event, ms
  built: number; // when the frame was built, ms
  price: number;
  bar: Candle; // the forming bar
  secsIntoBar: number;
  range: { low: number; high: number }; // low / high of the last ~120 bars
  vwap: number | null;
  dayVolume: number | null;
  emas: Record<EmaPeriod, number | null>;
  stack: string[]; // top of the chart to the bottom, e.g. ["200", "55", "price", "21", "9", "5"]
  candles: { color: "green" | "red" | "doji"; o: number; h: number; l: number; c: number; forming: boolean }[];
  volume: { bar: number; avg: number | null; ratio: number | null };
  changes: string[];
  transcript: string;
}

/** One reply from the watcher, posted to /api/live-chart/analysis: a minute's chart read, or the final reasoning. */
export interface ChartAnalysis {
  id: string;
  sym: string;
  kind: "chart" | "final" | "news_alert"; // chart = Chart Analyst (every minute); final = Final Reasoner (news + desk); news_alert = News Analyst's triage
  alert: NewsAlert | null; // news_alert only: the article and why it matters
  why: string | null; // final only: what triggered it, e.g. "news changed"
  deskVerdict: string | null; // final only: the scanner desk's BUY / SELL / HOLD it weighed
  frame: number; // the watcher's frame number
  source: string; // "live" (massive-ui frames) or "screen" (TOS screenshots)
  analysis: string; // empty when skipped
  skipped: string | null; // why the analyst didn't run, e.g. "chart unchanged since the last analysis"
  technicals: Record<string, string> | null; // e.g. { year_ema: "uptrend", four_hour_ema: "neither" }
  newsSummary: string | null; // only when the news changed on this frame
  at: number; // when the watcher posted it, ms
}

/** The News Analyst's triage of new articles for the ticker on the live chart (shown as a banner). */
export interface NewsAlert {
  level: "alert" | "look"; // alert = likely to move the stock now; look = worth a look, not urgent
  headline: string;
  reason: string; // one line: why it matters today
  url: string | null;
  publisher: string | null;
  publishedUtc: string | null;
}

/** agents.result: the scanner desk's (ai-agents) finished call for a ticker. */
export interface DeskNote {
  sym: string;
  verdict: string | null; // BUY / SELL / HOLD
  judge: string | null; // the judge's reasoning
  fundamentals: string | null; // the fundamentals analyst's read of the SEC filings
  feed: string; // live or sim
  at: number; // ms
}

/** Paper trading (trader/trade_execution.py, in memory in ai-agents). Money is in dollars. */
export interface PaperPosition {
  ticker: string;
  shares: number; // + long, - short, 0 flat
  direction: "long" | "short" | "";
  avg_price: number;
  mark: number | null;
  marked_at: number | null;
  open_pnl: number;
  realized_day: number;
  day_pnl: number;
  market_value: number;
}

export interface PaperTrade {
  id: number;
  ticker: string;
  side: "BUY" | "SELL";
  shares: number;
  price: number;
  amt: number;
  at: number; // seconds
  direction: "long" | "short" | "";
  realized: number;
}

export interface PaperSnapshot {
  day: string;
  ticker: PaperPosition | null;
  positions: PaperPosition[];
  total: { open_pnl: number; realized_day: number; day_pnl: number; open_positions: number };
  trades: PaperTrade[];
}

/** GET /api/ticker: a company's name and description from Massive's ticker details. */
export interface TickerInfo {
  sym: string;
  name: string | null;
  description: string | null;
  homepage?: string | null;
  sector?: string | null; // Massive's SIC description
  error?: string;
}
