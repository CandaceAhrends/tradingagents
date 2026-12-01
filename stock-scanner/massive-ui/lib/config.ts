import "dotenv/config";

/** Server-side settings, from .env (same keys as the ingester and the workers). */
export const config = {
  natsUrl: process.env.NATS_URL ?? "nats://127.0.0.1:4222",
  subjectPrefix: process.env.SUBJECT_PREFIX ?? "trades.raw",
  streamName: process.env.STREAM_NAME ?? "TRADES",
  consumerPrefix: process.env.CONSUMER_PREFIX ?? "calc",
  tapTickMs: Number(process.env.TAP_TICK_MS ?? 500),
  tapeSize: Number(process.env.TAPE_SIZE ?? 30),
  // REST, for the scanner's previous closes (empty key = % change falls back to today's open)
  massiveApiKey: process.env.MASSIVE_API_KEY ?? "",
  massiveRestUrl: process.env.MASSIVE_REST_URL ?? "https://api.massive.com",
  // spike alerts: a 1-minute move of at least SPIKE_ROC_PCT % on SPIKE_RVOL x the average minute's
  // volume, for stocks with SPIKE_MIN_DAY_VOLUME shares traded so far; one per ticker per cooldown
  spikeRocPct: Number(process.env.SPIKE_ROC_PCT ?? 2),
  spikeRvol: Number(process.env.SPIKE_RVOL ?? 3),
  spikeMinDayVolume: Number(process.env.SPIKE_MIN_DAY_VOLUME ?? 1_000_000),
  spikeCooldownSec: Number(process.env.SPIKE_COOLDOWN_SEC ?? 300),
  // ai-agents over HTTP (the paper trading account lives there, /api/paper)
  agentsHttp: process.env.AGENTS_HTTP ?? "http://127.0.0.1:8002",
  // the text reader (stock-scanner/reader), for the speak buttons on agent comments
  readerHttp: process.env.READER_HTTP ?? "http://127.0.0.1:8003",
} as const;
