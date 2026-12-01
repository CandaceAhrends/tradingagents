/**
 * One NATS connection for the whole UI server, shared by every browser tab.
 *
 * - taps `{SUBJECT_PREFIX}.>` with a core subscription (it doesn't touch the workers'
 *   JetStream consumers): wire rates per bucket, a small tape of recent events, and the
 *   latest feed status message (connected / authenticated / errors from Massive or the mock)
 * - collects `metrics.worker.*` and `alerts.worker.*`
 * - polls the JetStream stream and its consumers every 2 s
 * - keeps one row per symbol (price, open, volume, VWAP, % change from the previous close)
 *   for the scanner tab and sends the rows that changed once a second
 * - leaves out ETFs, ETNs, ETVs and ETSs (lib/etfs.ts), so they never reach the scanner or alerts
 * - raises spike alerts (fast 1-minute move on heavy volume) and publishes them to alerts.spike.<sym>
 * - hands each symbol's raw events to the live charts that asked for them (onSymbol, lib/livechart.ts)
 * - keeps the scanner desk's latest call per ticker from agents.result (verdict, judge, fundamentals),
 *   which the live chart hands to the watcher's final reasoning step
 * - listens to agents.prefetched, so the page can mark tickers whose news and SEC filings were
 *   fetched (the agent service only fetches for tickers you click)
 * and fans it all out to listeners (the SSE route) as named events.
 */
import { connect, type NatsConnection } from "@nats-io/transport-node";
import { jetstreamManager, type JetStreamManager } from "@nats-io/jetstream";

import { config } from "./config";
import { EtfList } from "./etfs";
import { PrevCloses, sessionDateOf } from "./prevclose";
import type {
  ConsumerSnap,
  DeskNote,
  JetStreamSnap,
  NatsState,
  PrefetchInfo,
  RawEvent,
  ScanRow,
  ScanUpdate,
  TapeEvent,
  SpikeAlert,
  TapUpdate,
  WorkerAlert,
  WorkerMetrics,
} from "./types";

export type Listener = (event: string, data: unknown) => void;

const JS_POLL_MS = 2000;
// Wire rates are averaged over this window: feeds that send once a second (the mock, Massive's
// per-second aggregates) would otherwise read as 0 / double on alternating 500 ms ticks.
const RATE_WINDOW_MS = 2000;
const MAX_ALERTS = 20;
const SCAN_TICK_MS = 1000;
const SESSION_CHECK_MS = 60_000; // how often event times are checked for a new trading day
const MAX_SPIKES = 200;
// spike detection keeps one price/volume sample per symbol every SAMPLE_SEC of event time
const SAMPLE_SEC = 5;
const HISTORY_SEC = 31 * 60;
const BASELINE_MIN_SEC = 5 * 60; // need this much history before the last minute to judge "unusual"
const encoder = new TextEncoder();

interface Sample {
  t: number; // event time, s
  p: number; // price
  v: number; // day volume so far
}
const decoder = new TextDecoder();

class Hub {
  private nc: NatsConnection | null = null;
  private jsm: JetStreamManager | null = null;
  private listeners = new Set<Listener>();
  private symListeners = new Map<string, Set<(ev: RawEvent) => void>>();

  // latest state, replayed to a tab when it connects
  nats: NatsState = { connected: false, server: config.natsUrl, detail: "connecting" };
  metrics = new Map<string, WorkerMetrics>();
  alerts: WorkerAlert[] = [];
  jetstream: JetStreamSnap | null = null;
  lastTap: TapUpdate | null = null;

  // wire counters for the current tick
  private evCount = new Map<string, number>();
  private msgCount = new Map<string, number>();
  private tape: TapeEvent[] = [];
  private feedStatus: TapUpdate["feed_status"] = null;
  private tickStart = Date.now();
  private window: { ms: number; ev: Map<string, number>; msg: Map<string, number> }[] = [];

  // scanner table
  private symbols = new Map<string, ScanRow>();
  private changed = new Set<string>();
  private lastSessionCheck = 0;

  // spike alerts
  spikes: SpikeAlert[] = [];
  private samples = new Map<string, Sample[]>();
  private lastSpike = new Map<string, number>(); // sym -> event time (s) of its last alert
  private spikeSeq = 0;

  // what the agent service has prefetched
  prefetched = new Map<string, PrefetchInfo>();
  // the scanner desk's (ai-agents) latest finished call per ticker
  deskNotes = new Map<string, DeskNote>();
  readonly prev = new PrevCloses((state) => {
    // closes arrived (or failed): redo every row's % change against the new basis
    for (const row of this.symbols.values()) {
      this.applyPct(row);
      this.changed.add(row.sym);
    }
    this.emit("scanmeta", state);
  });
  // exchange-traded products: dropped as their events arrive, and purged once the list loads
  readonly etfs = new EtfList((tickers) => {
    let removed = 0;
    for (const sym of [...this.symbols.keys()]) {
      if (!tickers.has(sym)) continue;
      this.symbols.delete(sym);
      this.samples.delete(sym);
      this.changed.delete(sym);
      removed++;
    }
    const before = this.spikes.length;
    this.spikes = this.spikes.filter((a) => !tickers.has(a.sym));
    if (removed) this.emit("scan", this.scanSnapshot());
    if (this.spikes.length !== before) this.emit("spikes", this.spikes);
    console.log(`ETF list: ${tickers.size} exchange-traded products hidden (${removed} rows removed)`);
  });

  constructor() {
    void this.start();
  }

  on(fn: Listener): () => void {
    this.listeners.add(fn);
    return () => this.listeners.delete(fn);
  }

  /** Every raw event for one symbol, as it arrives (ETFs included). Used by the live chart. */
  onSymbol(sym: string, fn: (ev: RawEvent) => void): () => void {
    let set = this.symListeners.get(sym);
    if (!set) this.symListeners.set(sym, (set = new Set()));
    set.add(fn);
    return () => {
      set.delete(fn);
      if (set.size === 0) this.symListeners.delete(sym);
    };
  }

  private emit(event: string, data: unknown) {
    for (const fn of this.listeners) {
      try {
        fn(event, data);
      } catch {
        /* a closed tab; the route removes it on abort */
      }
    }
  }

  private setNats(state: NatsState) {
    this.nats = state;
    this.emit("nats", state);
  }

  private async start() {
    // Keep trying until NATS is up, then let the client reconnect on its own.
    for (;;) {
      try {
        this.nc = await connect({
          servers: config.natsUrl,
          name: "massive-ui",
          maxReconnectAttempts: -1,
          reconnectTimeWait: 1000,
        });
        break;
      } catch (e) {
        this.setNats({ connected: false, server: config.natsUrl, detail: `can't connect: ${(e as Error).message}` });
        await new Promise((r) => setTimeout(r, 2000));
      }
    }
    const nc = this.nc;
    this.setNats({ connected: true, server: nc.getServer() });
    void this.watchStatus(nc);

    nc.subscribe(`${config.subjectPrefix}.>`, { callback: (_err, msg) => msg && this.onRaw(msg.subject, msg.data) });
    nc.subscribe("metrics.worker.*", {
      callback: (_err, msg) => {
        if (!msg) return;
        try {
          const m = JSON.parse(decoder.decode(msg.data)) as WorkerMetrics;
          this.metrics.set(m.bucket, m);
          this.emit("metrics", m);
        } catch {
          /* ignore malformed metrics */
        }
      },
    });
    nc.subscribe("agents.prefetched", {
      callback: (_err, msg) => {
        if (!msg) return;
        try {
          const p = JSON.parse(decoder.decode(msg.data)) as PrefetchInfo;
          this.prefetched.set(p.sym, p);
          this.emit("prefetch", p);
        } catch {
          /* ignore */
        }
      },
    });
    nc.subscribe("agents.result", {
      callback: (_err, msg) => {
        if (!msg) return;
        try {
          const d = JSON.parse(decoder.decode(msg.data)) as DeskNote;
          if (d.sym) this.deskNotes.set(d.sym, d);
        } catch {
          /* ignore */
        }
      },
    });
    nc.subscribe("alerts.worker.*", {
      callback: (_err, msg) => {
        if (!msg) return;
        try {
          const a = JSON.parse(decoder.decode(msg.data)) as WorkerAlert;
          this.alerts = [a, ...this.alerts].slice(0, MAX_ALERTS);
          this.emit("alert", a);
        } catch {
          /* ignore */
        }
      },
    });

    setInterval(() => this.flushTap(), config.tapTickMs);
    setInterval(() => this.flushScan(), SCAN_TICK_MS);
    setInterval(() => void this.pollJetStream(), JS_POLL_MS);
    void this.pollJetStream();
  }

  private async watchStatus(nc: NatsConnection) {
    for await (const s of nc.status()) {
      if (s.type === "disconnect") this.setNats({ connected: false, server: config.natsUrl, detail: "disconnected; reconnecting" });
      if (s.type === "reconnect") this.setNats({ connected: true, server: nc.getServer() });
    }
  }

  private onRaw(subject: string, data: Uint8Array) {
    const bucket = subject.slice(config.subjectPrefix.length + 1);
    let events: RawEvent[];
    try {
      events = JSON.parse(decoder.decode(data));
      if (!Array.isArray(events)) return;
    } catch {
      return;
    }
    this.evCount.set(bucket, (this.evCount.get(bucket) ?? 0) + events.length);
    this.msgCount.set(bucket, (this.msgCount.get(bucket) ?? 0) + 1);

    const now = Date.now();
    // The ingester's own status lines (connected / auth / subscribe / errors) land in OTHER.
    for (const ev of events) {
      if (ev.ev === "status") this.feedStatus = { status: String(ev.status), message: String(ev.message ?? ""), at: now };
      else if (ev.sym) {
        this.updateSymbol(bucket, ev, now);
        const fns = this.symListeners.get(ev.sym);
        if (fns) for (const fn of fns) fn(ev);
      }
    }
    // A couple of events per batch is plenty for a readable tape at any rate.
    for (const ev of events.slice(-2)) {
      if (ev.ev === "status") continue;
      this.tape.push({ ...ev, bucket, seen: now });
    }
    if (this.tape.length > config.tapeSize * 4) this.tape = this.tape.slice(-config.tapeSize);
  }

  /** Folds one A (aggregate) or T (trade) event into the symbol's row. */
  private updateSymbol(bucket: string, ev: RawEvent, now: number) {
    const sym = ev.sym as string;
    if (this.etfs.has(sym)) return;
    let row = this.symbols.get(sym);
    if (!row) {
      row = { sym, bucket, price: 0, open: null, high: null, low: null, volume: 0, vwap: null, dollarVol: null, prevClose: null, pct: null, updated: 0, seen: now };
      this.symbols.set(sym, row);
    }
    const n = (k: string) => (typeof ev[k] === "number" ? (ev[k] as number) : typeof ev[k] === "string" && ev[k] !== "" ? Number(ev[k]) : undefined);
    let hi: number | undefined;
    let lo: number | undefined;
    if (ev.ev === "A") {
      const close = n("c");
      if (close === undefined) return;
      row.price = close;
      row.open = n("op") ?? row.open ?? n("o") ?? close;
      row.volume = n("av") ?? row.volume + (n("v") ?? 0);
      row.vwap = n("a") ?? n("vw") ?? row.vwap;
      row.dollarVol = n("dav") ?? (row.vwap !== null ? row.vwap * row.volume : null);
      row.updated = n("e") ?? n("s") ?? now;
      hi = n("h") ?? close;
      lo = n("l") ?? close;
    } else if (ev.ev === "T") {
      const price = n("p");
      if (price === undefined) return;
      row.price = price;
      row.open ??= price;
      row.volume += n("s") ?? 0;
      row.dollarVol = (row.dollarVol ?? 0) + price * (n("s") ?? 0);
      row.vwap = row.volume > 0 ? row.dollarVol / row.volume : null;
      row.updated = n("t") ?? now;
      hi = lo = price;
    } else {
      return;
    }
    row.high = row.high === null ? hi : Math.max(row.high, hi);
    row.low = row.low === null ? lo : Math.min(row.low, lo);
    if (Math.abs(row.updated - this.lastSessionCheck) > SESSION_CHECK_MS) {
      this.lastSessionCheck = row.updated;
      this.prev.ensure(sessionDateOf(row.updated));
    }
    this.applyPct(row);
    row.bucket = bucket;
    row.seen = now;
    this.changed.add(sym);
    this.checkSpike(row, now);
  }

  /**
   * A spike: price moved at least spikeRocPct % in the last minute, on at least spikeRvol x the
   * average minute's volume over the history before it, for a stock that has traded
   * spikeMinDayVolume shares so far. Times are event times, so a replay spikes where the real day did.
   */
  private checkSpike(row: ScanRow, now: number) {
    const t = row.updated / 1000;
    if (!t || !row.price) return;
    let hist = this.samples.get(row.sym);
    if (!hist) this.samples.set(row.sym, (hist = []));
    if (hist.length && t < hist[hist.length - 1].t) hist.length = 0; // time went backwards: a new replay
    if (!hist.length || t - hist[hist.length - 1].t >= SAMPLE_SEC) hist.push({ t, p: row.price, v: row.volume });
    while (hist.length && hist[0].t < t - HISTORY_SEC) hist.shift();

    if (row.volume < config.spikeMinDayVolume) return;
    // newest sample at least a minute old, and the oldest sample as the baseline start
    let ref: Sample | undefined;
    for (let i = hist.length - 1; i >= 0; i--) {
      if (hist[i].t <= t - 60) {
        ref = hist[i];
        break;
      }
    }
    const base = hist[0];
    if (!ref || !ref.p || ref.t - base.t < BASELINE_MIN_SEC) return;

    const roc = ((row.price - ref.p) / ref.p) * 100;
    if (Math.abs(roc) < config.spikeRocPct) return;
    const vol1 = (row.volume - ref.v) * (60 / (t - ref.t));
    const avg1 = (ref.v - base.v) / ((ref.t - base.t) / 60);
    const rvol = avg1 > 0 ? vol1 / avg1 : 0;
    if (rvol < config.spikeRvol) return;
    const last = this.lastSpike.get(row.sym);
    if (last !== undefined && t - last < config.spikeCooldownSec && t >= last) return;
    this.lastSpike.set(row.sym, t);

    const alert: SpikeAlert = {
      id: `${row.sym}-${Math.round(t)}-${++this.spikeSeq}`,
      sym: row.sym,
      bucket: row.bucket,
      dir: roc > 0 ? "up" : "down",
      price: row.price,
      roc_1m: roc,
      rvol_1m: rvol,
      volume_1m: Math.round(vol1),
      avg_volume_1m: Math.round(avg1),
      day_volume: row.volume,
      pct: row.pct,
      at: row.updated,
      seen: now,
      session_date: this.prev.state.sessionDate,
    };
    this.spikes = [alert, ...this.spikes].slice(0, MAX_SPIKES);
    this.emit("spike", alert);
    this.publish(`alerts.spike.${row.sym}`, alert);
  }

  /** Publish JSON on NATS (e.g. the live chart's chart.frame.<sym>). Dropped while reconnecting. */
  publishJson(subject: string, data: unknown) {
    this.publish(subject, data);
  }

  private publish(subject: string, data: unknown) {
    if (!this.nc || this.nc.isClosed()) return;
    try {
      this.nc.publish(subject, encoder.encode(JSON.stringify(data)));
    } catch {
      /* reconnecting; the next one will go */
    }
  }

  /** % change from the previous close once closes are loaded; until then from today's open. */
  private applyPct(row: ScanRow) {
    if (this.prev.state.status === "ready") {
      row.prevClose = this.prev.closes.get(row.sym) ?? null;
      row.pct = row.prevClose ? ((row.price - row.prevClose) / row.prevClose) * 100 : null;
    } else {
      row.prevClose = null;
      row.pct = row.open ? ((row.price - row.open) / row.open) * 100 : null;
    }
  }

  /** The whole scanner table, sent to a tab when it connects. */
  scanSnapshot(): ScanUpdate {
    return { ts: Date.now(), full: true, rows: [...this.symbols.values()] };
  }

  private flushScan() {
    if (this.changed.size === 0) return;
    const rows: ScanRow[] = [];
    for (const sym of this.changed) {
      const r = this.symbols.get(sym);
      if (r) rows.push({ ...r });
    }
    this.changed.clear();
    this.emit("scan", { ts: Date.now(), full: false, rows } satisfies ScanUpdate);
  }

  private flushTap() {
    const now = Date.now();
    this.window.push({ ms: now - this.tickStart, ev: this.evCount, msg: this.msgCount });
    const keep = Math.max(1, Math.round(RATE_WINDOW_MS / config.tapTickMs));
    if (this.window.length > keep) this.window = this.window.slice(-keep);
    const secs = Math.max(this.window.reduce((a, w) => a + w.ms, 0) / 1000, 0.001);
    const perSec = (pick: "ev" | "msg") => {
      const sum = new Map<string, number>();
      for (const w of this.window) for (const [k, v] of w[pick]) sum.set(k, (sum.get(k) ?? 0) + v);
      return Object.fromEntries([...sum].map(([k, v]) => [k, Math.round(v / secs)]));
    };
    const tap: TapUpdate = {
      ts: now,
      events_per_sec: perSec("ev"),
      msgs_per_sec: perSec("msg"),
      tape: this.tape.slice(-config.tapeSize).reverse(),
      feed_status: this.feedStatus,
    };
    this.evCount = new Map();
    this.msgCount = new Map();
    this.tickStart = now;
    this.lastTap = tap;
    this.emit("tap", tap);
  }

  private async pollJetStream() {
    if (!this.nc || this.nc.isClosed() || !this.nats.connected) return;
    try {
      this.jsm ??= await jetstreamManager(this.nc);
      const si = await this.jsm.streams.info(config.streamName);
      const consumers: ConsumerSnap[] = [];
      const prefix = `${config.consumerPrefix}-`;
      for await (const ci of this.jsm.consumers.list(config.streamName)) {
        if (!ci.name.startsWith(prefix)) continue;
        consumers.push({
          name: ci.name,
          bucket: ci.name.slice(prefix.length),
          num_pending: ci.num_pending,
          num_ack_pending: ci.num_ack_pending,
          num_waiting: ci.num_waiting,
          num_redelivered: ci.num_redelivered,
        });
      }
      this.jetstream = {
        at: Date.now(),
        stream: {
          name: si.config.name,
          messages: si.state.messages,
          bytes: si.state.bytes,
          first_seq: si.state.first_seq,
          last_seq: si.state.last_seq,
          subjects: si.config.subjects ?? [],
        },
        consumers,
      };
    } catch (e) {
      const msg = (e as Error).message;
      this.jsm = msg.includes("not found") ? this.jsm : null;
      this.jetstream = {
        at: Date.now(),
        error: msg.includes("not found")
          ? `stream ${config.streamName} doesn't exist yet (run workers-setup or workers-launch)`
          : msg,
      };
    }
    this.emit("jetstream", this.jetstream);
  }
}

// One hub per server process, kept across dev hot reloads.
const g = globalThis as unknown as { __massiveHub?: Hub };
export function getHub(): Hub {
  g.__massiveHub ??= new Hub();
  return g.__massiveHub;
}
