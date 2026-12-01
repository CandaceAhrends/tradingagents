/**
 * Single-ticker live chart with the 5, 9, 21, 55 and 200 EMAs, the same lines as the TOS chart.
 *
 * - Seeding: when a chart opens, the ticker's recent bars for its timeframe come from Massive's
 *   aggregates (REST), enough of them for the 200 EMA to settle, and every EMA is computed over them.
 * - Live: after that, the hub hands this chart each `A` (per-second aggregate) event for the ticker
 *   from the Rust ingester's stream. They're folded into the forming bar, and the forming bar's
 *   EMAs are recomputed from the last closed bar's EMAs on every event, the way TOS draws them.
 * - Mock replay: when the stream's times are earlier than the seeded bars (the mock replaying a past
 *   day, or the replay starting over), the chart seeds again from the bars before that time.
 * - Market-closed replay (lib/replay.ts): a chart opened with a replay spec takes its history and its
 *   minute-by-minute feed from that ReplaySession (Massive aggregates for a chosen day) instead of
 *   the socket. Everything after that (bars, EMAs, frames) is the same.
 * - Frames: every LIVE_FRAME_SEC (default 60) the chart builds a "frame" with the same labeled lines the
 *   watcher's Frame Parser reads off a TOS screenshot (SYMBOL, TICKER / TIMEFRAME, PRICE, TEXT,
 *   CANDLES, EMAS, VOLUME, CHANGE), plus the same values as JSON. Frames go to the page, to NATS
 *   `chart.frame.<SYM>`, and to GET /api/live-chart/frame for the watcher.
 */
import { fetchBars } from "./bars";
import { getHub } from "./hub";
import { replayKey, ReplaySession, type ReplaySpec } from "./replay";
import { CHART_TFS, type ChartTf } from "./timeframes";
import type { Candle, ChartAnalysis, ChartFrame, ChartSnapshot, ChartStatus, EmaPeriod, RawEvent } from "./types";

export { CHART_TFS, isChartTf, type ChartTf } from "./timeframes";

export const EMA_PERIODS: readonly EmaPeriod[] = [5, 9, 21, 55, 200];


const MAX_BARS = 6000; // bars kept in memory per chart
const SNAPSHOT_BARS = 1000; // bars sent to a tab when it opens the chart
const VISIBLE_BARS = 120; // bars the frame's "price axis range" covers, about one TOS screen
const VOLUME_AVG_BARS = 20;
const BAR_PUSH_MS = 250; // forming-bar updates to the page, at most four times a second
const FRAME_MS = Math.max(1, Number(process.env.LIVE_FRAME_SEC ?? 60)) * 1000;
const IDLE_MS = 5 * 60_000; // a chart nobody has used for this long is closed
const MAX_ANALYSES = 20; // watcher replies kept per ticker, for each kind (chart read, final reasoning)
// stream times this far behind the seeded bars mean a replay, so seed again
const REPLAY_GAP_BARS = 2;

export type ChartListener = (event: "snapshot" | "bar" | "frame" | "status" | "analysis" | "download", data: unknown) => void;

type Emas = Record<EmaPeriod, (number | null)[]>;

const etTime = new Intl.DateTimeFormat("en-US", { timeZone: "America/New_York", hour12: false, hour: "2-digit", minute: "2-digit", second: "2-digit" });
const num = (v: unknown): number | undefined =>
  typeof v === "number" ? v : typeof v === "string" && v !== "" && !Number.isNaN(Number(v)) ? Number(v) : undefined;

export function fmtPrice(v: number): string {
  return v >= 1 ? v.toFixed(2) : v.toFixed(4);
}
export function fmtVol(v: number): string {
  return v >= 1e6 ? `${(v / 1e6).toFixed(2)}M` : v >= 1e3 ? `${(v / 1e3).toFixed(1)}K` : String(Math.round(v));
}

export class LiveChart {
  readonly key: string;
  status: ChartStatus = { state: "seeding", detail: "loading bars from Massive" };
  frame: ChartFrame | null = null;
  refs = 0;
  lastUsed = Date.now();

  private bars: Candle[] = [];
  private emas: Emas = { 5: [], 9: [], 21: [], 55: [], 200: [] };
  private listeners = new Set<ChartListener>();
  private offHub: (() => void) | null = null;
  private offReplay: (() => void) | null = null;
  private seeding: Promise<void> | null = null;
  private pending: RawEvent[] = []; // events that arrive while seeding
  private dirty = false;
  private replaced = false; // the forming bar was updated (not a new bar) since the last push
  private newBars: number[] = []; // indexes pushed since the last push
  private frameSeq = 0;
  private lastFrameAt = 0;
  private vwap: number | null = null;
  private dayVolume: number | null = null;
  private lastEventAt: number | null = null; // event time of the newest stream event, ms
  private timers: ReturnType<typeof setInterval>[] = [];

  constructor(
    readonly sym: string,
    readonly tf: ChartTf,
    readonly replay: ReplaySession | null = null,
  ) {
    this.key = chartKey(sym, tf, replay?.spec ?? null);
  }

  private get liveDetail(): string {
    if (!this.replay) return "updating from the stream";
    const { date, time, speed } = this.replay.spec;
    return `replaying ${date} from ${time} ET at ${speed}x (Massive aggregates)`;
  }

  get tfMs(): number {
    return CHART_TFS[this.tf].ms;
  }

  start() {
    this.timers.push(setInterval(() => this.flushBar(), BAR_PUSH_MS));
    this.timers.push(setInterval(() => this.maybeFrame(), 1000));
    if (this.replay) {
      this.startReplay(this.replay);
      return;
    }
    this.seeding = this.seed().finally(() => (this.seeding = null));
    // The stream listener is added only after the first seed, so the seeded bars and the
    // stream don't both count the same seconds of volume.
    void this.seeding.then(() => {
      const hub = getHub();
      // `next dev` keeps the hub from before a code change across hot reloads; that older hub
      // can't hand events to the chart, so say so instead of waiting forever
      if (typeof hub.onSymbol !== "function") {
        this.setStatus({ state: "error", detail: "the UI server is running older code: stop npm run dev and start it again" });
        return;
      }
      this.offHub = hub.onSymbol(this.sym, (ev) => this.onEvent(ev));
    });
  }

  /** History and the minute feed from a market-closed replay instead of Massive REST + the socket. */
  private startReplay(r: ReplaySession) {
    const cut = Math.floor(r.startMs / this.tfMs) * this.tfMs;
    this.offReplay = r.on((event, data) => {
      if (event === "download") this.emit("download", data);
      else if (event === "bar") this.onEvent(data as RawEvent);
      else if (event === "end") this.setStatus({ state: "ended", detail: `replay of ${r.spec.date} reached the end of the day` });
    });
    this.setStatus({ state: "seeding", detail: `downloading ${this.sym} bars for ${r.spec.date} from Massive` });
    this.seeding = r.ready
      .then(() => {
        if (r.error) {
          this.setStatus({ state: "error", detail: r.error });
          return;
        }
        this.applySeed(r.history(this.tf, cut), `replay starts ${r.spec.time} ET`);
      })
      .finally(() => (this.seeding = null));
    void this.seeding.then(() => {
      // the minutes already played (a chart opened mid-replay), instead of what queued while seeding
      this.pending = [];
      if (!r.error) for (const ev of r.catchUp(cut)) this.onEvent(ev);
      if (r.ended) this.setStatus({ state: "ended", detail: `replay of ${r.spec.date} reached the end of the day` });
    });
  }

  stop() {
    this.offHub?.();
    this.offReplay?.();
    for (const t of this.timers) clearInterval(t);
    this.listeners.clear();
  }

  on(fn: ChartListener): () => void {
    this.listeners.add(fn);
    return () => this.listeners.delete(fn);
  }

  /** Hands the watcher's Chart Analyst reply for this ticker to the tabs showing this chart. */
  pushAnalysis(a: ChartAnalysis) {
    this.emit("analysis", a);
  }

  private emit(event: Parameters<ChartListener>[0], data: unknown) {
    for (const fn of this.listeners) {
      try {
        fn(event, data);
      } catch {
        /* a closed tab */
      }
    }
  }

  private setStatus(s: ChartStatus) {
    this.status = s;
    this.emit("status", s);
  }

  snapshot(): ChartSnapshot {
    const from = Math.max(0, this.bars.length - SNAPSHOT_BARS);
    const emas = Object.fromEntries(EMA_PERIODS.map((p) => [p, this.emas[p].slice(from)])) as ChartSnapshot["emas"];
    return {
      sym: this.sym,
      tf: this.tf,
      bars: this.bars.slice(from),
      emas,
      status: this.status,
      frame: this.frame,
      mode: this.replay ? "replay" : "live",
      replay: this.replay?.spec ?? null,
      download: this.replay?.download ?? null,
    };
  }

  // ---- seeding ------------------------------------------------------------

  /** Load bars from Massive (all of them, or only those before `untilMs`) and compute the EMAs. */
  private async seed(untilMs?: number) {
    const { mult, span, lookbackDays } = CHART_TFS[this.tf];
    const to = new Date(untilMs ?? Date.now());
    const from = new Date(to.getTime() - lookbackDays * 86_400_000);
    this.setStatus({ state: "seeding", detail: `loading ${this.tf} bars from Massive` });
    try {
      let bars = await fetchBars(this.sym, mult, span, from, to);
      if (untilMs !== undefined) {
        const cut = Math.floor(untilMs / this.tfMs) * this.tfMs;
        bars = bars.filter((b) => b.t < cut);
      }
      this.applySeed(bars, "waiting for the stream");
    } catch (e) {
      this.setStatus({ state: "error", detail: `couldn't load bars: ${(e as Error).message}` });
    }
  }

  /** Take these bars as the chart's history and compute every EMA over them. */
  private applySeed(bars: Candle[], next: string) {
    this.bars = bars.slice(-MAX_BARS).map((b) => ({ t: b.t, o: b.o, h: b.h, l: b.l, c: b.c, v: b.v }));
    this.emas = { 5: [], 9: [], 21: [], 55: [], 200: [] };
    for (let i = 0; i < this.bars.length; i++) this.computeEma(i);
    this.vwap = null;
    this.dayVolume = null;
    this.frameSeq = 0;
    this.frame = null;
    const short = EMA_PERIODS.filter((p) => this.bars.length < p);
    this.setStatus({
      state: "waiting",
      detail:
        `seeded ${this.bars.length} ${this.tf} bars` +
        (short.length ? ` (too few for the ${short.join(", ")} EMA)` : "") +
        `; ${next}`,
    });
    this.emit("snapshot", this.snapshot());
  }

  /** EMA of bar i from bar i-1's EMA, seeded with the simple average of the first `p` closes. */
  private computeEma(i: number) {
    for (const p of EMA_PERIODS) {
      const line = this.emas[p];
      let v: number | null = null;
      if (i === p - 1) {
        let sum = 0;
        for (let j = 0; j < p; j++) sum += this.bars[j].c;
        v = sum / p;
      } else if (i >= p && line[i - 1] !== null && line[i - 1] !== undefined) {
        const k = 2 / (p + 1);
        v = this.bars[i].c * k + (line[i - 1] as number) * (1 - k);
      }
      line[i] = v;
    }
  }

  // ---- live ---------------------------------------------------------------

  private onEvent(ev: RawEvent) {
    if (ev.ev !== "A") return;
    if (this.seeding) {
      this.pending.push(ev);
      return;
    }
    const s = num(ev.s);
    const c = num(ev.c);
    if (s === undefined || c === undefined) return;
    const bucket = Math.floor(s / this.tfMs) * this.tfMs;
    const last = this.bars[this.bars.length - 1];

    if (!this.replay && last && bucket < last.t - REPLAY_GAP_BARS * this.tfMs) {
      // the stream is behind the seeded bars: a replay of an earlier day, so seed up to it
      this.pending = [ev];
      this.seeding = this.seed(s).finally(() => {
        this.seeding = null;
        const queued = this.pending;
        this.pending = [];
        for (const q of queued) this.onEvent(q);
      });
      return;
    }
    if (last && bucket < last.t) return; // a late second for a bar that's already closed

    const o = num(ev.o) ?? c;
    const h = num(ev.h) ?? c;
    const l = num(ev.l) ?? c;
    const v = num(ev.v) ?? 0;
    if (last && bucket === last.t) {
      last.h = Math.max(last.h, h);
      last.l = Math.min(last.l, l);
      last.c = c;
      last.v += v;
      this.replaced = true;
    } else {
      this.bars.push({ t: bucket, o, h, l, c, v });
      this.newBars.push(this.bars.length - 1);
      if (this.bars.length > MAX_BARS) this.trim();
    }
    this.computeEma(this.bars.length - 1);
    this.vwap = num(ev.a) ?? this.vwap;
    this.dayVolume = num(ev.av) ?? this.dayVolume;
    this.lastEventAt = num(ev.e) ?? s;
    this.dirty = true;
    if (this.status.state !== "live" && this.status.state !== "ended") this.setStatus({ state: "live", detail: this.liveDetail });
  }

  private trim() {
    const drop = this.bars.length - MAX_BARS;
    this.bars.splice(0, drop);
    for (const p of EMA_PERIODS) this.emas[p].splice(0, drop);
    this.newBars = this.newBars.map((i) => i - drop).filter((i) => i >= 0);
  }

  private emaAt(i: number): Record<EmaPeriod, number | null> {
    return Object.fromEntries(EMA_PERIODS.map((p) => [p, this.emas[p][i] ?? null])) as Record<EmaPeriod, number | null>;
  }

  /** Sends the page the bars that changed: new bars, and the forming bar. */
  private flushBar() {
    if (!this.dirty) return;
    this.dirty = false;
    const n = this.bars.length;
    const idx = new Set(this.newBars);
    // a bar that closed in this second had its final update before the next bar opened
    for (const i of this.newBars) if (i > 0) idx.add(i - 1);
    if (this.replaced || idx.size === 0) idx.add(n - 1);
    this.newBars = [];
    this.replaced = false;
    for (const i of [...idx].sort((a, b) => a - b)) {
      if (i < 0 || i >= n) continue;
      this.emit("bar", { bar: { ...this.bars[i] }, emas: this.emaAt(i) });
    }
  }

  private maybeFrame() {
    if (this.status.state !== "live" || !this.bars.length) return;
    const now = Date.now();
    if (now - this.lastFrameAt < FRAME_MS) return;
    this.lastFrameAt = now;
    const frame = this.buildFrame(this.frame);
    this.frame = frame;
    this.emit("frame", frame);
    getHub().publishJson?.(`chart.frame.${this.sym}`, frame); // missing on a hub from older code
  }

  // ---- frame ---------------------------------------------------------------

  /** The chart as the Frame Parser would read it off a TOS screenshot, plus the values as JSON. */
  private buildFrame(prev: ChartFrame | null): ChartFrame {
    const n = this.bars.length;
    const bar = this.bars[n - 1];
    const price = bar.c;
    const emas = this.emaAt(n - 1);
    const visible = this.bars.slice(-VISIBLE_BARS);
    const range = { low: Math.min(...visible.map((b) => b.l)), high: Math.max(...visible.map((b) => b.h)) };
    const prior = this.bars.slice(Math.max(0, n - 1 - VOLUME_AVG_BARS), n - 1);
    const avgVol = prior.length ? prior.reduce((a, b) => a + b.v, 0) / prior.length : null;
    const volRatio = avgVol ? bar.v / avgVol : null;
    const at = this.lastEventAt ?? bar.t;
    const secsIn = Math.max(0, Math.round((at - bar.t) / 1000));

    // top of the chart to the bottom: higher value first, price included
    const stackItems: { name: string; value: number }[] = [{ name: "price", value: price }];
    for (const p of EMA_PERIODS) if (emas[p] !== null) stackItems.push({ name: String(p), value: emas[p] as number });
    stackItems.sort((a, b) => b.value - a.value);
    const stack = stackItems.map((s) => s.name);

    const last5 = this.bars.slice(-5).map((b, i, arr) => ({
      color: (b.c > b.o ? "green" : b.c < b.o ? "red" : "doji") as ChartFrame["candles"][number]["color"],
      o: b.o,
      h: b.h,
      l: b.l,
      c: b.c,
      forming: i === arr.length - 1,
    }));

    const changes: string[] = [];
    if (!prev || prev.sym !== this.sym || prev.tf !== this.tf) changes.push("first frame");
    else {
      const d = price - prev.price;
      changes.push(d === 0 ? "price unchanged" : `price ${d > 0 ? "up" : "down"} ${fmtPrice(Math.abs(d))} to ${fmtPrice(price)}`);
      if (bar.t !== prev.bar.t) changes.push(`new ${this.tf} bar opened at ${etTime.format(bar.t).slice(0, 5)} ET`);
      const prevPos = new Map(prev.stack.map((s, i) => [s, i]));
      const pos = new Map(stack.map((s, i) => [s, i]));
      // every pair (price or EMA) whose top-to-bottom order flipped since the last frame
      const names = stack.filter((s) => prevPos.has(s));
      for (let a = 0; a < names.length; a++) {
        for (let b = a + 1; b < names.length; b++) {
          const x = names[a];
          const y = names[b];
          const nowAbove = (pos.get(x) as number) < (pos.get(y) as number);
          const wasAbove = (prevPos.get(x) as number) < (prevPos.get(y) as number);
          if (nowAbove === wasAbove) continue;
          // say it from price's side, or from the faster EMA's side: "price crossed below 9 EMA"
          const xFirst = x === "price" || (y !== "price" && Number(x) < Number(y));
          const [subj, other, above] = xFirst ? [x, y, nowAbove] : [y, x, !nowAbove];
          const label = (s: string) => (s === "price" ? "price" : `${s} EMA`);
          changes.push(`${label(subj)} crossed ${above ? "above" : "below"} ${label(other)}`);
        }
      }
      if (prev.volume.ratio !== null && volRatio !== null && prev.volume.ratio < 1 && volRatio >= 1 && bar.t === prev.bar.t)
        changes.push("forming bar's volume went above the recent average");
    }

    const emaText = stack
      .map((s) => (s === "price" ? `price (${fmtPrice(price)})` : `${s} (${fmtPrice(emas[Number(s) as EmaPeriod] as number)})`))
      .join(" > ");
    const transcript = [
      `SYMBOL: ${this.sym}`,
      `TICKER / TIMEFRAME: ${this.sym}, ${this.tf} bars, ${etTime.format(at)} ET, ${this.tf} bar forming (${secsIn}s in)`,
      `PRICE: last ${fmtPrice(price)} | O ${fmtPrice(bar.o)} H ${fmtPrice(bar.h)} L ${fmtPrice(bar.l)} C ${fmtPrice(bar.c)} | ` +
        `price axis range ${fmtPrice(range.low)} to ${fmtPrice(range.high)} (last ${visible.length} bars)`,
      `TEXT: VWAP ${this.vwap !== null ? fmtPrice(this.vwap) : "unreadable"} | day volume ${this.dayVolume !== null ? fmtVol(this.dayVolume) : "unreadable"} | ` +
        `EMA 5 ${fmtE(emas[5])}, 9 ${fmtE(emas[9])}, 21 ${fmtE(emas[21])}, 55 ${fmtE(emas[55])}, 200 ${fmtE(emas[200])} | source: ${this.replay ? `replay of ${this.replay.spec.date} from Massive aggregates` : "Massive stream"} (computed, not read from a screenshot)`,
      `CANDLES: last ${last5.length}, oldest first: ` +
        last5.map((c) => `${c.color}${c.forming ? " (forming)" : ""} O ${fmtPrice(c.o)} C ${fmtPrice(c.c)}`).join("; "),
      `EMAS: ${emaText}`,
      `VOLUME: forming bar ${fmtVol(bar.v)}` +
        (avgVol !== null && volRatio !== null
          ? ` vs ${VOLUME_AVG_BARS}-bar average ${fmtVol(avgVol)}: ${volRatio >= 1 ? "above" : "below"} recent bars (${volRatio.toFixed(2)}x)`
          : ", too few bars for an average"),
      `CHANGE: ${changes.join("; ")}`,
    ].join("\n");

    return {
      seq: ++this.frameSeq,
      sym: this.sym,
      tf: this.tf,
      at,
      built: Date.now(),
      price,
      bar: { ...bar },
      secsIntoBar: secsIn,
      range,
      vwap: this.vwap,
      dayVolume: this.dayVolume,
      emas,
      stack,
      candles: last5,
      volume: { bar: bar.v, avg: avgVol, ratio: volRatio },
      changes,
      transcript,
    };
  }
}

function fmtE(v: number | null): string {
  return v === null ? "n/a" : fmtPrice(v);
}

// ---- charts shared by every tab and the watcher ------------------------------

class LiveCharts {
  private charts = new Map<string, LiveChart>();
  /** the chart opened most recently in a tab; the watcher follows it when it doesn't name a ticker */
  active: { sym: string; tf: ChartTf; replay: ReplaySpec | null } | null = null;
  /** market-closed replays, shared by the charts of one ticker and spec (all timeframes) */
  private sessions = new Map<string, ReplaySession>();
  /** the watcher's recent replies, newest first, per "SYM|kind" */
  private analyses = new Map<string, ChartAnalysis[]>();

  constructor() {
    setInterval(() => this.sweep(), 30_000);
  }

  /** Get (or open) a chart and hold it open until release(). */
  acquire(sym: string, tf: ChartTf, fromTab: boolean, replay: ReplaySpec | null = null): LiveChart {
    const chart = this.peek(sym, tf, replay);
    chart.refs++;
    if (fromTab) this.active = { sym, tf, replay };
    return chart;
  }

  release(chart: LiveChart) {
    chart.refs = Math.max(0, chart.refs - 1);
    chart.lastUsed = Date.now();
  }

  /** Get (or open) a chart without holding it; it closes after IDLE_MS unless used again. */
  peek(sym: string, tf: ChartTf, replay: ReplaySpec | null = null): LiveChart {
    const key = chartKey(sym, tf, replay);
    let chart = this.charts.get(key);
    if (!chart) {
      let session: ReplaySession | null = null;
      if (replay) {
        const sk = `${sym}|${replayKey(replay)}`;
        session = this.sessions.get(sk) ?? null;
        if (!session) this.sessions.set(sk, (session = new ReplaySession(sym, replay)));
        session.refs++;
      }
      chart = new LiveChart(sym, tf, session);
      this.charts.set(key, chart);
      chart.start();
    }
    chart.lastUsed = Date.now();
    return chart;
  }

  /** Keep a Chart Analyst reply from the watcher and send it to every open chart of that ticker. */
  addAnalysis(a: ChartAnalysis) {
    const key = `${a.sym}|${a.kind}`;
    this.analyses.set(key, [a, ...(this.analyses.get(key) ?? [])].slice(0, MAX_ANALYSES));
    for (const c of this.charts.values()) if (c.sym === a.sym) c.pushAnalysis(a);
  }

  analysesFor(sym: string): ChartAnalysis[] {
    return (["final", "chart", "news_alert"] as const).flatMap((k) => this.analyses.get(`${sym}|${k}`) ?? []).sort((a, b) => b.at - a.at);
  }

  private sweep() {
    const now = Date.now();
    for (const [key, c] of this.charts) {
      if (c.refs === 0 && now - c.lastUsed > IDLE_MS) {
        c.stop();
        this.charts.delete(key);
        const r = c.replay;
        if (r && --r.refs <= 0) {
          r.stop();
          this.sessions.delete(r.key);
        }
      }
    }
  }
}

// One set per server process, kept across dev hot reloads.
const g = globalThis as unknown as { __liveCharts?: LiveCharts };
export function getLiveCharts(): LiveCharts {
  g.__liveCharts ??= new LiveCharts();
  return g.__liveCharts;
}

function chartKey(sym: string, tf: ChartTf, replay: ReplaySpec | null): string {
  return `${sym}|${tf}|${replay ? replayKey(replay) : "live"}`;
}
