/**
 * Market-closed replay for the live chart: one ticker, one start date and time (ET), one speed.
 *
 * - Download: the ticker's 1m, 5m, 15m, 30m and 1h aggregates come from Massive, one timeframe
 *   after another, reaching back far enough for the 200 EMA (see CHART_TFS). Progress goes to the
 *   page (the Agents panel shows it) as each timeframe finishes.
 * - Play (per second, the default): the start day's 1-second aggregates are downloaded too, and
 *   played on a clock that starts at the chosen time and runs at `speed` x real time: every 250 ms
 *   each second-bar whose time the clock has passed goes to the charts, the same shape and pace as
 *   the live per-second socket (A.*). Seconds with no trades send nothing, as on the socket.
 * - Play (fallback, when Massive has no 1-second bars for the day): the start day's 1-minute bars from the chosen time on are
 *   handed to the charts in the same shape as the socket's `A` events (with the day's running VWAP
 *   and volume). Each minute goes out in STEPS_PER_MIN steps (open, first extreme, second extreme,
 *   close, each with its share of the volume), one step every 60 / speed / STEPS_PER_MIN seconds,
 *   so the forming bar moves the way it does on the live chart. The order of the extremes is a
 *   guess from the bar's direction; the minute's open, high, low, close and volume are exact.
 *   Each chart folds the steps into its own timeframe, so the 5m..1h charts build their bars from
 *   the same minutes, exactly as they do from the live socket.
 * - A chart opened mid-replay (another timeframe) is caught up at once to the current minute.
 */
import { fetchBars } from "./bars";
import { CHART_TFS, TF_ORDER, type ChartTf } from "./timeframes";
import type { Candle, DownloadState, RawEvent } from "./types";

export interface ReplaySpec {
  date: string; // YYYY-MM-DD, ET
  time: string; // HH:MM, ET
  speed: number; // 1 = one 1m bar a minute
}

export const SPEEDS = [1, 5, 15, 60] as const;
export const replayKey = (s: ReplaySpec) => `${s.date}T${s.time}x${s.speed}`;

const DATE = /^\d{4}-\d{2}-\d{2}$/;
const TIME = /^\d{2}:\d{2}$/;

/** A replay spec from query params, or an error message. */
export function parseReplay(date: string | null, time: string | null, speed: string | null): ReplaySpec | string {
  if (!date || !DATE.test(date)) return "pick a replay date";
  if (!time || !TIME.test(time)) return "pick a replay time";
  const sp = Number(speed ?? 1);
  if (!(SPEEDS as readonly number[]).includes(sp)) return "bad replay speed";
  if (etToMs(date, time) > Date.now()) return "the replay start is in the future";
  return { date, time, speed: sp };
}

/** Minutes ET is behind UTC on that instant (240 in summer, 300 in winter). */
function etOffsetMin(ms: number): number {
  const parts = Object.fromEntries(
    new Intl.DateTimeFormat("en-US", { timeZone: "America/New_York", hourCycle: "h23", year: "numeric", month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit" })
      .formatToParts(new Date(ms))
      .map((p) => [p.type, p.value]),
  );
  const asUtc = Date.UTC(+parts.year, +parts.month - 1, +parts.day, +parts.hour, +parts.minute);
  return Math.round((ms - asUtc) / 60_000);
}

/** "2026-11-27", "09:30" in New York -> epoch ms. */
export function etToMs(date: string, time: string): number {
  const [y, m, d] = date.split("-").map(Number);
  const [h, mi] = time.split(":").map(Number);
  const guess = Date.UTC(y, m - 1, d, h, mi);
  return guess + etOffsetMin(guess) * 60_000;
}

const STEPS_PER_MIN = 4;
const TICK_MS = 250; // how often the per-second clock hands out due seconds

type ReplayListener = (event: "download" | "bar" | "end", data: unknown) => void;

export class ReplaySession {
  readonly key: string;
  readonly startMs: number;
  readonly dayStartMs: number; // 04:00 ET of the start day (pre-market open)
  readonly dayEndMs: number; // 20:00 ET (after-hours close)
  download: DownloadState;
  ready: Promise<void>;
  error: string | null = null;
  ended = false;
  refs = 0;

  private data: Partial<Record<ChartTf | "1s", Candle[]>> = {};
  private day: RawEvent[] = []; // the start day's steps (STEPS_PER_MIN per 1m bar) as socket-style events
  private pos = 0; // next index of `day` to play
  private perSecond = false; // `day` holds 1-second bars (played on a clock), not 1-minute steps
  private timer: ReturnType<typeof setInterval> | null = null;
  private listeners = new Set<ReplayListener>();

  constructor(
    readonly sym: string,
    readonly spec: ReplaySpec,
  ) {
    this.key = `${sym}|${replayKey(spec)}`;
    this.startMs = etToMs(spec.date, spec.time);
    this.dayStartMs = etToMs(spec.date, "04:00");
    this.dayEndMs = etToMs(spec.date, "20:00");
    this.download = Object.fromEntries([...TF_ORDER, "1s"].map((tf) => [tf, { state: "waiting", bars: 0 }])) as DownloadState;
    this.ready = this.load();
  }

  on(fn: ReplayListener): () => void {
    this.listeners.add(fn);
    return () => this.listeners.delete(fn);
  }

  private emit(event: Parameters<ReplayListener>[0], data: unknown) {
    for (const fn of this.listeners) {
      try {
        fn(event, data);
      } catch {
        /* a closed chart */
      }
    }
  }

  private async load() {
    // the day after the start, so every bar of the start day (to 20:00 ET) is included
    const to = new Date(this.dayEndMs + 86_400_000);
    for (const tf of TF_ORDER) {
      const { mult, span, lookbackDays } = CHART_TFS[tf];
      this.download[tf] = { state: "downloading", bars: 0 };
      this.emit("download", this.download);
      try {
        const bars = await fetchBars(this.sym, mult, span, new Date(this.startMs - lookbackDays * 86_400_000), to);
        this.data[tf] = bars.filter((b) => b.t < this.dayEndMs);
        this.download[tf] = { state: "done", bars: this.data[tf].length };
      } catch (e) {
        this.download[tf] = { state: "error", bars: 0, detail: (e as Error).message };
        this.error ??= `couldn't download ${tf} bars: ${(e as Error).message}`;
      }
      this.emit("download", this.download);
    }
    // the day's 1-second bars: what the live socket sends, so the replay moves like it
    this.download["1s"] = { state: "downloading", bars: 0 };
    this.emit("download", this.download);
    try {
      const day = new Date(this.dayStartMs);
      const secs = (await fetchBars(this.sym, 1, "second", day, day)).filter((b) => b.t >= this.dayStartMs && b.t < this.dayEndMs);
      this.data["1s"] = secs;
      this.download["1s"] = secs.length
        ? { state: "done", bars: secs.length }
        : { state: "error", bars: 0, detail: "no 1-second bars; playing 1-minute bars in steps" };
    } catch (e) {
      this.download["1s"] = { state: "error", bars: 0, detail: `${(e as Error).message}; playing 1-minute bars in steps` };
    }
    this.emit("download", this.download);
    if (this.data["1s"]?.length) this.buildSeconds();
    else this.buildDay();
    if (!this.error && this.pos >= this.day.length) this.error = `no bars for ${this.sym} on ${this.spec.date} after ${this.spec.time} ET`;
    if (!this.error) this.play();
  }

  /** The start day's 1-second bars as `A` events with the day's running VWAP and volume, like the socket. */
  private buildSeconds() {
    let vol = 0;
    let dollars = 0;
    this.day = (this.data["1s"] ?? []).map((b) => {
      vol += b.v;
      dollars += (b.vw ?? (b.h + b.l + b.c) / 3) * b.v;
      return { ev: "A", sym: this.sym, s: b.t, e: b.t + 1000, o: b.o, h: b.h, l: b.l, c: b.c, v: b.v, a: vol ? dollars / vol : b.c, av: vol };
    });
    this.perSecond = true;
    this.pos = this.day.findIndex((ev) => (ev.s as number) >= this.startMs);
    if (this.pos < 0) this.pos = this.day.length;
  }

  /** Fallback: the start day's 1m bars as `A` events in steps, with the day's running VWAP and volume. */
  private buildDay() {
    const minutes = (this.data["1m"] ?? []).filter((b) => b.t >= this.dayStartMs && b.t < this.dayEndMs);
    let vol = 0;
    let dollars = 0;
    this.day = minutes.flatMap((b) => {
      const vwapBefore = vol ? dollars / vol : b.o;
      const volBefore = vol;
      vol += b.v;
      dollars += (b.vw ?? (b.h + b.l + b.c) / 3) * b.v;
      const vwapAfter = vol ? dollars / vol : b.c;
      // open -> nearer extreme first (low first on an up bar) -> other extreme -> close
      const path = b.c >= b.o ? [b.o, b.l, b.h, b.c] : [b.o, b.h, b.l, b.c];
      const share = b.v / STEPS_PER_MIN;
      return path.map((p, i) => {
        const done = (i + 1) / STEPS_PER_MIN;
        const prev = i === 0 ? b.o : path[i - 1];
        return {
          ev: "A", sym: this.sym, s: b.t, e: b.t + Math.round(60_000 * done),
          o: b.o, h: Math.max(prev, p), l: Math.min(prev, p), c: p, v: share,
          a: vwapBefore + (vwapAfter - vwapBefore) * done, av: volBefore + b.v * done,
        };
      });
    });
    this.pos = this.day.findIndex((ev) => (ev.s as number) >= this.startMs);
    if (this.pos < 0) this.pos = this.day.length;
  }

  private play() {
    if (this.perSecond) {
      // a market clock from the start time at `speed` x; each tick sends the seconds it has passed
      const real0 = Date.now();
      const tick = () => {
        const clock = this.startMs + (Date.now() - real0) * this.spec.speed;
        while (this.pos < this.day.length && (this.day[this.pos].s as number) <= clock) this.emit("bar", this.day[this.pos++]);
        if (this.pos >= this.day.length) {
          this.ended = true;
          this.emit("end", null);
          this.stop();
        }
      };
      setTimeout(tick, 50);
      this.timer = setInterval(tick, TICK_MS);
      return;
    }
    const step = () => {
      if (this.pos >= this.day.length) {
        this.ended = true;
        this.emit("end", null);
        this.stop();
        return;
      }
      this.emit("bar", this.day[this.pos++]);
    };
    // the first step goes out at once (after the charts have seeded), so the chart moves right away
    setTimeout(step, 50);
    this.timer = setInterval(step, 60_000 / this.spec.speed / STEPS_PER_MIN);
  }

  stop() {
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
  }

  /** History for a chart: its timeframe's bars that closed before `cut`. */
  history(tf: ChartTf, cut: number): Candle[] {
    return (this.data[tf] ?? []).filter((b) => b.t < cut);
  }

  /** Minutes from `cut` up to the replay's current minute, to catch a newly opened chart up. */
  catchUp(cut: number): RawEvent[] {
    return this.day.slice(0, this.pos).filter((ev) => (ev.s as number) >= cut);
  }

  /** Where the replay is, for the chart's status line. */
  get playedTo(): number | null {
    return this.pos > 0 ? (this.day[this.pos - 1].s as number) : null;
  }
}
