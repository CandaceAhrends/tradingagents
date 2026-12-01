"use client";

import { useEffect, useMemo, useRef, useState, type ReactNode } from "react";

import type { Candle, ChartAnalysis, ChartBarUpdate, ChartFrame, ChartSnapshot, ChartStatus, DownloadState, EmaPeriod, PaperSnapshot } from "@/lib/types";
import { SpeakButton } from "./speak";

/** A market-closed replay: this day (ET) from this time, at this speed (1 = one 1m bar a minute). */
export interface ReplaySpec {
  date: string;
  time: string;
  speed: number;
}

/**
 * Live chart for the selected ticker, at the top of the Agents panel. It replaces the
 * old five-timeframe candle chart. One ticker at a time: the server (lib/livechart.ts) seeds the
 * 5, 9, 21, 55 and 200 EMAs from Massive's recent bars, then keeps the bars and EMAs moving from
 * the Rust ingester's stream. The lines use the TOS chart's colors. The watcher gets this chart as
 * text frames (GET /api/live-chart/frame), in the same shape as its Frame Parser's TOS reading.
 */

const TIMEFRAMES = ["1m", "5m", "15m", "30m", "1h"] as const;
type Tf = (typeof TIMEFRAMES)[number];
const MAX_CLIENT_BARS = 2000;
const PERIODS: EmaPeriod[] = [5, 9, 21, 55, 200];

// the TOS chart's lines (see watcher/agents/config.py EMA_LEGEND)
const EMA_STYLE: Record<EmaPeriod, { color: string; width: number; dash?: string; label: string }> = {
  5: { color: "#d4d4d8", width: 2, label: "light grey" },
  9: { color: "#22d3ee", width: 2, label: "cyan" },
  21: { color: "#f472b6", width: 1.5, dash: "6 4", label: "dashed pink" },
  55: { color: "#d97706", width: 2.5, dash: "1 5", label: "orange dots" },
  200: { color: "#f9a8d4", width: 1, label: "thin pink" },
};

type Emas = Record<EmaPeriod, (number | null)[]>;
interface ChartState {
  key: string | null;
  bars: Candle[];
  emas: Emas;
  status: ChartStatus;
  frame: ChartFrame | null;
  analyses: ChartAnalysis[]; // the watcher's Chart Analyst replies for this ticker, newest first
  download: DownloadState | null; // replay only: bar downloads from Massive
  conn: "connecting" | "open" | "retrying";
}
const emptyEmas = (): Emas => ({ 5: [], 9: [], 21: [], 55: [], 200: [] });
const idle: ChartState = { key: null, bars: [], emas: emptyEmas(), status: { state: "seeding", detail: "" }, frame: null, analyses: [], download: null, conn: "connecting" };

function applyBar(s: ChartState, u: ChartBarUpdate): ChartState {
  const bars = [...s.bars];
  const emas = { ...s.emas };
  for (const p of PERIODS) emas[p] = [...emas[p]];
  let i = bars.length - 1;
  while (i >= 0 && bars[i].t > u.bar.t) i--;
  if (i >= 0 && bars[i].t === u.bar.t) {
    bars[i] = u.bar;
    for (const p of PERIODS) emas[p][i] = u.emas[p];
  } else if (i === bars.length - 1) {
    bars.push(u.bar);
    for (const p of PERIODS) emas[p].push(u.emas[p]);
  } else {
    return s; // an old bar the page no longer has
  }
  const drop = Math.max(0, bars.length - MAX_CLIENT_BARS);
  if (drop) {
    bars.splice(0, drop);
    for (const p of PERIODS) emas[p].splice(0, drop);
  }
  return { ...s, bars, emas };
}

/** Newest first: 40 desk reads, plus the 10 newest news alerts (so a minute-by-minute read doesn't push an alert out). */
function keepRecent(list: ChartAnalysis[]): ChartAnalysis[] {
  const alerts = list.filter((a) => a.kind === "news_alert").slice(0, 10);
  const rest = list.filter((a) => a.kind !== "news_alert").slice(0, 40);
  return [...alerts, ...rest].sort((a, b) => b.at - a.at);
}

function useLiveChart(sym: string | null, tf: Tf, replay: ReplaySpec | null): ChartState {
  const [state, setState] = useState<ChartState>(idle);
  const rq = replay ? `&replay=${replay.date}&time=${replay.time}&speed=${replay.speed}` : "";
  const key = sym ? `${sym}|${tf}${rq}` : null;

  useEffect(() => {
    if (!sym) return;
    const k = `${sym}|${tf}${rq}`;
    const es = new EventSource(`/api/live-chart?sym=${encodeURIComponent(sym)}&tf=${tf}${rq}`);
    const on = <T,>(name: string, fn: (s: ChartState, d: T) => ChartState) =>
      es.addEventListener(name, (e) => {
        const data = JSON.parse((e as MessageEvent).data) as T;
        setState((s) => fn(fresh(s), data));
      });
    // a new ticker or timeframe starts from an empty chart; the snapshot fills it
    const fresh = (s: ChartState): ChartState => (s.key === k ? s : { ...idle, key: k });
    es.onopen = () => setState((s) => ({ ...fresh(s), conn: "open" }));
    es.onerror = () => setState((s) => ({ ...fresh(s), conn: "retrying" }));
    on<ChartSnapshot>("snapshot", (s, snap) => ({ ...s, bars: snap.bars, emas: snap.emas, status: snap.status, frame: snap.frame, download: snap.download }));
    on<DownloadState>("download", (s, download) => ({ ...s, download }));
    on<ChartBarUpdate>("bar", applyBar);
    on<ChartStatus>("status", (s, status) => ({ ...s, status }));
    on<ChartFrame>("frame", (s, frame) => ({ ...s, frame }));
    on<ChartAnalysis[]>("analyses", (s, analyses) => ({ ...s, analyses }));
    on<ChartAnalysis>("analysis", (s, a) => ({ ...s, analyses: keepRecent([a, ...s.analyses.filter((x) => x.id !== a.id)]) }));
    return () => es.close();
  }, [sym, tf, rq]);

  return state.key === key ? state : { ...idle, key };
}

const etTime = new Intl.DateTimeFormat("en-US", { timeZone: "America/New_York", hour12: false, hour: "2-digit", minute: "2-digit" });
const etDay = new Intl.DateTimeFormat("en-US", { timeZone: "America/New_York", month: "short", day: "numeric" });

function price(v: number): string {
  return v >= 1 ? v.toFixed(2) : v.toFixed(4);
}
function vol(v: number): string {
  return v >= 1e6 ? `${(v / 1e6).toFixed(2)}M` : v >= 1e3 ? `${(v / 1e3).toFixed(1)}K` : String(Math.round(v));
}

const W = 1000;
const H = 240;
const PAD_R = 64; // price axis and EMA tags
const PAD_B = 18; // time axis
const VOL_H = 36; // volume strip

function Plot({ bars, emas, multiDay }: { bars: Candle[]; emas: Emas; multiDay: boolean }) {
  const [hover, setHover] = useState<number | null>(null);
  const n = bars.length;
  const geo = useMemo(() => {
    let lo = Math.min(...bars.map((c) => c.l));
    let hi = Math.max(...bars.map((c) => c.h));
    // keep EMAs that sit just outside the candles on screen, like TOS's auto-fit, but not far-away ones
    const span0 = hi - lo || hi * 0.01 || 1;
    for (const p of PERIODS)
      for (const v of emas[p]) {
        if (v === null) continue;
        if (v < lo && v > lo - span0 * 0.5) lo = v;
        if (v > hi && v < hi + span0 * 0.5) hi = v;
      }
    const span = hi - lo || hi * 0.01 || 1;
    const top = hi + span * 0.05;
    const bot = lo - span * 0.05;
    const plotH = H - PAD_B - VOL_H - 4;
    const y = (p: number) => ((top - p) / (top - bot)) * plotH;
    const step = (W - PAD_R) / n;
    const vmax = Math.max(...bars.map((c) => c.v)) || 1;
    const ticks = [0, 0.25, 0.5, 0.75, 1].map((f) => bot + (top - bot) * f);
    return { y, step, vmax, ticks, plotH, top, bot };
  }, [bars, emas, n]);
  const { y, step, vmax, ticks, plotH, top, bot } = geo;
  const body = Math.max(1, step * 0.65);
  const labelEvery = Math.ceil(n / 6);
  const label = (t: number) => (multiDay ? `${etDay.format(t)} ${etTime.format(t)}` : etTime.format(t));
  // zooming while the mouse is over the chart can leave the hover index past the shorter window
  const shown = hover !== null && hover >= 0 && hover < n ? hover : n - 1;
  const last = bars[n - 1];

  const candles = useMemo(
    () =>
      bars.map((c, i) => {
        const x = i * step + step / 2;
        const color = c.c >= c.o ? "#34d399" : "#fb7185";
        const vh = (c.v / vmax) * VOL_H;
        return (
          <g key={c.t}>
            <rect x={x - body / 2} y={H - PAD_B - vh} width={body} height={vh} fill="#7dd3fc" opacity={0.35} />
            <line x1={x} x2={x} y1={y(c.h)} y2={y(c.l)} stroke={color} strokeWidth={1} vectorEffect="non-scaling-stroke" />
            <rect x={x - body / 2} y={y(Math.max(c.o, c.c))} width={body} height={Math.max(1, Math.abs(y(c.o) - y(c.c)))} fill={color} />
            {i % labelEvery === 0 && (
              <text x={x} y={H - 4} fontSize="10" fill="#71717a" textAnchor="middle" fontFamily="var(--font-geist-mono)">
                {label(c.t)}
              </text>
            )}
          </g>
        );
      }),
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [bars, step, body, y, vmax, labelEvery, multiDay],
  );

  const lines = PERIODS.map((p) => {
    const pts: string[] = [];
    emas[p].forEach((v, i) => {
      if (v !== null) pts.push(`${(i * step + step / 2).toFixed(1)},${y(v).toFixed(1)}`);
    });
    const s = EMA_STYLE[p];
    return (
      <polyline
        key={p}
        points={pts.join(" ")}
        fill="none"
        stroke={s.color}
        strokeWidth={s.width}
        strokeDasharray={s.dash}
        strokeLinecap="round"
        vectorEffect="non-scaling-stroke"
      />
    );
  });

  // colored price tags on the right axis, like TOS, for EMAs inside the visible range
  const tags = [
    ...PERIODS.map((p) => ({ key: String(p), v: emas[p][n - 1], color: EMA_STYLE[p].color, text: "#09090b" })),
    { key: "price", v: last.c, color: last.c >= last.o ? "#34d399" : "#fb7185", text: "#09090b" },
  ].filter((t): t is { key: string; v: number; color: string; text: string } => t.v !== null && t.v <= top && t.v >= bot);

  return (
    <div className="relative h-full">
      <div className="pointer-events-none absolute top-0 left-1 z-10 font-mono text-[10.5px] text-zinc-400 tabular-nums">
        {label(bars[shown].t)} · O {price(bars[shown].o)} H {price(bars[shown].h)} L {price(bars[shown].l)}{" "}
        <span className={bars[shown].c >= bars[shown].o ? "text-emerald-400" : "text-rose-400"}>C {price(bars[shown].c)}</span> · V {vol(bars[shown].v)}
        <span className="ml-2">
          {PERIODS.map((p) => (
            <span key={p} className="mr-2" style={{ color: EMA_STYLE[p].color }}>
              {p} {emas[p][shown] !== null ? price(emas[p][shown] as number) : "–"}
            </span>
          ))}
        </span>
      </div>
      <svg
        viewBox={`0 0 ${W} ${H}`}
        preserveAspectRatio="none"
        className="h-full w-full"
        onMouseLeave={() => setHover(null)}
        onMouseMove={(e) => {
          const r = e.currentTarget.getBoundingClientRect();
          const i = Math.floor((((e.clientX - r.left) / r.width) * W) / step);
          setHover(i >= 0 && i < n ? i : null);
        }}
      >
        {ticks.map((p, i) => (
          <g key={i}>
            <line x1={0} x2={W - PAD_R} y1={y(p)} y2={y(p)} stroke="rgba(255,255,255,0.06)" />
            <text x={W - PAD_R + 6} y={y(p) + 3} fontSize="10" fill="#52525b" fontFamily="var(--font-geist-mono)">
              {price(p)}
            </text>
          </g>
        ))}
        {candles}
        {lines}
        {hover !== null && hover < n && (
          <line x1={hover * step + step / 2} x2={hover * step + step / 2} y1={0} y2={plotH} stroke="rgba(255,255,255,0.25)" strokeDasharray="3 3" />
        )}
        {tags.map((t) => (
          <g key={t.key}>
            <rect x={W - PAD_R + 2} y={y(t.v) - 6} width={PAD_R - 4} height={12} rx={2} fill={t.color} />
            <text x={W - PAD_R + 6} y={y(t.v) + 3.5} fontSize="10" fill={t.text} fontFamily="var(--font-geist-mono)">
              {price(t.v)}
            </text>
          </g>
        ))}
      </svg>
    </div>
  );
}

const STATE_STYLE: Record<ChartStatus["state"], string> = {
  seeding: "text-amber-300",
  waiting: "text-amber-300",
  live: "text-emerald-400",
  ended: "text-zinc-400",
  error: "text-rose-300",
};

const clock = new Intl.DateTimeFormat("en-US", { hour: "numeric", minute: "2-digit", second: "2-digit" });
const TREND_STYLE: Record<string, string> = { uptrend: "text-emerald-400", downtrend: "text-rose-400" };

const VERDICT_TONE: Record<string, string> = {
  BUY: "border-emerald-400/40 text-emerald-300",
  SELL: "border-rose-400/40 text-rose-300",
  HOLD: "border-amber-400/40 text-amber-200",
};
const BIAS_TONE: [RegExp, string][] = [
  [/^BIAS:\s*bullish/i, "border-emerald-400/40 bg-emerald-400/[0.06]"],
  [/^BIAS:\s*bearish/i, "border-rose-400/40 bg-rose-400/[0.06]"],
];

/** One titled section of the Agents panel's accordion. */
export interface DeskItem {
  key: string;
  title: string;
  /** one line shown while the section is folded */
  summary: string;
  meta?: string;
  /** border/background classes that tint the section, e.g. by the final reasoning's bias */
  tone?: string;
  badges?: ReactNode;
  body: ReactNode;
  /** the section's text, for its speak button */
  speech?: string;
}

const firstLineOf = (t: string) => t.split("\n").map((l) => l.trim()).find(Boolean) ?? "";

/**
 * The chart desk for the selected ticker, as sections of the Agents panel's accordion: the Final
 * Reasoner's read (chart reads + higher timeframe + news + the scanner desk's call), the Chart
 * Analyst's latest one-minute read, the news summary, and earlier replies.
 */
export function chartDeskItems(sym: string, analyses: ChartAnalysis[]): DeskItem[] {
  const finals = analyses.filter((a) => a.kind === "final" && a.analysis);
  const reads = analyses.filter((a) => a.kind === "chart");
  const alerts = analyses.filter((a) => a.kind === "news_alert" && a.alert);
  const final = finals[0];
  const read = reads.find((a) => a.analysis);
  const newestRead = reads[0];
  const trends = (final ?? read)?.technicals;
  const tone = final ? BIAS_TONE.find(([re]) => re.test(final.analysis.trim()))?.[1] : undefined;
  const badges = (
    <>
      {trends &&
        Object.entries(trends).map(([k, v]) => (
          <span key={k} className="rounded border border-white/10 px-1.5 font-mono text-[10px] text-zinc-400">
            {k === "year_ema" ? "1Y" : k === "four_hour_ema" ? "4H" : k} <span className={TREND_STYLE[v] ?? "text-zinc-300"}>{v}</span>
          </span>
        ))}
      {final?.deskVerdict && (
        <span className={`rounded border px-1.5 font-mono text-[10px] ${VERDICT_TONE[final.deskVerdict] ?? "border-white/10 text-zinc-300"}`} title="The scanner agents' call the final reasoning weighed">
          scanner {final.deskVerdict}
        </span>
      )}
    </>
  );
  const items: DeskItem[] = [
    {
      key: "desk:final",
      title: "Final reasoning",
      summary: final ? firstLineOf(final.analysis) : "not yet",
      meta: final ? `${clock.format(final.at)}${final.why ? ` · ${final.why}` : ""}` : undefined,
      tone,
      badges,
      speech: final?.analysis,
      body: final ? (
        <pre className="font-sans text-sm leading-relaxed whitespace-pre-wrap text-zinc-100">{final.analysis}</pre>
      ) : (
        <p className="text-xs text-zinc-500">
          Not yet. It runs after the first chart read, then whenever the news or the scanner agents&apos; call changes, and at least every 15
          minutes. Start the watcher with <code className="font-mono text-zinc-400">CHART_SOURCE=live python3 main.py</code>.
        </p>
      ),
    },
    {
      key: "desk:read",
      title: "Chart read · every minute",
      summary: read ? firstLineOf(read.analysis) : `no chart read for ${sym} yet`,
      speech: read?.analysis,
      meta: read ? `frame #${read.frame} · ${clock.format(read.at)}${newestRead?.skipped ? ` · last skipped: ${newestRead.skipped}` : ""}` : undefined,
      body: read ? (
        <pre className="font-sans text-[13px] leading-relaxed whitespace-pre-wrap text-zinc-200">{read.analysis}</pre>
      ) : (
        <p className="text-xs text-zinc-500">No chart read for {sym} yet.</p>
      ),
    },
  ];
  if (final?.newsSummary)
    items.push({
      key: "desk:news",
      title: "News · every 15 minutes",
      summary: firstLineOf(final.newsSummary),
      speech: final.newsSummary,
      body: <pre className="font-sans text-[13px] leading-relaxed whitespace-pre-wrap text-zinc-300">{final.newsSummary}</pre>,
    });
  if (alerts.length)
    items.push({
      key: "desk:alerts",
      title: "News alerts",
      summary: `${alerts[0].alert!.level === "alert" ? "ALERT" : "worth a look"}: ${alerts[0].alert!.headline}`,
      meta: clock.format(alerts[0].at),
      tone: alerts[0].alert!.level === "alert" ? "border-amber-400/50 bg-amber-400/[0.07]" : undefined,
      speech: `${alerts[0].alert!.headline}. ${alerts[0].alert!.reason}`,
      body: (
        <div className="text-xs text-zinc-300">
          {alerts.map((a) => (
            <div key={a.id} className="mb-2 border-b border-white/5 pb-1">
              <div className="text-[10.5px] text-zinc-500">
                {a.alert!.level === "alert" ? "ALERT" : "Worth a look"} · {clock.format(a.at)}
                {a.alert!.publisher ? ` · ${a.alert!.publisher}` : ""}
              </div>
              <div className="font-medium text-zinc-100">
                {a.alert!.url ? (
                  <a href={a.alert!.url} target="_blank" rel="noreferrer" className="hover:underline">
                    {a.alert!.headline}
                  </a>
                ) : (
                  a.alert!.headline
                )}
              </div>
              <div>{a.alert!.reason}</div>
            </div>
          ))}
        </div>
      ),
    });
  const earlier = [...finals.slice(1), ...reads.filter((a) => a.analysis && a !== read)].sort((a, b) => b.at - a.at);
  if (earlier.length)
    items.push({
      key: "desk:earlier",
      title: "Earlier desk reads",
      summary: `${earlier.length} earlier`,
      body: (
        <div className="text-xs text-zinc-400">
          {earlier.map((a) => (
            <div key={a.id} className="mb-2 border-b border-white/5 pb-1">
              <div className="flex items-center gap-1 text-[10.5px] text-zinc-500">
                {a.kind === "final" ? "Final reasoning" : `Chart read, frame #${a.frame}`} · {clock.format(a.at)}
                <SpeakButton text={a.analysis} />
              </div>
              <pre className="font-sans whitespace-pre-wrap">{a.analysis}</pre>
            </div>
          ))}
        </div>
      ),
    });
  return items;
}

/**
 * Order strip under the chart, laid out like TOS's Active Trader: Sell and Buy side by side, the
 * quantity, Flat and Reverse, then this ticker's position and P&L, then the whole account's.
 * Paper trading only: fills go to the in-memory account in ai-agents (trader/trade_execution.py) at
 * the chart's last price, through /api/trade. Restarting ai-agents starts the account over.
 * Selling with no position opens a short; an order bigger than the position flips it.
 */
const POLL_MS = 1000;

function money(v: number) {
  return `${v < 0 ? "-" : v > 0 ? "+" : ""}$${Math.abs(v).toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;
}
const pnlColor = (v: number) => (v > 0 ? "text-emerald-300" : v < 0 ? "text-rose-300" : "text-zinc-200");
const fillTime = new Intl.DateTimeFormat("en-US", { timeZone: "America/New_York", hour: "2-digit", minute: "2-digit", second: "2-digit", hour12: false });

function TradeBar({ sym, last, replay }: { sym: string; last: number | null; replay: boolean }) {
  const [qty, setQty] = useState(100);
  const [snap, setSnap] = useState<PaperSnapshot | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  const lastRef = useRef(last);
  useEffect(() => {
    lastRef.current = last;
  }, [last]);

  // poll the account, marking this ticker at the chart's price; refetch at once on a ticker switch
  useEffect(() => {
    let stop = false;
    const tick = async () => {
      const p = lastRef.current;
      try {
        const r = await fetch(`/api/trade?sym=${sym}${p ? `&last=${p}` : ""}&replay=${replay ? 1 : 0}`, { cache: "no-store" });
        const data = await r.json();
        if (stop) return;
        if (!r.ok) setError(data.error ?? "paper account error");
        else {
          setSnap(data as PaperSnapshot);
          setError(null);
        }
      } catch {
        if (!stop) setError("can't reach the UI server");
      }
    };
    void tick();
    const id = setInterval(tick, POLL_MS);
    return () => {
      stop = true;
      clearInterval(id);
    };
  }, [sym, replay]);

  const send = async (action: "buy" | "sell" | "flatten" | "reverse" | "reset") => {
    if (action === "reset" && !window.confirm("Start the paper account over? Every position and fill is cleared.")) return;
    setBusy(true);
    try {
      const r = await fetch("/api/trade", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ action, sym, qty, price: lastRef.current }),
      });
      const data = await r.json();
      if (!r.ok) setError(data.error ?? "order rejected");
      else {
        setSnap(data as PaperSnapshot);
        setError(null);
      }
    } catch {
      setError("can't reach the UI server");
    } finally {
      setBusy(false);
    }
  };

  const pos = snap?.ticker && snap.ticker.ticker === sym ? snap.ticker : null;
  const shares = pos?.shares ?? 0;
  const total = snap?.total;
  const noPrice = last === null;
  const btn = "rounded-md border px-3 py-1 font-bold disabled:cursor-not-allowed disabled:opacity-40";
  const small = "rounded border border-white/15 px-2 py-0.5 text-zinc-300 hover:bg-white/10 disabled:cursor-not-allowed disabled:opacity-40";

  return (
    <div className="flex shrink-0 flex-col border-t border-white/10 bg-zinc-950 px-3 py-1.5 font-mono text-[11px]">
      <div className="flex flex-wrap items-center gap-2">
        <button
          onClick={() => send("sell")}
          disabled={busy || noPrice}
          title={shares > 0 ? `Sell ${qty} ${sym}` : `Sell short ${qty} ${sym}`}
          className={`${btn} border-rose-400/50 bg-rose-500/20 text-rose-200 hover:bg-rose-500/30`}
        >
          SELL {last !== null ? last.toFixed(2) : ""}
        </button>
        <button
          onClick={() => send("buy")}
          disabled={busy || noPrice}
          title={shares < 0 ? `Buy to cover ${qty} ${sym}` : `Buy ${qty} ${sym}`}
          className={`${btn} border-emerald-400/50 bg-emerald-500/20 text-emerald-200 hover:bg-emerald-500/30`}
        >
          BUY {last !== null ? last.toFixed(2) : ""}
        </button>
        <label className="flex items-center gap-1 text-zinc-500">
          Qty
          <input
            type="number"
            min={1}
            value={qty}
            onChange={(e) => setQty(Math.max(1, Math.trunc(Number(e.target.value)) || 1))}
            className="w-16 rounded border border-white/10 bg-black px-1.5 py-0.5 text-right text-zinc-100"
          />
        </label>
        <button onClick={() => send("flatten")} disabled={busy || noPrice || !shares} title="Close the whole position" className={small}>
          FLAT
        </button>
        <button onClick={() => send("reverse")} disabled={busy || noPrice || !shares} title="Flip to the same size on the other side" className={small}>
          REV
        </button>

        <span
          className={`ml-2 flex items-center gap-1.5 rounded-md border px-2 py-0.5 text-xs font-bold ${
            shares > 0
              ? "border-emerald-400/70 bg-emerald-500/20 text-emerald-200 shadow-[0_0_8px_rgba(52,211,153,0.35)]"
              : shares < 0
                ? "border-rose-400/70 bg-rose-500/20 text-rose-200 shadow-[0_0_8px_rgba(251,113,133,0.35)]"
                : "border-white/10 text-zinc-500"
          }`}
          title="This ticker's position"
        >
          <span className="text-[10px] tracking-wider">{shares > 0 ? "LONG" : shares < 0 ? "SHORT" : "FLAT"}</span>
          <span className="tabular-nums">{shares > 0 ? `+${shares}` : shares}</span>
          {shares !== 0 && pos && <span className="font-normal opacity-80">@ {pos.avg_price.toFixed(2)}</span>}
        </span>
        <span className="text-zinc-500">
          P&amp;L Open <span className={pnlColor(pos?.open_pnl ?? 0)}>{money(pos?.open_pnl ?? 0)}</span>
        </span>
        <span className="text-zinc-500">
          P&amp;L Day <span className={pnlColor(pos?.day_pnl ?? 0)}>{money(pos?.day_pnl ?? 0)}</span>
        </span>

        <span className="ml-auto flex items-center gap-2 border-l border-white/10 pl-3 text-zinc-500">
          <span>Account</span>
          <span>
            Open <span className={pnlColor(total?.open_pnl ?? 0)}>{money(total?.open_pnl ?? 0)}</span>
          </span>
          <span>
            Day <span className={pnlColor(total?.day_pnl ?? 0)}>{money(total?.day_pnl ?? 0)}</span>
          </span>
          <span className="text-[10px] text-zinc-600">paper</span>
        </span>
      </div>

      {error && <p className="pt-1 text-rose-300">{error}</p>}

      {snap && (snap.positions.length > 0 || snap.trades.length > 0) && (
        <details className="pt-1">
          <summary className="cursor-pointer text-zinc-500 hover:text-zinc-300">
            Positions ({total?.open_positions ?? 0} open) and fills
          </summary>
          <table className="mt-1 w-full text-right">
            <thead className="text-zinc-600">
              <tr>
                <th className="text-left font-normal">Ticker</th>
                <th className="font-normal">Qty</th>
                <th className="font-normal">Avg</th>
                <th className="font-normal">Mark</th>
                <th className="font-normal">P&amp;L Open</th>
                <th className="font-normal">P&amp;L Day</th>
              </tr>
            </thead>
            <tbody>
              {snap.positions.map((p) => (
                <tr key={p.ticker} className={p.ticker === sym ? "bg-sky-500/10" : ""}>
                  <td className="text-left text-zinc-200">{p.ticker}</td>
                  <td className={p.shares > 0 ? "text-emerald-300" : p.shares < 0 ? "text-rose-300" : "text-zinc-500"}>{p.shares > 0 ? `+${p.shares}` : p.shares}</td>
                  <td className="text-zinc-400">{p.shares ? p.avg_price.toFixed(2) : ""}</td>
                  <td className="text-zinc-400">{p.mark !== null ? p.mark.toFixed(2) : ""}</td>
                  <td className={pnlColor(p.open_pnl)}>{money(p.open_pnl)}</td>
                  <td className={pnlColor(p.day_pnl)}>{money(p.day_pnl)}</td>
                </tr>
              ))}
              <tr className="border-t border-white/10">
                <td className="text-left text-zinc-400">Total</td>
                <td colSpan={3} />
                <td className={pnlColor(total?.open_pnl ?? 0)}>{money(total?.open_pnl ?? 0)}</td>
                <td className={pnlColor(total?.day_pnl ?? 0)}>{money(total?.day_pnl ?? 0)}</td>
              </tr>
            </tbody>
          </table>
          {snap.trades.length > 0 && (
            <ul className="mt-1 space-y-0.5 text-zinc-500">
              {snap.trades.map((t) => (
                <li key={t.id}>
                  {fillTime.format(t.at * 1000)} <span className={t.side === "BUY" ? "text-emerald-300" : "text-rose-300"}>{t.side}</span> {t.shares} {t.ticker} @{" "}
                  {t.price.toFixed(2)}
                  {t.realized !== 0 && <span className={pnlColor(t.realized)}> closed {money(t.realized)}</span>}
                </li>
              ))}
            </ul>
          )}
          <button onClick={() => send("reset")} disabled={busy} className={`${small} mt-1`}>
            Reset paper account
          </button>
        </details>
      )}
    </div>
  );
}

// zoom: mouse wheel over the chart; scroll back: drag, or shift + wheel
const DEFAULT_BARS = 120; // about what a TOS chart shows
const MIN_BARS = 40;
const MAX_BARS = 390; // a full 1m session
const ZOOM_STEP = 1.2;
const BANNER_MAX_MIN = 120; // a news banner nobody dismissed goes away after this long
const BANNER_PULSE_SEC = 60; // an "alert" pulses this long after it arrives

/**
 * The News Analyst's newest alert for this ticker, as a banner across the top of the chart: the
 * headline (linked to the article), the one-line reason, and how long ago. "alert" is amber and
 * pulses for a minute; "look" is a quieter sky blue. × hides it until a newer one arrives.
 */
function NewsBanner({ sym, analyses }: { sym: string; analyses: ChartAnalysis[] }) {
  const [dismissed, setDismissed] = useState<Set<string>>(() => new Set());
  const [now, setNow] = useState(() => Date.now());
  useEffect(() => {
    const t = setInterval(() => setNow(Date.now()), 15_000);
    return () => clearInterval(t);
  }, []);
  const a = analyses.find((x) => x.kind === "news_alert" && x.alert && x.sym === sym);
  if (!a || !a.alert || dismissed.has(a.id) || now - a.at > BANNER_MAX_MIN * 60_000) return null;
  const hot = a.alert.level === "alert";
  const fresh = now - a.at < BANNER_PULSE_SEC * 1000;
  const mins = Math.max(0, Math.round((now - a.at) / 60_000));
  return (
    <div
      role="alert"
      onPointerDown={(e) => e.stopPropagation()}
      onDoubleClick={(e) => e.stopPropagation()}
      className={`absolute inset-x-3 top-1 z-10 flex items-start gap-2 rounded-md border px-3 py-2 shadow-lg backdrop-blur cursor-default ${
        hot ? "border-amber-400/70 bg-amber-500/20 text-amber-50 shadow-amber-500/20" : "border-sky-400/50 bg-sky-500/15 text-sky-50"
      } ${hot && fresh ? "animate-pulse ring-2 ring-amber-400/70" : ""}`}
    >
      <span className={`mt-0.5 shrink-0 rounded px-1.5 py-0.5 font-mono text-[10px] font-bold ${hot ? "bg-amber-400 text-black" : "bg-sky-400/80 text-black"}`}>
        {hot ? "NEWS ALERT" : "NEWS"}
      </span>
      <div className="min-w-0 flex-1">
        <div className="truncate text-sm font-semibold">
          {a.alert.url ? (
            <a href={a.alert.url} target="_blank" rel="noreferrer" className="hover:underline" title={a.alert.headline}>
              {a.alert.headline}
            </a>
          ) : (
            a.alert.headline
          )}
        </div>
        <div className="text-xs opacity-90">{a.alert.reason}</div>
        <div className="text-[10.5px] opacity-60">
          News Analyst · {mins ? `${mins} min ago` : "just now"}
          {a.alert.publisher ? ` · ${a.alert.publisher}` : ""}
        </div>
      </div>
      <SpeakButton text={`${a.alert.headline}. ${a.alert.reason}`} />
      <button
        aria-label="Dismiss news alert"
        onClick={() => setDismissed((d) => new Set(d).add(a.id))}
        className="shrink-0 rounded px-1 text-base leading-none opacity-70 hover:opacity-100"
      >
        ×
      </button>
    </div>
  );
}

/** Where the chart's window sits: how many bars, and the last bar shown (null = follow the live bar). */
interface ChartNav {
  key: string;
  span: number;
  endT: number | null;
}

export function TickerChart({
  sym,
  replay = null,
  onDownload,
  onAnalyses,
}: {
  sym: string | null;
  replay?: ReplaySpec | null;
  onDownload?: (d: { sym: string; replay: ReplaySpec; download: DownloadState } | null) => void;
  /** the chart desk's replies for this ticker, for the Agents panel's accordion */
  onAnalyses?: (a: ChartAnalysis[]) => void;
}) {
  const [tf, setTf] = useState<Tf>("1m");
  const { bars, emas, status, analyses, download, conn } = useLiveChart(sym, tf, replay);
  // the Agents panel shows the replay's download progress and the desk's replies
  useEffect(() => {
    onDownload?.(sym && replay && download ? { sym, replay, download } : null);
  }, [sym, replay, download, onDownload]);
  useEffect(() => {
    onAnalyses?.(analyses);
  }, [analyses, onAnalyses]);

  // zoom and scroll; a new ticker or timeframe starts at the default zoom on the live bar
  const navKey = `${sym}|${tf}`;
  const [navState, setNav] = useState<ChartNav>({ key: navKey, span: DEFAULT_BARS, endT: null });
  const nav = navState.key === navKey ? navState : { key: navKey, span: DEFAULT_BARS, endT: null };

  const n = bars.length;
  const span = Math.min(nav.span, Math.max(n, 1));
  let end = n;
  if (nav.endT !== null) {
    let i = n - 1;
    while (i >= 0 && bars[i].t > nav.endT) i--;
    end = i + 1;
  }
  end = Math.min(n, Math.max(span, end));
  const from = Math.max(0, end - span);
  const atLive = end >= n;

  const view = useMemo(() => {
    const e = Object.fromEntries(PERIODS.map((p) => [p, emas[p].slice(from, end)])) as Emas;
    return { bars: bars.slice(from, end), emas: e };
  }, [bars, emas, from, end]);
  const multiDay = view.bars.length > 1 && etDay.format(view.bars[0].t) !== etDay.format(view.bars[view.bars.length - 1].t);

  // the handlers read the latest window through a ref (the wheel listener is attached once)
  const live = useRef({ bars, end, span: nav.span, n, navKey });
  useEffect(() => {
    live.current = { bars, end, span: nav.span, n, navKey };
  });
  const panBy = (delta: number) => {
    const { bars: b, end: e, span: s, n: len, navKey: k } = live.current;
    const shown = Math.min(s, len);
    const next = Math.min(len, Math.max(shown, Math.round(e - delta)));
    setNav({ key: k, span: s, endT: next >= len ? null : b[next - 1].t });
  };
  const zoomBy = (factor: number) => {
    const { bars: b, end: e, span: s, n: len, navKey: k } = live.current;
    const nextSpan = Math.min(MAX_BARS, Math.max(MIN_BARS, Math.round(s * factor)));
    setNav({ key: k, span: nextSpan, endT: e >= len ? null : b[e - 1]?.t ?? null });
  };

  const plotRef = useRef<HTMLDivElement>(null);
  useEffect(() => {
    const el = plotRef.current;
    if (!el) return;
    const onWheel = (ev: WheelEvent) => {
      ev.preventDefault(); // keep the panel from scrolling while zooming the chart
      const { span: s, n: len } = live.current;
      const shown = Math.min(s, len) || 1;
      if (ev.shiftKey || Math.abs(ev.deltaX) > Math.abs(ev.deltaY)) {
        const d = ev.shiftKey ? ev.deltaY : ev.deltaX;
        panBy(Math.sign(d) * Math.max(1, Math.round(shown * 0.05)) * -1);
      } else if (ev.deltaY) zoomBy(ev.deltaY > 0 ? ZOOM_STEP : 1 / ZOOM_STEP);
    };
    el.addEventListener("wheel", onWheel, { passive: false });
    return () => el.removeEventListener("wheel", onWheel);
  }, [sym]);

  // drag to scroll back in time (right = earlier bars), like TOS
  const drag = useRef<{ x: number; end: number } | null>(null);
  const onPointerDown = (e: React.PointerEvent<HTMLDivElement>) => {
    if (e.button !== 0) return;
    drag.current = { x: e.clientX, end: live.current.end };
    e.currentTarget.setPointerCapture(e.pointerId);
  };
  const onPointerMove = (e: React.PointerEvent<HTMLDivElement>) => {
    if (!drag.current) return;
    const { end: e0, span: s, n: len } = live.current;
    const width = e.currentTarget.getBoundingClientRect().width * ((W - PAD_R) / W);
    const perBar = width / (Math.min(s, len) || 1);
    const moved = Math.round((e.clientX - drag.current.x) / perBar);
    panBy(e0 - drag.current.end + moved);
  };
  const onPointerUp = () => {
    drag.current = null;
  };

  const tab = (on: boolean) => `rounded px-2 py-0.5 font-mono text-[11px] ${on ? "bg-sky-500/15 text-sky-300" : "text-zinc-500 hover:text-zinc-200"}`;

  return (
    <>
      <section aria-label="Live chart" className="flex h-[30rem] shrink-0 flex-col border-b border-white/10 bg-black">
        <div className="flex flex-wrap items-center gap-3 px-3 py-1.5">
          <span className="font-mono text-sm font-bold text-zinc-100">{sym ?? "Chart"}</span>
          <div role="tablist" aria-label="Timeframe" className="flex rounded-md border border-white/10 p-0.5">
            {TIMEFRAMES.map((t) => (
              <button key={t} role="tab" aria-selected={tf === t} onClick={() => setTf(t)} className={tab(tf === t)}>
                {t}
              </button>
            ))}
          </div>
          {sym && n > 0 && (
            <span className="flex items-center gap-2 text-[10.5px] text-zinc-500" title="Mouse wheel zooms; drag or shift + wheel scrolls back; double-click resets">
              {view.bars.length} bars
              {!atLive && (
                <button onClick={() => setNav({ key: navKey, span: nav.span, endT: null })} className="rounded border border-sky-400/40 px-1.5 text-sky-300 hover:bg-sky-400/10">
                  {n - end} back · Live ▶
                </button>
              )}
            </span>
          )}
          {sym && (
            <span className={`ml-auto text-[10.5px] ${conn === "retrying" ? "text-rose-300" : STATE_STYLE[status.state]}`}>
              {conn === "retrying" ? "reconnecting to the UI server" : status.detail}
            </span>
          )}
        </div>
        <div
          ref={plotRef}
          className={`relative min-h-0 flex-1 touch-none px-2 pb-1 select-none cursor-grab active:cursor-grabbing`}
          onPointerDown={onPointerDown}
          onPointerMove={onPointerMove}
          onPointerUp={onPointerUp}
          onPointerCancel={onPointerUp}
          onDoubleClick={() => setNav({ key: navKey, span: DEFAULT_BARS, endT: null })}
        >
          {sym && <NewsBanner sym={sym} analyses={analyses} />}
          {!sym ? (
            <p className="pt-16 text-center text-sm text-zinc-500">Click a ticker to see its live chart.</p>
          ) : status.state === "error" && view.bars.length === 0 ? (
            <p className="pt-16 text-center text-sm text-rose-300">{status.detail}</p>
          ) : view.bars.length === 0 ? (
            <p className="pt-16 text-center text-sm text-zinc-500">
              {status.state === "seeding" ? `Seeding ${sym} ${tf} bars and EMAs…` : `No ${tf} bars for ${sym} yet.`}
            </p>
          ) : (
            <Plot bars={view.bars} emas={view.emas} multiDay={multiDay} />
          )}
        </div>
      </section>
      {sym && <TradeBar sym={sym} last={n ? bars[n - 1].c : null} replay={!!replay} />}
    </>
  );
}
