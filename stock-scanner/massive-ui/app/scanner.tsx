"use client";

import { useEffect, useMemo, useState } from "react";

import type { PrefetchInfo, PrevCloseState, ScanRow, SpikeAlert } from "@/lib/types";

import { AgentPanel } from "./agent-panel";
import type { Agents, FlowSource } from "./agents";
import { Alerts } from "./alerts";
import type { LiveState } from "./live";
import { num } from "./ui";

/**
 * Scanner tab. The server sends every symbol's row (a full table on connect, then the rows that
 * changed each second); the filtering, sorting and histograms all happen here in the browser.
 * Fine for a POC universe; with thousands of users the filter moves to the server.
 *
 * Left: Scanner (filters + table) or Alerts (spikes). Right: the agent flows. Clicking a row or
 * an alert starts that one ticker's agents.
 */

// ---------------------------------------------------------------------------
// filters
// ---------------------------------------------------------------------------

type FieldId = "price" | "pct" | "volume";
interface Range {
  min: number | null; // null = no lower bound
  max: number | null; // null = no upper bound
}
type Filters = Record<FieldId, Range>;

interface FieldDef {
  id: FieldId;
  label: string;
  get: (r: ScanRow) => number | null;
  log: boolean; // log-scale slider and histogram (prices and volumes span orders of magnitude)
  unit?: string; // shown inside the input box
  factor: number; // the input box shows value / factor (volume in millions)
  digits: number;
  hint?: string;
}

const FIELDS: FieldDef[] = [
  { id: "price", label: "Last Price", get: (r) => r.price || null, log: true, factor: 1, digits: 2 },
  { id: "pct", label: "% Change", get: (r) => r.pct, log: false, unit: "%", factor: 1, digits: 2 },
  { id: "volume", label: "Volume", get: (r) => r.volume || null, log: true, unit: "M", factor: 1e6, digits: 2 },
];

const OPEN: Filters = { price: { min: null, max: null }, pct: { min: null, max: null }, volume: { min: null, max: null } };
const STORE_KEY = "massive-ui.scanner.v1";
const BINS = 48;
const SLIDER_STEPS = 1000;
const MAX_ROWS = 300; // rows rendered; the count above the table says how many match
const FLASH_MS = 1500;

function inRange(v: number | null, r: Range): boolean {
  if (r.min === null && r.max === null) return true;
  if (v === null) return false;
  return (r.min === null || v >= r.min) && (r.max === null || v <= r.max);
}

/**
 * Maps a value to 0..1 across the universe's spread, linear or log. A linear scale spans the
 * 1st-99th percentile, so one outlier (a +600% mover) doesn't squash everything into one bin;
 * outliers land in the end bins, and a handle at either end still means "no bound".
 */
interface Scale {
  lo: number;
  hi: number;
  min: number; // the actual extremes, shown as the input placeholders
  max: number;
  toT: (v: number) => number;
  fromT: (t: number) => number;
}
function makeScale(values: number[], log: boolean): Scale | null {
  const vs = log ? values.filter((v) => v > 0) : values;
  if (vs.length === 0) return null;
  const sorted = [...vs].sort((a, b) => a - b);
  const min = sorted[0];
  const max = sorted[sorted.length - 1];
  const q = (p: number) => sorted[Math.min(sorted.length - 1, Math.floor(p * sorted.length))];
  let lo = log ? min : q(0.01);
  let hi = log ? max : q(0.99);
  if (lo === hi) {
    lo = log ? lo / 2 : lo - 1;
    hi = log ? hi * 2 : hi + 1;
  }
  const clamp = (t: number) => Math.min(1, Math.max(0, t));
  if (log) {
    const a = Math.log10(lo);
    const b = Math.log10(hi);
    return { lo, hi, min, max, toT: (v) => clamp((Math.log10(Math.max(v, lo)) - a) / (b - a)), fromT: (t) => 10 ** (a + t * (b - a)) };
  }
  return { lo, hi, min, max, toT: (v) => clamp((v - lo) / (hi - lo)), fromT: (t) => lo + t * (hi - lo) };
}

/** Three significant digits for slider values: 9.13, 274, 3800, 1.25M. */
function nice(v: number): number {
  if (v === 0) return 0;
  const p = 10 ** (Math.floor(Math.log10(Math.abs(v))) - 2);
  return Math.round(v / p) * p;
}

function loadSaved(): { filters: Filters; sort: Sort } | null {
  try {
    const raw = localStorage.getItem(STORE_KEY);
    if (!raw) return null;
    const saved = JSON.parse(raw) as { filters?: Partial<Filters>; sort?: Sort };
    return { filters: { ...OPEN, ...saved.filters }, sort: saved.sort ?? DEFAULT_SORT };
  } catch {
    return null;
  }
}
function save(filters: Filters, sort: Sort) {
  try {
    localStorage.setItem(STORE_KEY, JSON.stringify({ filters, sort }));
  } catch {
    /* private window or blocked storage: filters just don't persist */
  }
}

// ---------------------------------------------------------------------------
// filter panel pieces
// ---------------------------------------------------------------------------

/** A number box that edits freely and commits on Enter / blur; empty means "no bound". */
function NumberBox({
  value, placeholder, def, onCommit, label,
}: {
  value: number | null;
  placeholder: number | null;
  def: FieldDef;
  onCommit: (v: number | null) => void;
  label: string;
}) {
  const [draft, setDraft] = useState<string | null>(null);
  const shown = value === null ? "" : String(+(value / def.factor).toFixed(def.digits));
  const commit = () => {
    if (draft === null) return;
    const t = draft.trim();
    const n = Number(t);
    onCommit(t === "" || !Number.isFinite(n) ? null : n * def.factor);
    setDraft(null);
  };
  return (
    <label className="flex h-9 min-w-0 flex-1 items-center rounded-md border border-white/20 bg-transparent px-2 focus-within:border-sky-400">
      <span className="sr-only">{label}</span>
      <input
        inputMode="decimal"
        value={draft ?? shown}
        placeholder={placeholder === null ? "" : (+(placeholder / def.factor).toFixed(def.digits)).toString()}
        onChange={(e) => setDraft(e.target.value)}
        onBlur={commit}
        onKeyDown={(e) => {
          if (e.key === "Enter") (e.target as HTMLInputElement).blur();
          if (e.key === "Escape") {
            setDraft(null);
            (e.target as HTMLInputElement).blur();
          }
        }}
        className="w-full min-w-0 bg-transparent font-mono text-sm tabular-nums text-zinc-100 outline-none placeholder:text-zinc-600"
      />
    </label>
  );
}

function FilterBlock({
  def, range, rows, onChange, hint,
}: {
  def: FieldDef;
  range: Range;
  rows: ScanRow[];
  onChange: (r: Range) => void;
  hint?: string;
}) {
  const values = useMemo(() => rows.map(def.get).filter((v): v is number => v !== null), [rows, def]);
  const scale = useMemo(() => makeScale(values, def.log), [values, def.log]);
  const matches = useMemo(() => rows.reduce((n, r) => n + (inRange(def.get(r), range) ? 1 : 0), 0), [rows, range, def]);

  // histogram: symbol counts per bin across the scale
  const bins = useMemo(() => {
    const out = new Array<number>(BINS).fill(0);
    if (!scale) return out;
    for (const v of values) out[Math.min(BINS - 1, Math.floor(scale.toT(v) * BINS))]++;
    return out;
  }, [values, scale]);
  const peak = Math.max(1, ...bins);

  const loT = scale && range.min !== null ? scale.toT(range.min) : 0;
  const hiT = scale && range.max !== null ? scale.toT(range.max) : 1;
  const active = range.min !== null || range.max !== null;

  const setLo = (step: number) => {
    if (!scale) return;
    const t = Math.min(step / SLIDER_STEPS, hiT);
    onChange({ ...range, min: t <= 0 ? null : nice(scale.fromT(t)) });
  };
  const setHi = (step: number) => {
    if (!scale) return;
    const t = Math.max(step / SLIDER_STEPS, loT);
    onChange({ ...range, max: t >= 1 ? null : nice(scale.fromT(t)) });
  };

  return (
    <div className="min-w-0 px-4 py-3">
      {/* label + matches on top, the from / to boxes on their own row */}
      <div className="grid grid-cols-[minmax(0,1fr)_auto] items-center gap-x-3 gap-y-2">
        <div>
          <div className="text-[15px] text-zinc-200">
            {def.label}
            {def.unit && <span className="ml-1 text-xs text-zinc-500">({def.unit})</span>}
          </div>
          {(hint ?? def.hint) && <div className="text-[10.5px] text-zinc-500">{hint ?? def.hint}</div>}
        </div>
        <div className="order-last col-span-2 flex min-w-0 items-center gap-1.5">
          <NumberBox label={`${def.label} from`} def={def} value={range.min} placeholder={scale?.min ?? null} onCommit={(min) => onChange({ ...range, min })} />
          <span className="text-xs text-zinc-500">–</span>
          <NumberBox label={`${def.label} to`} def={def} value={range.max} placeholder={scale?.max ?? null} onCommit={(max) => onChange({ ...range, max })} />
        </div>
        <div className="text-right leading-tight">
          <div className="text-[11px] text-zinc-500">Matches:</div>
          <div className="font-mono text-sm tabular-nums text-sky-400">{num(matches)}</div>
        </div>
      </div>

      <div className="relative mt-2 px-2">
        <svg viewBox={`0 0 ${BINS} 40`} preserveAspectRatio="none" className="block h-11 w-full" aria-hidden>
          {bins.map((c, i) => {
            const h = c === 0 ? 0 : Math.max(1.5, Math.sqrt(c / peak) * 40);
            const mid = (i + 0.5) / BINS;
            const inside = mid >= loT && mid <= hiT;
            return <rect key={i} x={i + 0.06} width={0.88} y={40 - h} height={h} className={inside ? "fill-sky-500/70" : "fill-sky-900/50"} />;
          })}
        </svg>
        <div className="dual-range relative h-5">
          <div className="absolute inset-x-0 top-1/2 h-1 -translate-y-1/2 rounded bg-white/10" />
          <div
            className={`absolute top-1/2 h-1 -translate-y-1/2 rounded ${active ? "bg-sky-400" : "bg-sky-500/60"}`}
            style={{ left: `${loT * 100}%`, right: `${(1 - hiT) * 100}%` }}
          />
          <input
            type="range"
            min={0}
            max={SLIDER_STEPS}
            value={Math.round(loT * SLIDER_STEPS)}
            onChange={(e) => setLo(Number(e.target.value))}
            disabled={!scale}
            aria-label={`${def.label} lower bound`}
          />
          <input
            type="range"
            min={0}
            max={SLIDER_STEPS}
            value={Math.round(hiT * SLIDER_STEPS)}
            onChange={(e) => setHi(Number(e.target.value))}
            disabled={!scale}
            aria-label={`${def.label} upper bound`}
          />
        </div>
      </div>
    </div>
  );
}

// ---------------------------------------------------------------------------
// results table
// ---------------------------------------------------------------------------

type SortKey = "sym" | "price" | "pct" | "volume" | "prevClose" | "vwap" | "dollarVol";
interface Sort {
  key: SortKey;
  dir: "asc" | "desc";
}
const DEFAULT_SORT: Sort = { key: "volume", dir: "desc" };

const COLUMNS: { key: SortKey; label: string; className?: string }[] = [
  { key: "sym", label: "Symbol" },
  { key: "price", label: "Price" },
  { key: "pct", label: "% Chg" },
  { key: "volume", label: "Volume" },
  { key: "prevClose", label: "Prev Close", className: "hidden @3xl:table-cell" },
  { key: "vwap", label: "VWAP", className: "hidden @2xl:table-cell" },
  { key: "dollarVol", label: "$ Volume", className: "hidden @xl:table-cell" },
];

function sortRows(rows: ScanRow[], sort: Sort): ScanRow[] {
  const sign = sort.dir === "asc" ? 1 : -1;
  return [...rows].sort((a, b) => {
    if (sort.key === "sym") return sign * a.sym.localeCompare(b.sym);
    const av = a[sort.key];
    const bv = b[sort.key];
    if (av === null) return 1; // missing values always last
    if (bv === null) return -1;
    return sign * (av - bv) || a.sym.localeCompare(b.sym);
  });
}

function tone(pct: number | null): string {
  if (pct === null || pct === 0) return "text-zinc-300";
  return pct > 0 ? "text-emerald-400" : "text-rose-400";
}

function Results({
  rows, total, sort, onSort, flashSince, onPick, prefetched, active, className = "",
}: {
  rows: ScanRow[];
  total: number;
  sort: Sort;
  onSort: (k: SortKey) => void;
  flashSince: number;
  onPick: (r: ScanRow) => void;
  prefetched: Record<string, PrefetchInfo>;
  active: Set<string>;
  className?: string;
}) {
  const shown = rows.slice(0, MAX_ROWS);
  return (
    <div className={`@container flex min-h-0 min-w-0 flex-col overflow-hidden rounded-xl border border-white/10 bg-black ${className}`}>
      <div className="flex items-baseline justify-between gap-3 border-b border-white/10 px-4 py-2.5">
        <span className="text-sm text-zinc-300">
          <span className="font-mono font-semibold tabular-nums text-sky-400">{num(rows.length)}</span> of {num(total)} symbols
        </span>
        {rows.length > MAX_ROWS && <span className="text-[11px] text-zinc-500">showing the first {MAX_ROWS}</span>}
      </div>
      <div className="max-h-[70vh] min-h-80 flex-1 overflow-auto lg:max-h-none lg:min-h-0">
        <table className="w-full whitespace-nowrap text-[15px]">
          <thead className="sticky top-0 z-10 bg-zinc-950 text-xs text-zinc-500">
            <tr>
              {COLUMNS.map((c) => {
                const on = sort.key === c.key;
                return (
                  <th key={c.key} className={`border-b border-white/10 px-3 py-2 font-medium ${c.key === "sym" ? "text-left" : "text-right"} ${c.className ?? ""}`}>
                    <button onClick={() => onSort(c.key)} className={`inline-flex items-center gap-1 hover:text-zinc-200 ${on ? "text-sky-300" : ""}`}>
                      {c.label}
                      <span className="w-2 text-[10px]">{on ? (sort.dir === "desc" ? "▼" : "▲") : ""}</span>
                    </button>
                  </th>
                );
              })}
            </tr>
          </thead>
          <tbody className="tabular-nums">
            {shown.length === 0 ? (
              <tr>
                <td colSpan={COLUMNS.length} className="px-4 py-12 text-center text-sm text-zinc-500">
                  {total === 0 ? "No symbols yet. Start the mock and the ingester (Monitor tab footer)." : "Nothing matches these filters."}
                </td>
              </tr>
            ) : (
              shown.map((r) => (
                <tr
                  key={r.sym}
                  onClick={() => onPick(r)}
                  onKeyDown={(e) => e.key === "Enter" && onPick(r)}
                  tabIndex={0}
                  title={`Start the agents on ${r.sym}`}
                  className={`cursor-pointer border-b border-white/[0.07] outline-none hover:bg-white/[0.05] focus-visible:bg-white/[0.08] ${
                    active.has(r.sym) ? "bg-sky-400/[0.1]" : r.seen >= flashSince ? "bg-sky-400/[0.04]" : ""
                  }`}
                >
                  <td className="px-3 py-2.5 text-left font-medium text-zinc-100">
                    {r.sym}
                    {prefetched[r.sym] && (
                      <span
                        className="ml-1.5 inline-block h-1.5 w-1.5 rounded-full bg-sky-400 align-middle"
                        title={`Clicked: news and SEC filings fetched for the agents (${prefetched[r.sym].news_count} articles)`}
                      />
                    )}
                  </td>
                  <td className={`px-3 py-2.5 text-right font-mono ${tone(r.pct)}`}>{num(r.price, 2)}</td>
                  <td className={`px-3 py-2.5 text-right font-mono ${tone(r.pct)}`}>
                    {r.pct === null ? "–" : `${r.pct > 0 ? "+" : ""}${r.pct.toFixed(2)}%`}
                  </td>
                  <td className="px-3 py-2.5 text-right font-mono text-zinc-200">{volume(r.volume)}</td>
                  <td className="hidden px-3 py-2.5 text-right font-mono text-zinc-400 @3xl:table-cell">{num(r.prevClose, 2)}</td>
                  <td className="hidden px-3 py-2.5 text-right font-mono text-zinc-300 @2xl:table-cell">{num(r.vwap, 2)}</td>
                  <td className="hidden px-3 py-2.5 text-right font-mono text-zinc-300 @xl:table-cell">{r.dollarVol === null ? "–" : `$${volume(r.dollarVol)}`}</td>
                </tr>
              ))
            )}
          </tbody>
        </table>
      </div>
    </div>
  );
}

/** Webull-style volume: 71.11M, 845.2K. */
function volume(v: number): string {
  if (v >= 1e9) return `${(v / 1e9).toFixed(2)}B`;
  if (v >= 1e6) return `${(v / 1e6).toFixed(2)}M`;
  if (v >= 1e3) return `${(v / 1e3).toFixed(1)}K`;
  return String(Math.round(v));
}

// ---------------------------------------------------------------------------
// previous-close status
// ---------------------------------------------------------------------------

function shortDate(d: string | null): string {
  if (!d) return "";
  return new Date(`${d}T12:00:00Z`).toLocaleDateString("en-US", { month: "short", day: "numeric", timeZone: "UTC" });
}
function pctHint(m: PrevCloseState | null): string {
  return m?.status === "ready" ? `vs ${shortDate(m.closeDate)} close` : "from today's open";
}
function closesNote(m: PrevCloseState | null): string {
  switch (m?.status) {
    case "ready":
      return `% change is from the ${shortDate(m.closeDate)} close (${num(m.count)} closes from Massive) for the ${shortDate(m.sessionDate)} session.`;
    case "loading":
      return `Loading previous closes for the ${shortDate(m.sessionDate)} session; % change is from today's open until then.`;
    case "error":
      return `Couldn't load previous closes (${m.detail}); % change is from today's open. Retrying every minute.`;
    case "no-key":
      return "No MASSIVE_API_KEY in massive-ui/.env, so % change is from today's open.";
    default:
      return "% change is from today's open until previous closes are loaded.";
  }
}

// ---------------------------------------------------------------------------
// tab
// ---------------------------------------------------------------------------

type LeftTab = "scanner" | "alerts";

export function Scanner({ live, agents }: { live: LiveState; agents: Agents }) {
  const [filters, setFilters] = useState<Filters>(OPEN);
  const [sort, setSort] = useState<Sort>(DEFAULT_SORT);
  const [loaded, setLoaded] = useState(false);
  const [left, setLeft] = useState<LeftTab>("scanner");

  // Saved filters are read after mount (storage isn't there during prerender).
  useEffect(() => {
    const id = setTimeout(() => {
      const saved = loadSaved();
      if (saved) {
        setFilters(saved.filters);
        setSort(saved.sort);
      }
      setLoaded(true);
    }, 0);
    return () => clearTimeout(id);
  }, []);
  useEffect(() => {
    if (loaded) save(filters, sort);
  }, [filters, sort, loaded]);

  const all = useMemo(() => Object.values(live.symbols), [live.symbols]);
  const matched = useMemo(
    () => sortRows(all.filter((r) => FIELDS.every((f) => inRange(f.get(r), filters[f.id]))), sort),
    [all, filters, sort],
  );
  const anyActive = FIELDS.some((f) => filters[f.id].min !== null || filters[f.id].max !== null);
  const active = useMemo(() => new Set(agents.flows.map((f) => f.sym)), [agents.flows]);
  // the ticker last clicked (scanner row or alert): pinned in Alerts, and the Agents filter target
  const [selected, setSelected] = useState<string | null>(null);
  // the alert last clicked in Alerts: pinned at the top there. Scanner clicks never change it.
  const [pinnedAlert, setPinnedAlert] = useState<string | null>(null);

  const onSort = (key: SortKey) =>
    setSort((s) => (s.key === key ? { key, dir: s.dir === "desc" ? "asc" : "desc" } : { key, dir: key === "sym" ? "asc" : "desc" }));

  /** Starts one ticker's agents with its latest row (rank = position by day volume). */
  const start = (sym: string, source: FlowSource, fresh = false, fallback?: SpikeAlert) => {
    const row: ScanRow | undefined =
      live.symbols[sym] ??
      (fallback && {
        sym, bucket: fallback.bucket, price: fallback.price, open: null, high: null, low: null, volume: fallback.day_volume,
        vwap: null, dollarVol: null, prevClose: null, pct: fallback.pct, updated: fallback.at, seen: fallback.seen,
      });
    if (!row) return;
    setSelected(sym);
    if (source === "alert" && fallback) setPinnedAlert(fallback.id);
    const rank = 1 + all.filter((r) => r.volume > row.volume).length;
    agents.analyze({ ...row, rank }, source, live.scanMeta?.sessionDate ?? null, fresh);
  };

  return (
    // wide screens: the left 40% has the Scanner (filters + table) or Alerts tab, the right 60%
    // the agent flows at full height; narrower: left then agents, stacked
    <div className="grid gap-4 lg:h-[calc(100dvh-7rem)] lg:min-h-[560px] lg:grid-cols-[minmax(0,2fr)_minmax(0,3fr)]">
      <div className="flex min-h-0 min-w-0 flex-col gap-3">
        <nav role="tablist" aria-label="Scanner views" className="flex self-start rounded-lg border border-white/10 bg-white/[0.03] p-0.5">
          {(["scanner", "alerts"] as const).map((t) => (
            <button
              key={t}
              role="tab"
              aria-selected={left === t}
              onClick={() => setLeft(t)}
              className={`rounded-md px-3 py-1 text-sm font-medium transition-colors ${
                left === t ? "bg-sky-500/15 text-sky-300" : "text-zinc-400 hover:text-zinc-200"
              }`}
            >
              {t === "scanner" ? "Scanner" : "Alerts"}
              {t === "alerts" && live.spikes.length > 0 && (
                <span className="ml-1.5 rounded-full bg-sky-500/20 px-1.5 font-mono text-[11px] text-sky-300">{live.spikes.length}</span>
              )}
            </button>
          ))}
        </nav>

        {left === "scanner" ? (
          <>
            <section className="@container rounded-xl border border-white/10 bg-black">
              <div className="flex items-center justify-between gap-3 border-b border-white/10 px-4 py-2">
                <h2 className="text-sm font-semibold text-zinc-200">Filters</h2>
                <button
                  onClick={() => setFilters(OPEN)}
                  disabled={!anyActive}
                  className="text-xs text-sky-400 hover:text-sky-300 disabled:cursor-default disabled:text-zinc-600"
                >
                  Reset
                </button>
              </div>
              <div className="grid divide-y divide-white/10 @md:grid-cols-3 @md:divide-x @md:divide-y-0">
                {FIELDS.map((f) => (
                  <FilterBlock
                    key={f.id}
                    def={f}
                    range={filters[f.id]}
                    rows={all}
                    hint={f.id === "pct" ? pctHint(live.scanMeta) : undefined}
                    onChange={(r) => setFilters((s) => ({ ...s, [f.id]: r }))}
                  />
                ))}
              </div>
              <p className="border-t border-white/10 px-4 py-2 text-[11px] leading-relaxed text-zinc-500">
                Filtered in this browser from the live symbol table ({num(all.length)} symbols, updated every second).{" "}
                {closesNote(live.scanMeta)}
              </p>
            </section>
            <Results
              className="flex-1"
              rows={matched}
              total={all.length}
              sort={sort}
              onSort={onSort}
              flashSince={live.scanTs - FLASH_MS}
              onPick={(r) => start(r.sym, "scanner")}
              prefetched={live.prefetched}
              active={active}
            />
          </>
        ) : (
          <Alerts
            className="flex-1"
            alerts={live.spikes}
            prefetched={live.prefetched}
            active={active}
            pinnedId={pinnedAlert}
            onUnpin={() => setPinnedAlert(null)}
            rules={live.hello?.spikeRules ?? ""}
            onPick={(a) => start(a.sym, "alert", false, a)}
          />
        )}
      </div>
      <AgentPanel agents={agents} selected={selected} onRerun={(sym, source) => start(sym, source, true)} />
    </div>
  );
}
