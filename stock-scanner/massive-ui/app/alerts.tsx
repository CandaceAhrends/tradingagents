"use client";

import type { PrefetchInfo, SpikeAlert } from "@/lib/types";

import { num } from "./ui";

/** Alerts tab: spike alerts from the hub, newest first. Clicking one starts that ticker's agents. */

function etTime(ms: number): string {
  return new Date(ms).toLocaleTimeString("en-US", { timeZone: "America/New_York", hour12: false, hour: "2-digit", minute: "2-digit", second: "2-digit" });
}
function volume(v: number): string {
  if (v >= 1e6) return `${(v / 1e6).toFixed(2)}M`;
  if (v >= 1e3) return `${(v / 1e3).toFixed(1)}K`;
  return String(Math.round(v));
}

type RowProps = { a: SpikeAlert; p?: PrefetchInfo; highlight: boolean; onPick: (a: SpikeAlert) => void };

function AlertRow({ a, p, highlight, onPick }: RowProps) {
  const up = a.dir === "up";
  return (
    <li>
      <button
        onClick={() => onPick(a)}
        className={`grid w-full grid-cols-[4.5rem_minmax(0,1fr)_auto] items-center gap-x-3 border-b border-white/[0.07] px-4 py-2.5 text-left hover:bg-white/[0.05] ${
          highlight ? "bg-sky-400/[0.07]" : ""
        }`}
      >
        <span className="font-mono text-xs text-zinc-500 tabular-nums">{etTime(a.at)}</span>
        <span className="flex min-w-0 items-center gap-2">
          <span className={`text-sm ${up ? "text-emerald-400" : "text-rose-400"}`}>{up ? "▲" : "▼"}</span>
          <span className="font-medium text-zinc-100">{a.sym}</span>
          <span className={`font-mono text-sm tabular-nums ${up ? "text-emerald-400" : "text-rose-400"}`}>
            {a.roc_1m > 0 ? "+" : ""}
            {a.roc_1m.toFixed(2)}% <span className="text-zinc-500">in 1 min</span>
          </span>
          {p && (
            <span className="truncate rounded border border-sky-400/30 px-1.5 text-[10.5px] text-sky-300" title="Fetched for the agents when you clicked it">
              {p.news_count ? `${p.news_count} news` : "no news"}
              {p.earnings_ok ? " · SEC" : ""}
            </span>
          )}
        </span>
        <span className="text-right font-mono text-xs leading-tight text-zinc-400 tabular-nums">
          <span className="text-zinc-200">{num(a.price, 2)}</span> · {a.rvol_1m.toFixed(1)}x vol
          <br />
          <span className="text-zinc-500">{volume(a.volume_1m)} / min · day {a.pct === null ? "–" : `${a.pct > 0 ? "+" : ""}${a.pct.toFixed(2)}%`}</span>
        </span>
      </button>
    </li>
  );
}

export function Alerts({
  alerts, prefetched, active, pinnedId, onPick, onUnpin, rules, className = "",
}: {
  alerts: SpikeAlert[];
  prefetched: Record<string, PrefetchInfo>;
  active: Set<string>; // tickers with an agent flow in the panel
  pinnedId: string | null; // the alert last clicked here, pinned at the top (scanner clicks don't pin)
  onPick: (a: SpikeAlert) => void;
  onUnpin: () => void;
  rules: string;
  className?: string;
}) {
  // The alert you clicked stays at the top; the ticker's other alerts stay in the list in order.
  const pin = pinnedId ? alerts.find((a) => a.id === pinnedId) : undefined;
  const pinned = pin ? [pin] : [];
  const rest = pin ? alerts.filter((a) => a.id !== pin.id) : alerts;
  return (
    <div className={`flex min-h-0 min-w-0 flex-col overflow-hidden rounded-xl border border-white/10 bg-black ${className}`}>
      <div className="flex flex-wrap items-baseline justify-between gap-x-3 gap-y-0.5 border-b border-white/10 px-4 py-2.5">
        <span className="text-sm text-zinc-300">
          <span className="font-mono font-semibold text-sky-400 tabular-nums">{num(alerts.length)}</span> spike alert{alerts.length === 1 ? "" : "s"}
        </span>
        <span className="text-[11px] text-zinc-500">{rules}</span>
      </div>
      {pinned.length > 0 && (
        <section aria-label="Pinned" className="border-b-2 border-sky-400/30 bg-sky-400/[0.04]">
          <div className="flex items-center justify-between px-4 pt-2 pb-1">
            <span className="text-[11px] font-semibold tracking-wider text-sky-300 uppercase">
              Pinned · <span className="font-mono">{pin?.sym}</span>
            </span>
            <button onClick={onUnpin} className="text-[11px] text-zinc-500 hover:text-zinc-300" title="Put it back in the list">
              Unpin
            </button>
          </div>
          <ul className="max-h-48 overflow-auto">
            {pinned.map((a) => (
              <AlertRow key={a.id} a={a} p={prefetched[a.sym]} highlight onPick={onPick} />
            ))}
          </ul>
        </section>
      )}
      <div className="max-h-[70vh] min-h-80 flex-1 overflow-auto lg:max-h-none lg:min-h-0">
        {alerts.length === 0 ? (
          <p className="px-4 py-12 text-center text-sm text-zinc-500">
            No spikes yet. Each ticker needs about 6 minutes of data before a move can count as unusual.
          </p>
        ) : (
          <ul>
            {rest.map((a) => (
              <AlertRow key={a.id} a={a} p={prefetched[a.sym]} highlight={active.has(a.sym)} onPick={onPick} />
            ))}
          </ul>
        )}
      </div>
    </div>
  );
}
