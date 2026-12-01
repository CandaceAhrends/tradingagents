"use client";

import { useEffect, useState } from "react";

import { useAgents } from "./agents";
import { useLive } from "./live";
import { marketLabel, useMarket } from "./market";
import { Monitor } from "./monitor";
import { Scanner } from "./scanner";
import { Dot } from "./ui";

type Tab = "monitor" | "scanner";

// 18px line icons for the side menu
const ICONS: Record<Tab, React.ReactNode> = {
  // pulse line: the pipeline monitor
  monitor: <path d="M3 12h4l2.5-6 4 12 2.5-6H21" />,
  // magnifier over bars: the stock scanner
  scanner: (
    <>
      <circle cx="10.5" cy="10.5" r="6.5" />
      <path d="M15.5 15.5 21 21" />
      <path d="M8 12.5v-2M10.5 12.5v-4M13 12.5v-3" />
    </>
  ),
};
const TABS: { id: Tab; label: string }[] = [
  { id: "monitor", label: "Monitor" },
  { id: "scanner", label: "Scanner" },
];

/** Page shell: one live connection (and one agent connection) shared by both tabs; the tab lives in the URL hash. */
export default function Dashboard() {
  const live = useLive();
  // Kept here, not in the Scanner tab, so agent flows keep running while you look at Monitor.
  const agents = useAgents();
  const { nats } = live;
  const market = marketLabel(useMarket());
  const [tab, setTab] = useState<Tab>("monitor");

  // The hash is read after mount (the page is prerendered) and on back/forward.
  useEffect(() => {
    const read = () => setTab(window.location.hash === "#scanner" ? "scanner" : "monitor");
    const first = setTimeout(read, 0);
    window.addEventListener("hashchange", read);
    return () => {
      clearTimeout(first);
      window.removeEventListener("hashchange", read);
    };
  }, []);

  const pick = (t: Tab) => {
    setTab(t);
    history.replaceState(null, "", t === "monitor" ? window.location.pathname : "#scanner");
  };

  return (
    <div className="flex min-h-full w-full flex-1">
      {/* thin vertical menu: one icon per view */}
      <nav role="tablist" aria-label="Views" className="sticky top-0 flex h-dvh w-11 shrink-0 flex-col items-center gap-1 border-r border-white/10 bg-black/40 py-3">
        {TABS.map((t) => (
          <button
            key={t.id}
            role="tab"
            aria-selected={tab === t.id}
            aria-label={t.label}
            title={t.label}
            onClick={() => pick(t.id)}
            className={`flex h-8 w-8 items-center justify-center rounded-md transition-colors ${
              tab === t.id ? "bg-sky-500/15 text-sky-300" : "text-zinc-500 hover:bg-white/[0.05] hover:text-zinc-200"
            }`}
          >
            <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.8" strokeLinecap="round" strokeLinejoin="round" aria-hidden>
              {ICONS[t.id]}
            </svg>
          </button>
        ))}
      </nav>
      {/* both views use the full width and the same left edge, so switching doesn't shift anything */}
      <main className="flex min-w-0 flex-1 flex-col gap-4 px-4 py-5 sm:px-6">
      <header className="flex flex-wrap items-center justify-between gap-3">
        <h1 className="text-xl font-bold tracking-tight text-zinc-100">Stock Scanner</h1>
        <div className="flex flex-wrap items-center gap-2 text-[11px]">
          <span className={`flex items-center gap-1.5 rounded-full border border-white/10 px-2.5 py-1 font-semibold ${market.cls}`} title="From Massive's market status">
            <Dot tone={market.tone} />
            {market.text}
          </span>
          <span className="flex items-center gap-1.5 rounded-full border border-white/10 px-2.5 py-1 text-zinc-300">
            <Dot tone={live.conn === "open" ? "ok" : live.conn === "connecting" ? "idle" : "bad"} />
            UI server {live.conn === "open" ? "connected" : live.conn}
          </span>
          <span className="flex items-center gap-1.5 rounded-full border border-white/10 px-2.5 py-1 text-zinc-300" title={nats?.detail}>
            <Dot tone={nats?.connected ? "ok" : nats ? "bad" : "idle"} />
            NATS {nats?.connected ? nats.server : nats?.detail ?? "…"}
          </span>
        </div>
      </header>

      {tab === "monitor" ? <Monitor live={live} /> : <Scanner live={live} agents={agents} />}
      </main>
    </div>
  );
}
