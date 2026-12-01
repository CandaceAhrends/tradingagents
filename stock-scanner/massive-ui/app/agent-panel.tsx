"use client";

import { useEffect, useMemo, useState, type ReactNode } from "react";

import type { ChartAnalysis, DownloadState, TickerInfo } from "@/lib/types";

import type { Agents, Flow, FlowStep } from "./agents";
import { chartDeskItems, TickerChart, type DeskItem, type ReplaySpec } from "./chart";
import { marketLabel, useMarket } from "./market";
import { SpeakButton } from "./speak";
import { useTickerInfo } from "./ticker-info";
import { Dot } from "./ui";

const SPEEDS = [1, 5, 15, 60];
const TFS = ["1m", "5m", "15m", "30m", "1h", "1s"] as const; // 1s: the per-second bars the replay plays

/** The last weekday before today in New York, as YYYY-MM-DD: the default replay day. */
function lastWeekday(): string {
  const today = new Intl.DateTimeFormat("en-CA", { timeZone: "America/New_York" }).format(new Date());
  const d = new Date(`${today}T12:00:00Z`);
  do d.setUTCDate(d.getUTCDate() - 1);
  while (d.getUTCDay() === 0 || d.getUTCDay() === 6);
  return d.toISOString().slice(0, 10);
}

/**
 * Market status, where the chart's data comes from (picked automatically: the live socket while the
 * market is open, a replay of a chosen day and time from Massive's aggregates when it's closed), and
 * the selected ticker's company name.
 */
function MarketBar({
  effective, replay, setReplay, sym, company,
}: {
  effective: "live" | "replay";
  replay: ReplaySpec;
  setReplay: (r: ReplaySpec) => void;
  sym: string | null;
  company: TickerInfo | null;
}) {
  const market = marketLabel(useMarket());
  return (
    <div className="flex flex-wrap items-center gap-2 border-b border-white/10 px-4 py-1.5 text-[11px]">
      <span className={`flex items-center gap-1.5 font-semibold ${market.cls}`}>
        <Dot tone={market.tone} />
        {market.text}
      </span>
      <span className="text-zinc-600">·</span>
      <span className="text-zinc-500" title="Live socket when the market is open, replay when it's closed">
        Chart feed <span className="text-zinc-300">{effective}</span>
      </span>
      {sym && (
        <span className="flex min-w-0 items-center gap-1.5" title={company?.sector ?? undefined}>
          <span className="text-zinc-600">·</span>
          <span className="font-mono font-bold text-zinc-100">{sym}</span>
          <span className="truncate text-zinc-300">{company ? company.name ?? "name unavailable" : "…"}</span>
        </span>
      )}
      {effective === "replay" && (
        <span className="ml-auto flex items-center gap-2">
          <input type="date" value={replay.date} max={new Date().toISOString().slice(0, 10)}
            onChange={(e) => e.target.value && setReplay({ ...replay, date: e.target.value })}
            className="rounded border border-white/10 bg-black px-1.5 py-0.5 text-zinc-200 [color-scheme:dark]" aria-label="Replay date" />
          <input type="time" value={replay.time} step={60}
            onChange={(e) => e.target.value && setReplay({ ...replay, time: e.target.value.slice(0, 5) })}
            className="rounded border border-white/10 bg-black px-1.5 py-0.5 text-zinc-200 [color-scheme:dark]" aria-label="Replay start time" />
          <span className="text-zinc-500">ET</span>
          <select value={replay.speed} onChange={(e) => setReplay({ ...replay, speed: Number(e.target.value) })}
            className="rounded border border-white/10 bg-black px-1 py-0.5 text-zinc-200" aria-label="Replay speed" title="1x plays one 1-minute bar a minute">
            {SPEEDS.map((s) => (
              <option key={s} value={s}>{s}x</option>
            ))}
          </select>
        </span>
      )}
    </div>
  );
}

/** Replay download progress, at the top of the agent list while the bars come in. */
function DownloadCard({ sym, replay, download }: { sym: string; replay: ReplaySpec; download: DownloadState }) {
  const done = TFS.filter((tf) => download[tf].state === "done").length;
  const failed = TFS.filter((tf) => download[tf].state === "error");
  const finished = done + failed.length === TFS.length;
  return (
    <div className={`rounded-xl border px-3 py-2 ${failed.length ? "border-rose-400/30" : finished ? "border-white/10" : "border-sky-400/30 bg-sky-400/[0.04]"}`}>
      <div className="flex items-center gap-2 text-xs">
        <span className="font-mono font-bold text-zinc-100">{sym}</span>
        <span className="text-zinc-400">
          {finished ? (failed.length ? "Replay data incomplete" : "Replay data ready") : "Downloading replay data from Massive"} · {replay.date} from {replay.time} ET
        </span>
        <span className="ml-auto text-[11px] text-zinc-500">{done}/{TFS.length}</span>
      </div>
      <div className="mt-1.5 h-1 overflow-hidden rounded bg-white/10">
        <div className={`h-full ${failed.length ? "bg-rose-400" : "bg-sky-400"} transition-all`} style={{ width: `${(done / TFS.length) * 100}%` }} />
      </div>
      <div className="mt-1.5 flex flex-wrap gap-x-3 gap-y-0.5 font-mono text-[10.5px]">
        {TFS.map((tf) => {
          const d = download[tf];
          return (
            <span key={tf} title={d.detail} className={d.state === "done" ? "text-emerald-300" : d.state === "error" ? "text-rose-300" : d.state === "downloading" ? "text-sky-300" : "text-zinc-600"}>
              {tf} {d.state === "done" ? `✓ ${d.bars.toLocaleString()}` : d.state === "downloading" ? "…" : d.state === "error" ? "failed" : "waiting"}
            </span>
          );
        })}
      </div>
    </div>
  );
}

/** The right-hand column: every agent flow started from a scanner row or an alert, newest first. */

const VERDICT_TONE: Record<string, string> = {
  BUY: "border-emerald-400/40 bg-emerald-400/10 text-emerald-300",
  SELL: "border-rose-400/40 bg-rose-400/10 text-rose-300",
  HOLD: "border-amber-400/40 bg-amber-400/10 text-amber-200",
};
// AGENT_STEP lines for an analyst's conclusion start with its label
const LABELS = ["Analyst", "Fundamentals"];

/** The models write a little Markdown; the panel shows plain text. */
function plain(text: string): string {
  return text.replace(/\*\*(.+?)\*\*/g, "$1").replace(/^#{1,6}\s+/gm, "");
}

/** The line that carries the call (FINAL / FUNDAMENTALS), else the first line. */
function firstLine(text: string): string {
  const lines = text.split("\n").map((l) => l.trim()).filter(Boolean);
  return lines.find((l) => /^(FINAL|FUNDAMENTALS|AGREE|DISAGREE)\b/i.test(l)) ?? lines[0] ?? "";
}

function time(ms: number): string {
  return new Date(ms).toLocaleTimeString("en-US", { hour12: false, hour: "2-digit", minute: "2-digit", second: "2-digit" });
}

function Step({ step }: { step: FlowStep }) {
  const label = LABELS.find((l) => step.message.startsWith(`${l}: `));
  const body = plain(label ? step.message.slice(label.length + 2) : step.message);
  return (
    <li className="relative pl-5">
      <span className={`absolute top-1.5 left-0 h-2 w-2 rounded-full ${label ? "bg-sky-400" : "bg-zinc-600"}`} />
      {label ? (
        // folded to its first line; click to read the whole conclusion
        <details className="group rounded-lg border border-white/10 bg-white/[0.03] px-3 py-1.5">
          <summary className="flex cursor-pointer list-none items-baseline gap-2 select-none">
            <span className="shrink-0 text-[10.5px] font-semibold tracking-wider text-sky-300 uppercase">
              {label === "Analyst" ? "News" : "Fundamentals"}
            </span>
            <span className="truncate text-xs text-zinc-300 group-open:hidden">{firstLine(body)}</span>
            <SpeakButton text={body} className="ml-auto" />
          </summary>
          <p className="mt-1 text-[13px] leading-relaxed whitespace-pre-wrap text-zinc-200">{body}</p>
        </details>
      ) : (
        <div className="flex items-start gap-1 text-sm text-zinc-300">
          <span className="min-w-0">{body}</span>
          <SpeakButton text={body} />
        </div>
      )}
      {step.pending && <div className="mt-1 text-xs text-zinc-500 italic">Thinking it over…</div>}
      {step.thoughts && (
        <p className="mt-1 text-xs leading-relaxed text-zinc-400 italic">
          {step.thoughts} <SpeakButton text={step.thoughts} className="align-middle not-italic" />
        </p>
      )}
      {step.reasoning && step.reasoning !== step.thoughts && (
        <details className="mt-1 text-xs text-zinc-500">
          <summary className="cursor-pointer select-none hover:text-zinc-300">Full reasoning</summary>
          <div className="mt-1 flex items-start gap-1">
            <p className="max-h-64 min-w-0 flex-1 overflow-auto whitespace-pre-wrap">{step.reasoning}</p>
            <SpeakButton text={step.reasoning} />
          </div>
        </details>
      )}
    </li>
  );
}

/**
 * One section of the Agents panel's accordion: an arrow, a title and a one-line summary while
 * folded. Only one section is open at a time, and the open one takes the panel's free height.
 */
function Section({
  title, summary, meta, badges, actions, tone, open, onToggle, children,
}: {
  title: ReactNode;
  summary?: string;
  meta?: ReactNode;
  badges?: ReactNode;
  actions?: ReactNode;
  tone?: string;
  open: boolean;
  onToggle: () => void;
  children: ReactNode;
}) {
  return (
    <article className={`flex flex-col rounded-lg border ${tone ?? "border-white/10 bg-white/[0.02]"} ${open ? "min-h-[14rem] flex-1" : "shrink-0"}`}>
      <header className="flex shrink-0 items-center gap-2 px-3 py-1.5">
        <button onClick={onToggle} className="flex min-w-0 flex-1 items-center gap-2 text-left" aria-expanded={open}>
          <span className={`text-[10px] text-zinc-500 transition-transform ${open ? "rotate-90" : ""}`}>▶</span>
          <span className="flex shrink-0 items-center gap-2">{title}</span>
          {!open && summary && <span className="min-w-0 truncate text-xs text-zinc-400">{summary}</span>}
          {open && badges && <span className="flex min-w-0 flex-wrap items-center gap-1.5">{badges}</span>}
          {meta && <span className="ml-auto shrink-0 text-[10.5px] text-zinc-500">{meta}</span>}
        </button>
        {actions}
      </header>
      {open && <div className="min-h-0 flex-1 overflow-auto border-t border-white/5 px-3 py-2">{children}</div>}
    </article>
  );
}

const Group = ({ children }: { children: ReactNode }) => (
  <div className="shrink-0 px-1 pt-1 text-[10px] font-semibold tracking-wider text-zinc-500 uppercase">{children}</div>
);

/** A flow's steps, judge call and earlier runs: the body of its accordion section. */
function FlowBody({ flow }: { flow: Flow }) {
  const busy = flow.status === "queued" || flow.status === "running";
  const tokens = flow.tokens?.totals?.total;
  return (
    <>
      {flow.feed === "sim" && <p className="mb-2 text-[11px] text-amber-300/80">Replayed session: the agents are told these are past prices, not live trading.</p>}
      {flow.steps.length === 0 && busy && <p className="text-sm text-zinc-500">{flow.status === "queued" ? "Waiting for the model…" : "Starting…"}</p>}
      <ol className="flex flex-col gap-2.5">
        {flow.steps.map((s, i) => (
          <Step key={i} step={s} />
        ))}
      </ol>
      {flow.thoughts && (
        <div className={`mt-3 rounded-lg border px-3 py-1.5 ${VERDICT_TONE[flow.verdict ?? ""] ?? "border-white/10"}`}>
          <div className="flex items-center gap-1 text-[10.5px] font-semibold tracking-wider uppercase">
            Judge · {flow.verdict}
            <SpeakButton text={`Judge says ${flow.verdict ?? ""}. ${plain(flow.thoughts)}`} className="ml-auto" />
          </div>
          <p className="mt-1 text-[13px] leading-relaxed whitespace-pre-wrap text-zinc-100">{plain(flow.thoughts)}</p>
        </div>
      )}
      {flow.error && (
        <p className="mt-3 flex items-start gap-1 text-sm text-rose-300">
          <span className="min-w-0">{flow.error}</span>
          <SpeakButton text={flow.error} />
        </p>
      )}
      {flow.earlier && flow.earlier.length > 0 && (
        <details className="mt-3 text-xs text-zinc-500">
          <summary className="cursor-pointer select-none hover:text-zinc-300">
            Earlier run{flow.earlier.length === 1 ? "" : "s"} ({flow.earlier.length})
          </summary>
          <ul className="mt-2 flex flex-col gap-2">
            {flow.earlier.map((r, i) => (
              <li key={i} className="rounded-lg border border-white/10 px-3 py-2">
                <div className="flex items-center gap-2">
                  {r.verdict && <span className={`rounded border px-1.5 text-[11px] font-semibold ${VERDICT_TONE[r.verdict] ?? ""}`}>{r.verdict}</span>}
                  <span>{r.finishedAt ? time(r.finishedAt) : ""}</span>
                  {r.error && <span className="text-rose-300/80">{r.error}</span>}
                  {r.thoughts && <SpeakButton text={plain(r.thoughts)} className="ml-auto" />}
                </div>
                {r.thoughts && <p className="mt-1 whitespace-pre-wrap text-zinc-400">{plain(r.thoughts)}</p>}
              </li>
            ))}
          </ul>
        </details>
      )}
      {tokens ? <p className="mt-2 text-right text-[10.5px] text-zinc-600">{tokens.toLocaleString()} tokens</p> : null}
    </>
  );
}

/** The Description section of the accordion: the company's description from Massive. */
function descriptionItem(sym: string, info: TickerInfo | null): DeskItem {
  const text = info?.description ?? null;
  return {
    key: "desk:description",
    title: "Description",
    summary: text ? firstLine(text) : info ? (info.error ? "unavailable" : "no description") : "loading…",
    meta: info?.sector ?? undefined,
    speech: text ?? undefined,
    body: text ? (
      <div className="text-[13px] leading-relaxed text-zinc-200">
        {info?.name && <p className="mb-1 font-semibold text-zinc-100">{info.name}</p>}
        <p className="whitespace-pre-wrap">{text}</p>
        {info?.homepage && (
          <a href={info.homepage} target="_blank" rel="noreferrer" className="mt-2 inline-block text-xs text-sky-400 hover:text-sky-300">
            {info.homepage}
          </a>
        )}
      </div>
    ) : (
      <p className="text-xs text-zinc-500">
        {info ? (info.error ? `Couldn't load ${sym}'s description from Massive: ${info.error}` : `Massive has no description for ${sym}.`) : "Loading…"}
      </p>
    ),
  };
}

const ONLY_SELECTED_KEY = "massive-ui.agents.onlySelected";

/** The All / Selected switch in the panel header. */
function OnlySelectedSwitch({ on, onChange, sym }: { on: boolean; onChange: (on: boolean) => void; sym: string | null }) {
  return (
    <label className="flex cursor-pointer items-center gap-2 text-xs text-zinc-400 select-none" title="Show every ticker's agents, or only the selected ticker's">
      <span className={on ? "text-zinc-500" : "text-zinc-200"}>All</span>
      <button
        role="switch"
        aria-checked={on}
        aria-label="Show only the selected ticker"
        onClick={() => onChange(!on)}
        className={`relative h-4.5 w-8 rounded-full transition-colors ${on ? "bg-sky-500/70" : "bg-white/15"}`}
      >
        <span className={`absolute top-0.5 left-0.5 h-3.5 w-3.5 rounded-full bg-white transition-transform ${on ? "translate-x-3.5" : ""}`} />
      </button>
      <span className={on ? "text-zinc-200" : "text-zinc-500"}>
        Selected{on && sym ? <span className="ml-1 font-mono text-sky-300">{sym}</span> : null}
      </span>
    </label>
  );
}

export function AgentPanel({
  agents, selected, onRerun, className = "",
}: { agents: Agents; selected: string | null; onRerun: (sym: string, source: Flow["source"]) => void; className?: string }) {
  // One accordion section open at a time; undefined = the default pick below, null = all folded.
  const [openKey, setOpenKey] = useState<string | null | undefined>(undefined);
  const [analyses, setAnalyses] = useState<ChartAnalysis[]>([]);
  const [onlySelected, setOnlySelected] = useState(false);
  useEffect(() => {
    // read after mount so the server render and the first client render match
    const id = setTimeout(() => setOnlySelected(localStorage.getItem(ONLY_SELECTED_KEY) === "1"), 0);
    return () => clearTimeout(id);
  }, []);
  const setOnly = (on: boolean) => {
    setOnlySelected(on);
    localStorage.setItem(ONLY_SELECTED_KEY, on ? "1" : "0");
  };
  const flows = onlySelected ? agents.flows.filter((f) => f.sym === selected) : agents.flows;
  const market = useMarket();
  const [replayInput, setReplayInput] = useState<ReplaySpec>(() => ({ date: lastWeekday(), time: "09:30", speed: 1 }));
  const effective: "live" | "replay" = market?.market === "closed" ? "replay" : "live";
  // one object per spec, so the chart reconnects only when the date, time or speed changes
  const replay = useMemo<ReplaySpec | null>(
    () => (effective === "replay" ? { date: replayInput.date, time: replayInput.time, speed: replayInput.speed } : null),
    [effective, replayInput.date, replayInput.time, replayInput.speed],
  );
  const [download, setDownload] = useState<{ sym: string; replay: ReplaySpec; download: DownloadState } | null>(null);
  const company = useTickerInfo(selected);
  const desk = selected ? chartDeskItems(selected, analyses) : [];
  if (selected) desk.push(descriptionItem(selected, company));
  // by default a running flow shows its steps, else the chart desk's final reasoning
  const running = flows.find((f) => f.status === "queued" || f.status === "running");
  const shownKey = openKey !== undefined ? openKey : running ? running.key : desk.length ? desk[0].key : null;
  const toggle = (key: string) => setOpenKey(shownKey === key ? null : key);

  return (
    <section className={`flex min-h-80 min-w-0 flex-col rounded-xl border border-white/10 bg-black ${className}`}>
      <div className="flex items-center justify-between gap-3 border-b border-white/10 px-4 py-2">
        <h2 className="text-sm font-semibold text-zinc-200">Agents</h2>
        <div className="flex items-center gap-3">
          <OnlySelectedSwitch on={onlySelected} onChange={setOnly} sym={selected} />
          {agents.flows.some((f) => f.status === "done" || f.status === "error") && (
            <button onClick={agents.clear} className="text-xs text-zinc-500 hover:text-zinc-300">
              Clear finished
            </button>
          )}
          <span className="flex items-center gap-1.5 rounded-full border border-white/10 px-2 py-0.5 text-[11px] text-zinc-400" title={agents.model ?? undefined}>
            <Dot tone={agents.connected ? "ok" : "bad"} />
            {agents.connected ? agents.model ?? "connected" : "agent service offline"}
          </span>
        </div>
      </div>
      <MarketBar effective={effective} replay={replayInput} setReplay={setReplayInput} sym={selected} company={company} />
      {download && (
        <div className="shrink-0 px-2 pt-2">
          <DownloadCard sym={download.sym} replay={download.replay} download={download.download} />
        </div>
      )}
      {/* the chart sits at the top, under the replay progress */}
      <TickerChart sym={selected} replay={replay} onDownload={setDownload} onAnalyses={setAnalyses} />
      <div className="flex min-h-48 flex-1 flex-col gap-1.5 overflow-auto p-2">
        {desk.length > 0 && <Group>Chart desk · {selected}</Group>}
        {desk.map((d) => (
          <Section
            key={d.key}
            title={<span className="text-[11px] font-semibold tracking-wider text-sky-300 uppercase">{d.title}</span>}
            summary={d.summary}
            meta={d.meta}
            badges={d.badges}
            tone={d.tone}
            actions={d.speech ? <SpeakButton text={d.speech} /> : undefined}
            open={shownKey === d.key}
            onToggle={() => toggle(d.key)}
          >
            {d.body}
          </Section>
        ))}
        <Group>Scanner agents</Group>
        {flows.length === 0 ? (
          <div className="flex flex-col items-center gap-2 p-4 text-center">
            {onlySelected && agents.flows.length > 0 ? (
              <>
                <p className="max-w-sm text-sm text-zinc-400">
                  {selected ? <>No agent run for <span className="font-mono text-zinc-200">{selected}</span> yet.</> : "No ticker selected."}
                </p>
                <p className="max-w-sm text-xs text-zinc-500">Switch to All to see every ticker&apos;s agents.</p>
              </>
            ) : (
              <>
                <p className="max-w-sm text-sm text-zinc-400">Click a ticker in the scanner or an alert to start its agents.</p>
                <p className="max-w-sm text-xs text-zinc-500">
                  Clicking fetches the ticker&apos;s SEC filings (it then gets a blue dot), the fundamentals analyst reads them, then the judge
                  makes the call. News is read by the chart desk every 15 minutes and goes into its final reasoning.
                </p>
              </>
            )}
            {!agents.connected && (
              <p className="max-w-sm text-xs text-rose-300/80">
                The agent service isn&apos;t reachable at port 8002 on this page&apos;s host. Start it in ai-agents with{" "}
                <code className="font-mono">.venv/bin/uvicorn main:app --host 0.0.0.0 --port 8002</code> (without --host it only answers localhost).
              </p>
            )}
          </div>
        ) : (
          flows.map((f) => {
            const busy = f.status === "queued" || f.status === "running";
            return (
              <Section
                key={f.key}
                title={
                  <>
                    <span className="font-mono text-sm font-bold text-zinc-100">{f.sym}</span>
                    <span className="rounded border border-white/10 px-1.5 text-[10.5px] text-zinc-400">{f.source === "alert" ? "alert" : "scanner"}</span>
                    {f.verdict && <span className={`rounded border px-1.5 text-[11px] font-semibold ${VERDICT_TONE[f.verdict] ?? ""}`}>{f.verdict}</span>}
                    {f.cached && <span className="text-[10.5px] text-zinc-500">reused</span>}
                  </>
                }
                summary={f.thoughts ? firstLine(plain(f.thoughts)) : undefined}
                meta={
                  <span className="flex items-center gap-1.5">
                    {busy && <Dot tone="ok" />}
                    {f.status === "queued" ? "waiting" : f.status === "running" ? "working" : f.status === "error" ? "stopped" : time(f.finishedAt ?? f.startedAt)}
                  </span>
                }
                actions={
                  busy ? (
                    <button onClick={() => agents.stop(f.sym)} className="shrink-0 text-xs text-rose-300 hover:text-rose-200">
                      Stop
                    </button>
                  ) : (
                    <button onClick={() => onRerun(f.sym, f.source)} className="shrink-0 text-xs text-sky-400 hover:text-sky-300" title="Run the agents again, ignoring a recent call">
                      Rerun
                    </button>
                  )
                }
                open={shownKey === f.key}
                onToggle={() => toggle(f.key)}
              >
                <FlowBody flow={f} />
              </Section>
            );
          })
        )}
      </div>
    </section>
  );
}
