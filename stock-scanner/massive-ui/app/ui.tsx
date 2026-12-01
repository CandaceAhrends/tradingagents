/** Formatting helpers and small pieces shared by the tabs. */

// ---------------------------------------------------------------------------

export const nf = new Intl.NumberFormat("en-US");
export function num(v: number | null | undefined, digits = 0): string {
  if (v === null || v === undefined || Number.isNaN(v)) return "–";
  return v.toLocaleString("en-US", { maximumFractionDigits: digits, minimumFractionDigits: digits });
}
export function compact(v: number | null | undefined): string {
  if (v === null || v === undefined) return "–";
  if (Math.abs(v) < 1000) return nf.format(Math.round(v));
  if (Math.abs(v) < 1e6) return `${(v / 1e3).toFixed(v < 1e4 ? 1 : 0)}k`;
  return `${(v / 1e6).toFixed(1)}M`;
}
export function bytes(v: number | undefined): string {
  if (v === undefined) return "–";
  if (v < 1024) return `${v} B`;
  if (v < 1024 ** 2) return `${(v / 1024).toFixed(1)} KB`;
  if (v < 1024 ** 3) return `${(v / 1024 ** 2).toFixed(1)} MB`;
  return `${(v / 1024 ** 3).toFixed(2)} GB`;
}
/** Latency: ms, then s / min / h / d (a replayed day shows up as days old). */
export function ms(v: number | null | undefined): string {
  if (v === null || v === undefined) return "–";
  if (v < 10_000) return `${num(v)} ms`;
  if (v < 60_000) return `${(v / 1000).toFixed(0)} s`;
  if (v < 3_600_000) return `${(v / 60_000).toFixed(1)} min`;
  if (v < 86_400_000) return `${(v / 3_600_000).toFixed(1)} h`;
  return `${(v / 86_400_000).toFixed(1)} d`;
}
export function clock(msTs: number | undefined): string {
  if (!msTs) return "–";
  return new Date(msTs).toLocaleTimeString("en-US", { hour12: false, hour: "2-digit", minute: "2-digit", second: "2-digit" });
}
export function uptime(sec: number | undefined): string {
  if (sec === undefined) return "–";
  if (sec < 60) return `${Math.round(sec)}s`;
  if (sec < 3600) return `${Math.floor(sec / 60)}m ${Math.round(sec % 60)}s`;
  return `${Math.floor(sec / 3600)}h ${Math.floor((sec % 3600) / 60)}m`;
}

/** A-C, D-F, ... in letter order, OTHER last. */
export function bucketOrder(a: string, b: string): number {
  if (a === "OTHER") return 1;
  if (b === "OTHER") return -1;
  return a.localeCompare(b);
}

export function Dot({ tone }: { tone: "ok" | "warn" | "bad" | "idle" }) {
  const color = { ok: "bg-emerald-400", warn: "bg-amber-400", bad: "bg-rose-500", idle: "bg-zinc-600" }[tone];
  return <span className={`inline-block h-2 w-2 shrink-0 rounded-full ${color} ${tone === "ok" ? "shadow-[0_0_8px] shadow-emerald-400/60" : ""}`} />;
}

