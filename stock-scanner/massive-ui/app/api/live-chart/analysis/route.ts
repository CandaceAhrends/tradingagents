import { getLiveCharts } from "@/lib/livechart";
import type { ChartAnalysis, NewsAlert } from "@/lib/types";

const SYMBOL = /^[A-Z][A-Z0-9.\-]{0,9}$/;
const MAX_TEXT = 20_000;
let seq = 0;

/**
 * POST /api/live-chart/analysis <- the watcher's Chart Analyst reply for one frame, as JSON
 *   { sym, frame, source, analysis, skipped, technicals, news_summary, kind, why, desk_verdict }.
 * kind "chart" is the Chart Analyst's read (every minute); "final" is the Final Reasoner's;
 * "news_alert" is the News Analyst's triage of new articles, with
 *   alert: { level: "alert" | "look", headline, reason, url, publisher, published_utc },
 * which the live chart shows as a banner.
 * It shows in the Chart Analyst section above the live chart for that ticker.
 * GET /api/live-chart/analysis?sym=NVDA -> the recent replies for a ticker, newest first.
 */
export async function POST(request: Request) {
  let body: Record<string, unknown>;
  try {
    body = (await request.json()) as Record<string, unknown>;
  } catch {
    return Response.json({ error: "body must be JSON" }, { status: 400 });
  }
  const sym = String(body.sym ?? "").toUpperCase();
  if (!SYMBOL.test(sym)) return Response.json({ error: "bad sym" }, { status: 400 });
  const text = (v: unknown) => (typeof v === "string" && v.trim() ? v.slice(0, MAX_TEXT) : null);
  const technicals =
    body.technicals && typeof body.technicals === "object"
      ? Object.fromEntries(Object.entries(body.technicals as Record<string, unknown>).map(([k, v]) => [k, String(v)]))
      : null;
  const kind = body.kind === "final" ? "final" : body.kind === "news_alert" ? "news_alert" : "chart";
  let alert: NewsAlert | null = null;
  if (kind === "news_alert") {
    const raw = (body.alert && typeof body.alert === "object" ? body.alert : {}) as Record<string, unknown>;
    const url = text(raw.url);
    alert = {
      level: raw.level === "alert" ? "alert" : "look",
      headline: text(raw.headline)?.slice(0, 300) ?? "",
      reason: text(raw.reason)?.slice(0, 500) ?? text(body.analysis) ?? "",
      url: url && /^https?:\/\//.test(url) ? url : null,
      publisher: text(raw.publisher),
      publishedUtc: text(raw.published_utc),
    };
    if (!alert.headline) return Response.json({ error: "news_alert needs alert.headline" }, { status: 400 });
  }
  const a: ChartAnalysis = {
    id: `${sym}-${Date.now()}-${++seq}`,
    sym,
    kind,
    alert,
    why: text(body.why),
    deskVerdict: text(body.desk_verdict),
    frame: Number(body.frame) || 0,
    source: text(body.source) ?? "live",
    analysis: text(body.analysis) ?? "",
    skipped: text(body.skipped),
    technicals,
    newsSummary: text(body.news_summary),
    at: Date.now(),
  };
  getLiveCharts().addAnalysis(a);
  return Response.json({ ok: true, id: a.id });
}

export async function GET(request: Request) {
  const sym = (new URL(request.url).searchParams.get("sym") ?? "").toUpperCase();
  if (!SYMBOL.test(sym)) return Response.json({ error: "bad sym" }, { status: 400 });
  return Response.json({ sym, analyses: getLiveCharts().analysesFor(sym) });
}
