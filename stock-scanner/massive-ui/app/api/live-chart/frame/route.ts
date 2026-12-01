import { getHub } from "@/lib/hub";
import { getLiveCharts, isChartTf } from "@/lib/livechart";

const SYMBOL = /^[A-Z][A-Z0-9.\-]{0,9}$/;

/**
 * GET /api/live-chart/frame?sym=NVDA&tf=1m -> the newest frame of that ticker's live chart, for the
 * watcher (CHART_SOURCE=live). Without `sym`, the chart opened most recently in the page.
 * Asking keeps the chart open (it closes after 5 idle minutes). Returns { frame: null, status }
 * while the chart is still seeding or waiting for the stream. `desk` is the scanner agents' latest
 * call for the ticker (verdict, judge, fundamentals), or null, for the watcher's final reasoning.
 */
export async function GET(request: Request) {
  const url = new URL(request.url);
  const charts = getLiveCharts();
  let sym = (url.searchParams.get("sym") ?? "").toUpperCase();
  let tf = url.searchParams.get("tf") ?? "";
  let replay = null;
  if (!sym) {
    if (!charts.active) return Response.json({ frame: null, status: { state: "error", detail: "no chart is open in the page; click a ticker" } });
    sym = charts.active.sym;
    tf ||= charts.active.tf;
    replay = charts.active.replay; // the watcher follows the page's replay too
  }
  tf ||= "1m";
  if (!SYMBOL.test(sym) || !isChartTf(tf)) return Response.json({ error: "bad sym or tf" }, { status: 400 });
  const chart = charts.peek(sym, tf, replay);
  const desk = getHub().deskNotes?.get(sym) ?? null; // deskNotes is missing on a hub from older code
  return Response.json({ sym, tf, frame: chart.frame, status: chart.status, desk });
}
