import { getLiveCharts, isChartTf } from "@/lib/livechart";
import { parseReplay } from "@/lib/replay";

const HEARTBEAT_MS = 15_000;
const SYMBOL = /^[A-Z][A-Z0-9.\-]{0,9}$/;

/**
 * GET /api/live-chart?sym=NVDA&tf=1m -> Server-Sent Events for one ticker's live EMA chart
 * (lib/livechart.ts). Sends `snapshot` (recent bars and their 5/9/21/55/200 EMAs), then `bar`
 * for each new or updated bar, `frame` every LIVE_FRAME_SEC, and `status`. The chart is shared
 * by every tab on the same ticker and timeframe.
 * With `&replay=2026-11-27&time=09:30&speed=1` (market closed) the chart plays that day from Massive's
 * aggregates instead of the socket, and sends `download` progress while the bars come in. `analyses` (on connect) and `analysis` carry the
 * watcher's Chart Analyst replies for the ticker (POST /api/live-chart/analysis).
 */
export async function GET(request: Request) {
  const url = new URL(request.url);
  const sym = (url.searchParams.get("sym") ?? "").toUpperCase();
  const tf = url.searchParams.get("tf") ?? "1m";
  if (!SYMBOL.test(sym) || !isChartTf(tf)) return Response.json({ error: "bad sym or tf" }, { status: 400 });
  let replay = null;
  if (url.searchParams.has("replay")) {
    const r = parseReplay(url.searchParams.get("replay"), url.searchParams.get("time"), url.searchParams.get("speed"));
    if (typeof r === "string") return Response.json({ error: r }, { status: 400 });
    replay = r;
  }

  const charts = getLiveCharts();
  const chart = charts.acquire(sym, tf, true, replay);
  const encoder = new TextEncoder();
  const signal = request.signal;

  const stream = new ReadableStream<Uint8Array>({
    start(controller) {
      let closed = false;
      const send = (event: string, data: unknown) => {
        if (closed) return;
        controller.enqueue(encoder.encode(`event: ${event}\ndata: ${JSON.stringify(data)}\n\n`));
      };
      send("snapshot", chart.snapshot());
      send("analyses", charts.analysesFor(sym));
      const off = chart.on(send);
      const beat = setInterval(() => {
        if (!closed) controller.enqueue(encoder.encode(": keep-alive\n\n"));
      }, HEARTBEAT_MS);
      signal.addEventListener("abort", () => {
        closed = true;
        off();
        clearInterval(beat);
        charts.release(chart);
        try {
          controller.close();
        } catch {
          /* already closed */
        }
      });
    },
  });

  return new Response(stream, {
    headers: {
      "Content-Type": "text/event-stream; charset=utf-8",
      "Cache-Control": "no-cache, no-transform",
      Connection: "keep-alive",
      "X-Accel-Buffering": "no",
    },
  });
}
