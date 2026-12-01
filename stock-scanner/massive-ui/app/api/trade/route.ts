import { config } from "@/lib/config";
import { getHub } from "@/lib/hub";
import type { PaperSnapshot } from "@/lib/types";

const SYMBOL = /^[A-Z][A-Z0-9.\-]{0,9}$/;
const ACTIONS = new Set(["buy", "sell", "flatten", "reverse", "reset"]);

// tickers with an open paper position, from the last snapshot: they get the scanner's price as a mark
let held: string[] = [];

/**
 * Paper trading for the chart's Buy/Sell strip. The account itself is trader/trade_execution.py,
 * in memory in ai-agents (:8002, /api/paper); this route only passes calls through and adds prices.
 *
 * GET  /api/trade?sym=NVDA&last=181.25&replay=0 -> PaperSnapshot. `last` (the chart's price) marks
 *      the ticker on screen. Outside a replay, every other held ticker is marked at the scanner's
 *      last price, so the global P&L keeps moving while you look at another ticker.
 * POST /api/trade {action: buy|sell|flatten|reverse|reset, sym, qty, price} -> the fill + snapshot.
 */
async function paper(path: string, body?: unknown): Promise<Response> {
  try {
    const r = await fetch(`${config.agentsHttp}/api/paper${path}`, {
      method: body === undefined ? "GET" : "POST",
      headers: body === undefined ? undefined : { "content-type": "application/json" },
      body: body === undefined ? undefined : JSON.stringify(body),
      cache: "no-store",
    });
    const data = (await r.json()) as Record<string, unknown>;
    if (!r.ok) return Response.json({ error: String(data.detail ?? r.statusText) }, { status: r.status });
    const positions = (data as unknown as PaperSnapshot).positions;
    if (Array.isArray(positions)) held = positions.filter((p) => p.shares !== 0).map((p) => p.ticker);
    return Response.json(data);
  } catch {
    return Response.json({ error: `can't reach ai-agents at ${config.agentsHttp} (start it to paper trade)` }, { status: 502 });
  }
}

export async function GET(request: Request) {
  const url = new URL(request.url);
  const sym = (url.searchParams.get("sym") ?? "").toUpperCase();
  const last = Number(url.searchParams.get("last"));
  const replay = url.searchParams.get("replay") === "1";
  const marks: Record<string, number> = {};
  if (SYMBOL.test(sym) && last > 0) marks[sym] = last;
  if (!replay && held.some((s) => s !== sym)) {
    const prices = new Map(getHub().scanSnapshot().rows.map((r) => [r.sym, r.price]));
    for (const s of held) if (s !== sym && (prices.get(s) ?? 0) > 0) marks[s] = prices.get(s)!;
  }
  if (Object.keys(marks).length) {
    const r = await paper("/marks", { marks });
    if (!r.ok) return r;
  }
  return paper(SYMBOL.test(sym) ? `?sym=${sym}` : "");
}

export async function POST(request: Request) {
  let body: Record<string, unknown>;
  try {
    body = (await request.json()) as Record<string, unknown>;
  } catch {
    return Response.json({ error: "body must be JSON" }, { status: 400 });
  }
  const action = String(body.action ?? "");
  if (!ACTIONS.has(action)) return Response.json({ error: "bad action" }, { status: 400 });
  if (action === "reset") return paper("/reset", {});
  const sym = String(body.sym ?? "").toUpperCase();
  const price = Number(body.price);
  const qty = Math.trunc(Number(body.qty ?? 0));
  if (!SYMBOL.test(sym)) return Response.json({ error: "bad sym" }, { status: 400 });
  if (!(price > 0)) return Response.json({ error: `no price for ${sym} yet` }, { status: 400 });
  if ((action === "buy" || action === "sell") && !(qty > 0)) return Response.json({ error: "qty must be above 0" }, { status: 400 });
  return paper("/order", { action, sym, qty, price });
}
