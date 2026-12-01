import { tickerInfo } from "@/lib/ticker";

/** GET /api/ticker?sym=NVDA -> TickerInfo (company name and description from Massive, cached a day). */
export async function GET(req: Request) {
  const sym = new URL(req.url).searchParams.get("sym")?.trim();
  if (!sym || !/^[A-Za-z0-9.\-]{1,12}$/.test(sym)) return Response.json({ error: "sym is required" }, { status: 400 });
  return Response.json(await tickerInfo(sym));
}
