import { config } from "@/lib/config";
import type { Candle } from "@/lib/types";

/**
 * GET /api/candles?sym=NVDA&tf=5m&days=2 -> the ticker's candles for its last `days` trading days
 * (1-5, ET dates), from Massive's aggregates (`/v2/aggs/ticker/{sym}/range/{mult}/{span}/{from}/{to}`),
 * pre- and post-market included. The key stays on the server.
 */

const MAX_DAYS = 5;
// enough calendar days to cover 5 trading days across a weekend plus a holiday
const LOOKBACK_CALENDAR_DAYS = 12;
// timeframe -> [multiplier, timespan]
const TIMEFRAMES: Record<string, [number, "minute" | "hour"]> = {
  "1m": [1, "minute"],
  "5m": [5, "minute"],
  "15m": [15, "minute"],
  "30m": [30, "minute"],
  "1h": [1, "hour"],
};
const etDate = new Intl.DateTimeFormat("en-CA", { timeZone: "America/New_York", year: "numeric", month: "2-digit", day: "2-digit" });
const SYMBOL = /^[A-Z][A-Z0-9.\-]{0,9}$/;

function ymd(d: Date): string {
  return d.toISOString().slice(0, 10);
}

export async function GET(request: Request) {
  const url = new URL(request.url);
  const sym = (url.searchParams.get("sym") ?? "").toUpperCase();
  const tf = url.searchParams.get("tf") ?? "";
  const frame = TIMEFRAMES[tf];
  const days = Math.min(MAX_DAYS, Math.max(1, Math.trunc(Number(url.searchParams.get("days") ?? 1)) || 1));
  if (!SYMBOL.test(sym) || !frame) return Response.json({ error: "bad sym or tf" }, { status: 400 });
  if (!config.massiveApiKey) return Response.json({ error: "MASSIVE_API_KEY is not set" }, { status: 503 });

  const [mult, span] = frame;
  const to = new Date();
  const from = new Date(to.getTime() - LOOKBACK_CALENDAR_DAYS * 86_400_000);
  const api =
    `${config.massiveRestUrl}/v2/aggs/ticker/${encodeURIComponent(sym)}/range/${mult}/${span}/${ymd(from)}/${ymd(to)}` +
    `?adjusted=true&sort=asc&limit=50000`;
  try {
    const res = await fetch(api, { headers: { Authorization: `Bearer ${config.massiveApiKey}` }, cache: "no-store" });
    if (!res.ok) return Response.json({ error: `Massive HTTP ${res.status}` }, { status: 502 });
    const body = (await res.json()) as { results?: { t: number; o: number; h: number; l: number; c: number; v: number }[] };
    const all = body.results ?? [];
    // keep the last `days` trading days (by ET date)
    const dates = [...new Set(all.map((r) => etDate.format(r.t)))].slice(-days);
    const keep = new Set(dates);
    const candles: Candle[] = all
      .filter((r) => keep.has(etDate.format(r.t)))
      .map((r) => ({ t: r.t, o: r.o, h: r.h, l: r.l, c: r.c, v: r.v }));
    return Response.json({ sym, tf, days, dates, candles, at: Date.now() });
  } catch (e) {
    return Response.json({ error: (e as Error).message }, { status: 502 });
  }
}
