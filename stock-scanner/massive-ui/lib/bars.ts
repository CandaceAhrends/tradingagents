import { config } from "./config";
import type { Candle } from "./types";

/**
 * A ticker's bars from Massive's aggregates (`/v2/aggs/ticker/{sym}/range/{mult}/{span}/{from}/{to}`),
 * oldest first, pre- and post-market included. Follows `next_url` when one call isn't enough.
 * The key goes in a header and stays on the server.
 */
export async function fetchBars(sym: string, mult: number, span: "second" | "minute" | "hour", from: Date, to: Date): Promise<Candle[]> {
  if (!config.massiveApiKey) throw new Error("MASSIVE_API_KEY is not set");
  const ymd = (d: Date) => d.toISOString().slice(0, 10);
  let url: string | null =
    `${config.massiveRestUrl}/v2/aggs/ticker/${encodeURIComponent(sym)}/range/${mult}/${span}/${ymd(from)}/${ymd(to)}` +
    `?adjusted=true&sort=asc&limit=50000`;
  const out: Candle[] = [];
  for (let page = 0; url && page < 5; page++) {
    const res: Response = await fetch(url, { headers: { Authorization: `Bearer ${config.massiveApiKey}` }, cache: "no-store" });
    if (!res.ok) throw new Error(`Massive HTTP ${res.status}`);
    const body = (await res.json()) as { results?: Candle[]; next_url?: string };
    for (const r of body.results ?? []) out.push({ t: r.t, o: r.o, h: r.h, l: r.l, c: r.c, v: r.v, vw: r.vw });
    url = body.next_url ?? null;
  }
  return out;
}
