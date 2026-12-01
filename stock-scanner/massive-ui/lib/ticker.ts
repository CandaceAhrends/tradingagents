import { config } from "./config";
import type { TickerInfo } from "./types";

/**
 * A company's name and description from Massive's `/v3/reference/tickers/{sym}`.
 * Cached in memory for a day (names barely change); a failed lookup is retried after a minute.
 */
const TTL_MS = 24 * 60 * 60_000;
const RETRY_MS = 60_000;
const cache = new Map<string, { at: number; value: TickerInfo }>();
const inflight = new Map<string, Promise<TickerInfo>>();

async function load(sym: string): Promise<TickerInfo> {
  if (!config.massiveApiKey) return { sym, name: null, description: null, error: "MASSIVE_API_KEY is not set" };
  try {
    const res = await fetch(`${config.massiveRestUrl}/v3/reference/tickers/${encodeURIComponent(sym)}`, {
      headers: { Authorization: `Bearer ${config.massiveApiKey}` },
      cache: "no-store",
    });
    if (!res.ok) throw new Error(`Massive HTTP ${res.status}`);
    const body = (await res.json()) as {
      results?: { name?: string; description?: string; homepage_url?: string; sic_description?: string };
    };
    const r = body.results ?? {};
    return { sym, name: r.name ?? null, description: r.description ?? null, homepage: r.homepage_url ?? null, sector: r.sic_description ?? null };
  } catch (e) {
    return { sym, name: null, description: null, error: (e as Error).message };
  }
}

export async function tickerInfo(raw: string): Promise<TickerInfo> {
  const sym = raw.trim().toUpperCase();
  const hit = cache.get(sym);
  if (hit && Date.now() - hit.at < (hit.value.error ? RETRY_MS : TTL_MS)) return hit.value;
  let p = inflight.get(sym);
  if (!p) {
    p = load(sym).then((value) => {
      cache.set(sym, { at: Date.now(), value });
      inflight.delete(sym);
      return value;
    });
    inflight.set(sym, p);
  }
  return p;
}
