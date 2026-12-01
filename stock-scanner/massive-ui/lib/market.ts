import { config } from "./config";
import type { MarketStatus } from "./types";

/**
 * Whether the US market is open right now, from Massive's `/v1/marketstatus/now`.
 * "open" = regular session, "extended-hours" = pre-market or after-hours, "closed" otherwise.
 * Cached for 30 s, so every tab and the chart share one call.
 */
const TTL_MS = 30_000;
let cached: { at: number; value: MarketStatus } | null = null;

export async function marketStatus(): Promise<MarketStatus> {
  if (cached && Date.now() - cached.at < TTL_MS) return cached.value;
  let value: MarketStatus;
  if (!config.massiveApiKey) {
    value = { market: "unknown", detail: "MASSIVE_API_KEY is not set", at: Date.now() };
  } else {
    try {
      const res = await fetch(`${config.massiveRestUrl}/v1/marketstatus/now`, {
        headers: { Authorization: `Bearer ${config.massiveApiKey}` },
        cache: "no-store",
      });
      if (!res.ok) throw new Error(`Massive HTTP ${res.status}`);
      const body = (await res.json()) as { market?: string; earlyHours?: boolean; afterHours?: boolean; serverTime?: string };
      const m = body.market;
      value = {
        market: m === "open" || m === "closed" || m === "extended-hours" ? m : "unknown",
        detail: body.earlyHours ? "pre-market" : body.afterHours ? "after-hours" : null,
        serverTime: body.serverTime ?? null,
        at: Date.now(),
      };
    } catch (e) {
      value = { market: "unknown", detail: (e as Error).message, at: Date.now() };
    }
  }
  cached = { at: Date.now(), value };
  return value;
}
