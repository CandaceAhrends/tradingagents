/**
 * Exchange-traded products to keep out of the scanner: ETFs, ETNs, ETVs and ETSs, from Massive's
 * reference tickers (`/v3/reference/tickers?type=...`, paged through next_url).
 *
 * Loaded once when the server starts and again every day. Until the first load finishes (or if it
 * fails) nothing is hidden, and it retries a minute later.
 */
import { config } from "./config";

const TYPES = ["ETF", "ETN", "ETV", "ETS"];
const RELOAD_MS = 24 * 60 * 60_000;
const RETRY_MS = 60_000;
const MAX_PAGES = 50;

export interface EtfState {
  status: "idle" | "loading" | "ready" | "error" | "no-key";
  count: number;
  detail?: string;
}

export class EtfList {
  tickers = new Set<string>();
  state: EtfState = { status: config.massiveApiKey ? "idle" : "no-key", count: 0 };

  /** @param onLoad called after each successful load with the new set. */
  constructor(private onLoad: (tickers: Set<string>) => void) {
    if (config.massiveApiKey) void this.load();
  }

  has(sym: string): boolean {
    return this.tickers.has(sym);
  }

  private async load() {
    this.state = { ...this.state, status: "loading" };
    try {
      const all = new Set<string>();
      for (const type of TYPES) {
        let url: string | null =
          `${config.massiveRestUrl}/v3/reference/tickers?type=${type}&market=stocks&active=true&limit=1000`;
        for (let page = 0; url && page < MAX_PAGES; page++) {
          const res: Response = await fetch(url, { headers: { Authorization: `Bearer ${config.massiveApiKey}` } });
          if (!res.ok) throw new Error(`reference tickers ${type}: HTTP ${res.status}`);
          const body = (await res.json()) as { results?: { ticker: string }[]; next_url?: string };
          for (const r of body.results ?? []) all.add(r.ticker);
          url = body.next_url ?? null;
        }
      }
      this.tickers = all;
      this.state = { status: "ready", count: all.size };
      this.onLoad(all);
      setTimeout(() => void this.load(), RELOAD_MS);
    } catch (e) {
      this.state = { status: "error", count: this.tickers.size, detail: (e as Error).message };
      console.warn(`ETF list: ${this.state.detail}; retrying in ${RETRY_MS / 1000}s`);
      setTimeout(() => void this.load(), RETRY_MS);
    }
  }
}
