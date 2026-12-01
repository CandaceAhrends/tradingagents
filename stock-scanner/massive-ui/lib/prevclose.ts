/**
 * Previous closes for the scanner's % change, from Massive's grouped daily bars
 * (one REST call returns every US stock's bar for a date).
 *
 * The session date comes from the events themselves, not the wall clock, so a replay of
 * Nov 13 gets Nov 12's closes. Weekends and holidays are skipped by stepping back until a
 * date has bars.
 */
import { config } from "./config";

const MAX_LOOKBACK_DAYS = 7;
const RETRY_MS = 60_000;

export interface PrevCloseState {
  status: "idle" | "loading" | "ready" | "error" | "no-key";
  sessionDate: string | null; // the trading day the events belong to (ET)
  closeDate: string | null; // the day the closes are from
  count: number;
  detail?: string;
}

const etDate = new Intl.DateTimeFormat("en-CA", { timeZone: "America/New_York", year: "numeric", month: "2-digit", day: "2-digit" });

/** YYYY-MM-DD in New York time for an epoch-ms timestamp. */
export function sessionDateOf(ms: number): string {
  return etDate.format(new Date(ms));
}

function previousWeekday(date: string): string {
  const d = new Date(`${date}T12:00:00Z`);
  do d.setUTCDate(d.getUTCDate() - 1);
  while (d.getUTCDay() === 0 || d.getUTCDay() === 6);
  return d.toISOString().slice(0, 10);
}

export class PrevCloses {
  closes = new Map<string, number>();
  state: PrevCloseState = { status: config.massiveApiKey ? "idle" : "no-key", sessionDate: null, closeDate: null, count: 0 };
  private failedAt = 0;

  /** @param onChange called after a load finishes or fails. */
  constructor(private onChange: (s: PrevCloseState) => void) {}

  /** Make sure the closes match this session date; loads in the background when they don't. */
  ensure(sessionDate: string) {
    const s = this.state;
    if (s.status === "no-key") return;
    if (s.sessionDate === sessionDate && s.status !== "error") return;
    if (s.sessionDate === sessionDate && Date.now() - this.failedAt < RETRY_MS) return;
    void this.load(sessionDate);
  }

  private set(state: PrevCloseState) {
    this.state = state;
    this.onChange(state);
  }

  private async load(sessionDate: string) {
    this.set({ status: "loading", sessionDate, closeDate: null, count: this.closes.size });
    try {
      let date = sessionDate;
      for (let i = 0; i < MAX_LOOKBACK_DAYS; i++) {
        date = previousWeekday(date);
        const url = `${config.massiveRestUrl}/v2/aggs/grouped/locale/us/market/stocks/${date}?adjusted=true`;
        const res = await fetch(url, { headers: { Authorization: `Bearer ${config.massiveApiKey}` } });
        if (!res.ok) throw new Error(`grouped bars ${date}: HTTP ${res.status}`);
        const body = (await res.json()) as { results?: { T: string; c: number }[] };
        const results = body.results ?? [];
        if (results.length === 0) continue; // holiday: step back another day
        if (this.state.sessionDate !== sessionDate) return; // a newer session started meanwhile
        this.closes = new Map(results.map((r) => [r.T, r.c]));
        this.set({ status: "ready", sessionDate, closeDate: date, count: this.closes.size });
        return;
      }
      throw new Error(`no daily bars in the ${MAX_LOOKBACK_DAYS} days before ${sessionDate}`);
    } catch (e) {
      this.failedAt = Date.now();
      this.set({ status: "error", sessionDate, closeDate: null, count: this.closes.size, detail: (e as Error).message });
    }
  }
}
