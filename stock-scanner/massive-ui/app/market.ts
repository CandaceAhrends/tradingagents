"use client";

import { useEffect, useState } from "react";

import type { MarketStatus } from "@/lib/types";

const POLL_MS = 60_000;

/** Massive's market status (via /api/market), checked every minute. null until the first answer. */
export function useMarket(): MarketStatus | null {
  const [status, setStatus] = useState<MarketStatus | null>(null);
  useEffect(() => {
    let cancelled = false;
    const load = async () => {
      try {
        const res = await fetch("/api/market");
        const body = (await res.json()) as MarketStatus;
        if (!cancelled) setStatus(body);
      } catch {
        if (!cancelled) setStatus({ market: "unknown", detail: "UI server unreachable", at: Date.now() });
      }
    };
    void load();
    const id = setInterval(() => void load(), POLL_MS);
    return () => {
      cancelled = true;
      clearInterval(id);
    };
  }, []);
  return status;
}

/** Label and color for the market pill. */
export function marketLabel(m: MarketStatus | null): { text: string; tone: "ok" | "idle" | "bad"; cls: string } {
  if (!m) return { text: "Market …", tone: "idle", cls: "text-zinc-400" };
  if (m.market === "open") return { text: "Market open", tone: "ok", cls: "text-emerald-300" };
  if (m.market === "extended-hours") return { text: m.detail === "pre-market" ? "Pre-market" : m.detail === "after-hours" ? "After-hours" : "Extended hours", tone: "idle", cls: "text-amber-300" };
  if (m.market === "closed") return { text: "Market closed", tone: "bad", cls: "text-zinc-300" };
  return { text: "Market status unknown", tone: "idle", cls: "text-zinc-400" };
}
