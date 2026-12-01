"use client";

import { useEffect, useState } from "react";

import type { TickerInfo } from "@/lib/types";

// one fetch per ticker per page load, shared by every component that asks
const cache = new Map<string, Promise<TickerInfo>>();

function fetchInfo(sym: string): Promise<TickerInfo> {
  let p = cache.get(sym);
  if (!p) {
    p = fetch(`/api/ticker?sym=${encodeURIComponent(sym)}`)
      .then((r) => r.json() as Promise<TickerInfo>)
      .then((info) => {
        if (info.error) cache.delete(sym); // let a later render try again
        return info;
      })
      .catch((e: Error) => {
        cache.delete(sym);
        return { sym, name: null, description: null, error: e.message };
      });
    cache.set(sym, p);
  }
  return p;
}

/** The selected ticker's company name and description (null while loading or with no ticker). */
export function useTickerInfo(sym: string | null): TickerInfo | null {
  const [info, setInfo] = useState<TickerInfo | null>(null);
  useEffect(() => {
    let cancelled = false;
    if (sym) void fetchInfo(sym).then((i) => !cancelled && setInfo(i));
    return () => {
      cancelled = true;
    };
  }, [sym]);
  return sym && info?.sym.toUpperCase() === sym.toUpperCase() ? info : null;
}
