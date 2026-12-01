"use client";

import { useEffect, useState } from "react";

import type {
  Hello,
  JetStreamSnap,
  NatsState,
  PrefetchInfo,
  PrevCloseState,
  ScanRow,
  ScanUpdate,
  SpikeAlert,
  TapUpdate,
  WorkerAlert,
  WorkerMetrics,
} from "@/lib/types";

export const HISTORY = 120; // tap ticks kept for sparklines (60 s at 500 ms)
export type Conn = "connecting" | "open" | "retrying";

export interface LiveState {
  conn: Conn;
  hello: Hello | null;
  nats: NatsState | null;
  metrics: Record<string, WorkerMetrics>;
  alerts: WorkerAlert[];
  js: JetStreamSnap | null;
  tap: TapUpdate | null;
  history: Record<string, number[]>; // bucket -> wire events/s per tick
  totalHistory: number[];
  symbols: Record<string, ScanRow>; // scanner table, keyed by symbol
  scanTs: number; // when the last scan update arrived (server clock)
  scanMeta: PrevCloseState | null; // previous-close loading status
  spikes: SpikeAlert[]; // newest first
  prefetched: Record<string, PrefetchInfo>; // tickers the agent service has news / filings for
}

const initial: LiveState = {
  conn: "connecting",
  hello: null,
  nats: null,
  metrics: {},
  alerts: [],
  js: null,
  tap: null,
  history: {},
  totalHistory: [],
  symbols: {},
  scanTs: 0,
  scanMeta: null,
  spikes: [],
  prefetched: {},
};

function push(arr: number[] | undefined, v: number): number[] {
  const next = [...(arr ?? []), v];
  return next.length > HISTORY ? next.slice(next.length - HISTORY) : next;
}

/** One EventSource to /api/stream; the browser reconnects it by itself. */
export function useLive(): LiveState {
  const [state, setState] = useState<LiveState>(initial);

  useEffect(() => {
    const es = new EventSource("/api/stream");
    const on = <T,>(name: string, fn: (s: LiveState, d: T) => LiveState) =>
      es.addEventListener(name, (e) => {
        const data = JSON.parse((e as MessageEvent).data) as T;
        setState((s) => fn(s, data));
      });

    es.onopen = () => setState((s) => ({ ...s, conn: "open" }));
    es.onerror = () => setState((s) => ({ ...s, conn: "retrying" }));
    on<Hello>("hello", (s, hello) => ({ ...s, hello }));
    on<NatsState>("nats", (s, nats) => ({ ...s, nats }));
    on<WorkerMetrics>("metrics", (s, m) => ({ ...s, metrics: { ...s.metrics, [m.bucket]: m } }));
    on<WorkerAlert>("alert", (s, a) => ({ ...s, alerts: [a, ...s.alerts].slice(0, 20) }));
    on<JetStreamSnap>("jetstream", (s, js) => ({ ...s, js }));
    on<TapUpdate>("tap", (s, tap) => {
      const history: Record<string, number[]> = {};
      const names = new Set([...Object.keys(s.history), ...Object.keys(tap.events_per_sec)]);
      for (const b of names) history[b] = push(s.history[b], tap.events_per_sec[b] ?? 0);
      const total = Object.values(tap.events_per_sec).reduce((a, b) => a + b, 0);
      return { ...s, tap, history, totalHistory: push(s.totalHistory, total) };
    });
    on<ScanUpdate>("scan", (s, u) => {
      const changed = Object.fromEntries(u.rows.map((r) => [r.sym, r]));
      return { ...s, symbols: u.full ? changed : { ...s.symbols, ...changed }, scanTs: u.ts };
    });
    on<PrevCloseState>("scanmeta", (s, scanMeta) => ({ ...s, scanMeta }));
    on<SpikeAlert[]>("spikes", (s, spikes) => ({ ...s, spikes }));
    on<SpikeAlert>("spike", (s, a) => ({ ...s, spikes: [a, ...s.spikes].slice(0, 200) }));
    on<PrefetchInfo[]>("prefetch_all", (s, list) => ({ ...s, prefetched: Object.fromEntries(list.map((p) => [p.sym, p])) }));
    on<PrefetchInfo>("prefetch", (s, p) => ({ ...s, prefetched: { ...s.prefetched, [p.sym]: p } }));
    return () => es.close();
  }, []);

  return state;
}

