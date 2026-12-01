"use client";

import { useCallback, useEffect, useRef, useState } from "react";

import type { ScanRow } from "@/lib/types";

/**
 * The browser's connection to the agent service (ai-agents, FastAPI). One click = one ticker's
 * flow: news analyst + fundamentals analyst (fed prefetched news and SEC filings) -> judge.
 * Every flow lands in the same list, newest first.
 */

// Default: port 8002 on whatever host served this page, so it works from another machine too
// (http://10.0.0.1:3000 -> ws://10.0.0.1:8002). NEXT_PUBLIC_AGENTS_WS overrides it.
function agentsWsUrl(): string {
  if (process.env.NEXT_PUBLIC_AGENTS_WS) return process.env.NEXT_PUBLIC_AGENTS_WS;
  const host = typeof window === "undefined" ? "localhost" : window.location.hostname;
  return `ws://${host}:8002/ws/agents`;
}
const MAX_FLOWS = 30;

export type FlowSource = "scanner" | "alert";
export type FlowStatus = "queued" | "running" | "done" | "error";

export interface FlowStep {
  id?: string;
  message: string;
  thoughts?: string;
  reasoning?: string;
  pending?: boolean;
  at: number;
}

export interface Flow {
  key: string; // sym + start time, stable for React
  sym: string;
  source: FlowSource;
  status: FlowStatus;
  steps: FlowStep[];
  verdict?: string;
  thoughts?: string; // the judge's write-up
  error?: string;
  cached?: boolean; // replayed a recent analysis instead of running the models again
  feed?: string;
  startedAt: number;
  finishedAt?: number;
  tokens?: { totals?: { total?: number; input?: number; output?: number } };
  earlier?: EarlierRun[]; // this ticker's previous finished runs, newest first
}

/** A finished run kept with the ticker's current card when it's run again. */
export interface EarlierRun {
  verdict?: string;
  thoughts?: string;
  error?: string;
  finishedAt?: number;
}
const MAX_EARLIER = 5;

type AgentEvent = {
  event: string;
  sym: string;
  source?: FlowSource;
  message?: string;
  thoughts?: string;
  reasoning?: string;
  id?: string;
  pending?: boolean;
  verdict?: string;
  cached?: boolean;
  feed?: string;
  model?: string;
  tokens?: Flow["tokens"];
};

export interface Agents {
  connected: boolean;
  model: string | null;
  flows: Flow[];
  analyze: (row: ScanRow & { rank?: number }, source: FlowSource, sessionDate: string | null, fresh?: boolean) => void;
  stop: (sym: string) => void;
  clear: () => void;
}

function patchLatest(flows: Flow[], sym: string, fn: (f: Flow) => Flow): Flow[] {
  const i = flows.findIndex((f) => f.sym === sym);
  if (i < 0) return flows;
  const next = [...flows];
  next[i] = fn(flows[i]);
  return next;
}

export function useAgents(): Agents {
  const [connected, setConnected] = useState(false);
  const [model, setModel] = useState<string | null>(null);
  const [flows, setFlows] = useState<Flow[]>([]);
  const wsRef = useRef<WebSocket | null>(null);

  useEffect(() => {
    let closed = false;
    let retry: ReturnType<typeof setTimeout> | undefined;
    let wait = 1000;

    const onEvent = (e: AgentEvent) => {
      const now = Date.now();
      switch (e.event) {
        case "HELLO":
          setModel(e.model ?? null);
          break;
        case "AGENT_QUEUED":
          // One card per ticker: a new run replaces the old card, which moves into its history.
          setFlows((fs) => {
            const old = fs.find((f) => f.sym === e.sym);
            const earlier: EarlierRun[] = old
              ? [
                  ...(old.status === "done" || old.status === "error"
                    ? [{ verdict: old.verdict, thoughts: old.thoughts, error: old.error, finishedAt: old.finishedAt }]
                    : []),
                  ...(old.earlier ?? []),
                ].slice(0, MAX_EARLIER)
              : [];
            return [
              { key: `${e.sym}-${now}`, sym: e.sym, source: e.source ?? "scanner", status: "queued" as const, steps: [], startedAt: now, earlier },
              ...fs.filter((f) => f.sym !== e.sym),
            ].slice(0, MAX_FLOWS);
          });
          break;
        case "AGENT_START":
          setFlows((fs) => patchLatest(fs, e.sym, (f) => ({ ...f, status: "running", cached: e.cached, feed: e.feed })));
          break;
        case "AGENT_STEP":
          setFlows((fs) =>
            patchLatest(fs, e.sym, (f) => ({
              ...f,
              steps: [...f.steps, { id: e.id, message: e.message ?? "", thoughts: e.thoughts, reasoning: e.reasoning, pending: e.pending, at: now }],
            })),
          );
          break;
        case "AGENT_STEP_THOUGHTS":
          setFlows((fs) =>
            patchLatest(fs, e.sym, (f) => ({
              ...f,
              steps: f.steps.map((s) => (s.id === e.id ? { ...s, thoughts: e.thoughts, reasoning: e.reasoning, pending: false } : s)),
            })),
          );
          break;
        case "AGENT_DONE":
          setFlows((fs) =>
            patchLatest(fs, e.sym, (f) => ({
              ...f,
              status: "done",
              verdict: e.verdict,
              thoughts: e.thoughts,
              cached: e.cached ?? f.cached,
              tokens: e.tokens,
              finishedAt: now,
              steps: f.steps.map((s) => ({ ...s, pending: false })),
            })),
          );
          break;
        case "AGENT_ERROR":
          setFlows((fs) =>
            patchLatest(fs, e.sym, (f) => ({ ...f, status: "error", error: e.message, finishedAt: now, steps: f.steps.map((s) => ({ ...s, pending: false })) })),
          );
          break;
      }
    };

    const open = () => {
      const ws = new WebSocket(agentsWsUrl());
      wsRef.current = ws;
      ws.onopen = () => {
        wait = 1000;
        setConnected(true);
      };
      ws.onmessage = (m) => {
        try {
          onEvent(JSON.parse(m.data) as AgentEvent);
        } catch {
          /* ignore */
        }
      };
      ws.onclose = () => {
        // A socket from an earlier effect run (dev mode runs effects twice) must not touch the
        // current one or the state.
        if (wsRef.current === ws) wsRef.current = null;
        if (closed) return;
        setConnected(false);
        // flows that were in flight on the old socket were cancelled by the server
        setFlows((fs) => fs.map((f) => (f.status === "queued" || f.status === "running" ? { ...f, status: "error", error: "Lost the agent service." } : f)));
        if (!closed) {
          retry = setTimeout(open, wait);
          wait = Math.min(wait * 2, 15_000);
        }
      };
    };
    open();
    return () => {
      closed = true;
      clearTimeout(retry);
      wsRef.current?.close();
    };
  }, []);

  const send = useCallback((msg: object) => {
    const ws = wsRef.current;
    if (ws && ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(msg));
  }, []);

  const analyze = useCallback<Agents["analyze"]>(
    (row, source, sessionDate, fresh = false) => send({ action: "analyze", sym: row.sym, row, source, session_date: sessionDate, fresh }),
    [send],
  );
  const stop = useCallback((sym: string) => send({ action: "stop", sym }), [send]);
  const clear = useCallback(() => setFlows((fs) => fs.filter((f) => f.status === "queued" || f.status === "running")), []);

  return { connected, model, flows, analyze, stop, clear };
}
