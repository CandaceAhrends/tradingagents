"use client";

import { useEffect, useMemo, useState } from "react";

import type { ConsumerSnap, TapeEvent, WorkerMetrics } from "@/lib/types";

import { HISTORY, type LiveState } from "./live";
import { bucketOrder, bytes, clock, compact, Dot, ms, num, uptime } from "./ui";

const STALE_SEC = 15; // a worker that hasn't reported for this long is shown as stale

function Spark({ values, className = "" }: { values: number[]; className?: string }) {
  if (values.length < 2) return <div className={`h-8 ${className}`} />;
  const max = Math.max(...values, 1);
  const w = 100;
  const h = 30;
  const step = w / (HISTORY - 1);
  const offset = (HISTORY - values.length) * step;
  const pts = values.map((v, i) => `${(offset + i * step).toFixed(2)},${(h - (v / max) * (h - 2) - 1).toFixed(2)}`);
  return (
    <svg viewBox={`0 0 ${w} ${h}`} preserveAspectRatio="none" className={`h-8 w-full ${className}`} aria-hidden>
      <polyline points={`${offset.toFixed(2)},${h} ${pts.join(" ")} ${w},${h}`} className="fill-sky-400/10 stroke-none" />
      <polyline points={pts.join(" ")} className="fill-none stroke-sky-400" strokeWidth={1.2} vectorEffect="non-scaling-stroke" />
    </svg>
  );
}

function Stage({ title, value, sub, tone, last = false }: { title: string; value: string; sub: string; tone: "ok" | "warn" | "bad" | "idle"; last?: boolean }) {
  return (
    <div className="flex min-w-0 flex-1 items-center gap-2">
      <div className="min-w-0 flex-1 rounded-xl border border-white/10 bg-white/[0.03] px-3 py-2.5">
        <div className="flex items-center gap-1.5 text-[11px] font-semibold uppercase tracking-wider text-zinc-400">
          <Dot tone={tone} />
          <span className="truncate">{title}</span>
        </div>
        <div className="mt-1 truncate font-mono text-lg font-semibold tabular-nums text-zinc-100">{value}</div>
        <div className="truncate text-[11px] text-zinc-500">{sub}</div>
      </div>
      {!last && <span className="hidden text-zinc-600 lg:block">→</span>}
    </div>
  );
}

// ---------------------------------------------------------------------------
// bucket card
// ---------------------------------------------------------------------------

function BucketCard({
  name, wire, history, metrics, consumer, now,
}: {
  name: string;
  wire: number | undefined;
  history: number[];
  metrics: WorkerMetrics | undefined;
  consumer: ConsumerSnap | undefined;
  now: number;
}) {
  const age = !metrics ? Infinity : now ? now / 1000 - metrics.ts : 0;
  const live = age < STALE_SEC;
  const pending = consumer?.num_pending ?? metrics?.pending ?? null;
  const behind = (pending ?? 0) > 1000;
  const tone = !metrics ? "idle" : !live ? "warn" : behind ? "bad" : "ok";
  const label = !metrics ? "no worker" : !live ? `stale ${Math.round(age)}s` : behind ? "behind" : "running";

  return (
    <div className="rounded-xl border border-white/10 bg-white/[0.03] p-3">
      <div className="flex items-center justify-between gap-2">
        <span className="font-mono text-base font-bold text-zinc-100">{name}</span>
        <span className="flex items-center gap-1.5 text-[11px] text-zinc-400">
          <Dot tone={tone} />
          {label}
        </span>
      </div>
      <Spark values={history} className="mt-1" />
      <dl className="mt-1 grid grid-cols-2 gap-x-3 gap-y-1 text-xs">
        <dt className="text-zinc-500">on the wire</dt>
        <dd className="text-right font-mono tabular-nums text-zinc-200">{compact(wire)}/s</dd>
        <dt className="text-zinc-500">worker</dt>
        <dd className="text-right font-mono tabular-nums text-zinc-200">{metrics ? `${compact(metrics.events_per_sec)}/s` : "–"}</dd>
        <dt className="text-zinc-500">pending</dt>
        <dd className={`text-right font-mono tabular-nums ${behind ? "text-rose-400" : "text-zinc-200"}`}>
          {pending === null ? "–" : num(pending)}
          {consumer && consumer.num_ack_pending > 0 ? <span className="text-zinc-500"> +{consumer.num_ack_pending}</span> : null}
        </dd>
        <dt className="text-zinc-500">latency p50 / p99</dt>
        <dd className="text-right font-mono tabular-nums text-zinc-200">
          {metrics ? `${ms(metrics.latency_ms_p50)} / ${ms(metrics.latency_ms_p99)}` : "–"}
        </dd>
        <dt className="text-zinc-500">symbols</dt>
        <dd className="text-right font-mono tabular-nums text-zinc-200">{metrics ? num(metrics.symbols_seen) : "–"}</dd>
      </dl>
      <div className="mt-2 flex justify-between border-t border-white/5 pt-1.5 font-mono text-[10.5px] text-zinc-500">
        <span>{metrics ? `pid ${metrics.pid}` : consumer ? consumer.name : "–"}</span>
        <span>{metrics ? `up ${uptime(metrics.uptime_sec)}` : ""}</span>
      </div>
    </div>
  );
}

// ---------------------------------------------------------------------------
// tape
// ---------------------------------------------------------------------------

function eventTime(e: TapeEvent): number | undefined {
  if (e.ev === "T") return e.t;
  return e.e ?? (typeof e.s === "number" && e.s > 1e12 ? e.s : undefined) ?? e.t;
}
function eventPrice(e: TapeEvent): number | undefined {
  return e.ev === "T" ? e.p : e.c ?? e.p;
}
function eventSize(e: TapeEvent): number | undefined {
  return e.ev === "T" ? e.s : e.v;
}

function Tape({ rows }: { rows: TapeEvent[] }) {
  return (
    <div className="overflow-hidden rounded-xl border border-white/10 bg-white/[0.03]">
      <div className="flex items-center justify-between border-b border-white/10 px-3 py-2">
        <h2 className="text-sm font-semibold text-zinc-200">Live tape</h2>
        <span className="text-[11px] text-zinc-500">sampled from {"trades.raw.>"}</span>
      </div>
      {rows.length === 0 ? (
        <p className="px-3 py-6 text-center text-sm text-zinc-500">Nothing on the wire yet. Start the mock and the ingester (see below).</p>
      ) : (
        <div className="max-h-[440px] overflow-auto">
          <table className="w-full text-xs">
            <thead className="sticky top-0 bg-[#0f0f12] text-[10.5px] uppercase tracking-wider text-zinc-500">
              <tr>
                <th className="px-3 py-1.5 text-left font-semibold">time</th>
                <th className="px-2 py-1.5 text-left font-semibold">bucket</th>
                <th className="px-2 py-1.5 text-left font-semibold">sym</th>
                <th className="px-2 py-1.5 text-left font-semibold">ev</th>
                <th className="px-2 py-1.5 text-right font-semibold">price</th>
                <th className="px-3 py-1.5 text-right font-semibold">size / vol</th>
              </tr>
            </thead>
            <tbody className="font-mono tabular-nums">
              {rows.map((e, i) => (
                <tr key={`${e.seen}-${i}`} className="border-t border-white/[0.04] text-zinc-300 hover:bg-white/[0.03]">
                  <td className="px-3 py-1 text-zinc-500">{clock(eventTime(e))}</td>
                  <td className="px-2 py-1 text-sky-300">{e.bucket}</td>
                  <td className="px-2 py-1 font-semibold text-zinc-100">{e.sym ?? "–"}</td>
                  <td className="px-2 py-1 text-zinc-500">{e.ev}</td>
                  <td className="px-2 py-1 text-right">{num(eventPrice(e), 2)}</td>
                  <td className="px-3 py-1 text-right">{num(eventSize(e))}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </div>
  );
}

// ---------------------------------------------------------------------------
// page
// ---------------------------------------------------------------------------

/** Monitor tab: the pipeline, the bucket workers and a sample of the raw feed. */
export function Monitor({ live }: { live: LiveState }) {
  const { hello, js, tap, metrics } = live;

  // Wall clock for "stale" ages, ticking once a second. It starts at 0 and is read after mount:
  // the page is prerendered (Cache Components), so render can't call Date.now().
  const [now, setNow] = useState(0);
  useEffect(() => {
    const tick = () => setNow(Date.now());
    const first = setTimeout(tick, 0);
    const id = setInterval(tick, 1000);
    return () => {
      clearTimeout(first);
      clearInterval(id);
    };
  }, []);

  const consumers = useMemo(() => Object.fromEntries((js?.consumers ?? []).map((c) => [c.bucket, c])), [js]);
  const buckets = useMemo(() => {
    const names = new Set([...Object.keys(consumers), ...Object.keys(metrics), ...Object.keys(tap?.events_per_sec ?? {})]);
    return [...names].sort(bucketOrder);
  }, [consumers, metrics, tap]);

  const wireTotal = Object.values(tap?.events_per_sec ?? {}).reduce((a, b) => a + b, 0);
  const wireMsgs = Object.values(tap?.msgs_per_sec ?? {}).reduce((a, b) => a + b, 0);
  const workers = Object.values(metrics);
  const liveWorkers = workers.filter((m) => !now || now / 1000 - m.ts < STALE_SEC);
  const workerTotal = liveWorkers.reduce((a, m) => a + m.events_per_sec, 0);
  const pendingTotal = (js?.consumers ?? []).reduce((a, c) => a + c.num_pending, 0);
  const feed = tap?.feed_status;
  const feedFresh = wireTotal > 0;

  return (
    <div className="flex flex-col gap-4">
      <p className="text-xs text-zinc-500">
        feed → Rust ingester → NATS <span className="font-mono">{hello?.subjectPrefix ?? "trades.raw"}.&lt;bucket&gt;</span> → JetStream{" "}
        <span className="font-mono">{hello?.streamName ?? "TRADES"}</span> → one Python worker per bucket
      </p>

      {/* pipeline */}
      <section className="flex flex-col gap-2 lg:flex-row">
        <Stage
          title="Feed (mock / Massive)"
          value={feed ? feed.status : feedFresh ? "streaming" : "–"}
          sub={feed ? `${feed.message} · ${clock(feed.at)}` : "status lines from the ingester's websocket"}
          tone={feed?.status === "error" || feed?.status === "auth_failed" ? "bad" : feedFresh ? "ok" : feed ? "warn" : "idle"}
        />
        <Stage
          title="Ingester → NATS"
          value={`${compact(wireTotal)} ev/s`}
          sub={`${compact(wireMsgs)} batches/s on ${hello?.subjectPrefix ?? "trades.raw"}.*`}
          tone={feedFresh ? "ok" : "idle"}
        />
        <Stage
          title={`JetStream ${hello?.streamName ?? ""}`}
          value={js?.stream ? `${compact(js.stream.messages)} msgs` : "–"}
          sub={js?.error ? js.error : js?.stream ? `${bytes(js.stream.bytes)} · seq ${num(js.stream.last_seq)}` : "waiting"}
          tone={js?.error ? "bad" : js?.stream ? "ok" : "idle"}
        />
        <Stage
          title="Workers"
          value={`${liveWorkers.length} / ${Math.max(buckets.length, liveWorkers.length)} live`}
          sub={`${compact(workerTotal)} ev/s · ${num(pendingTotal)} pending`}
          tone={liveWorkers.length === 0 ? "idle" : pendingTotal > 1000 ? "bad" : liveWorkers.length < buckets.length ? "warn" : "ok"}
          last
        />
      </section>

      <section className="rounded-xl border border-white/10 bg-white/[0.03] px-3 py-2">
        <div className="flex items-center justify-between text-[11px] text-zinc-500">
          <span>all buckets, events/s on the wire (last 60 s)</span>
          <span className="font-mono text-zinc-300">{num(wireTotal)} ev/s</span>
        </div>
        <Spark values={live.totalHistory} />
      </section>

      {live.alerts.length > 0 && (
        <section className="rounded-xl border border-rose-500/30 bg-rose-500/[0.06] px-3 py-2 text-xs text-rose-200">
          {live.alerts.slice(0, 5).map((a, i) => (
            <div key={i}>
              <span className="font-mono font-semibold">{a.bucket}</span> {a.message}{" "}
              <span className="text-rose-300/60">{clock(a.ts * 1000)}</span>
            </div>
          ))}
        </section>
      )}

      <div className="grid gap-4 xl:grid-cols-[minmax(0,1fr)_420px]">
        <section>
          <div className="mb-2 flex flex-wrap items-baseline justify-between gap-x-3 gap-y-0.5">
            <h2 className="text-sm font-semibold text-zinc-200">Buckets</h2>
            <span className="text-[11px] text-zinc-500">wire rate from the tap · worker numbers from metrics.worker.* · pending from JetStream</span>
          </div>
          {buckets.length === 0 ? (
            <p className="rounded-xl border border-white/10 px-3 py-8 text-center text-sm text-zinc-500">
              {!js ? "Waiting for data…" : "No buckets yet: run workers-launch so the stream and consumers exist."}
            </p>
          ) : (
            <div className="grid grid-cols-1 gap-3 sm:grid-cols-2 lg:grid-cols-3 2xl:grid-cols-4">
              {buckets.map((b) => (
                <BucketCard
                  key={b}
                  name={b}
                  wire={tap?.events_per_sec[b]}
                  history={live.history[b] ?? []}
                  metrics={metrics[b]}
                  consumer={consumers[b]}
                  now={now}
                />
              ))}
            </div>
          )}
        </section>
        <section>
          <Tape rows={tap?.tape ?? []} />
        </section>
      </div>

      <footer className="rounded-xl border border-white/10 bg-white/[0.02] px-3 py-2.5 text-[11px] leading-relaxed text-zinc-500">
        <span className="font-semibold text-zinc-400">Run the chain: </span>
        <code className="font-mono">nats-server -js -sd .nats-data -m 8222</code> ·{" "}
        <code className="font-mono">workers-launch --env .env.example</code> (market-data-consumer) ·{" "}
        <code className="font-mono">mock/bin/python mock/massive-socket.py --replay last</code> ·{" "}
        <code className="font-mono">MASSIVE_WS_URL=ws://127.0.0.1:8080 ./target/release/ingester</code> (rust-massive-socket)
      </footer>
    </div>
  );
}
