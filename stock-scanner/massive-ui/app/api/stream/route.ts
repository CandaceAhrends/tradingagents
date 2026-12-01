import { config } from "@/lib/config";
import { getHub } from "@/lib/hub";
import type { Hello } from "@/lib/types";

const HEARTBEAT_MS = 15_000;

/**
 * Server-Sent Events: the page's only connection. Replays the hub's latest state, then
 * forwards every hub event (`nats`, `tap`, `metrics`, `alert`, `jetstream`, `scan`, `scanmeta`, `spike`, `prefetch`) until the tab
 * closes. Reading request.signal makes this run per request.
 */
export async function GET(request: Request) {
  const hub = getHub();
  const encoder = new TextEncoder();
  const signal = request.signal;

  const stream = new ReadableStream<Uint8Array>({
    start(controller) {
      let closed = false;
      const send = (event: string, data: unknown) => {
        if (closed) return;
        controller.enqueue(encoder.encode(`event: ${event}\ndata: ${JSON.stringify(data)}\n\n`));
      };

      const hello: Hello = {
        natsUrl: config.natsUrl,
        subjectPrefix: config.subjectPrefix,
        streamName: config.streamName,
        consumerPrefix: config.consumerPrefix,
        tapTickMs: config.tapTickMs,
        spikeRules: `≥${config.spikeRocPct}% in 1 min on ≥${config.spikeRvol}x volume · ≥${(config.spikeMinDayVolume / 1e6).toLocaleString("en-US")}M shares on the day`,
      };
      send("hello", hello);
      send("nats", hub.nats);
      for (const m of hub.metrics.values()) send("metrics", m);
      for (const a of [...hub.alerts].reverse()) send("alert", a);
      if (hub.jetstream) send("jetstream", hub.jetstream);
      if (hub.lastTap) send("tap", hub.lastTap);
      send("scanmeta", hub.prev.state);
      send("spikes", hub.spikes); // newest first
      send("prefetch_all", [...hub.prefetched.values()]);
      send("scan", hub.scanSnapshot());

      const off = hub.on(send);
      const beat = setInterval(() => {
        if (!closed) controller.enqueue(encoder.encode(": keep-alive\n\n"));
      }, HEARTBEAT_MS);

      signal.addEventListener("abort", () => {
        closed = true;
        off();
        clearInterval(beat);
        try {
          controller.close();
        } catch {
          /* already closed */
        }
      });
    },
  });

  return new Response(stream, {
    headers: {
      "Content-Type": "text/event-stream; charset=utf-8",
      "Cache-Control": "no-cache, no-transform",
      Connection: "keep-alive",
      "X-Accel-Buffering": "no",
    },
  });
}
