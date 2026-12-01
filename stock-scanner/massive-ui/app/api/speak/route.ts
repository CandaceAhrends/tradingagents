import { config } from "@/lib/config";

/**
 * The speak buttons' text-to-speech. The speech itself is made by the text reader process
 * (stock-scanner/reader, :8003); this route passes the text through and hands the audio back, so
 * it plays in whichever browser clicked, even one on another Mac.
 *
 * POST /api/speak {text} -> audio/mp4 (502 when the reader isn't running).
 */
export async function POST(request: Request) {
  let body: { text?: unknown };
  try {
    body = (await request.json()) as { text?: unknown };
  } catch {
    return Response.json({ error: "body must be JSON" }, { status: 400 });
  }
  const text = typeof body.text === "string" ? body.text.trim() : "";
  if (!text) return Response.json({ error: "no text" }, { status: 400 });
  try {
    const r = await fetch(`${config.readerHttp}/speak`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ text }),
      cache: "no-store",
    });
    if (!r.ok) return Response.json({ error: `text reader: ${r.status}` }, { status: 502 });
    return new Response(await r.arrayBuffer(), { headers: { "content-type": "audio/mp4", "cache-control": "no-store" } });
  } catch {
    return Response.json({ error: `can't reach the text reader at ${config.readerHttp}` }, { status: 502 });
  }
}
