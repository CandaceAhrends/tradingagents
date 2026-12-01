import { marketStatus } from "@/lib/market";

/** GET /api/market -> { market: "open" | "extended-hours" | "closed" | "unknown", detail, at } from Massive (cached 30 s). */
export async function GET() {
  return Response.json(await marketStatus());
}
