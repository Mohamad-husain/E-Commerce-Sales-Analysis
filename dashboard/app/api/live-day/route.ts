import { jsonFromDb } from "@/lib/api";
import { getLiveDay } from "@/lib/queries";

/** GET /api/live-day -> UTC day of the latest Spark hourly upsert. */
export async function GET() {
  return jsonFromDb(getLiveDay);
}
