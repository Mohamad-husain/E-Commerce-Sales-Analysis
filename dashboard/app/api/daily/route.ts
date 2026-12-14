import type { NextRequest } from "next/server";
import { jsonFromDb } from "@/lib/api";
import { getDailyTotals, parseDay } from "@/lib/queries";

/** GET /api/daily?day=YYYY-MM-DD -> live country totals rolled up from hourly streaming data */
export async function GET(request: NextRequest) {
  const day = parseDay(request.nextUrl.searchParams.get("day"));
  if (!day) {
    return Response.json({ error: "Query parameter 'day' must be YYYY-MM-DD" }, { status: 400 });
  }
  return jsonFromDb(() => getDailyTotals(day));
}
