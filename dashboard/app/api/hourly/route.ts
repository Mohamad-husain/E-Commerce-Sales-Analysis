import type { NextRequest } from "next/server";
import { jsonFromDb } from "@/lib/api";
import { getHourly, parseDay } from "@/lib/queries";

/** GET /api/hourly?day=YYYY-MM-DD -> hourly sales per country for that UTC day */
export async function GET(request: NextRequest) {
  const day = parseDay(request.nextUrl.searchParams.get("day"));
  if (!day) {
    return Response.json({ error: "Query parameter 'day' must be YYYY-MM-DD" }, { status: 400 });
  }
  return jsonFromDb(() => getHourly(day));
}
