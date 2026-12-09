import { jsonFromDb } from "@/lib/api";
import { getDays } from "@/lib/queries";

/** GET /api/days -> ["2010-12-01", "2010-12-02", ...] */
export async function GET() {
  return jsonFromDb(getDays);
}
