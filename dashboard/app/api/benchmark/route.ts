import { jsonFromDb } from "@/lib/api";
import { getBenchmark } from "@/lib/queries";

/** GET /api/benchmark -> HyperLogLog++ vs exact countDistinct results */
export async function GET() {
  return jsonFromDb(getBenchmark);
}
