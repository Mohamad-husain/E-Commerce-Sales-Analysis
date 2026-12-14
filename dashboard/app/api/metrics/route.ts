import { jsonFromDb } from "@/lib/api";
import { getPipelineMetrics } from "@/lib/queries";

/** GET /api/metrics -> latest real producer and Spark progress snapshots */
export async function GET() {
  return jsonFromDb(getPipelineMetrics);
}
