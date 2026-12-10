import { summarize } from "./transform";
import type { DailyTotal, HourlyRow, Summary } from "./types";

// Daily totals from Spark SQL match the hourly rows when both come from the
// same data. A larger gap means one side changed after the other was written.
const TOLERANCE = 0.01; // pounds

export interface KpiResult {
  summary: Summary | null;
  /** Where Total Sales and Top Country came from. */
  source: "batch" | "hourly";
  /** Why the hourly fallback was used; only set when source is "hourly". */
  reason?: "missing" | "stale";
}

/** Sums the hourly sales of each country. */
function hourlyTotalsByCountry(rows: HourlyRow[]): Map<string, number> {
  const totals = new Map<string, number>();
  for (const row of rows) totals.set(row.country, (totals.get(row.country) ?? 0) + row.sales);
  return totals;
}

/** True when the batch has exactly the same countries and totals as the hourly rows. */
function batchMatchesHourly(batch: DailyTotal[], rows: HourlyRow[]): boolean {
  const hourly = hourlyTotalsByCountry(rows);
  if (batch.length !== hourly.size) return false;
  return batch.every((day) => {
    const total = hourly.get(day.country);
    return total !== undefined && Math.abs(total - day.dailyTotalSales) <= TOLERANCE;
  });
}

/**
 * KPI values for one day.
 *
 * Total Sales and Top Country come from the Spark SQL batch results
 * (`daily_analytics`). Peak Hour always comes from the hourly rows, because
 * daily totals have no hour. When the batch has no results for the day, or its
 * totals no longer match the hourly data (for example, the stream wrote more
 * hours after the batch ran), the KPIs fall back to the hourly totals so they
 * agree with the charts.
 */
export function resolveKpis(rows: HourlyRow[], batch: DailyTotal[] | null): KpiResult {
  if (rows.length === 0) return { summary: null, source: "hourly", reason: "missing" };

  const fromHourly = summarize(rows);
  if (!batch || batch.length === 0) return { summary: fromHourly, source: "hourly", reason: "missing" };
  if (!batchMatchesHourly(batch, rows)) return { summary: fromHourly, source: "hourly", reason: "stale" };

  const top = batch.reduce((best, day) => (day.dailyTotalSales > best.dailyTotalSales ? day : best));
  return {
    source: "batch",
    summary: {
      totalSales: batch.reduce((sum, day) => sum + day.dailyTotalSales, 0),
      peakHour: fromHourly.peakHour,
      topCountry: top.country,
    },
  };
}
