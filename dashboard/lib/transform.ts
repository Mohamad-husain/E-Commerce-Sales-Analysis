import type { Document } from "mongodb";
import type { HourlyRow, Summary } from "./types";

/**
 * Converts a value from MongoDB to a JavaScript number.
 * Spark writes sales as Decimal128 (exact decimals); charts need plain numbers.
 */
export function toNumber(value: unknown): number {
  if (typeof value === "number") return value;
  if (value === null || value === undefined) return 0;
  // Decimal128 and numeric strings both convert through their text form.
  return Number(String(value));
}

/** Converts a value from MongoDB to a number, keeping "missing" as null. */
function toNullableNumber(value: unknown): number | null {
  return value === null || value === undefined ? null : toNumber(value);
}

function toIsoString(value: unknown): string {
  return value instanceof Date ? value.toISOString() : new Date(String(value)).toISOString();
}

/** Maps one `hourly_country_sales` document to the JSON row sent to the browser. */
export function docToHourlyRow(doc: Document): HourlyRow {
  return {
    windowStart: toIsoString(doc.WindowStart),
    windowEnd: toIsoString(doc.WindowEnd),
    country: String(doc.Country),
    sales: toNumber(doc.HourlyTotalSales),
    transactions: toNumber(doc.TransactionCount),
    estimatedCustomers: toNullableNumber(doc.EstimatedCustomers),
  };
}

// Always format in UTC: Spark stores the original Excel clock time as UTC,
// so using the browser's time zone would shift every hour (e.g. +2 in Palestine).
const hourFormatter = new Intl.DateTimeFormat("en-GB", {
  hour: "2-digit",
  minute: "2-digit",
  hour12: false,
  timeZone: "UTC",
});

/** "2010-12-01T08:00:00.000Z" -> "08:00" */
export function formatHourUTC(iso: string): string {
  return hourFormatter.format(new Date(iso));
}

/** Adds `amount` to the running total stored under `key`. */
function addTo(totals: Map<string, number>, key: string, amount: number): void {
  totals.set(key, (totals.get(key) ?? 0) + amount);
}

/** Returns the key with the largest total, or null for an empty map. */
function largest(totals: Map<string, number>): string | null {
  let best: string | null = null;
  let bestValue = -Infinity;
  for (const [key, value] of totals) {
    if (value > bestValue) {
      best = key;
      bestValue = value;
    }
  }
  return best;
}

/** Calculates the KPI card values for a set of hourly rows. */
export function summarize(rows: HourlyRow[]): Summary {
  const salesByHour = new Map<string, number>();
  const salesByCountry = new Map<string, number>();
  let totalSales = 0;

  for (const row of rows) {
    totalSales += row.sales;
    // The peak hour sums every country in that hour.
    addTo(salesByHour, row.windowStart, row.sales);
    addTo(salesByCountry, row.country, row.sales);
  }

  const peakStart = largest(salesByHour);
  return {
    totalSales,
    peakHour: peakStart === null ? null : formatHourUTC(peakStart),
    topCountry: largest(salesByCountry),
  };
}
