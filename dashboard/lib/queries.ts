import { MongoNetworkError, MongoServerSelectionError } from "mongodb";
import { getDb } from "./mongo";
import { docToHourlyRow, toNumber } from "./transform";
import type { BenchmarkRow, DailyTotal, HourlyRow } from "./types";

// Collection names agreed with the team (see BatchAnalytics.scala and mongo/init).
const HOURLY = "hourly_sales";
const BENCHMARK = "hll_benchmark";
const DAILY = "daily_analytics"; // written by the Spark SQL batch job (BatchAnalytics)

const DAY_PATTERN = /^(\d{4})-(\d{2})-(\d{2})$/;

/** Parses "YYYY-MM-DD" into midnight UTC, or returns null for invalid input. */
export function parseDay(value: string | null): Date | null {
  const match = value === null ? null : DAY_PATTERN.exec(value);
  if (!match) return null;

  const [, year, month, day] = match.map(Number);
  const date = new Date(Date.UTC(year, month - 1, day));
  // Reject impossible dates such as 2010-02-30, which JavaScript would roll over.
  const valid =
    date.getUTCFullYear() === year && date.getUTCMonth() === month - 1 && date.getUTCDate() === day;
  return valid ? date : null;
}

/** The hours of one UTC day: from midnight (inclusive) to the next midnight (exclusive). */
export function dayRange(day: Date): { start: Date; end: Date } {
  return { start: day, end: new Date(day.getTime() + 24 * 60 * 60 * 1000) };
}

/** True when the error means MongoDB could not be reached (not running, wrong port...). */
export function isDatabaseDown(error: unknown): boolean {
  return error instanceof MongoServerSelectionError || error instanceof MongoNetworkError;
}

/** Days that have sales data, as "YYYY-MM-DD" strings in UTC, oldest first. */
export async function getDays(): Promise<string[]> {
  const db = await getDb();
  const rows = await db
    .collection(HOURLY)
    .aggregate<{ _id: string }>([
      { $group: { _id: { $dateToString: { format: "%Y-%m-%d", date: "$WindowStart", timezone: "UTC" } } } },
      { $sort: { _id: 1 } },
    ])
    .toArray();
  return rows.map((row) => row._id);
}

/** Hourly sales per country for one UTC day, ordered by hour then country. */
export async function getHourly(day: Date): Promise<HourlyRow[]> {
  const { start, end } = dayRange(day);
  const db = await getDb();
  const docs = await db
    .collection(HOURLY)
    .find({ WindowStart: { $gte: start, $lt: end } }, { projection: { _id: 0 } })
    .sort({ WindowStart: 1, Country: 1 })
    .toArray();
  return docs.map(docToHourlyRow);
}

/** Spark SQL daily totals per country for one UTC day; empty when the batch has not covered it. */
export async function getDailyTotals(day: Date): Promise<DailyTotal[]> {
  const db = await getDb();
  const docs = await db
    .collection(DAILY)
    // The batch job stores the day as a "yyyy-MM-dd" string.
    .find({ Date: day.toISOString().slice(0, 10) }, { projection: { _id: 0, Country: 1, DailyTotalSales: 1 } })
    .toArray();
  return docs.map((doc) => ({ country: String(doc.Country), dailyTotalSales: toNumber(doc.DailyTotalSales) }));
}

/** HyperLogLog++ vs exact benchmark results, smallest dataset first. */
export async function getBenchmark(): Promise<BenchmarkRow[]> {
  const db = await getDb();
  const docs = await db
    .collection(BENCHMARK)
    .find({}, { projection: { _id: 0 } })
    .sort({ Records: 1 })
    .toArray();
  return docs.map((doc) => ({
    dataset: String(doc.Dataset),
    records: toNumber(doc.Records),
    exactTimeMs: toNumber(doc.ExactTimeMs),
    hllTimeMs: toNumber(doc.HllTimeMs),
    exactPeakMemoryMB: toNumber(doc.ExactPeakMemoryMB),
    hllPeakMemoryMB: toNumber(doc.HllPeakMemoryMB),
    meanRelativeErrorPct:
      doc.MeanRelativeErrorPct === null || doc.MeanRelativeErrorPct === undefined
        ? null
        : toNumber(doc.MeanRelativeErrorPct),
  }));
}
