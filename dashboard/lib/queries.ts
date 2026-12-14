import { MongoNetworkError, MongoServerSelectionError } from "mongodb";
import { getDb } from "./mongo";
import { docToHourlyRow, toNumber } from "./transform";
import type { BenchmarkRow, DailyTotal, HourlyRow, PipelineMetrics } from "./types";

// Collection names agreed with the team (see BatchAnalytics.scala and mongo/init).
const HOURLY = "hourly_sales";
const BENCHMARK = "hll_benchmark";
const METRICS = "pipeline_metrics";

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

/** UTC day whose hourly aggregate was most recently updated by the stream. */
export async function getLiveDay(): Promise<string | null> {
  const db = await getDb();
  const row = await db.collection(HOURLY)
    .find({ UpdatedAt: { $exists: true } }, { projection: { WindowStart: 1, _id: 0 } })
    .sort({ UpdatedAt: -1 })
    .limit(1)
    .next();
  if (!row?.WindowStart) return null;
  return new Date(row.WindowStart).toISOString().slice(0, 10);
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

/** Current daily sales per country, rolled up from Spark's hourly streaming output. */
export async function getDailyTotals(day: Date): Promise<DailyTotal[]> {
  const { start, end } = dayRange(day);
  const db = await getDb();
  const docs = await db
    .collection(HOURLY)
    .aggregate<{
      country: string;
      dailyTotalSales: unknown;
    }>([
      { $match: { WindowStart: { $gte: start, $lt: end } } },
      {
        $group: {
          _id: "$Country",
          dailyTotalSales: { $sum: "$HourlyTotalSales" },
        },
      },
      {
        $project: {
          _id: 0,
          country: "$_id",
          dailyTotalSales: 1,
        },
      },
      { $sort: { dailyTotalSales: -1 } },
    ])
    .toArray();
  return docs.map((doc) => ({
    country: String(doc.country),
    dailyTotalSales: toNumber(doc.dailyTotalSales),
  }));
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
    exactCountTotal: doc.ExactCountTotal === undefined ? undefined : toNumber(doc.ExactCountTotal),
    hllCountTotal: doc.HllCountTotal === undefined ? undefined : toNumber(doc.HllCountTotal),
    exactTimeMs: toNumber(doc.ExactTimeMs),
    hllTimeMs: toNumber(doc.HllTimeMs),
    exactTimeMinMs: doc.ExactTimeMinMs === undefined ? undefined : toNumber(doc.ExactTimeMinMs),
    exactTimeMaxMs: doc.ExactTimeMaxMs === undefined ? undefined : toNumber(doc.ExactTimeMaxMs),
    hllTimeMinMs: doc.HllTimeMinMs === undefined ? undefined : toNumber(doc.HllTimeMinMs),
    hllTimeMaxMs: doc.HllTimeMaxMs === undefined ? undefined : toNumber(doc.HllTimeMaxMs),
    exactPeakMemoryMB: toNumber(doc.ExactPeakMemoryMB),
    hllPeakMemoryMB: toNumber(doc.HllPeakMemoryMB),
    benchmarkRuns: doc.BenchmarkRuns === undefined ? undefined : toNumber(doc.BenchmarkRuns),
    meanRelativeErrorPct:
      doc.MeanRelativeErrorPct === null || doc.MeanRelativeErrorPct === undefined
        ? null
        : toNumber(doc.MeanRelativeErrorPct),
  }));
}

/** Latest real producer and Spark telemetry, if those processes have started. */
export async function getPipelineMetrics(): Promise<PipelineMetrics[]> {
  const db = await getDb();
  const docs = await db.collection(METRICS).find({}, { projection: { _id: 0 } }).toArray();
  const now = Date.now();
  return docs.map((doc) => ({
    ...doc,
    component: String(doc.component) as PipelineMetrics["component"],
    status: String(doc.status === "running" && doc.updatedAt instanceof Date && now - doc.updatedAt.getTime() > 30_000
      ? "stale" : doc.status ?? "unknown"),
    updatedAt: doc.updatedAt instanceof Date ? doc.updatedAt.toISOString() : undefined,
    kafkaBacklog: doc.kafkaBacklog === null || doc.kafkaBacklog === undefined ? null : toNumber(doc.kafkaBacklog),
  })) as PipelineMetrics[];
}
