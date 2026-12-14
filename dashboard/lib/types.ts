// Shapes of the data the dashboard sends from the server to the browser.
// MongoDB documents are converted to these plain JSON types on the server
// (see transform.ts), so the browser never sees Decimal128 or Date objects.

/** One country in one hour, from the `hourly_sales` collection. */
export interface HourlyRow {
  /** Inclusive start of the hour, ISO string in UTC. */
  windowStart: string;
  /** Exclusive end of the hour, ISO string in UTC. */
  windowEnd: string;
  country: string;
  /** Sum of Quantity * UnitPrice for accepted transaction lines. */
  sales: number;
  /** Number of accepted transaction lines. */
  transactions: number;
  /** Distinct customers estimated with HyperLogLog++; null until Spark provides it. */
  estimatedCustomers: number | null;
}

/** One country's total for one day, from the `daily_analytics` collection (Spark SQL batch). */
export interface DailyTotal {
  country: string;
  dailyTotalSales: number;
}

/** One dataset size from the `hll_benchmark` collection. */
export interface BenchmarkRow {
  dataset: string;
  records: number;
  exactCountTotal?: number;
  hllCountTotal?: number;
  exactTimeMs: number;
  hllTimeMs: number;
  exactTimeMinMs?: number;
  exactTimeMaxMs?: number;
  hllTimeMinMs?: number;
  hllTimeMaxMs?: number;
  exactPeakMemoryMB: number;
  hllPeakMemoryMB: number;
  meanRelativeErrorPct: number | null;
  benchmarkRuns?: number;
}

/** Numbers shown in the KPI cards for the selected day. */
export interface Summary {
  totalSales: number;
  /** Hour with the highest sales across all countries, e.g. "09:00". */
  peakHour: string | null;
  /** Country with the highest sales. */
  topCountry: string | null;
}

/** Live pipeline telemetry written by the Scala producer and Spark listener. */
export interface PipelineMetrics {
  component: "producer" | "spark";
  status: string;
  updatedAt?: string;
  targetRecordsPerSecond?: number;
  actualRecordsPerSecond?: number;
  averageAcknowledgedRecordsPerSecond?: number;
  attempted?: number;
  acknowledged?: number;
  failed?: number;
  totalRecords?: number;
  remaining?: number;
  elapsedSeconds?: number;
  batchId?: number;
  numInputRows?: number;
  totalInputRows?: number;
  inputRowsPerSecond?: number;
  processedRowsPerSecond?: number;
  executionDurationMs?: number;
  schedulingDelayMs?: number;
  triggerIntervalMs?: number;
  kafkaBacklog?: number | null;
  backlogStatus?: string;
}
