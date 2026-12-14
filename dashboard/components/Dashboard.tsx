"use client";

import { useMemo, useState } from "react";
import { BenchmarkTable } from "./BenchmarkTable";
import { Card, Placeholder } from "./Card";
import { CountryCustomersChart } from "./CountryCustomersChart";
import { DailySalesChart } from "./DailySalesChart";
import { HourlySalesChart } from "./HourlySalesChart";
import { KpiCards } from "./KpiCards";
import { formatDay } from "@/lib/format";
import { resolveKpis } from "@/lib/kpi";
import { pivotCustomersByHour, salesByHour } from "@/lib/pivot";
import type { BenchmarkRow, DailyTotal, HourlyRow, PipelineMetrics } from "@/lib/types";
import { useJson, type LoadState } from "@/lib/useJson";

// Poll the hourly stream output shortly after each Spark micro-batch.
const REFRESH_MS = 5_000;
const MAX_COUNTRIES = 6;

const KPI_NOTES = {
  batch: "Daily totals from the live hourly rollup; peak hour comes from hourly data.",
  hourly: "Live totals from Spark hourly aggregates; returns are tracked separately.",
};

/** Turns a loading or error state into the matching placeholder message. */
function statusMessage(state: LoadState<unknown>) {
  if (state.status === "loading") return <Placeholder>Loading…</Placeholder>;
  if (state.status === "error") return <Placeholder tone="error">{state.message}</Placeholder>;
  return null;
}

export function Dashboard() {
  const days = useJson<string[]>("/api/days", REFRESH_MS);
  const liveDay = useJson<string | null>("/api/live-day", REFRESH_MS);
  const [chosenDay, setChosenDay] = useState<string | null>(null);
  const [excludeUK, setExcludeUK] = useState(false);

  // Follow the date Spark most recently updated unless the user picks a day.
  const dayList = days.status === "ok" ? days.data : [];
  const day = chosenDay ?? (liveDay.status === "ok" ? liveDay.data : null) ?? dayList.at(-1) ?? null;

  const hourly = useJson<HourlyRow[]>(day ? `/api/hourly?day=${day}` : null, REFRESH_MS);
  const daily = useJson<DailyTotal[]>(day ? `/api/daily?day=${day}` : null, REFRESH_MS);
  const benchmark = useJson<BenchmarkRow[]>("/api/benchmark", REFRESH_MS);
  const pipeline = useJson<PipelineMetrics[]>("/api/metrics", 5_000);
  const pipelineMetrics = pipeline.status === "ok" ? pipeline.data : [];

  const rows = useMemo(() => (hourly.status === "ok" ? hourly.data : []), [hourly]);
  const dailyRows = daily.status === "ok" ? daily.data : null;
  const kpis = useMemo(() => resolveKpis(rows, dailyRows), [rows, dailyRows]);
  const sales = useMemo(() => salesByHour(rows), [rows]);
  const customers = useMemo(
    () => pivotCustomersByHour(rows, { excludeUK, maxCountries: MAX_COUNTRIES }),
    [rows, excludeUK],
  );

  const noData = days.status === "ok" && dayList.length === 0;

  return (
    <main className="mx-auto w-full max-w-6xl flex-1 space-y-6 px-4 py-8 sm:px-6">
      <header className="flex flex-wrap items-end justify-between gap-4">
        <div>
          <p className="text-sm font-medium text-indigo-600">Team T18 · Big Data Engineering</p>
          <h1 className="text-2xl font-bold text-slate-900 sm:text-3xl">E-Commerce Sales Analysis</h1>
          <p className="mt-1 text-sm text-slate-500">
            Gross sales, with returns tracked separately, and HyperLogLog++ purchasing-customer estimates from Kafka → Spark → MongoDB. Times are UTC.
          </p>
        </div>

        <label className="flex flex-col gap-1 text-sm font-medium text-slate-700">
          Day
          <select
            className="rounded-lg border border-slate-300 bg-white px-3 py-2 text-sm text-slate-900 shadow-sm focus:outline-2 focus:outline-indigo-500 disabled:opacity-50"
            value={day ?? ""}
            disabled={dayList.length === 0}
            onChange={(event) => setChosenDay(event.target.value)}
          >
            {dayList.length === 0 && <option value="">No data</option>}
            {dayList.map((d) => (
              <option key={d} value={d}>
                {formatDay(d)}
              </option>
            ))}
          </select>
        </label>
      </header>

      {days.status === "error" && <Placeholder tone="error">{days.message}</Placeholder>}
      {noData && (
        <Placeholder>No hourly sales in MongoDB yet. Run the Spark job to load data.</Placeholder>
      )}

      <Card title="Live pipeline status" subtitle="Producer and Spark telemetry · refreshed every 5 seconds">
        {statusMessage(pipeline) ?? (() => {
          const producer = pipelineMetrics.find((item) => item.component === "producer");
          const spark = pipelineMetrics.find((item) => item.component === "spark");
          const triggerOverrun = spark?.schedulingDelayMs;
          const value = (n: number | undefined, suffix = "") => n === undefined ? "—" : `${n.toFixed(1)}${suffix}`;
          return !producer && !spark ? <Placeholder>Start the producer and Spark stream to see live metrics.</Placeholder> : (
            <div className="grid gap-4 md:grid-cols-2">
              <section className="rounded-lg border border-slate-200 p-4 text-sm">
                <h2 className="font-semibold text-slate-900">Producer · {producer?.status ?? "not started"}</h2>
                <p className="mt-2 text-slate-600">Acknowledged rate: {value(producer?.actualRecordsPerSecond, " records/s")} · target: {producer?.targetRecordsPerSecond ?? "—"} records/s</p>
                <p className="text-slate-600">Acknowledged: {producer?.acknowledged ?? "—"} · attempted: {producer?.attempted ?? "—"} · failed: {producer?.failed ?? "—"}</p>
                <p className="text-slate-600">Remaining: {producer?.remaining ?? "—"} · elapsed: {value(producer?.elapsedSeconds, " s")}</p>
              </section>
              <section className="rounded-lg border border-slate-200 p-4 text-sm">
                <h2 className="font-semibold text-slate-900">Spark · {spark?.status ?? "not started"}</h2>
                <p className="mt-2 text-slate-600">Input: {value(spark?.inputRowsPerSecond, " rows/s")} · processed: {value(spark?.processedRowsPerSecond, " rows/s")}</p>
                <p className="text-slate-600">Batch: {spark?.batchId ?? "—"} · rows: {spark?.numInputRows ?? "—"} · execution: {spark?.executionDurationMs ?? "—"} ms</p>
                <p className="text-slate-600">Total input rows this run: {spark?.totalInputRows ?? "—"}</p>
                <p className="text-slate-600">Kafka backlog: {spark?.kafkaBacklog ?? "unavailable"} · trigger overrun: {triggerOverrun ?? "—"} ms · trigger: {spark?.triggerIntervalMs ?? "—"} ms</p>
              </section>
            </div>
          );
        })()}
      </Card>

      <KpiCards
        summary={kpis.summary}
        note={kpis.summary ? KPI_NOTES[kpis.source] : undefined}
      />

      <Card title="Hourly gross sales" subtitle={day ? `All countries · ${formatDay(day)}` : undefined}>
        {statusMessage(hourly) ??
          (sales.length === 0 ? <Placeholder>No sales on this day.</Placeholder> : <HourlySalesChart data={sales} />)}
      </Card>

      <Card
        title="Daily Sales Analytics"
        subtitle={`Live rollup from Spark hourly aggregates · refreshes every 5 seconds${day ? ` · ${formatDay(day)}` : ""}`}
      >
        {statusMessage(daily) ??
          (dailyRows?.length ? (
            <DailySalesChart data={dailyRows} />
          ) : (
            <Placeholder>No daily analytics results are available for this date yet.</Placeholder>
          ))}
      </Card>

      <Card
        title="Estimated customers by country"
        subtitle={`Distinct customers per hour (HyperLogLog++), top ${MAX_COUNTRIES} countries`}
        action={
          <label className="flex items-center gap-2 text-sm text-slate-700">
            <input
              type="checkbox"
              className="h-4 w-4 accent-indigo-600"
              checked={excludeUK}
              onChange={(event) => setExcludeUK(event.target.checked)}
            />
            Exclude United Kingdom
          </label>
        }
      >
        {statusMessage(hourly) ??
          (customers.countries.length === 0 ? (
            <Placeholder>No customer estimates on this day.</Placeholder>
          ) : (
            <CountryCustomersChart data={customers.data} countries={customers.countries} />
          ))}
      </Card>

      <Card title="HyperLogLog++ vs exact count" subtitle="Error and average runtime over repeated runs; memory is peak Spark task execution memory, not total JVM memory">
        {statusMessage(benchmark) ??
          (benchmark.status === "ok" && benchmark.data.length > 0 ? (
            <BenchmarkTable rows={benchmark.data} />
          ) : (
            <Placeholder>No benchmark results yet.</Placeholder>
          ))}
      </Card>
    </main>
  );
}
