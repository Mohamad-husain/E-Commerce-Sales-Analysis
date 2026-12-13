"use client";

import { useMemo, useState } from "react";
import { BenchmarkTable } from "./BenchmarkTable";
import { Card, Placeholder } from "./Card";
import { CountryCustomersChart } from "./CountryCustomersChart";
import { HourlySalesChart } from "./HourlySalesChart";
import { KpiCards } from "./KpiCards";
import { formatDay } from "@/lib/format";
import { resolveKpis } from "@/lib/kpi";
import { pivotCustomersByHour, salesByHour } from "@/lib/pivot";
import type { BenchmarkRow, DailyTotal, HourlyRow } from "@/lib/types";
import { useJson, type LoadState } from "@/lib/useJson";

// Match the Spark streaming trigger so each refresh can pick up its latest upserts.
const REFRESH_MS = 30_000;
const MAX_COUNTRIES = 6;

// Says where Total Sales and Top Country came from.
const KPI_NOTES = {
  batch: "Total sales and top country from the Spark SQL daily analytics.",
  missing: "Daily analytics for this day are not available yet. Total sales and top country are calculated from hourly data.",
  stale: "Daily analytics for this day are out of date. Total sales and top country are calculated from hourly data.",
};

/** Turns a loading or error state into the matching placeholder message. */
function statusMessage(state: LoadState<unknown>) {
  if (state.status === "loading") return <Placeholder>Loading…</Placeholder>;
  if (state.status === "error") return <Placeholder tone="error">{state.message}</Placeholder>;
  return null;
}

export function Dashboard() {
  const days = useJson<string[]>("/api/days", REFRESH_MS);
  const [chosenDay, setChosenDay] = useState<string | null>(null);
  const [excludeUK, setExcludeUK] = useState(false);

  // Until the user picks a day, show the latest day that has data.
  const dayList = days.status === "ok" ? days.data : [];
  const day = chosenDay ?? dayList.at(-1) ?? null;

  const hourly = useJson<HourlyRow[]>(day ? `/api/hourly?day=${day}` : null, REFRESH_MS);
  const daily = useJson<DailyTotal[]>(day ? `/api/daily?day=${day}` : null, REFRESH_MS);
  const benchmark = useJson<BenchmarkRow[]>("/api/benchmark", REFRESH_MS);

  const rows = useMemo(() => (hourly.status === "ok" ? hourly.data : []), [hourly]);
  // Wait for the daily analytics request so the cards don't switch source on load.
  // If it fails, the hourly totals are used instead.
  const kpis = useMemo(
    () => (daily.status === "loading" ? null : resolveKpis(rows, daily.status === "ok" ? daily.data : null)),
    [rows, daily],
  );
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
            Hourly sales and HyperLogLog++ customer estimates from Kafka → Spark → MongoDB. Times are UTC.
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

      <KpiCards
        summary={kpis?.summary ?? null}
        note={kpis?.summary ? KPI_NOTES[kpis.source === "batch" ? "batch" : (kpis.reason ?? "missing")] : undefined}
      />

      <Card title="Hourly sales" subtitle={day ? `All countries · ${formatDay(day)}` : undefined}>
        {statusMessage(hourly) ??
          (sales.length === 0 ? <Placeholder>No sales on this day.</Placeholder> : <HourlySalesChart data={sales} />)}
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

      <Card title="HyperLogLog++ vs exact count" subtitle="Relative error, peak execution memory and runtime">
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
