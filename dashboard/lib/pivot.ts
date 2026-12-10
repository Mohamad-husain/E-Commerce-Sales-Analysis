import { formatHourUTC } from "./transform";
import type { HourlyRow } from "./types";

// Reshapes hourly rows (one per country per hour) into the shapes the charts need.

const UK = "United Kingdom";

/** Total sales of all countries per hour, for the hourly sales line chart. */
export function salesByHour(rows: HourlyRow[]): { hour: string; sales: number }[] {
  const totals = new Map<string, number>();
  for (const row of rows) {
    totals.set(row.windowStart, (totals.get(row.windowStart) ?? 0) + row.sales);
  }
  return [...totals.entries()]
    .sort(([a], [b]) => a.localeCompare(b)) // ISO strings sort in time order
    .map(([start, sales]) => ({ hour: formatHourUTC(start), sales }));
}

export type CustomersByHour = { hour: string } & Record<string, number | string>;

/**
 * One entry per hour with the estimated customers of each country,
 * for the grouped bar chart. Countries are ordered by total customers.
 */
export function pivotCustomersByHour(
  rows: HourlyRow[],
  options: { excludeUK: boolean; maxCountries: number },
): { data: CustomersByHour[]; countries: string[] } {
  const included = options.excludeUK ? rows.filter((row) => row.country !== UK) : rows;

  // Rank countries by their total estimated customers that day.
  const totals = new Map<string, number>();
  for (const row of included) {
    totals.set(row.country, (totals.get(row.country) ?? 0) + (row.estimatedCustomers ?? 0));
  }
  const countries = [...totals.entries()]
    .sort(([, a], [, b]) => b - a)
    .slice(0, options.maxCountries)
    .map(([country]) => country);

  // Start every hour with 0 for each country, then fill in the known values.
  const byHour = new Map<string, CustomersByHour>();
  for (const row of [...included].sort((a, b) => a.windowStart.localeCompare(b.windowStart))) {
    if (!byHour.has(row.windowStart)) {
      const entry: CustomersByHour = { hour: formatHourUTC(row.windowStart) };
      for (const country of countries) entry[country] = 0;
      byHour.set(row.windowStart, entry);
    }
    if (countries.includes(row.country)) {
      byHour.get(row.windowStart)![row.country] = row.estimatedCustomers ?? 0;
    }
  }

  return { data: [...byHour.values()], countries };
}
