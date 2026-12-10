import { describe, expect, it } from "vitest";
import { resolveKpis } from "./kpi";
import { summarize } from "./transform";
import type { DailyTotal, HourlyRow } from "./types";

function row(country: string, hour: string, sales: number): HourlyRow {
  return {
    windowStart: `2010-12-01T${hour}:00:00.000Z`,
    windowEnd: `2010-12-01T${hour}:59:59.999Z`,
    country,
    sales,
    transactions: 1,
    estimatedCustomers: 1,
  };
}

// Real values from the team's Kafka test on 2010-12-01.
const hourly = [
  row("France", "08", 855.86),
  row("United Kingdom", "08", 527.95),
  row("United Kingdom", "09", 1739.12),
];
const matchingBatch: DailyTotal[] = [
  { country: "France", dailyTotalSales: 855.86 },
  { country: "United Kingdom", dailyTotalSales: 2267.07 },
];

describe("resolveKpis", () => {
  it("uses the batch daily totals for Total Sales and Top Country", () => {
    const result = resolveKpis(hourly, matchingBatch);
    expect(result.source).toBe("batch");
    expect(result.summary?.totalSales).toBeCloseTo(3122.93, 2);
    expect(result.summary?.peakHour).toBe("09:00");
    expect(result.summary?.topCountry).toBe("United Kingdom");
  });

  it("gives the same KPI values as the hourly calculation when the batch is current", () => {
    const fromBatch = resolveKpis(hourly, matchingBatch).summary!;
    const fromHourly = summarize(hourly);
    expect(fromBatch.totalSales).toBeCloseTo(fromHourly.totalSales, 2);
    expect(fromBatch.peakHour).toBe(fromHourly.peakHour);
    expect(fromBatch.topCountry).toBe(fromHourly.topCountry);
  });

  it("falls back to hourly totals when there are no batch results for the day", () => {
    for (const missing of [null, []]) {
      const result = resolveKpis(hourly, missing);
      expect(result.source).toBe("hourly");
      expect(result.reason).toBe("missing");
      expect(result.summary).toEqual(summarize(hourly));
    }
  });

  it("falls back to hourly totals when the batch total no longer matches the hourly data", () => {
    // For example, the stream wrote more hours after the batch job ran.
    const stale = [
      { country: "France", dailyTotalSales: 855.86 },
      { country: "United Kingdom", dailyTotalSales: 527.95 },
    ];
    const result = resolveKpis(hourly, stale);
    expect(result.source).toBe("hourly");
    expect(result.reason).toBe("stale");
    expect(result.summary).toEqual(summarize(hourly));
  });

  it("treats a country missing from the batch as stale", () => {
    const result = resolveKpis(hourly, [{ country: "United Kingdom", dailyTotalSales: 2267.07 }]);
    expect(result.reason).toBe("stale");
  });

  it("treats a batch country with no hourly rows as stale", () => {
    const result = resolveKpis(hourly, [...matchingBatch, { country: "Spain", dailyTotalSales: 10 }]);
    expect(result.reason).toBe("stale");
  });

  it("returns no summary when there is no hourly data", () => {
    expect(resolveKpis([], null).summary).toBeNull();
  });
});
