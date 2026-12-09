import { describe, expect, it } from "vitest";
import { Decimal128 } from "mongodb";
import { docToHourlyRow, formatHourUTC, summarize, toNumber } from "./transform";
import type { HourlyRow } from "./types";

// Builds a row for tests; only the fields that matter are passed in.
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

describe("toNumber", () => {
  it("converts MongoDB Decimal128 (used for HourlyTotalSales)", () => {
    expect(toNumber(Decimal128.fromString("527.95000000"))).toBe(527.95);
  });

  it("accepts plain numbers and numeric strings", () => {
    expect(toNumber(20)).toBe(20);
    expect(toNumber("855.86")).toBe(855.86);
  });
});

describe("formatHourUTC", () => {
  it("shows the UTC hour, not the browser's local hour", () => {
    // Spark stores the Excel clock time as UTC, so 08:00Z must display as 08:00
    // even on a computer in Palestine (UTC+2).
    expect(formatHourUTC("2010-12-01T08:00:00.000Z")).toBe("08:00");
  });
});

describe("docToHourlyRow", () => {
  it("maps a MongoDB document to a plain JSON row", () => {
    const result = docToHourlyRow({
      WindowStart: new Date("2010-12-01T08:00:00Z"),
      WindowEnd: new Date("2010-12-01T09:00:00Z"),
      Country: "France",
      HourlyTotalSales: Decimal128.fromString("855.86000000"),
      TransactionCount: 20,
    });
    expect(result).toEqual({
      windowStart: "2010-12-01T08:00:00.000Z",
      windowEnd: "2010-12-01T09:00:00.000Z",
      country: "France",
      sales: 855.86,
      transactions: 20,
      estimatedCustomers: null, // not produced by Spark yet
    });
  });
});

describe("summarize", () => {
  it("returns an empty summary when there is no data", () => {
    expect(summarize([])).toEqual({ totalSales: 0, peakHour: null, topCountry: null });
  });

  it("finds total sales, the peak hour across countries, and the top country", () => {
    // Real values from the team's Kafka test on 2010-12-01.
    const result = summarize([
      row("France", "08", 855.86),
      row("United Kingdom", "08", 527.95),
      row("United Kingdom", "09", 1739.12),
    ]);
    expect(result.totalSales).toBeCloseTo(3122.93, 2);
    expect(result.peakHour).toBe("09:00"); // 1739.12 > 855.86 + 527.95
    expect(result.topCountry).toBe("United Kingdom");
  });
});
