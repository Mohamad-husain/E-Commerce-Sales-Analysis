import { describe, expect, it } from "vitest";
import { pivotCustomersByHour, salesByHour } from "./pivot";
import type { HourlyRow } from "./types";

function row(country: string, hour: string, sales: number, customers: number | null): HourlyRow {
  return {
    windowStart: `2010-12-01T${hour}:00:00.000Z`,
    windowEnd: `2010-12-01T${hour}:59:59.999Z`,
    country,
    sales,
    transactions: 1,
    estimatedCustomers: customers,
  };
}

const rows = [
  row("United Kingdom", "08", 527.95, 5),
  row("France", "08", 855.86, 1),
  row("United Kingdom", "09", 1739.12, 9),
  row("Germany", "09", 100, null),
];

describe("salesByHour", () => {
  it("sums all countries per hour, in hour order, labelled in UTC", () => {
    expect(salesByHour(rows)).toEqual([
      { hour: "08:00", sales: 527.95 + 855.86 },
      { hour: "09:00", sales: 1739.12 + 100 },
    ]);
  });
});

describe("pivotCustomersByHour", () => {
  it("makes one entry per hour with one key per country", () => {
    const { data, countries } = pivotCustomersByHour(rows, { excludeUK: false, maxCountries: 10 });
    expect(data).toEqual([
      { hour: "08:00", "United Kingdom": 5, France: 1, Germany: 0 },
      { hour: "09:00", "United Kingdom": 9, France: 0, Germany: 0 },
    ]);
    // Most customers first; a missing estimate counts as 0.
    expect(countries).toEqual(["United Kingdom", "France", "Germany"]);
  });

  it("can leave out the United Kingdom so smaller markets are visible", () => {
    const { countries, data } = pivotCustomersByHour(rows, { excludeUK: true, maxCountries: 10 });
    expect(countries).not.toContain("United Kingdom");
    expect(data[0]).not.toHaveProperty("United Kingdom");
  });

  it("keeps only the top countries so the chart stays readable", () => {
    const { countries } = pivotCustomersByHour(rows, { excludeUK: false, maxCountries: 1 });
    expect(countries).toEqual(["United Kingdom"]);
  });
});
