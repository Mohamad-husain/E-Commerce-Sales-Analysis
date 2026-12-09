"use client";

import { Bar, BarChart, CartesianGrid, Legend, Tooltip, XAxis, YAxis } from "recharts";
import type { CustomersByHour } from "@/lib/pivot";

// Distinct colors that stay readable for common color-vision deficiencies.
const COLORS = ["#4f46e5", "#0891b2", "#f59e0b", "#db2777", "#16a34a", "#9333ea"];

/** Estimated distinct customers (HyperLogLog++) per country for each hour. */
export function CountryCustomersChart({ data, countries }: { data: CustomersByHour[]; countries: string[] }) {
  return (
    <BarChart
      data={data}
      responsive
      style={{ width: "100%", height: 320 }}
      margin={{ top: 8, right: 16, bottom: 0, left: 0 }}
      title="Estimated customers per country and hour"
    >
      <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" vertical={false} />
      <XAxis dataKey="hour" tick={{ fontSize: 12, fill: "#64748b" }} tickLine={false} />
      <YAxis width="auto" allowDecimals={false} tick={{ fontSize: 12, fill: "#64748b" }} tickLine={false} axisLine={false} />
      <Tooltip labelFormatter={(hour) => `${hour} UTC`} />
      <Legend wrapperStyle={{ fontSize: 12 }} />
      {countries.map((country, index) => (
        <Bar
          key={country}
          dataKey={country}
          fill={COLORS[index % COLORS.length]}
          radius={[3, 3, 0, 0]}
          isAnimationActive={false}
        />
      ))}
    </BarChart>
  );
}
