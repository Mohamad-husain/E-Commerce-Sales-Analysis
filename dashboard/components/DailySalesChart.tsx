"use client";

import { Bar, BarChart, CartesianGrid, Tooltip, XAxis, YAxis } from "recharts";
import { formatPounds, formatPoundsCompact } from "@/lib/format";
import type { DailyTotal } from "@/lib/types";

/** Live daily sales rolled up from Spark's hourly streaming aggregates. */
export function DailySalesChart({ data }: { data: DailyTotal[] }) {
  const sortedData = [...data].sort((left, right) => right.dailyTotalSales - left.dailyTotalSales);

  return (
    <BarChart
      data={sortedData}
      layout="vertical"
      responsive
      style={{ width: "100%", height: Math.max(288, sortedData.length * 32) }}
      margin={{ top: 8, right: 16, bottom: 8, left: 0 }}
      title="Daily sales by country"
    >
      <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" horizontal={false} />
      <XAxis
        type="number"
        tickFormatter={(value: number) => formatPoundsCompact(value)}
        tick={{ fontSize: 12, fill: "#64748b" }}
        tickLine={false}
        axisLine={false}
      />
      <YAxis
        type="category"
        dataKey="country"
        width={150}
        tick={{ fontSize: 12, fill: "#64748b" }}
        tickLine={false}
        axisLine={false}
      />
      <Tooltip formatter={(value) => [formatPounds(Number(value)), "Daily sales"]} />
      <Bar dataKey="dailyTotalSales" fill="#4f46e5" radius={[0, 4, 4, 0]} isAnimationActive={false} />
    </BarChart>
  );
}
