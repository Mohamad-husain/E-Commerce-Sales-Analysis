"use client";

import { CartesianGrid, Line, LineChart, ReferenceDot, Tooltip, XAxis, YAxis } from "recharts";
import { formatPounds, formatPoundsCompact } from "@/lib/format";

/** Total sales per hour for one day, with the peak hour highlighted. */
export function HourlySalesChart({ data }: { data: { hour: string; sales: number }[] }) {
  const peak = data.reduce<{ hour: string; sales: number } | null>(
    (best, point) => (best === null || point.sales > best.sales ? point : best),
    null,
  );

  return (
    <LineChart
      data={data}
      responsive
      style={{ width: "100%", height: 288 }}
      margin={{ top: 16, right: 16, bottom: 0, left: 0 }}
      title="Total sales per hour"
    >
      <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" vertical={false} />
      <XAxis dataKey="hour" tick={{ fontSize: 12, fill: "#64748b" }} tickLine={false} />
      <YAxis
        width="auto"
        tickFormatter={(value: number) => formatPoundsCompact(value)}
        tick={{ fontSize: 12, fill: "#64748b" }}
        tickLine={false}
        axisLine={false}
      />
      <Tooltip formatter={(value) => [formatPounds(Number(value)), "Sales"]} labelFormatter={(hour) => `${hour} UTC`} />
      <Line type="monotone" dataKey="sales" stroke="#4f46e5" strokeWidth={2.5} dot={{ r: 3 }} isAnimationActive={false} />
      {peak && (
        <ReferenceDot
          x={peak.hour}
          y={peak.sales}
          r={7}
          fill="#f59e0b"
          stroke="#fff"
          strokeWidth={2}
          label={{ value: "Peak", position: "top", fill: "#b45309", fontSize: 12 }}
        />
      )}
    </LineChart>
  );
}
