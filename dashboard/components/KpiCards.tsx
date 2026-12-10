import { formatPounds } from "@/lib/format";
import type { Summary } from "@/lib/types";

/** The three headline numbers for the selected day. "—" means no data yet. */
export function KpiCards({ summary }: { summary: Summary | null }) {
  const items = [
    { label: "Total sales", value: summary ? formatPounds(summary.totalSales) : "—" },
    { label: "Peak hour (UTC)", value: summary?.peakHour ?? "—" },
    { label: "Top country", value: summary?.topCountry ?? "—" },
  ];

  return (
    <dl className="grid grid-cols-1 gap-4 sm:grid-cols-3">
      {items.map((item) => (
        <div key={item.label} className="rounded-xl border border-slate-200 bg-white p-5 shadow-sm">
          <dt className="text-sm text-slate-500">{item.label}</dt>
          <dd className="mt-1 truncate text-2xl font-semibold tabular-nums text-slate-900">{item.value}</dd>
        </div>
      ))}
    </dl>
  );
}
