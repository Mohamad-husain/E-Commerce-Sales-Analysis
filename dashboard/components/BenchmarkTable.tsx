import { formatInteger } from "@/lib/format";
import type { BenchmarkRow } from "@/lib/types";

const number2 = new Intl.NumberFormat("en-GB", { maximumFractionDigits: 2, minimumFractionDigits: 2 });

/** Highlights the better (smaller) of two values. */
function Better({ value, other, unit, range }: { value: number; other: number; unit: string; range?: string }) {
  const better = value < other;
  return (
    <span className={better ? "font-semibold text-emerald-700" : undefined}>
      {number2.format(value)} {unit}{range ? ` (${range})` : ""}
    </span>
  );
}

/** HyperLogLog++ vs exact countDistinct, one row per input size. */
export function BenchmarkTable({ rows }: { rows: BenchmarkRow[] }) {
  return (
    <div className="overflow-x-auto">
      <table className="w-full min-w-[860px] text-sm">
        <caption className="sr-only">HyperLogLog++ compared with exact distinct count</caption>
        <thead>
          <tr className="border-b border-slate-200 text-left text-slate-500">
            <th scope="col" className="py-2 pr-4 font-medium">Dataset</th>
            <th scope="col" className="py-2 pr-4 text-right font-medium">Records</th>
            <th scope="col" className="py-2 pr-4 text-right font-medium">Exact grouped count</th>
            <th scope="col" className="py-2 pr-4 text-right font-medium">HLL++ grouped estimate</th>
            <th scope="col" className="py-2 pr-4 text-right font-medium">Exact time</th>
            <th scope="col" className="py-2 pr-4 text-right font-medium">HLL++ time</th>
            <th scope="col" className="py-2 pr-4 text-right font-medium">Exact memory</th>
            <th scope="col" className="py-2 pr-4 text-right font-medium">HLL++ memory</th>
            <th scope="col" className="py-2 text-right font-medium">Mean error</th>
          </tr>
        </thead>
        <tbody className="tabular-nums">
          {rows.map((row) => (
            <tr key={row.dataset} className="border-b border-slate-100 last:border-0">
              <th scope="row" className="py-2 pr-4 text-left font-medium text-slate-900">{row.dataset}</th>
              <td className="py-2 pr-4 text-right">{formatInteger(row.records)}</td>
              <td className="py-2 pr-4 text-right">{row.exactCountTotal === undefined ? "—" : formatInteger(row.exactCountTotal)}</td>
              <td className="py-2 pr-4 text-right">{row.hllCountTotal === undefined ? "—" : formatInteger(row.hllCountTotal)}</td>
              <td className="py-2 pr-4 text-right"><Better value={row.exactTimeMs} other={row.hllTimeMs} unit="ms" range={row.exactTimeMinMs === undefined ? undefined : `${number2.format(row.exactTimeMinMs)}–${number2.format(row.exactTimeMaxMs ?? row.exactTimeMinMs)}`} /></td>
              <td className="py-2 pr-4 text-right"><Better value={row.hllTimeMs} other={row.exactTimeMs} unit="ms" range={row.hllTimeMinMs === undefined ? undefined : `${number2.format(row.hllTimeMinMs)}–${number2.format(row.hllTimeMaxMs ?? row.hllTimeMinMs)}`} /></td>
              <td className="py-2 pr-4 text-right"><Better value={row.exactPeakMemoryMB} other={row.hllPeakMemoryMB} unit="MB" /></td>
              <td className="py-2 pr-4 text-right"><Better value={row.hllPeakMemoryMB} other={row.exactPeakMemoryMB} unit="MB" /></td>
              <td className="py-2 text-right">
                {row.meanRelativeErrorPct === null ? "n/a" : `${number2.format(row.meanRelativeErrorPct)} %`}
                {row.benchmarkRuns ? ` · ${row.benchmarkRuns} runs` : ""}
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
