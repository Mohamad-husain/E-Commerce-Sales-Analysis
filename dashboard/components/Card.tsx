import type { ReactNode } from "react";

/** A titled white panel used for every section of the dashboard. */
export function Card({
  title,
  subtitle,
  action,
  children,
}: {
  title: string;
  subtitle?: string;
  action?: ReactNode;
  children: ReactNode;
}) {
  return (
    <section className="rounded-xl border border-slate-200 bg-white p-5 shadow-sm">
      <header className="mb-4 flex flex-wrap items-start justify-between gap-3">
        <div>
          <h2 className="text-base font-semibold text-slate-900">{title}</h2>
          {subtitle && <p className="mt-0.5 text-sm text-slate-500">{subtitle}</p>}
        </div>
        {action}
      </header>
      {children}
    </section>
  );
}

/** Centered message shown instead of a chart (loading, no data, error). */
export function Placeholder({ children, tone = "muted" }: { children: ReactNode; tone?: "muted" | "error" }) {
  return (
    <div
      role={tone === "error" ? "alert" : "status"}
      className={`flex h-72 items-center justify-center rounded-lg border border-dashed text-sm ${
        tone === "error" ? "border-red-200 bg-red-50 text-red-700" : "border-slate-200 text-slate-500"
      }`}
    >
      {children}
    </div>
  );
}
