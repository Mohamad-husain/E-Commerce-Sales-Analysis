import type { Metadata } from "next";
import "./globals.css";

export const metadata: Metadata = {
  title: "E-Commerce Sales Analysis",
  description: "Hourly sales and estimated customers per country from the Kafka, Spark and MongoDB pipeline.",
};

// Uses the system font stack (see globals.css) instead of a downloaded web font,
// so the dashboard also works offline during the demo.
export default function RootLayout({ children }: LayoutProps<"/">) {
  return (
    <html lang="en" className="h-full antialiased">
      <body className="flex min-h-full flex-col bg-slate-50 text-slate-900">{children}</body>
    </html>
  );
}
