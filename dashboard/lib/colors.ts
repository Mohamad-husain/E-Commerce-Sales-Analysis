// Each country keeps the same color on every day and when the UK is excluded,
// so viewers can follow a country across the charts.

// Fixed colors for the most active markets in the dataset.
const FIXED: Record<string, string> = {
  "United Kingdom": "#4f46e5", // indigo
  Germany: "#0891b2", // cyan
  France: "#db2777", // pink
  EIRE: "#16a34a", // green
  Netherlands: "#f59e0b", // amber
  Spain: "#9333ea", // purple
  Belgium: "#dc2626", // red
  Switzerland: "#0d9488", // teal
  Portugal: "#ca8a04", // yellow
  Australia: "#2563eb", // blue
  Norway: "#ea580c", // orange
};

// Colors for any other country, chosen by a stable hash of its name.
const FALLBACK = ["#64748b", "#7c3aed", "#059669", "#be123c", "#0369a1", "#a16207", "#4d7c0f", "#c026d3"];

export function colorFor(country: string): string {
  if (FIXED[country]) return FIXED[country];
  let hash = 0;
  for (const char of country) hash = (hash * 31 + char.charCodeAt(0)) >>> 0;
  return FALLBACK[hash % FALLBACK.length];
}
