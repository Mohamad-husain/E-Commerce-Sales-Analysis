// Display helpers. The UCI Online Retail prices are in pounds sterling.

const pounds = new Intl.NumberFormat("en-GB", { style: "currency", currency: "GBP" });
const poundsCompact = new Intl.NumberFormat("en-GB", {
  style: "currency",
  currency: "GBP",
  notation: "compact",
  maximumFractionDigits: 1,
});
const integer = new Intl.NumberFormat("en-GB");

export const formatPounds = (value: number) => pounds.format(value);
export const formatPoundsCompact = (value: number) => poundsCompact.format(value);
export const formatInteger = (value: number) => integer.format(value);

/** "2010-12-01" -> "Wed, 1 Dec 2010" (the day is a UTC date). */
export function formatDay(day: string): string {
  return new Intl.DateTimeFormat("en-GB", {
    weekday: "short",
    day: "numeric",
    month: "short",
    year: "numeric",
    timeZone: "UTC",
  }).format(new Date(`${day}T00:00:00Z`));
}
