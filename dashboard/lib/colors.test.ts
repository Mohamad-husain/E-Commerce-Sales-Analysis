import { describe, expect, it } from "vitest";
import { colorFor } from "./colors";

describe("colorFor", () => {
  it("always gives a country the same color, whatever else is on the chart", () => {
    expect(colorFor("Germany")).toBe(colorFor("Germany"));
  });

  it("gives the main markets different colors", () => {
    const main = ["United Kingdom", "Germany", "France", "EIRE", "Netherlands", "Spain"];
    expect(new Set(main.map(colorFor)).size).toBe(main.length);
  });

  it("still returns a color for a country without a fixed one", () => {
    expect(colorFor("Iceland")).toMatch(/^#[0-9a-f]{6}$/);
  });
});
