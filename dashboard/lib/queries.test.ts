import { describe, expect, it } from "vitest";
import { MongoServerSelectionError } from "mongodb";
import { dayRange, isDatabaseDown, parseDay } from "./queries";

describe("parseDay", () => {
  it("accepts a YYYY-MM-DD day and returns midnight UTC", () => {
    expect(parseDay("2010-12-01")?.getTime()).toBe(Date.UTC(2010, 11, 1));
  });

  it("rejects missing, malformed and impossible days", () => {
    expect(parseDay(null)).toBeNull();
    expect(parseDay("abc")).toBeNull();
    expect(parseDay("2010-13-01")).toBeNull();
    expect(parseDay("2010-02-30")).toBeNull();
    expect(parseDay("2010-12-01T00:00")).toBeNull();
  });
});

describe("dayRange", () => {
  it("covers exactly one UTC day: [start, next midnight)", () => {
    const { start, end } = dayRange(new Date(Date.UTC(2010, 11, 1)));
    expect(start.toISOString()).toBe("2010-12-01T00:00:00.000Z");
    expect(end.toISOString()).toBe("2010-12-02T00:00:00.000Z");
  });
});

describe("isDatabaseDown", () => {
  it("recognizes a MongoDB connection failure", () => {
    // The driver throws this when no MongoDB server answers in time.
    // The second argument (topology details) does not matter for this check.
    const error = new MongoServerSelectionError(
      "connect ECONNREFUSED 127.0.0.1:27017",
      {} as ConstructorParameters<typeof MongoServerSelectionError>[1],
    );
    expect(isDatabaseDown(error)).toBe(true);
  });

  it("does not treat other errors as a connection failure", () => {
    expect(isDatabaseDown(new Error("bug"))).toBe(false);
  });
});
