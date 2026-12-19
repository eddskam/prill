import { describe, expect, it } from "vitest";

import {
  errorKindLabel,
  formatDuration,
  formatMs,
  niceTicks,
  formatPercent,
  formatPrice,
  formatUsd,
} from "./format";

describe("formatting", () => {
  it("shows money from integer micro-dollars", () => {
    expect(formatUsd(0)).toBe("$0");
    expect(formatUsd(417)).toBe("$0.000417");
    expect(formatUsd(4_050)).toBe("$0.00405");
    expect(formatUsd(1_234_567)).toBe("$1.23");
    expect(formatUsd(1_234_560_000)).toBe("$1,234.56");
    expect(formatPrice(3_000_000)).toBe("$3 / MTok");
    expect(formatPrice(0)).toBe("free");
  });

  it("shows rates, latencies and durations", () => {
    expect(formatPercent(7 / 9)).toBe("77.8%");
    expect(formatPercent(1)).toBe("100%");
    expect(formatPercent(null)).toBe("—");
    expect(formatMs(264)).toBe("264 ms");
    expect(formatMs(1240)).toBe("1.24 s");
    expect(formatDuration(0.2)).toBe("<1s");
    expect(formatDuration(5)).toBe("5s");
    expect(formatDuration(185)).toBe("3m 05s");
    expect(formatDuration(7800)).toBe("2h 10m");
  });
});

describe("niceTicks", () => {
  it("steps in round numbers from zero past the maximum", () => {
    expect(niceTicks(365)).toEqual([0, 100, 200, 300, 400]);
    expect(niceTicks(1234)).toEqual([0, 500, 1000, 1500]);
    expect(niceTicks(48)).toEqual([0, 20, 40, 60]);
    expect(niceTicks(0)).toEqual([0]);
  });

  it("names error kinds for people", () => {
    expect(errorKindLabel("rate_limited")).toBe("rate limited");
    expect(errorKindLabel("dead_lettered")).toBe("gave up after 3 attempts");
  });
});
