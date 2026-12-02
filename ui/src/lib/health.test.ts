import { describe, expect, it } from "vitest";
import type { Report, RuleResult } from "./api";
import { byUrgency, failing, freshness, measured, volume } from "./health";

const rule = (x: Partial<RuleResult>): RuleResult => ({ rule: "r", metric: "sql", blocking: true, status: "passed", expected: "= 0", source: "scan", ...x });
const report = (table: string, publishable: boolean, results: RuleResult[] = []): Report => ({
  contract: "c",
  table,
  snapshot_id: "1",
  results,
  publishable,
  elapsed_ms: 1,
  restricted: false,
});

describe("health", () => {
  it("formats measurements in their unit", () => {
    expect(measured(rule({ actual: 12.5, unit: "percent" }))).toBe("12.5 %");
    expect(measured(rule({ actual: 0.5, unit: "d" }))).toBe("12.0 h");
    expect(measured(rule({ actual: 10, unit: "rows" }))).toBe("10");
    expect(measured(rule({}))).toBe("—");
  });

  it("reads freshness from commit age or column age", () => {
    expect(freshness(report("t", true, [rule({ metric: "latency", actual: 2, unit: "h" })]))).toEqual({ text: "updated 2.0 h ago", ok: true });
    expect(freshness(report("t", false, [rule({ metric: "latency", property: "day", actual: 3, unit: "d", status: "failed" })]))).toEqual({
      text: "newest day 3.0 d old",
      ok: false,
    });
    expect(freshness(report("t", true, [rule({ metric: "latency", unit: "d" })]))).toBeNull();
  });

  it("reads the volume change with its sign", () => {
    expect(volume(report("t", true, [rule({ metric: "rowCountChange", actual: 50, unit: "percent" })]))!.text).toBe("+50 % since the last snapshot");
    expect(volume(report("t", true, [rule({ metric: "rowCountChange", actual: -1 })]))!.text).toBe("−1 row since the last snapshot");
  });

  it("puts broken tables first and lists their blocking failures", () => {
    const bad = report("b", false, [rule({ status: "failed" }), rule({ status: "failed", blocking: false }), rule({ status: "error" })]);
    expect(byUrgency([report("a", true), bad]).map((r) => r.table)).toEqual(["b", "a"]);
    expect(failing(bad)).toHaveLength(2);
  });
});
