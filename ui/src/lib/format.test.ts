import { describe, expect, it } from "vitest";
import { age, unitSeconds } from "./format";

describe("age", () => {
  it("picks a unit that fits", () => {
    expect(age(42)).toBe("42 s");
    expect(age(720)).toBe("12 min");
    expect(age(3.5 * 3600)).toBe("3.5 h");
    expect(age(323 * 86400)).toBe("323.0 d");
  });
  it("knows the SLA units, case-insensitively", () => {
    expect(unitSeconds("D")).toBe(86400);
    expect(unitSeconds("years")).toBe(31536000);
    expect(unitSeconds("fortnight")).toBeUndefined();
  });
});
