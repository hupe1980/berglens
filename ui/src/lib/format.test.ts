import { describe, expect, it } from "vitest";
import { age, cell, isNumeric, unitSeconds } from "./format";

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

describe("cell", () => {
  const digits = (s: string) => s.replace(/[^\d-]/g, "");
  it("groups digits and drops none", () => {
    expect(cell(1234567, true)).toBe((1234567).toLocaleString());
    expect(cell(-1234.5, true)).toBe((-1234.5).toLocaleString());
    expect(digits(cell("-12345678901234567890.1234567890", true))).toBe("-123456789012345678901234567890");
    expect(digits(cell(0.123456789, true))).toBe("0123456789");
    expect(cell("-0.50", true)).toMatch(/^-0.50$/);
  });
  it("leaves what is not a plain number alone", () => {
    expect(cell(1e-7, true)).toBe("1e-7");
    expect(cell("NaN", true)).toBe("NaN");
    expect(cell("0049123", false)).toBe("0049123");
    expect(cell({ d: "1.50" }, false)).toBe('{"d":"1.50"}');
    expect(cell(true, false)).toBe("true");
  });
});

describe("isNumeric", () => {
  it("is about the column's own type", () => {
    expect(["Int64", "UInt8", "Float64", "Decimal128(38, 2)"].every(isNumeric)).toBe(true);
    expect(["Utf8", "Interval(MonthDayNano)", "List(Int64)", "Struct(a Int32)"].some(isNumeric)).toBe(false);
  });
});
