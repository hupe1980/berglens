import { describe, expect, it } from "vitest";
import { findVerified, isSql, parse, suggest, suggestVerified } from "./ask";
import type { MetricInfo, VerifiedQuery } from "./api";

const all: MetricInfo[] = [
  { name: "orders.total_revenue", model: "shop", synonyms: ["sales"], dimensions: ["customers.region", "customers.segment", "orders.status"] },
  { name: "returns.total_returns", model: "shop", dimensions: ["customers.region", "returns.reason"] },
  { name: "revenue_per_customer", model: "shop", dimensions: [] },
];

describe("question grammar", () => {
  it("resolves short names, synonyms and dimensions shared by every metric", () => {
    expect(parse("total_revenue by region", all)).toEqual({ metrics: ["orders.total_revenue"], dimensions: ["customers.region"] });
    expect(parse("sales, total_returns by region where customers.segment = 'SMB'", all)).toEqual({
      metrics: ["orders.total_revenue", "returns.total_returns"],
      dimensions: ["customers.region"],
      filter: "customers.segment = 'SMB'",
    });
  });
  it("explains what it cannot resolve", () => {
    expect(() => parse("nothing", all)).toThrow(/No metric named/);
    expect(() => parse("total_revenue, total_returns by status", all)).toThrow(/not a dimension.*customers\.region/);
  });
  it("recognises SQL", () => {
    expect(isSql("  SELECT 1")).toBe(true);
    expect(isSql("selected_orders by region")).toBe(false);
  });
  it("suggests metrics, then the dimensions that fit them", () => {
    expect(suggest("rev", all).map((s) => s.label)).toEqual(["orders.total_revenue", "revenue_per_customer"]);
    expect(suggest("total_returns by r", all).map((s) => s.label)).toEqual(["customers.region", "returns.reason"]);
    expect(suggest("select * from x", all)).toEqual([]);
  });
});


describe("verified questions", () => {
  const v: VerifiedQuery[] = [
    { model: "shop", question: "SMB revenue and returns by region", query: {} },
    { model: "shop", question: "Revenue by region", query: { metrics: ["orders.total_revenue"] }, verified_by: "finance", use_as_onboarding_question: true },
  ];
  it("matches a typed question exactly, ignoring case and space", () => {
    expect(findVerified("  revenue BY region ", v)?.model).toBe("shop");
    expect(findVerified("revenue by region where x", v)).toBeUndefined();
  });
  it("suggests questions containing every word, onboarding first", () => {
    expect(suggestVerified("revenue region", v).map((s) => s.label)).toEqual(["Revenue by region", "SMB revenue and returns by region"]);
    expect(suggestVerified("returns", v)).toHaveLength(1);
    expect(suggestVerified("select revenue", v)).toEqual([]);
    const show: VerifiedQuery = { model: "shop", question: "Show revenue by region", query: {} };
    expect(suggestVerified("show rev", [show])).toHaveLength(1);
  });
});
