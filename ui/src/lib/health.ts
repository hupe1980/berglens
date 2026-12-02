// Turning check reports into what a person scans for: is it publishable, how fresh, how much did
// the last write change, which rules fail.
import type { Report, RuleResult } from "./api";
import { age, num, unitSeconds } from "./format";

/** The measured value in the rule's unit: "12.5 %", "3.2 h", "10". */
export function measured(x: RuleResult): string {
  if (x.actual === undefined) return "—";
  const per = unitSeconds(x.unit);
  if (per) return age(x.actual * per);
  return `${num(x.actual)}${x.unit === "percent" ? " %" : x.unit && x.unit !== "rows" ? ` ${x.unit}` : ""}`;
}

/** Blocking rules that failed or could not be evaluated. */
export const failing = (r: Report): RuleResult[] =>
  r.results.filter((x) => x.blocking && (x.status === "failed" || x.status === "error"));

export interface Signal {
  text: string;
  ok: boolean;
}

/** "updated 3.2 h ago" (commit age) or "newest day 2.0 d old" (column age), from the first measured latency/frequency. */
export function freshness(r: Report): Signal | null {
  const x = r.results.find((x) => (x.metric === "latency" || x.metric === "frequency") && x.actual !== undefined);
  const per = unitSeconds(x?.unit);
  if (!x || !per) return null;
  const a = age(x.actual! * per);
  return { text: x.property ? `newest ${x.property} ${a} old` : `updated ${a} ago`, ok: x.status === "passed" };
}

/** "+50 %" or "−3 rows" from the first measured rowCountChange. */
export function volume(r: Report): Signal | null {
  const x = r.results.find((x) => x.metric === "rowCountChange" && x.actual !== undefined);
  if (!x) return null;
  const v = x.actual!;
  const sign = v > 0 ? "+" : v < 0 ? "−" : "±";
  const unit = x.unit === "percent" ? " %" : Math.abs(v) === 1 ? " row" : " rows";
  return { text: `${sign}${num(Math.abs(v))}${unit} since the last snapshot`, ok: x.status === "passed" };
}

/** Not publishable first, then by table name. */
export const byUrgency = (rs: Report[]): Report[] =>
  [...rs].sort((a, b) => Number(a.publishable) - Number(b.publishable) || a.table.localeCompare(b.table));
