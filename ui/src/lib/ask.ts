// The question grammar: `<metric>[, <metric>] [by <field>[, <field>]] [where <expression>]`, with short
// names and synonyms resolved against the loaded models. A line starting with SQL keywords is SQL.
import type { MetricInfo, VerifiedQuery } from "./api";

export interface MetricQuery {
  metrics: string[];
  dimensions: string[];
  filter?: string;
}

export const isSql = (text: string) => /^\s*(select|with|show|describe|explain)\b/i.test(text);
const short = (name: string) => name.split(".").pop()!.toLowerCase();

export function resolveMetric(word: string, all: MetricInfo[]): string {
  const w = word.trim().toLowerCase();
  const exact = all.find((m) => m.name.toLowerCase() === w);
  if (exact) return exact.name;
  const hits = all.filter((m) => short(m.name) === w || (m.synonyms ?? []).some((s) => s.toLowerCase() === w));
  if (hits.length === 1) return hits[0]!.name;
  if (hits.length > 1) throw new Error(`“${word}” could be ${hits.map((m) => m.name).join(" or ")} — write the full name.`);
  throw new Error(`No metric named “${word}”.`);
}

export function dimensionsFor(metrics: string[], all: MetricInfo[]): string[] {
  const sets = metrics.map((m) => new Set(all.find((x) => x.name === m)?.dimensions ?? []));
  if (!sets.length) return [];
  return [...sets.reduce((a, b) => new Set([...a].filter((x) => b.has(x))))];
}

export function resolveDimension(word: string, allowed: string[]): string {
  const w = word.trim().toLowerCase();
  const hits = allowed.filter((d) => d.toLowerCase() === w || short(d) === w);
  if (hits.length === 1) return hits[0]!;
  if (hits.length > 1) throw new Error(`“${word}” could be ${hits.join(" or ")} — write dataset.field.`);
  const some = allowed.slice(0, 5).join(", ");
  throw new Error(`“${word}” is not a dimension these metrics can be grouped by${some ? ` — try ${some}` : ""}.`);
}

export function parse(text: string, all: MetricInfo[]): MetricQuery {
  let rest = text.trim();
  let filter: string | undefined;
  const w = rest.search(/\swhere\s/i);
  if (w >= 0) {
    filter = rest.slice(w).replace(/^\s*where\s+/i, "").trim();
    rest = rest.slice(0, w);
  }
  const [mpart = "", dpart = ""] = rest.split(/\s+by\s+/i);
  const metrics = mpart.split(",").map((s) => s.trim()).filter(Boolean).map((m) => resolveMetric(m, all));
  if (!metrics.length) throw new Error("Name a metric first.");
  const allowed = dimensionsFor(metrics, all);
  const dimensions = dpart.split(",").map((s) => s.trim()).filter(Boolean).map((d) => resolveDimension(d, allowed));
  return filter ? { metrics, dimensions, filter } : { metrics, dimensions };
}

export interface Suggestion {
  kind: "verified" | "metric" | "by";
  label: string;
  note?: string;
  value: string;
}

/** The verified question `text` is, ignoring case and surrounding space. */
export const findVerified = (text: string, verified: VerifiedQuery[]): VerifiedQuery | undefined =>
  verified.find((v) => v.question.trim().toLowerCase() === text.trim().toLowerCase());

/** Verified questions containing every typed word, onboarding questions first. */
export function suggestVerified(text: string, verified: VerifiedQuery[]): Suggestion[] {
  const words = text.toLowerCase().split(/\s+/).filter((w) => w.length > 1);
  if (!words.length || isSql(text)) return [];
  return verified
    .filter((v) => words.every((w) => v.question.toLowerCase().includes(w)))
    .sort((a, b) => Number(!!b.use_as_onboarding_question) - Number(!!a.use_as_onboarding_question))
    .slice(0, 3)
    .map((v) => ({ kind: "verified", label: v.question, note: v.verified_by ? `verified by ${v.verified_by}` : "verified", value: v.question }));
}

export function suggest(text: string, all: MetricInfo[]): Suggestion[] {
  if (isSql(text) || /\swhere\s/i.test(text)) return [];
  const by = text.toLowerCase().lastIndexOf(" by ");
  if (by >= 0) {
    let metrics: string[];
    try {
      metrics = text.slice(0, by).split(",").map((s) => resolveMetric(s, all));
    } catch {
      return [];
    }
    const tail = text.slice(by + 4);
    const head = text.slice(0, by + 4) + (tail.includes(",") ? tail.slice(0, tail.lastIndexOf(",") + 1) + " " : "");
    const cur = tail.split(",").pop()!.trim().toLowerCase();
    return dimensionsFor(metrics, all)
      .filter((d) => d.toLowerCase().includes(cur))
      .slice(0, 8)
      .map((d) => ({ kind: "by", label: d, value: head + d }));
  }
  const head = text.includes(",") ? text.slice(0, text.lastIndexOf(",") + 1) + " " : "";
  const cur = text.split(",").pop()!.trim().toLowerCase();
  return all
    .filter((m) => !cur || m.name.toLowerCase().includes(cur) || (m.synonyms ?? []).some((s) => s.toLowerCase().includes(cur)))
    .slice(0, 8)
    .map((m) => ({ kind: "metric", label: m.name, note: m.description, value: head + m.name }));
}
