export function bytes(n: number | string | undefined): string {
  const u = ["B", "KiB", "MiB", "GiB", "TiB"];
  let v = Number(n) || 0;
  let i = 0;
  while (v >= 1024 && i < u.length - 1) {
    v /= 1024;
    i++;
  }
  return i ? `${v.toFixed(1)} ${u[i]}` : `${v} ${u[i]}`;
}

/** Whether a column of this Arrow type holds plain numbers. */
export const isNumeric = (type: string) => /^(U?Int|Float|Decimal)\d/.test(type);

const POINT = (1.5).toLocaleString().charAt(1);

/** A query result's value with every digit it came with: numbers are grouped, never rounded. The API sends
 *  decimals and 64-bit integers a JavaScript number cannot hold as text. */
export function cell(v: unknown, numeric: boolean): string {
  const text = typeof v === "object" ? JSON.stringify(v) : String(v);
  const [, sign, whole, fraction] = (numeric && /^(-?)(\d+)(?:\.(\d+))?$/.exec(text)) || [];
  if (whole === undefined) return text;
  return sign + BigInt(whole).toLocaleString() + (fraction === undefined ? "" : POINT + fraction);
}

/** A measurement for people, rounded to four decimals. */
export function num(v: unknown): string {
  if (typeof v === "number") return Number.isInteger(v) ? v.toLocaleString() : v.toLocaleString(undefined, { maximumFractionDigits: 4 });
  if (v === null || v === undefined) return "";
  return typeof v === "object" ? JSON.stringify(v) : String(v);
}

export function duration(ms: string | number | null | undefined): string | null {
  const v = Number(ms);
  if (!v) return null;
  const days = v / 86_400_000;
  return days >= 1 ? `${Math.round(days)} days` : `${Math.round(v / 3_600_000)} hours`;
}

export const plural = (n: number, word: string) => `${n.toLocaleString()} ${word}${n === 1 ? "" : "s"}`;

const SECONDS: Record<string, number> = { s: 1, sec: 1, second: 1, seconds: 1, min: 60, minute: 60, minutes: 60, h: 3600, hr: 3600, hour: 3600, hours: 3600, d: 86400, day: 86400, days: 86400, w: 604800, wk: 604800, week: 604800, weeks: 604800, mo: 2592000, month: 2592000, months: 2592000, y: 31536000, yr: 31536000, year: 31536000, years: 31536000 };

/** Seconds in one SLA time unit, or undefined when `unit` is not one. */
export function unitSeconds(unit: string | undefined): number | undefined {
  return unit ? SECONDS[unit.toLowerCase()] : undefined;
}

/** An age for people: "42 s", "12 min", "3.5 h", "323 d". */
export function age(seconds: number): string {
  const s = Math.abs(seconds);
  if (s < 60) return `${seconds.toFixed(0)} s`;
  if (s < 3600) return `${(seconds / 60).toFixed(0)} min`;
  if (s < 86400) return `${(seconds / 3600).toFixed(1)} h`;
  return `${(seconds / 86400).toFixed(1)} d`;
}
