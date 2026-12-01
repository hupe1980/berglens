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
