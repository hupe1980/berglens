// One way to call berglens: the token as a bearer header, RFC 9457 problems surfaced as they are,
// a rejected token forgotten.
import { credential, forget } from "./session";

export class ApiError extends Error {
  constructor(
    public status: number,
    message: string,
    public title?: string,
    /** berglens's request id: the string that finds this call in the catalog's audit trail. */
    public reference?: string,
  ) {
    super(message);
  }
}

let onUnauthorized: () => void = () => {};
export function whenUnauthorized(handler: () => void): void {
  onUnauthorized = handler;
}

export async function call<T>(method: string, path: string, body?: unknown): Promise<T> {
  const headers: Record<string, string> = { Accept: "application/json" };
  const token = credential();
  if (token) headers.Authorization = `Bearer ${token}`;
  if (body !== undefined) headers["Content-Type"] = "application/json";
  const response = await fetch(path, {
    method,
    headers,
    body: body === undefined ? undefined : JSON.stringify(body),
    credentials: "omit",
    cache: "no-store",
  });
  if (!response.ok) {
    let message = response.statusText || `HTTP ${response.status}`;
    let title: string | undefined;
    let reference = response.headers.get("x-request-id") ?? undefined;
    try {
      const p = await response.json();
      message = p?.detail ?? message;
      title = p?.title;
      reference = p?.request_id ?? reference;
    } catch {
      /* not JSON */
    }
    if (response.status === 401) {
      forget();
      onUnauthorized();
    }
    throw new ApiError(response.status, message, title, reference);
  }
  const text = await response.text();
  return (text ? JSON.parse(text) : undefined) as T;
}

export const get = <T>(path: string) => call<T>("GET", path);
export const post = <T>(path: string, body: unknown) => call<T>("POST", path, body);

// ── Shapes ────────────────────────────────────────────────────────────────

/** What a check covered: the whole table, only what you may see, or nothing (it could not be loaded). */
export type Coverage = "table" | "restricted" | "none";

export interface Restrictions {
  row_filter: boolean;
  row_filter_columns: string[];
  masks: [string, string][];
}
// Snapshot ids are 64-bit: the API sends them as strings so no JavaScript number rounds them.
export interface TableRead {
  table: string;
  /** Another table of the same name has another one. Absent when the metadata has none (format v1). */
  table_uuid?: string;
  /** The branch or tag the query named (`orders@audit`). */
  ref?: string;
  snapshot_id: string | null;
  planning: string;
  restrictions: Restrictions;
  files: number;
  bytes: number;
}
export interface Provenance {
  request_id: string;
  trace_id: string;
  identity: string;
  subject?: string;
  tables: TableRead[];
  rows: number;
  truncated: boolean;
  row_limit: number;
  elapsed_ms: number;
}
export interface Column {
  name: string;
  type: string;
}
export interface Answer {
  columns: Column[];
  rows: unknown[][];
  provenance: Provenance;
  sql?: string;
  notes?: string[];
  /** Set when the query is one an owner verified. */
  verified?: Verified | null;
}
export interface Verified {
  question: string;
  verified_by?: string;
  verified_at?: string;
}
/** A question an owner checked, with the Layer 3 query that answers it. */
export interface VerifiedQuery extends Verified {
  model: string;
  name?: string;
  query: Record<string, unknown>;
  use_as_onboarding_question?: boolean;
}
export interface MetricInfo {
  name: string;
  model: string;
  description?: string;
  datatype?: string;
  synonyms?: string[];
  dimensions: string[];
}
export interface TableEntry {
  namespace: string[];
  name: string;
  restricted: boolean | null;
}
export interface RuleResult {
  rule: string;
  property?: string;
  metric: string;
  blocking: boolean;
  status: "passed" | "failed" | "error" | "skipped";
  actual?: number;
  expected: string;
  /** "percent", "rows", or an SLA's time unit ("d", "h", …). */
  unit?: string;
  source: "metadata" | "scan";
  message?: string;
}
export interface Report {
  contract: string;
  table: string;
  table_uuid?: string;
  ref?: string;
  snapshot_id: string | null;
  results: RuleResult[];
  publishable: boolean;
  elapsed_ms: number;
  coverage: Coverage;
}
export interface Ref {
  name: string;
  type: "branch" | "tag";
  snapshot_id: string | null;
  timestamp_ms: number | null;
  records: string | null;
}
export interface TableFacts {
  table: string;
  table_uuid: string | null;
  namespace: string[];
  name: string;
  format_version: string;
  location: string;
  schema: { id: number; name: string; type: string; required: boolean; doc?: string | null }[];
  snapshot: { id: string; timestamp_ms: number; operation: string; summary: Record<string, string> | null } | null;
  snapshots: number;
  refs: Ref[];
  owner: string | null;
  retention: { max_snapshot_age_ms: string | null; min_snapshots_to_keep: string | null; max_ref_age_ms: string | null };
  planning: string;
  restrictions: Restrictions;
  contracts: { id: string; version?: string; object: string; rules: number }[];
  metrics: string[];
  lineage: { time: string; type: string; job: string; run: string; version?: string; passed: number; failed: number }[];
  /** Data products that offer this table. */
  products?: { id: string; name: string }[];
}

export const isRestricted = (r: Restrictions) => r.row_filter || r.masks.length > 0;

/** An ODPS data product as berglens shows it: tables only where you can read them. */
export interface Product {
  id: string;
  name: string;
  version?: string;
  status?: string;
  domain?: string;
  type?: string;
  description?: { purpose?: string; limitations?: string; usage?: string };
  tags: string[];
  owners: string[];
  team?: { name?: string; members: { username: string; name?: string; role?: string }[] };
  support: { channel: string; url?: string; tool?: string }[];
  input_ports: { name: string; version?: string; contractId?: string }[];
  output_ports: ProductPort[];
  /** Whether failures are sent to the product's observability channel. */
  alerts?: boolean;
}
export interface ProductPort {
  name: string;
  description?: string;
  type?: string;
  version?: string;
  contractId?: string;
  /** Whether the contract is loaded, at the version the port names. */
  contract_status: "matched" | "unversioned" | "version-mismatch" | "not-loaded" | "none";
  contract_version?: string;
  tables: string[];
}

/** The newest snapshot of main that passes the table's contracts. */
export interface LastPublishable {
  table: string;
  table_uuid?: string;
  snapshot_id: string | null;
  committed_at?: string;
  behind: number;
  checked: number;
  restricted: boolean;
}

/** Where rows matching a predicate are still readable. */
export interface Erasure {
  table: string;
  table_uuid?: string;
  predicate: string;
  erased: boolean;
  caveat?: string;
  /** null when main's snapshot was not counted. */
  main_rows: number | null;
  present_in: { snapshot_id: string; committed_at: string; rows: number; refs: string[]; held_by: string; expires_after?: string }[];
  scanned: number;
  retained: number;
  restricted: boolean;
}
