// Every place mounted with the API stubbed, checked by axe. Colour contrast needs layout, which
// happy-dom has not got; contrast.test.ts checks it from the tokens for both schemes instead.
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { flushSync, mount, unmount } from "svelte";
import axe from "axe-core";
import App from "./App.svelte";

const provenance = {
  request_id: "01a2", trace_id: "t", identity: "exchange", subject: "ann",
  tables: [{ table: "sales.orders", table_uuid: "0f2f6c1e-5b0e-4c55-9d0e-3f1f0a7c9b21", snapshot_id: "1", planning: "client", files: 1, bytes: 2048,
    restrictions: { row_filter: true, row_filter_columns: ["region"], masks: [["email", "mask-alphanum"]] } }],
  rows: 2, truncated: false, row_limit: 10000, elapsed_ms: 12,
};
const routes: Record<string, unknown> = {
  "/v1/metrics": { metrics: [{ name: "orders.total_revenue", model: "shop", dimensions: ["customers.region"] }] },
  "/v1/metrics/query": { columns: [{ name: "region", type: "Utf8" }, { name: "total_revenue", type: "Float64" }], rows: [["EAST", 350], ["WEST", 300]], provenance, sql: "SELECT 1" },
  "/v1/tables": { tables: [{ namespace: ["sales"], name: "orders", restricted: true }] },
  "/v1/tables/sales/orders": {
    table: "sales.orders", table_uuid: "0f2f6c1e-5b0e-4c55-9d0e-3f1f0a7c9b21", namespace: ["sales"], name: "orders", format_version: "V2", location: "s3://w/orders",
    schema: [{ id: 1, name: "id", type: "long", required: true }, { id: 3, name: "email", type: "string", required: false }],
    snapshot: { id: 1, timestamp_ms: 0, operation: "append", summary: { "total-records": "10" } }, snapshots: 1, owner: "sales-eng",
    retention: { max_snapshot_age_ms: null, min_snapshots_to_keep: null, max_ref_age_ms: null }, planning: "client",
    restrictions: { row_filter: true, row_filter_columns: ["region"], masks: [["email", "mask-alphanum"]] },
    contracts: [{ id: "orders-contract", version: "1.0.0", object: "orders", rules: 4 }], metrics: ["orders.total_revenue"], lineage: [],
  },
};

let app: ReturnType<typeof mount> | null = null;
beforeEach(() => {
  vi.stubGlobal("fetch", vi.fn(async (path: string) => {
    const body = routes[path.split("?")[0]!];
    return new Response(JSON.stringify(body ?? { title: "Not found", detail: path }), { status: body ? 200 : 404, headers: { "content-type": "application/json" } });
  }));
});
afterEach(() => {
  if (app) unmount(app);
  app = null;
  document.body.innerHTML = "";
  vi.unstubAllGlobals();
});

async function at(hash: string) {
  location.hash = hash;
  const target = document.createElement("div");
  document.body.append(target);
  app = mount(App, { target });
  for (let i = 0; i < 10; i++) {
    await new Promise((r) => setTimeout(r, 10));
    flushSync();
  }
  return target;
}

async function violations(root: Element) {
  const r = await axe.run(root, { rules: { "color-contrast": { enabled: false }, region: { enabled: false } } });
  return r.violations.map((v) => `${v.id}: ${v.nodes.map((n) => n.target.join(" ")).join(", ")}`);
}

describe("accessibility", () => {
  it("ask, with an answer", async () => {
    const root = await at("#/ask?q=orders.total_revenue%20by%20customers.region");
    expect(root.textContent).toContain("EAST");
    expect(root.textContent).toContain("Policy applied");
    expect(root.textContent).toContain("table 0f2f6c1e-5b0e-4c55-9d0e-3f1f0a7c9b21");
    expect(await violations(root)).toEqual([]);
  });
  it("tables", async () => {
    const root = await at("#/tables");
    expect(root.textContent).toContain("restricted for you");
    expect(await violations(root)).toEqual([]);
  });
  it("a table", async () => {
    const root = await at("#/table/sales.orders");
    expect(root.textContent).toContain("orders-contract");
    expect(root.textContent).toContain("Erasure check");
    expect(root.textContent).toContain("0f2f6c1e-5b0e-4c55-9d0e-3f1f0a7c9b21");
    expect(await violations(root)).toEqual([]);
  });
});
