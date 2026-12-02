// The app view renders what the host hands it — as text, whatever the data says — and passes axe.
import { afterEach, describe, expect, it } from "vitest";
import { flushSync, mount, unmount } from "svelte";
import axe from "axe-core";
import View from "./View.svelte";

const provenance = {
  request_id: "01a2", trace_id: "t", identity: "exchange", subject: "ann",
  tables: [{ table: "shop.orders", snapshot_id: "1", planning: "client", files: 1, bytes: 2048,
    restrictions: { row_filter: false, row_filter_columns: [], masks: [] } }],
  rows: 1, truncated: false, row_limit: 10000, elapsed_ms: 12,
};

let view: ReturnType<typeof mount> | null = null;
afterEach(() => {
  if (view) unmount(view);
  view = null;
  document.body.innerHTML = "";
});

function render(structuredContent: unknown) {
  const target = document.createElement("div");
  document.body.appendChild(target);
  view = mount(View, { target, props: { result: { structuredContent: structuredContent as Record<string, unknown> } } });
  flushSync();
  return target;
}

describe("app view", () => {
  it("renders a value with markup as text", async () => {
    const t = render({
      columns: [{ name: "region", type: "Utf8" }, { name: "n", type: "Int64" }],
      rows: [["<img src=x onerror=alert(1)>", 1]],
      provenance,
      sql: "SELECT 1",
      verified: { question: "Revenue by <b>region</b>", verified_by: "finance" },
    });
    expect(t.querySelector("img")).toBeNull();
    expect(t.querySelector("b")).toBeNull();
    expect(t.textContent).toContain("<img src=x onerror=alert(1)>");
    expect(t.textContent).toContain("Verified answer to “Revenue by <b>region</b>”");
    expect(t.querySelector("a")).toBeNull(); // no links: the UI's pages are not reachable from a host
    const r = await axe.run(t, { rules: { "color-contrast": { enabled: false } } });
    expect(r.violations.map((v) => v.id)).toEqual([]);
  });

  it("renders a verdict and an error", () => {
    let t = render({ table: "sales.orders", publishable: false, snapshot_id: "9", results: [
      { rule: "orders.rows", metric: "rowCount", blocking: true, status: "failed", actual: 3, expected: "> 5", source: "metadata" },
    ] });
    expect(t.textContent).toContain("not publishable");
    expect(t.textContent).toContain("orders.rows");
    unmount(view!);
    view = null;
    t = render({ error: { code: "forbidden", message: "query_sql needs the berglens:sql scope" } });
    expect(t.querySelector("[role=alert]")!.textContent).toContain("berglens:sql");
  });
});
