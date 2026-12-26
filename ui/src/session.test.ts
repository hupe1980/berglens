// Who is signed in decides what the page shows: nothing of one user outlives their sign-out, and
// what needed a token is asked again once there is one.
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { flushSync, mount, unmount } from "svelte";
import App from "./App.svelte";
import { credential, forget, remember } from "./lib/session";

const provenance = {
  request_id: "01a2", trace_id: "t", identity: "exchange", subject: "ann", tables: [],
  rows: 1, truncated: false, row_limit: 10000, elapsed_ms: 12,
};
const answer = {
  columns: [{ name: "region", type: "Utf8" }, { name: "total", type: "Decimal128(38, 2)" }],
  rows: [["EAST", "12345678901234567.80"], ["WEST", "9007199254740993"]],
  provenance, sql: "SELECT 1",
};
const metrics = {
  metrics: [{ name: "orders.total_revenue", model: "shop", dimensions: [] }],
  verified_queries: [{ model: "shop", question: "Show revenue by region", query: { metrics: ["orders.total_revenue"] } }],
};

let app: ReturnType<typeof mount> | null = null;
let calls: [string, unknown][] = [];

async function settle() {
  for (let i = 0; i < 10; i++) {
    await new Promise((r) => setTimeout(r, 10));
    flushSync();
  }
}

async function at(hash: string) {
  location.hash = hash;
  await settle(); // its hashchange event
  const target = document.createElement("div");
  document.body.append(target);
  app = mount(App, { target });
  await settle();
  return target;
}

const button = (root: Element, text: string) => [...root.querySelectorAll("button")].find((b) => b.textContent!.includes(text))!;

beforeEach(() => {
  calls = [];
  vi.stubGlobal("fetch", vi.fn(async (path: string, init?: RequestInit) => {
    calls.push([path, init?.body ? JSON.parse(init.body as string) : undefined]);
    if (!credential()) return new Response(JSON.stringify({ title: "Not authenticated", detail: "missing bearer token" }), { status: 401 });
    return new Response(JSON.stringify(path === "/v1/metrics" ? metrics : answer), { status: 200 });
  }));
});
afterEach(() => {
  if (app) unmount(app);
  app = null;
  forget();
  document.body.innerHTML = "";
  vi.unstubAllGlobals();
});

describe("session", () => {
  it("asks for a token, then loads the metrics with it", async () => {
    const root = await at("#/ask");
    expect(root.querySelector("#token")).not.toBeNull();
    const input = root.querySelector<HTMLInputElement>("#token")!;
    input.value = "t";
    input.dispatchEvent(new Event("input", { bubbles: true }));
    flushSync();
    root.querySelector("#token-sheet")!.dispatchEvent(new Event("submit", { bubbles: true, cancelable: true }));
    await settle();
    expect(calls.filter(([p]) => p === "/v1/metrics")).toHaveLength(2);
    expect(root.textContent).toContain("Show revenue by region");
  });

  it("takes the answer off the screen on sign-out", async () => {
    remember("t");
    const root = await at("#/ask?q=orders.total_revenue");
    expect(root.textContent).toContain("EAST");
    button(root, "Signed in").click();
    flushSync();
    button(root, "Sign out").click();
    await settle();
    expect(root.textContent).not.toContain("EAST");
  });
});

describe("asking", () => {
  it("runs a verified question that begins like SQL as the query its owner checked", async () => {
    remember("t");
    await at("#/ask?q=" + encodeURIComponent("Show revenue by region"));
    expect(calls.at(-1)).toEqual(["/v1/metrics/query", { model: "shop", metrics: ["orders.total_revenue"] }]);
  });

  it("shows every digit of a value", async () => {
    remember("t");
    const root = await at("#/ask?q=orders.total_revenue");
    const digits = [...root.querySelectorAll("td.num, figure .value")].map((e) => e.textContent!.replace(/[^\d]/g, ""));
    expect(digits).toEqual(["1234567890123456780", "9007199254740993", "1234567890123456780", "9007199254740993"]);
  });
});
