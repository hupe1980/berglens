// `just shots`: the UI's documentation screenshots, light and dark, taken from a real berglens over the
// example lake — the analyst's masked emails and filtered rows are the catalog's restrictions being
// enforced, not a mock. Starts the demo fixture (`cargo test --test demo -- --ignored`), drives a locally
// installed Chrome (puppeteer-core never downloads one), and writes WebP files to site/static/screenshots/.

import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { spawn, execFileSync } from "node:child_process";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import puppeteer from "puppeteer-core";

// The Open Graph card: the answer view at 1200×630, for link previews.
const og = { width: 1200, height: 630 };
const repo = fileURLToPath(new URL("../..", import.meta.url));
const out = join(repo, "site/static/screenshots");
const port = process.env.BERGLENS_DEMO_PORT ?? "7071";
const base = `http://127.0.0.1:${port}`;

function chrome() {
  const candidates = [process.env.CHROME, "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome", "/Applications/Chromium.app/Contents/MacOS/Chromium"];
  for (const name of ["google-chrome", "google-chrome-stable", "chromium", "chromium-browser"]) {
    try {
      candidates.push(execFileSync("which", [name]).toString().trim());
    } catch {
      /* not installed */
    }
  }
  const found = candidates.find((c) => c && existsSync(c));
  if (!found) throw new Error("No Chrome or Chromium found; set CHROME to its path.");
  return found;
}

async function waitFor(url, ms = 240_000) {
  const until = Date.now() + ms;
  while (Date.now() < until) {
    try {
      if ((await fetch(url)).ok) return;
    } catch {
      /* not up yet */
    }
    await new Promise((r) => setTimeout(r, 500));
  }
  throw new Error(`${url} did not come up`);
}

const shots = [
  { name: "ask", hash: "#/ask?q=" + encodeURIComponent("SMB revenue and returns by region"), ready: "[aria-labelledby=answer-title]" },
  { name: "ask-restricted", hash: "#/ask?q=" + encodeURIComponent("select region, email, card, amount from sales.orders order by amount desc limit 5"), ready: "[aria-labelledby=answer-title]" },
  { name: "tables", hash: "#/tables", ready: "a[href^='#/table/']" },
  { name: "table", hash: "#/table/sales.orders", ready: "[aria-labelledby=t-schema]", click: "[aria-labelledby=t-contract] .actions-row .btn", after: ".verdict" },
  { name: "health", hash: "#/health", ready: ".rows" },
  { name: "products", hash: "#/products", ready: ".product", click: ".product .check", after: ".tables .state" },
  { name: "erasure", hash: "#/table/sales.events", ready: "#erasure-where", fill: ["#erasure-where", "id = 8"], click: ".erasure button", after: ".holdings", element: "[aria-labelledby=t-erasure]" },
  { name: "table-refs", hash: "#/table/sales.events", ready: "[aria-labelledby=t-refs]", click: "button[aria-label='Run contract checks on audit']", after: ".verdict" },
];

// A server already on the port would be photographed instead of this build: refuse.
if (await fetch(`${base}/healthz`).then(() => true, () => false)) {
  throw new Error(`port ${port} is already serving; stop it or set BERGLENS_DEMO_PORT`);
}
mkdirSync(out, { recursive: true });
const server = spawn("cargo", ["test", "--quiet", "--test", "demo", "--", "--ignored", "--nocapture"], {
  cwd: repo,
  env: { ...process.env, BERGLENS_DEMO_PORT: port },
  stdio: ["ignore", "inherit", "inherit"],
  detached: true, // its own process group, so the test binary under cargo stops with it
});
try {
  await waitFor(`${base}/healthz`);
  const browser = await puppeteer.launch({ executablePath: chrome(), headless: true, args: ["--no-sandbox"] });
  for (const scheme of ["light", "dark"]) {
    const page = await browser.newPage();
    await page.setViewport({ width: 1360, height: 860, deviceScaleFactor: 2 });
    await page.emulateMediaFeatures([{ name: "prefers-color-scheme", value: scheme }]);
    await page.evaluateOnNewDocument(() => sessionStorage.setItem("berglens.token", "demo-analyst"));
    for (const s of shots) {
      await page.goto(`${base}/ui/${s.hash}`, { waitUntil: "networkidle0" });
      await page.waitForSelector(s.ready, { timeout: 30_000 });
      if (s.fill) await page.type(s.fill[0], s.fill[1]);
      if (s.click) {
        await page.click(s.click);
        await page.waitForSelector(s.after, { timeout: 30_000 });
      }
      await new Promise((r) => setTimeout(r, 400));
      await page.evaluate(() => {
        (document.activeElement)?.blur?.();
        for (const el of document.querySelectorAll("*")) if (el.scrollTop) el.scrollTop = 0;
      });
      await new Promise((r) => setTimeout(r, 150));
      const file = join(out, `${s.name}${scheme === "dark" ? "-dark" : ""}.webp`);
      if (s.element) await (await page.$(s.element)).screenshot({ path: file, type: "webp", quality: 88 });
      else await page.screenshot({ path: file, type: "webp", quality: 88 });
      console.log("wrote", file);
    }
    if (scheme === "light") {
      await page.setViewport({ ...og, deviceScaleFactor: 1 });
      await page.goto(`${base}/ui/${shots[0].hash}`, { waitUntil: "networkidle0" });
      await page.waitForSelector(shots[0].ready, { timeout: 30_000 });
      await page.screenshot({ path: join(repo, "site/static/og.png"), type: "png" });
    }
    await page.close();
  }
  // The MCP app view as a host shows it: the page answers ui/initialize with a theme and sends a
  // real answer from the demo server as the tool result.
  const answer = await fetch(`${base}/v1/metrics/query`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ metrics: ["orders.total_revenue", "returns.total_returns"], dimensions: ["customers.region"], filter: "customers.segment = 'SMB'" }),
  }).then((r) => r.json());
  const dist = join(repo, "ui/dist");
  const viewFile = join(tmpdir(), `berglens-view-${process.pid}.html`);
  writeFileSync(
    viewFile,
    `<!doctype html><html lang="en"><head><meta charset="utf-8"><style>${readFileSync(join(dist, "view.css"), "utf8")}</style></head>` +
      `<body><div id="app"></div><script>${readFileSync(join(dist, "view.js"), "utf8")}</script></body></html>`,
  );
  for (const scheme of ["light", "dark"]) {
    const page = await browser.newPage();
    await page.setViewport({ width: 760, height: 400, deviceScaleFactor: 2 });
    await page.evaluateOnNewDocument(
      (theme, result) => {
        window.addEventListener("message", (e) => {
          const m = e.data;
          if (m?.method === "ui/initialize") window.postMessage({ jsonrpc: "2.0", id: m.id, result: { hostContext: { theme } } }, "*");
          if (m?.method === "ui/notifications/initialized")
            window.postMessage({ jsonrpc: "2.0", method: "ui/notifications/tool-result", params: { structuredContent: result } }, "*");
        });
      },
      scheme,
      answer,
    );
    await page.goto(`file://${viewFile}`, { waitUntil: "load" });
    await page.waitForSelector("table", { timeout: 30_000 });
    await new Promise((r) => setTimeout(r, 300));
    const file = join(out, `mcp-app${scheme === "dark" ? "-dark" : ""}.webp`);
    await page.screenshot({ path: file, type: "webp", quality: 88, fullPage: true });
    console.log("wrote", file);
    await page.close();
  }
  await browser.close();
} finally {
  try {
    process.kill(-server.pid, "SIGTERM");
  } catch {
    /* already gone */
  }
}
