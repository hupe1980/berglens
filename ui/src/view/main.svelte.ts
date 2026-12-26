// Entry of the MCP app view (ui://berglens/answer): inlined into one HTML page by the
// server, which writes its version on the root element.
import { mount } from "svelte";
import "../tokens.css";
import View from "./View.svelte";
import { applyContext, connect, type ToolResult } from "../lib/mcpapp";

const props = $state<{ result: ToolResult | null }>({ result: null });
mount(View, { target: document.getElementById("app")!, props });

const { handle, start } = connect((m) => window.parent.postMessage(m, "*"), {
  result: (r) => (props.result = r),
  context: (c) => applyContext(document.documentElement, c),
}, document.documentElement.dataset.version ?? "");
window.addEventListener("message", (e) => {
  if (e.source === window.parent) handle(e.data);
});
// The host sizes the frame from what the view reports: the rendered content's own box.
const app = document.getElementById("app")!;
new ResizeObserver(() => {
  const r = app.getBoundingClientRect();
  window.parent.postMessage(
    { jsonrpc: "2.0", method: "ui/notifications/size-changed", params: { width: Math.ceil(r.width), height: Math.ceil(r.height) } },
    "*",
  );
}).observe(app);
start();
