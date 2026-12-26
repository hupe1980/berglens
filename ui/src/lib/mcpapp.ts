// The MCP Apps (2026-01-26) view side: JSON-RPC 2.0 over postMessage with the host. The host sends
// the tool's result after `ui/initialize` and `ui/notifications/initialized`; the view reports its
// size and follows the host's theme. No network: everything arrives in messages.

export interface ToolResult {
  content?: { type: string; text?: string }[];
  structuredContent?: Record<string, unknown>;
  isError?: boolean;
}

export interface HostContext {
  theme?: "light" | "dark";
  styles?: { variables?: Record<string, string> };
}

type Post = (message: unknown) => void;

export interface Handlers {
  result: (r: ToolResult) => void;
  context: (c: HostContext) => void;
}

/** Connect to the host as `version` of berglens; returns the message handler to attach to `window`. */
export function connect(post: Post, on: Handlers, version: string): { handle: (data: unknown) => void; start: () => Promise<void> } {
  let next = 0;
  const pending = new Map<number, (result: unknown) => void>();
  const send = (m: Record<string, unknown>) => post({ jsonrpc: "2.0", ...m });
  const request = (method: string, params: unknown) =>
    new Promise<unknown>((resolve) => {
      const id = ++next;
      pending.set(id, resolve);
      send({ id, method, params });
    });

  function handle(data: unknown) {
    const m = data as { jsonrpc?: string; id?: number; method?: string; params?: unknown; result?: unknown };
    if (!m || m.jsonrpc !== "2.0") return;
    if (m.id != null && !m.method) {
      pending.get(m.id)?.(m.result);
      pending.delete(m.id);
      return;
    }
    switch (m.method) {
      case "ui/notifications/tool-result":
        on.result((m.params ?? {}) as ToolResult);
        break;
      case "ui/notifications/host-context-changed":
        on.context((m.params ?? {}) as HostContext);
        break;
      case "ui/resource-teardown":
        send({ id: m.id, result: {} });
        break;
      case "ping":
        if (m.id != null) send({ id: m.id, result: {} });
        break;
    }
  }

  async function start() {
    const r = (await request("ui/initialize", {
      protocolVersion: "2026-01-26",
      appInfo: { name: "berglens", version },
      appCapabilities: {},
    })) as { hostContext?: HostContext } | undefined;
    on.context(r?.hostContext ?? {});
    send({ method: "ui/notifications/initialized" });
  }

  return { handle, start };
}

/** Apply a host context to the document: its theme and its style variables. */
export function applyContext(root: HTMLElement, c: HostContext) {
  if (c.theme) root.dataset.theme = c.theme;
  for (const [k, v] of Object.entries(c.styles?.variables ?? {})) if (k.startsWith("--")) root.style.setProperty(k, v);
}
