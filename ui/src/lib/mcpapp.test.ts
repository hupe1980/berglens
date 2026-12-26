import { describe, expect, it } from "vitest";
import { applyContext, connect, type ToolResult } from "./mcpapp";

describe("MCP app view protocol", () => {
  it("initializes, then renders the tool result the host sends", async () => {
    const sent: Record<string, unknown>[] = [];
    const results: ToolResult[] = [];
    const themes: (string | undefined)[] = [];
    const { handle, start } = connect((m) => sent.push(m as Record<string, unknown>), {
      result: (r) => results.push(r),
      context: (c) => themes.push(c.theme),
    }, "1.2.3");
    const started = start();
    expect(sent[0]).toMatchObject({ jsonrpc: "2.0", id: 1, method: "ui/initialize", params: { protocolVersion: "2026-01-26", appInfo: { name: "berglens", version: "1.2.3" }, appCapabilities: {} } });
    expect(sent[0]!.params).not.toHaveProperty("clientInfo");
    handle({ jsonrpc: "2.0", id: 1, result: { hostContext: { theme: "dark" } } });
    await started;
    expect(sent[1]).toEqual({ jsonrpc: "2.0", method: "ui/notifications/initialized" });
    expect(themes).toEqual(["dark"]);

    handle({ jsonrpc: "2.0", method: "ui/notifications/tool-result", params: { structuredContent: { rows: [[1]] } } });
    expect(results[0]!.structuredContent).toEqual({ rows: [[1]] });

    handle({ jsonrpc: "2.0", id: 7, method: "ui/resource-teardown", params: {} });
    expect(sent[2]).toEqual({ jsonrpc: "2.0", id: 7, result: {} });
    handle({ not: "json-rpc" });
    expect(sent).toHaveLength(3);
  });

  it("applies the host's theme and only custom properties", () => {
    const root = document.createElement("html");
    applyContext(root, { theme: "light", styles: { variables: { "--color-text-primary": "#111", color: "red" } } });
    expect(root.dataset.theme).toBe("light");
    expect(root.style.getPropertyValue("--color-text-primary")).toBe("#111");
    expect(root.style.getPropertyValue("color")).toBe("");
  });
});
