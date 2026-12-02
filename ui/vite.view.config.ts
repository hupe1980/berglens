import { defineConfig } from "vite";
import { svelte } from "@sveltejs/vite-plugin-svelte";

// The MCP app view: one script and one stylesheet with fixed names, added to dist/ next to the
// UI. The server inlines both into a single self-contained HTML page (hosts allow no network).
export default defineConfig({
  plugins: [svelte()],
  build: {
    outDir: "dist",
    emptyOutDir: false,
    sourcemap: false,
    cssCodeSplit: false,
    target: ["safari17", "chrome120", "firefox128"],
    lib: { entry: "src/view/main.svelte.ts", formats: ["iife"], name: "berglensView", fileName: () => "view.js", cssFileName: "view" },
  },
});
