import { defineConfig } from "vitest/config";
import { svelte } from "@sveltejs/vite-plugin-svelte";

// Flat names carrying a content hash: the binary embeds dist/ as it is and serves a file by its exact name
// or nothing, and a new build's files have new names, so a browser holding an old one can never mix it into
// a new UI. index.html is the only unhashed file. Served under /ui/.
const server = process.env.BERGLENS_URL ?? "http://127.0.0.1:7070";

export default defineConfig({
  plugins: [svelte()],
  base: "/ui/",
  build: {
    outDir: "dist",
    assetsDir: "",
    emptyOutDir: true,
    sourcemap: false,
    cssCodeSplit: false,
    target: ["safari17", "chrome120", "firefox128"],
    cssTarget: ["safari17", "chrome120", "firefox128"],
    rollupOptions: {
      output: { entryFileNames: "app-[hash].js", chunkFileNames: "[name]-[hash].js", assetFileNames: "[name]-[hash][extname]" },
    },
  },
  // `npm run dev`: the API comes from a running `berglens serve`.
  server: { proxy: { "/v1": server } },
  test: { environment: "happy-dom", css: { include: [/tokens\.css/] } },
  resolve: process.env.VITEST ? { conditions: ["browser"] } : undefined,
});
