import { createHash } from "node:crypto";
import { readFileSync, writeFileSync } from "node:fs";
import { resolve } from "node:path";
import { defineConfig, type Plugin } from "vite";
import preact from "@preact/preset-vite";

/**
 * Injects every emitted bundle asset (`/assets/*.js`, `/assets/*.css`, etc.) and a deterministic
 * content hash into `dist/sw.js` so PWA first-install precaches the full offline UI shell
 * (`ui_spec.md` SCR-005, `REQ-083 R2`).
 */
function injectSwPrecachePlugin(): Plugin {
  let emittedAssets: string[] = [];
  let resolvedOutDir = "dist";
  let resolvedRoot = process.cwd();

  return {
    name: "dot-nexus-sw-precache",
    apply: "build",
    configResolved(config) {
      resolvedOutDir = config.build.outDir;
      resolvedRoot = config.root;
    },
    generateBundle(_options, bundle) {
      emittedAssets = Object.keys(bundle)
        .filter((fileName) => fileName.startsWith("assets/"))
        .map((fileName) => `/${fileName}`)
        .sort();
    },
    closeBundle() {
      const outDirAbs = resolve(resolvedRoot, resolvedOutDir);
      const swPath = resolve(outDirAbs, "sw.js");
      const raw = readFileSync(swPath, "utf8");
      const hash = createHash("sha256")
        .update(JSON.stringify(emittedAssets))
        .digest("hex")
        .slice(0, 12);
      const cacheName = `dot-nexus-shell-${hash}`;
      const assetSnippet =
        emittedAssets.length > 0
          ? `,\n  ${emittedAssets.map((a) => JSON.stringify(a)).join(",\n  ")}`
          : "";
      const rewritten = raw
        .replace("__DOT_NEXUS_SW_CACHE__", cacheName)
        .replace("/*__DOT_NEXUS_SW_ASSETS__*/", assetSnippet);
      if (
        rewritten.includes("__DOT_NEXUS_SW_CACHE__") ||
        rewritten.includes("/*__DOT_NEXUS_SW_ASSETS__*/")
      ) {
        throw new Error("Failed to inject precache asset manifest into dist/sw.js");
      }
      writeFileSync(swPath, rewritten, "utf8");
    },
  };
}

export default defineConfig({
  base: "/",
  plugins: [preact(), injectSwPrecachePlugin()],
  build: {
    outDir: "dist",
    emptyOutDir: true,
    sourcemap: false,
    target: "es2022",
  },
  server: {
    port: 5173,
    proxy: {
      "/api": {
        target: "http://127.0.0.1:7700",
        changeOrigin: false,
      },
      "/ws": {
        target: "ws://127.0.0.1:7700",
        ws: true,
      },
    },
  },
});
