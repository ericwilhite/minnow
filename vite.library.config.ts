import { gateAFixtureServer } from "./scripts/browser-perf/gate-a-server.js";
import { defineConfig, type Plugin } from "vite";

/**
 * Cross-origin isolation for the pages that ask for it (`?isolated=1`), and for every request that
 * browser context makes after (a cookie: a dedicated worker's script needs the headers too): the
 * storage kill campaign's observation barrier reads the worker's message counter in shared memory,
 * which needs `SharedArrayBuffer`. Each Playwright test runs in its own profile, so no other test's
 * pages are isolated; a page without the parameter, in a profile that never asked, gets exactly
 * what it got before (none here; the owner lane's `vite.next-owner.config.ts` isolates every page
 * itself). WebKit restarts a SharedWorker when the tab that created it closes on isolated pages
 * only, so isolation must never spread to a lane that did not ask (next-storage.spec.ts checks).
 */
const isolatedPages: Plugin = {
  name: "minnow-isolated-pages",
  configureServer(server) {
    server.middlewares.use((request, response, next) => {
      const asked = new URL(request.url ?? "/", "http://host").searchParams.get("isolated") === "1";
      if (asked || /(?:^|;\s*)minnow-isolated=1(?:;|$)/u.test(request.headers.cookie ?? "")) {
        response.setHeader("Cross-Origin-Opener-Policy", "same-origin");
        response.setHeader("Cross-Origin-Embedder-Policy", "require-corp");
        response.setHeader("Cross-Origin-Resource-Policy", "same-origin");
        if (asked) response.setHeader("Set-Cookie", "minnow-isolated=1; Path=/; SameSite=Strict");
      }
      next();
    });
  },
};

export default defineConfig({
  plugins: [
    isolatedPages,
    ...(process.env.MINNOW_EXPORT_FIXTURE_DIR
      ? [gateAFixtureServer(process.env.MINNOW_EXPORT_FIXTURE_DIR)]
      : []),
  ],
  // Test pages only: the storage cache re-verifies cached bytes at every lease release and
  // eviction, so a writer into them fails in the browser lanes too
  // (packages/core/src/next/storage/verify-cached.ts). Off for the opt-in OPFS export timing lane
  // (next-export-bench.spec.ts), which times reads the guard would re-hash.
  // The retry guard (packages/core/src/next/memory/retry-guard.ts) is on in every lane: it costs
  // a counter per retry, and a loop spinning in microtasks would hang a page silently. So is the
  // holder-report check (packages/core/src/next/memory/governor.ts `REQUIRE_HOLDER_REPORTS`, as
  // vitest.config.ts sets it for Node): holder growth that reports nothing is an invariant error.
  // And so is a knot the knot check's cache skipped (governor.ts `VERIFY_KNOT_CACHE`).
  define:
    process.env.MINNOW_NEXT_EXPORT_BENCH === "1"
      ? {
          "globalThis.__MINNOW_RETRY_GUARD__": "64",
          "globalThis.__MINNOW_REQUIRE_HOLDER_REPORTS__": "true",
          "globalThis.__MINNOW_VERIFY_KNOT_CACHE__": "true",
        }
      : {
          "globalThis.__MINNOW_VERIFY_CACHED_BYTES__": "true",
          "globalThis.__MINNOW_RETRY_GUARD__": "64",
          "globalThis.__MINNOW_REQUIRE_HOLDER_REPORTS__": "true",
          "globalThis.__MINNOW_VERIFY_KNOT_CACHE__": "true",
        },
  // The browser conformance runner loads the same vendored SQLite Wasm and PGlite distributions
  // as the benchmark site. Serving this directory preserves each package's relative asset URLs.
  publicDir: "apps/site/public",
  optimizeDeps: {
    // Scan every page this runner serves without pulling in unrelated demos whose packages have
    // not been built by the library-only test command.
    entries: ["packages/core/browser/**/*.html"],
  },
  server: {
    // Repository-wide checks may edit generated files while a browser campaign is in flight.
    // A conformance page must keep running the code it loaded instead of being replaced by HMR.
    hmr: false,
    watch: null,
  },
});
