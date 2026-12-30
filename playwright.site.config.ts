import { defineConfig } from "@playwright/test";
import { browserProjects, localUrl, runnerDefaults } from "./playwright.shared.mjs";

const port = 4185;
// CI builds the static export once in `build-shared`, verifies its SHA-256 manifest, and passes
// `MINNOW_SITE_PREBUILT=1` so browser runners (especially macOS WebKit) serve `apps/site/out`
// directly instead of rebuilding packages + Next.js inside the webServer startup timeout.
const prebuilt = process.env.MINNOW_SITE_PREBUILT === "1";

export default defineConfig({
  ...runnerDefaults,
  // Its own folder: a runner empties it as it starts, and the live browser profiles are in it.
  outputDir: "test-results/site",
  testDir: "./apps/site/tests",
  workers: 1,
  // Generating a dataset and running a benchmark suite in a real browser takes minutes, not
  // the default thirty seconds.
  timeout: 300_000,
  webServer: {
    // Build (unless prebuilt by CI), then serve the static export with a plain foreground server
    // that also applies the cross-origin isolation headers Vercel serves from vercel.json, so the
    // benchmarks page is tested on the code path it ships on.
    command: prebuilt
      ? `node apps/site/tests/serve-dist.mjs ${String(port)}`
      : `pnpm --filter @minnowdb/site run build && node apps/site/tests/serve-dist.mjs ${String(port)}`,
    url: localUrl(port),
    reuseExistingServer: false,
    timeout: 300_000,
  },
  use: { baseURL: localUrl(port) },
  projects: browserProjects,
});
