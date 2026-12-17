/**
 * Enforce the exact `vitest.config.ts` coverage floors for one or more companion packages
 * (`devtools`, `export`, `kysely`, `react`) on a PR without running the full 7-shard core suite.
 *
 *   pnpm exec vite-node scripts/check-package-coverage.mts export kysely
 *   pnpm exec vite-node scripts/check-package-coverage.mts --json '["export","kysely"]'
 */
import { spawnSync } from "node:child_process";
import { resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { FAST_COVERAGE_PACKAGES, type FastCoveragePackage } from "./lib/pr-gate.mts";

const root = resolve(fileURLToPath(new URL("..", import.meta.url)));
const argv = process.argv.slice(2).filter((arg) => arg !== "--");

const allowed = new Set<string>(FAST_COVERAGE_PACKAGES);
const requested: FastCoveragePackage[] = [];

const jsonIndex = argv.indexOf("--json");
const rawItems =
  jsonIndex >= 0
    ? (JSON.parse(argv[jsonIndex + 1] ?? "[]") as string[])
    : argv.flatMap((arg) => arg.split(","));

for (const item of rawItems) {
  const pkg = item.trim();
  if (pkg === "") continue;
  if (!allowed.has(pkg)) {
    console.error(
      `check-package-coverage: unsupported package "${pkg}". Expected one of: ${FAST_COVERAGE_PACKAGES.join(", ")}.`,
    );
    process.exit(2);
  }
  const typed = pkg as FastCoveragePackage;
  if (!requested.includes(typed)) requested.push(typed);
}

if (requested.length === 0) {
  console.log("check-package-coverage: no companion packages requested; nothing to check.");
  process.exit(0);
}

console.log(
  `check-package-coverage: enforcing vitest.config.ts coverage floors for ${requested.join(", ")}`,
);

const result = spawnSync(
  "pnpm",
  [
    "exec",
    "vitest",
    "run",
    "--project",
    "unit",
    "--coverage",
    ...requested.map((p) => `packages/${p}`),
  ],
  {
    cwd: root,
    stdio: "inherit",
    env: {
      ...process.env,
      MINNOW_COVERAGE_PACKAGES: requested.join(","),
    },
  },
);

process.exit(result.status ?? 1);
