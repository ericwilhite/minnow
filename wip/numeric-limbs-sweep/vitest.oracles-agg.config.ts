// Scratch config for the NUMERIC sweep with aggregate and window suites (oracle-gaps refuses test.projects).
import { defineConfig } from "vitest/config";

export default defineConfig({
  test: {
    include: [
      "src/next/exec/kernels/numeric.oracle.test.ts",
      "src/next/exec/kernels/pglite.test.ts",
      "src/next/exec/kernels/decimal-div.test.ts",
      "src/next/exec/kernels/decimal-cast-history.test.ts",
      "src/next/exec/kernels/round-pglite.test.ts",
      "src/next/exec/kernels/arith.test.ts",
      "src/next/exec/agg/aggregate-pglite.test.ts",
      "src/next/exec/agg/numeric-fixed.test.ts",
      "src/next/exec/agg/review-1.test.ts",
      "src/next/exec/agg/fused.test.ts",
      "src/next/exec/agg/typed-layout.test.ts",
      "src/next/exec/window.test.ts",
      "src/next/exec/window-bigint-accounting.test.ts",
      "src/next/testing/executor-numeric-fixed.test.ts",
      "src/next/testing/numeric-range-postgres.test.ts",
    ],
    testTimeout: 120000,
  },
});
