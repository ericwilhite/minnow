import eslint from "@eslint/js";
import globals from "globals";
import tseslint from "typescript-eslint";

export default tseslint.config(
  {
    ignores: [
      "**/dist/**",
      "**/coverage/**",
      "**/playwright-report/**",
      "**/test-results/**",
      "**/.next/**",
      "**/out/**",
      "**/.source/**",
      // Gitignored caches other tooling writes (SQLLogicTest corpora, storage comparisons).
      ".cache/**",
      // Local audit evidence and diagnostic probes are not package or tooling source.
      ".tasks/**",
      // Agent worktrees the Claude Code harness checks out inside the repository.
      ".claude/worktrees/**",
      // Third-party engine builds, copied in verbatim by scripts/vendor-engines.mjs.
      "apps/site/public/vendor/**",
    ],
  },
  eslint.configs.recommended,
  ...tseslint.configs.strictTypeChecked,
  ...tseslint.configs.stylisticTypeChecked,
  {
    languageOptions: {
      globals: { ...globals.browser, ...globals.worker },
      parserOptions: { projectService: true, tsconfigRootDir: import.meta.dirname },
    },
    rules: {
      "no-restricted-imports": [
        "error",
        {
          patterns: [
            {
              group: ["node:*", "*sqlite*", "*duckdb*"],
              message:
                "Shipped MinnowDatabase packages must remain browser-only and engine-independent.",
            },
          ],
        },
      ],
      "@typescript-eslint/array-type": ["error", { default: "array-simple" }],
      "@typescript-eslint/consistent-type-definitions": ["error", "interface"],
      // `interface DB extends InferDatabase<typeof appSchema> {}` is the documented standard:
      // the empty extending interface names the database type so hovers and declaration emit
      // print `Minnow<DB>` instead of the expanded schema.
      "@typescript-eslint/no-empty-object-type": [
        "error",
        { allowInterfaces: "with-single-extends" },
      ],
      "@typescript-eslint/no-confusing-void-expression": "off",
      "@typescript-eslint/require-await": "off",
    },
  },
  {
    files: ["*.js", "*.ts", "**/*.mjs", "scripts/**/*.{ts,mts}"],
    extends: [tseslint.configs.disableTypeChecked],
    languageOptions: { globals: { ...globals.node } },
  },
  {
    // Bench engines compare against SQLite/PGlite on purpose, the conformance harness uses
    // node:sqlite as its differential oracle, the site test server and the vendoring script are
    // Node processes that never ship, the measurement scripts are Node tooling by definition,
    // and the docs test reads the .mdx pages off disk to run the SQL printed in them.
    files: [
      "apps/site/bench/engines/**/*.ts",
      "apps/site/lib/dataset/docs-sql.test.ts",
      // Reads the generated declaration bundle off disk and runs the compiler over it, which is
      // how the console's type checking is proved without a browser.
      "apps/site/components/playground/snippets.test.ts",
      "vitest.config.ts",
      "apps/site/tests/serve-dist.mjs",
      "apps/site/scripts/*.mjs",
      "packages/core/src/engine/sql-conformance.test.ts",
      "packages/core/src/engine/sql-mutation-conformance.test.ts",
      // Neither executor runs a correlated subquery without the rewrite, so the rewrite's
      // differential tests need node:sqlite as the oracle for the original statement.
      "packages/core/src/engine/decorrelate.test.ts",
      "packages/core/src/engine/delta-scan.test.ts",
      "packages/core/src/engine/scan-kernels.test.ts",
      "packages/core/src/engine/window-execution.test.ts",
      // Reads the test sources and the soak runner off disk to prove every recorded regression
      // seed is iterated by exactly one suite the soak explores.
      "packages/core/src/testing/seeds.test.ts",
      // Records and reads a split reach campaign's per-file reach through the run's directory.
      "packages/core/src/testing/reach-union.ts",
      "packages/core/src/testing/reach-union.test.ts",
      // The Playwright runner's shared config and its flaky-test reporter are Node processes.
      "playwright*.mjs",
      // Reads the checked-in format fixtures off disk; they are the databases earlier builds
      // wrote, and there is nowhere else to keep them.
      "packages/core/src/storage/format-compatibility.test.ts",
      // Reads the package's own sources off disk to assert the layering rules between the
      // storage contract, the adapter toolkit, and the engine.
      "packages/core/src/storage/contract-boundaries.test.ts",
      // The same, for the rebuild core's module layers (next/README.md).
      "packages/core/src/next/dependency-rules.test.ts",
      // Node-only bundle inspection and real worker-thread qualification; never shipped.
      "packages/core/src/next/owner/client-isolation.test.ts",
      "packages/core/src/next/owner/entries.test.ts",
      "packages/core/src/next/testing/worker-bundles.test.ts",
      "packages/core/src/next/testing/public-worker-boot.test.ts",
      // Reads executor sources to reject variable-size native argument lists. Test only.
      "packages/core/src/next/exec/call-spreads.test.ts",
      // Reads only repository sources to guard the shared UTF8 encoder. Test only.
      "packages/core/src/next/testing/utf8-source.test.ts",
      // Reads only repository sources: engine-made names are spelled only in minted-names.ts.
      // Test only.
      "packages/core/src/next/testing/minted-names.test.ts",
      // Reads only repository sources (holder sites, the memory README) for the holder
      // inventory. Test only.
      "packages/core/src/next/testing/holder-inventory.test.ts",
      // Reads the docs pages whose memory sizes it checks against the sizing module.
      "packages/core/src/next/write/step-charge-docs.test.ts",
      // Exact native byte oracle in a Node-only pool test; no production module imports it.
      "packages/core/src/next/storage/one-pass-pool.test.ts",
      // Node-only source inventory; no browser or production module imports this fixture.
      "packages/core/src/next/testing/durable-inventory.ts",
      // Independently bundles an older-capability reader; owns its os.tmpdir fixture.
      "packages/core/src/next/testing/durable-long-keys.test.ts",
      // Inspects own/private retained allocator objects; this Node-only guard never ships.
      "packages/core/src/next/testing/scratch-metadata-guards.test.ts",
      // Test-only closed-file fingerprints stream images through Node SHA-256.
      "packages/core/src/next/testing/closed-disk-fixture.test-support.ts",
      // Frozen native-file compatibility fixtures use Node I/O and bulk array checks.
      // These unexported test helpers never enter a browser package entry point.
      "packages/core/src/next/write/directory-compatibility.test.ts",
      "packages/core/src/next/write/directory-publication-compat.test-support.ts",
      "packages/core/src/next/write/directory-frozen.ts",
      "packages/core/src/next/write/directory-current.test-support.ts",
      "packages/core/src/next/write/directory-tails-test-support.ts",
      // Reads the front end's sources off disk to pin the messages lowering's SQLSTATE map
      // depends on (lower/errors.ts).
      "packages/core/src/next/testing/front-end-states.test.ts",
      // The snapshot corpus reads the repository's SQL (SQLLogicTest profile, feature
      // matrix, docs, console queries) off disk.
      "packages/core/src/next/testing/grammar-corpus.ts",
      // Node-only lifecycle fault observers associate native callbacks with their producer.
      // No production module imports this test or node:async_hooks.
      "packages/core/src/next/testing/retaining-parent-lifecycle.test.ts",
      // Attributes metadata charges to the publication past its switch through
      // node:async_hooks (no stack strings). Node-only; no production module imports it.
      "packages/core/src/next/testing/publication-funding.test.ts",
      // Attributes each metadata charge to the publication that made it, as the suite above does.
      "packages/core/src/next/testing/publication-refusal.test.ts",
      // Attributes governor waits to the step that made them through node:async_hooks
      // (STEP_HOLD_REACH_TIMING). Node-only; no production module imports it.
      "packages/core/src/next/write/step-hold.test.ts",
      // Ties a PGlite handle to the test body that uses it through node:async_hooks, so a body
      // left running after its time limit cannot use the next test's. Test support only.
      "packages/core/src/next/testing/own-pglite.test-support.ts",
      // Node-only generated-test watchdog; owns/reaps its child and temporary config.
      // No browser entry point imports this fixture.
      "packages/core/src/next/testing/inactive-envelope-deadline.test.fixture.ts",
      // Exposes the collector through node:v8/node:vm to measure the driver's live heap.
      "packages/core/src/next/exec/pipeline.test.ts",
      // Exposes the collector through node:v8/node:vm: a finished owner is collected.
      "packages/core/src/next/memory/walk-lifetime.test.ts",
      "packages/core/src/next/memory/ledger-lifetime.test.ts",
      // The replay allocation oracle's heap side: node:v8/node:vm expose the collector so a
      // test compares live memory with what the governor charges. Test support only.
      "packages/core/src/next/testing/replay-heap.ts",
      // Its guard counts V8's own collections (node:v8) and checks natives syntax (node:vm).
      "packages/core/src/next/testing/replay-heap.test.ts",
      // Linux process/task CPU counters for the opt-in storage reopen measurement.
      "packages/core/browser-tests/reopen-cpu.ts",
      // The same, to prove the aggregate keeps no reference to a pushed batch's buffers.
      "packages/core/src/next/exec/agg/fused.test.ts",
      // Bundles the built package with esbuild to prove the storage adapters tree-shake.
      "packages/core/src/tree-shaking.test.ts",
      // Bundles and imports a temporary minified client to check error identity across RPC.
      "packages/core/src/engine/worker-boundary-minified.test.ts",
      // Bundles the built Kysely adapter and applies deterministic gzip size ratchets.
      "packages/kysely/src/tree-shaking.test.ts",
      "scripts/**/*.{ts,mts,mjs}",
    ],
    rules: { "no-restricted-imports": "off" },
  },
  {
    // PostgreSQL preserves leading U+FEFF (BOM) as an ordinary character; bare TextDecoder()
    // defaults to ignoreBOM: false and silently strips it.
    files: ["packages/core/src/next/**/*.ts"],
    ignores: [
      "packages/core/src/next/**/*.test.ts",
      "packages/core/src/next/**/*.test-support.ts",
      "packages/core/src/next/**/test-support.ts",
      "packages/core/src/next/**/space-test-support.ts",
      "packages/core/src/next/**/retirement-test-support.ts",
      "packages/core/src/next/**/sim-*.ts",
      "packages/core/src/next/**/chaos-workload.ts",
      "packages/core/src/next/testing/**/*.ts",
    ],
    rules: {
      "no-restricted-syntax": [
        "error",
        {
          selector: "NewExpression[callee.name='TextDecoder'][arguments.length<2]",
          message:
            "Pass { ignoreBOM: true } to TextDecoder so leading U+FEFF is preserved (matching PostgreSQL).",
        },
        {
          selector:
            "NewExpression[callee.name='TextDecoder'][arguments.length>=2]:not(:has(ObjectExpression > Property[key.name='ignoreBOM'][value.value=true]))",
          message:
            "Pass { ignoreBOM: true } to TextDecoder so leading U+FEFF is preserved (matching PostgreSQL).",
        },
      ],
    },
  },
  {
    // A key delta's fields stay named (key-delta-layout.test.ts): `#` fields are keyed stores,
    // and past 12 of them a delta can become a dictionary that holds more than it charges.
    // Keep the TextDecoder BOM selectors here too because flat config replaces rule options.
    files: ["packages/core/src/next/write/key-hash.ts"],
    rules: {
      "no-restricted-syntax": [
        "error",
        {
          selector:
            "ClassDeclaration[id.name='KeyDelta'] > ClassBody > PropertyDefinition[key.type='PrivateIdentifier']",
          message:
            "KeyDelta's fields are TypeScript-private (`private _x`), not `#`: see its class comment.",
        },
        {
          selector: "NewExpression[callee.name='TextDecoder'][arguments.length<2]",
          message:
            "Pass { ignoreBOM: true } to TextDecoder so leading U+FEFF is preserved (matching PostgreSQL).",
        },
        {
          selector:
            "NewExpression[callee.name='TextDecoder'][arguments.length>=2]:not(:has(ObjectExpression > Property[key.name='ignoreBOM'][value.value=true]))",
          message:
            "Pass { ignoreBOM: true } to TextDecoder so leading U+FEFF is preserved (matching PostgreSQL).",
        },
      ],
    },
  },
);
