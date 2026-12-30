/**
 * The soak runner: the half of the testing story that finds bugs rather than pinning them.
 *
 * The generative suites run a fixed seed on every commit, which makes them a reliable regression
 * net and a frontier that never moves. This runs the same suites on seeds nobody has tried,
 * one after another, until something breaks or the budget runs out.
 *
 * A failure prints the seed. That seed is the whole artifact: it replays the exact corpus that
 * broke, and belongs in packages/core/regression-seeds.json under the suite that failed, where
 * the deterministic run picks it up forever after. This is the loop Turso's simulator runs on
 * (`--seed` to replay) and the reason SQLite's fuzzers keep a corpus of interesting cases.
 *
 *   npm run soak                      # 20 rounds of every generative suite
 *   npm run soak -- --rounds 200      # a longer sitting
 *   npm run soak -- --suite differential
 *   npm run soak -- --seed 123456     # replay one seed across every suite
 *
 * Nothing here writes to the repository. Recording a seed is a decision, made by committing it.
 */
import { spawnSync } from "node:child_process";
import { readFileSync } from "node:fs";

interface Suite {
  readonly name: string;
  readonly file: string;
}

/** Every suite whose corpus is generated from a seed. A suite with a fixed corpus gains nothing here. */
const SUITES: Suite[] = [
  {
    name: "next-aggregate-order",
    file: "packages/core/src/next/testing/aggregate-order-pglite.test.ts",
  },
  { name: "next-collation", file: "packages/core/src/next/testing/collation-pglite.test.ts" },
  {
    name: "next-escape-strings",
    file: "packages/core/src/next/testing/escape-strings-pglite.test.ts",
  },
  { name: "next-except-spill", file: "packages/core/src/next/testing/except-spill-pglite.test.ts" },
  {
    name: "json-object-pairs-pglite",
    file: "packages/core/src/next/testing/json-object-pairs-pglite.test.ts",
  },
  {
    name: "temporal-date-add-pglite",
    file: "packages/core/src/next/testing/temporal-functions-pglite.test.ts",
  },
  { name: "next-index-build", file: "packages/core/src/next/testing/index-build-pglite.test.ts" },
  { name: "next-name-scopes", file: "packages/core/src/next/testing/name-scopes-pglite.test.ts" },
  {
    name: "next-name-scopes-wide",
    file: "packages/core/src/next/testing/name-scopes-pglite.test.ts",
  },
  {
    name: "next-repeated-names",
    file: "packages/core/src/next/testing/repeated-names-pglite.test.ts",
  },
  {
    name: "next-operator-sqlstate",
    file: "packages/core/src/next/testing/operator-sqlstate-pglite.test.ts",
  },
  { name: "next-plain-input", file: "packages/core/src/next/testing/plain-input.test.ts" },
  {
    name: "next-fast-point-pglite",
    file: "packages/core/src/next/testing/fast-point-pglite.test.ts",
  },
  {
    name: "next-quoted-names",
    file: "packages/core/src/next/testing/quoted-names-pglite.test.ts",
  },
  {
    name: "next-quoted-schema-names",
    file: "packages/core/src/next/testing/quoted-names-pglite.test.ts",
  },
  { name: "next-kysely-names", file: "packages/kysely/src/quoted-names-pglite.test.ts" },
  { name: "next-regex", file: "packages/core/src/next/testing/regex-pglite.test.ts" },
  { name: "next-regex-bytes", file: "packages/core/src/next/exec/kernels/regex-bytes.test.ts" },
  { name: "next-row-count", file: "packages/core/src/next/testing/row-count-pglite.test.ts" },
  {
    name: "next-subquery-forms-live",
    file: "packages/core/src/next/testing/subquery-forms-pglite.test.ts",
  },
  {
    name: "next-catalog-expression-types",
    file: "packages/core/src/next/testing/catalog-expression-types.test.ts",
  },
  {
    name: "next-executor-late-sort",
    file: "packages/core/src/next/testing/executor-late-sort.test.ts",
  },
  {
    name: "next-follow-nested-after",
    file: "packages/core/src/next/testing/body-follow-nested-after.test.ts",
  },
  {
    name: "next-live-queries-generated",
    file: "packages/core/src/next/testing/live-queries-generated.test.ts",
  },
  {
    name: "next-live-too-large-rekey",
    file: "packages/core/src/next/testing/live-too-large-rekey-generated.test.ts",
  },
  {
    name: "next-live-key-stream",
    file: "packages/core/src/next/testing/live-key-stream.test.ts",
  },
  {
    name: "next-mutable-keys",
    file: "packages/core/src/next/testing/mutable-keys-generated.test.ts",
  },
  {
    name: "next-mutable-keys-designs",
    file: "packages/core/src/next/testing/mutable-keys-designs.test.ts",
  },
  {
    name: "next-mutable-keys-live",
    file: "packages/core/src/next/testing/mutable-keys-live.test.ts",
  },
  {
    name: "next-mutable-keys-off",
    file: "packages/core/src/next/testing/mutable-keys-off-pglite.test.ts",
  },
  { name: "next-native-credit", file: "packages/core/src/next/memory/native-credit.test.ts" },
  {
    name: "next-referential-batches",
    file: "packages/core/src/next/testing/referential-batches-pglite.test.ts",
  },
  {
    name: "next-referential-first-rule",
    file: "packages/core/src/next/testing/referential-first-rule-pglite.test.ts",
  },
  {
    name: "next-referential-order",
    file: "packages/core/src/next/testing/referential-order-pglite.test.ts",
  },
  {
    name: "next-merge-children",
    file: "packages/core/src/next/testing/merge-children-pglite.test.ts",
  },
  {
    name: "next-upsert-unique-pglite",
    file: "packages/core/src/next/testing/upsert-unique-pglite.test.ts",
  },
  {
    name: "next-merge-rekey-pglite",
    file: "packages/core/src/next/testing/merge-rekey-pglite.test.ts",
  },
  {
    name: "next-merge-rekey",
    file: "packages/core/src/next/testing/merge-rekey-generated.test.ts",
  },
  {
    name: "next-reused-key",
    file: "packages/core/src/next/testing/reused-key-pglite.test.ts",
  },
  {
    name: "next-shared-column",
    file: "packages/core/src/next/testing/shared-column-pglite.test.ts",
  },
  {
    name: "next-linked-keys",
    file: "packages/core/src/next/testing/linked-keys-pglite.test.ts",
  },
  {
    name: "next-trigger-key-shift",
    file: "packages/core/src/next/testing/trigger-key-shift-pglite.test.ts",
  },
  {
    name: "next-trigger-rounds",
    file: "packages/core/src/next/testing/trigger-rounds-pglite.test.ts",
  },
  {
    name: "next-crossed-keys",
    file: "packages/core/src/next/testing/crossed-keys-pglite.test.ts",
  },
  {
    name: "next-constraint-names",
    file: "packages/core/src/next/testing/constraint-names-pglite.test.ts",
  },
  {
    name: "next-rekey-paths",
    file: "packages/core/src/next/testing/rekey-paths-pglite.test.ts",
  },
  {
    name: "next-trigger-body-rows",
    file: "packages/core/src/next/testing/trigger-body-rows-pglite.test.ts",
  },
  { name: "next-shared-rows", file: "packages/core/src/next/testing/shared-rows-pglite.test.ts" },
  { name: "next-to-char", file: "packages/core/src/next/testing/to-char-pglite.test.ts" },
  { name: "next-volatile-cte", file: "packages/core/src/next/testing/volatile-cte-pglite.test.ts" },
  {
    name: "next-window-faults",
    file: "packages/core/src/next/exec/window-pglite.test.ts",
  },
  { name: "next-window-grouped", file: "packages/core/src/next/exec/window.test.ts" },
  {
    name: "next-window-interval",
    file: "packages/core/src/next/testing/window-interval-pglite.test.ts",
  },
  {
    name: "next-window-numeric",
    file: "packages/core/src/next/testing/window-numeric-pglite.test.ts",
  },
  { name: "next-window-peers", file: "packages/core/src/next/exec/window.test.ts" },
  {
    name: "next-write-differential",
    file: "packages/core/src/next/testing/write-differential.test.ts",
  },
  {
    name: "sequence-sql",
    file: "packages/core/src/next/testing/sequence-aggregate-pglite.test.ts",
  },
  { name: "text-output", file: "packages/core/src/next/testing/text-output-pglite.test.ts" },
  {
    name: "next-live-store-canonical",
    file: "packages/core/src/next/testing/live-store-canonical.test.ts",
  },
  { name: "next-live-store-data", file: "packages/core/src/next/testing/live-store-data.test.ts" },
  {
    name: "next-live-store-metadata",
    file: "packages/core/src/next/testing/live-store-metadata.test.ts",
  },
  {
    name: "next-live-store-reset",
    file: "packages/core/src/next/testing/live-store-reset.test.ts",
  },
  {
    name: "next-live-store-account",
    file: "packages/core/src/next/testing/live-store-binding.test.ts",
  },
  {
    name: "next-live-store-capture",
    file: "packages/core/src/next/testing/live-store-binding.test.ts",
  },
  { name: "next-native-kysely-live", file: "packages/kysely/src/live.test.ts" },
  {
    name: "next-live-store-binding",
    file: "packages/core/src/next/testing/live-store-binding.test.ts",
  },
  {
    name: "next-live-store-disposal",
    file: "packages/core/src/next/testing/live-store-binding.test.ts",
  },
  {
    name: "next-live-snapshot-import",
    file: "packages/core/src/next/testing/live-snapshot-import.test.ts",
  },
  { name: "next-live-row-binary", file: "packages/core/src/next/live/rows-binary.test.ts" },
  { name: "next-live-row-identity", file: "packages/core/src/next/live/rows-identity.test.ts" },
  { name: "next-live-row-backing", file: "packages/core/src/next/live/rows-backing.test.ts" },
  {
    name: "next-live-admission-close",
    file: "packages/core/src/next/testing/live-runtime-admission.test.ts",
  },
  {
    name: "next-live-observer-reentry",
    file: "packages/core/src/next/write/changes-reentrancy.test.ts",
  },
  { name: "next-live-dispatch", file: "packages/core/src/next/write/changes-deferred.test.ts" },
  {
    name: "next-live-effect-integration",
    file: "packages/core/src/next/testing/changes-integration.test.ts",
  },
  { name: "next-live-publication", file: "packages/core/src/next/write/changes.test.ts" },
  {
    name: "next-live-commit-oracle",
    file: "packages/core/src/next/testing/live-commit-oracle.test.ts",
  },
  // Each file varies its live history campaigns through MINNOW_SEED.
  { name: "next-live-runtime", file: "packages/core/src/next/testing/live-runtime.test.ts" },
  { name: "next-live-errors", file: "packages/core/src/next/testing/live-runtime-errors.test.ts" },
  {
    name: "next-live-lifecycle",
    file: "packages/core/src/next/testing/live-runtime-lifecycle.test.ts",
  },
  { name: "next-live-close", file: "packages/core/src/next/testing/live-runtime-close.test.ts" },
  { name: "next-live-row-values", file: "packages/core/src/next/live/rows.test.ts" },
  { name: "next-refused-batch", file: "packages/core/src/next/testing/refused-batch.test.ts" },
  {
    name: "next-refused-batch-memtable",
    file: "packages/core/src/next/testing/refused-batch.test.ts",
  },
  { name: "differential-harness", file: "packages/core/src/testing/differential-harness.test.ts" },
  { name: "next-execution-retirement", file: "packages/core/src/next/exec/retirement.test.ts" },
  {
    name: "interaction-simulator",
    file: "packages/core/src/testing/interaction-simulator.test.ts",
  },
  {
    name: "interaction-simulator-rekeying",
    file: "packages/core/src/testing/interaction-simulator-rekeying.test.ts",
  },
  {
    name: "interaction-simulator-rekeying-constraints",
    file: "packages/core/src/testing/interaction-simulator-rekeying.test.ts",
  },
  {
    name: "interaction-simulator-schema",
    file: "packages/core/src/testing/interaction-simulator-schema.test.ts",
  },
  {
    name: "interaction-simulator-next-base",
    file: "packages/core/src/next/testing/interaction-simulator-next.test.ts",
  },
  {
    name: "interaction-simulator-next-constraints",
    file: "packages/core/src/next/testing/interaction-simulator-next.test.ts",
  },
  {
    name: "interaction-simulator-next-rekeying",
    file: "packages/core/src/next/testing/interaction-simulator-next.test.ts",
  },
  {
    name: "interaction-simulator-next-schema",
    file: "packages/core/src/next/testing/interaction-simulator-next.test.ts",
  },
  {
    name: "interaction-simulator-next-full-text",
    file: "packages/core/src/next/testing/interaction-simulator-next.test.ts",
  },
  { name: "json-values", file: "packages/core/src/engine/json-values.test.ts" },
  { name: "unicode-properties", file: "packages/core/src/block-format/unicode.test.ts" },
  {
    name: "next-compaction-generated",
    file: "packages/core/src/next/testing/compaction-generated.test.ts",
  },
  { name: "next-write-key-moves", file: "packages/core/src/next/write/key-moves.test.ts" },
  { name: "next-write-merges", file: "packages/core/src/next/write/merge.test.ts" },
  {
    name: "next-write-extent-deltas",
    file: "packages/core/src/next/write/extent-deltas.test.ts",
  },
];

function argument(flag: string): string | undefined {
  const index = process.argv.indexOf(flag);
  return index === -1 ? undefined : process.argv[index + 1];
}

const rounds = Number(argument("--rounds") ?? 20);
const only = argument("--suite");
const fixedSeed = argument("--seed");
const suites = only === undefined ? SUITES : SUITES.filter((suite) => suite.name === only);

if (suites.length === 0) {
  console.error(`Unknown suite: ${String(only)}. Known: ${SUITES.map((s) => s.name).join(", ")}`);
  process.exit(2);
}
if (!Number.isFinite(rounds) || rounds < 1) {
  console.error(`--rounds must be a positive number, got: ${String(argument("--rounds"))}`);
  process.exit(2);
}

/** Seeds already on file, so a soak spends its time on ground nobody has covered. */
const recorded = new Set<number>(
  Object.values(
    (
      JSON.parse(
        readFileSync(new URL("../packages/core/regression-seeds.json", import.meta.url), "utf8"),
      ) as { suites: Record<string, number[]> }
    ).suites,
  ).flat(),
);

function nextSeed(): number {
  for (;;) {
    // 2^31 keeps the value inside what the RNGs treat as a 32-bit signed seed.
    const seed = Math.floor(Math.random() * 0x7fffffff);
    if (!recorded.has(seed)) {
      recorded.add(seed);
      return seed;
    }
  }
}

function run(suite: Suite, seed: number): { passed: boolean; output: string } {
  const result = spawnSync("pnpm", ["exec", "vitest", "run", suite.file], {
    encoding: "utf8",
    env: { ...process.env, MINNOW_SEED: String(seed) },
  });
  return {
    passed: result.status === 0,
    output: `${result.stdout ?? ""}${result.stderr ?? ""}`,
  };
}

const started = Date.now();
let executed = 0;
const failures: Array<{ suite: string; seed: number; output: string }> = [];

console.log(
  fixedSeed === undefined
    ? `Soaking ${String(suites.length)} suite(s) for ${String(rounds)} round(s).`
    : `Replaying seed ${fixedSeed} across ${String(suites.length)} suite(s).`,
);

outer: for (let round = 0; round < rounds; round += 1) {
  for (const suite of suites) {
    const seed = fixedSeed === undefined ? nextSeed() : Number(fixedSeed);
    const { passed, output } = run(suite, seed);
    executed += 1;
    process.stdout.write(
      `${passed ? "ok  " : "FAIL"} ${suite.name.padEnd(26)} seed ${String(seed)}\n`,
    );
    if (!passed) {
      failures.push({ suite: suite.name, seed, output });
      // Stop at the first break. A soak that keeps going past a failure buries the one piece of
      // information it exists to produce.
      break outer;
    }
  }
}

const elapsed = ((Date.now() - started) / 1000).toFixed(1);
console.log(`\n${String(executed)} run(s) in ${elapsed}s.`);

if (failures.length === 0) {
  console.log("No failures. Nothing to record.");
  process.exit(0);
}

for (const failure of failures) {
  console.log(`\n${"=".repeat(78)}`);
  console.log(`FAILED: ${failure.suite} at seed ${String(failure.seed)}`);
  console.log(`${"=".repeat(78)}\n`);
  console.log(failure.output.split("\n").slice(-60).join("\n"));
  console.log(`\nReplay it:\n  MINNOW_SEED=${String(failure.seed)} pnpm exec vitest run\n`);
  console.log(
    `Record it in packages/core/regression-seeds.json:\n` +
      `  "${failure.suite}": [${String(failure.seed)}]\n`,
  );
}
process.exit(1);
