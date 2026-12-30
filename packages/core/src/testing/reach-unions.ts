/**
 * Reach campaigns split across several test files (./reach-union.ts): their files, repository-
 * relative, and the `*.reach.test.ts` file that asserts their union. No imports, so the test
 * sequencer (scripts/test-shards.ts) can read it to keep each campaign's files in one run part.
 * Excluded from the published tarball.
 */
export const REACH_UNIONS = {
  "next-directory-transition": {
    files: [
      "packages/core/src/next/write/directory-publication-compat-1.test.ts",
      "packages/core/src/next/write/directory-publication-compat-2.test.ts",
      "packages/core/src/next/write/directory-publication-compat-3.test.ts",
      "packages/core/src/next/write/directory-publication-compat-4.test.ts",
    ],
    union: "packages/core/src/next/write/directory-publication-compat.reach.test.ts",
  },
  "next-index-root": {
    files: [
      "packages/core/src/next/testing/index-root-generated-1.test.ts",
      "packages/core/src/next/testing/index-root-generated-2.test.ts",
      "packages/core/src/next/testing/index-root-generated-3.test.ts",
      "packages/core/src/next/testing/index-root-generated-4.test.ts",
    ],
    union: "packages/core/src/next/testing/index-root-generated.reach.test.ts",
  },
  "next-replay-admission-seed-1": {
    files: [
      "packages/core/src/next/testing/replay-admission-generated-1.test.ts",
      "packages/core/src/next/testing/replay-admission-generated-2.test.ts",
      "packages/core/src/next/testing/replay-admission-generated-3.test.ts",
      "packages/core/src/next/testing/replay-admission-generated-4.test.ts",
      "packages/core/src/next/testing/replay-admission-generated-5.test.ts",
      "packages/core/src/next/testing/replay-admission-generated-6.test.ts",
    ],
    union: "packages/core/src/next/testing/replay-admission-seed-1.reach.test.ts",
  },
  "next-replay-admission-seed-2": {
    files: [
      "packages/core/src/next/testing/replay-admission-generated-7.test.ts",
      "packages/core/src/next/testing/replay-admission-generated-8.test.ts",
      "packages/core/src/next/testing/replay-admission-generated-9.test.ts",
      "packages/core/src/next/testing/replay-admission-generated-10.test.ts",
      "packages/core/src/next/testing/replay-admission-generated-11.test.ts",
      "packages/core/src/next/testing/replay-admission-generated-12.test.ts",
    ],
    union: "packages/core/src/next/testing/replay-admission-seed-2.reach.test.ts",
  },
  "next-write-form-pressure": {
    files: [
      "packages/core/src/next/testing/write-form-pressure-1.test.ts",
      "packages/core/src/next/testing/write-form-pressure-2.test.ts",
      "packages/core/src/next/testing/write-form-pressure-3.test.ts",
      "packages/core/src/next/testing/write-form-pressure-4.test.ts",
      "packages/core/src/next/testing/write-form-pressure-5.test.ts",
      "packages/core/src/next/testing/write-form-pressure-6.test.ts",
    ],
    union: "packages/core/src/next/testing/write-form-pressure.reach.test.ts",
  },
} as const satisfies Record<string, { files: readonly string[]; union: string }>;
