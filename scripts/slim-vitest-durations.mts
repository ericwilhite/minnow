/**
 * Strips verbose coverage maps and per-assertion payloads from Vitest JSON duration reports so
 * CI uploads ~20 KB per shard instead of ~10.5 MB per shard while keeping the exact schema read
 * by `scripts/check-parts.mts` and `scripts/test-durations.mts`.
 *
 *   vite-node scripts/slim-vitest-durations.mts <report.json>...
 */
import { existsSync, readFileSync, writeFileSync } from "node:fs";

interface VitestReport {
  readonly testResults?: ReadonlyArray<{
    readonly name: string;
    readonly startTime: number;
    readonly endTime: number;
  }>;
}

for (const file of process.argv.slice(2)) {
  if (!existsSync(file)) continue;
  const parsed = JSON.parse(readFileSync(file, "utf8")) as VitestReport;
  const slim = {
    testResults: (parsed.testResults ?? []).map(({ name, startTime, endTime }) => ({
      name,
      startTime,
      endTime,
    })),
  };
  writeFileSync(file, `${JSON.stringify(slim)}\n`);
}
