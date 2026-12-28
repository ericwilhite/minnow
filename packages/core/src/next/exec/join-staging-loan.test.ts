/**
 * Governor rule 5 (memory/governor.ts): a progress loan funds one bounded step and goes back when
 * the step's bytes have left. A partitioned join stages the rows of many partitions at a time;
 * their stores must not settle in the loan of one page write, or the next page is refused and the
 * statement fails although its memory was admitted. The rows are held to the nested-loop oracle.
 */
import { afterAll, describe, expect, it } from "vitest";
import { createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import {
  INT,
  TEXT,
  canonical,
  oracleJoin,
  runJoin,
  type Row,
  type Value,
} from "./join-fixtures.js";
import type { HashJoinSpec } from "./join.js";

const SEEDS = seedsFor("next-join-staging-loan", [0x57a6, 0x57a7, 0x57a8]);
const CASES = 45;
const reach = createReach("next-join-staging-loan", [
  "inner",
  "left",
  "right",
  "loans repaid",
  "row past a page",
  "NULL payload",
  "several payloads",
  "compact buffers",
]);
afterAll(() => {
  reach.assertReached();
});

describe("hash join: staging beside a progress loan", () => {
  for (const seed of SEEDS)
    it(`gives every loan back, seed ${String(seed)}`, { timeout: 60_000 }, async () => {
      const random = mulberry32(seed);
      const below = (n: number) => Math.floor(random() * n);
      for (let round = 0; round < CASES; round++) {
        reach.beginHistory();
        const kind = (["inner", "left", "right"] as const)[below(3)] ?? "inner";
        const payloads = 1 + below(3);
        // Rows of a few KiB fill several stores at a time; some pass a 64 KiB page.
        const widest = [8, 20, 40, 62][below(4)] ?? 8;
        const row = (key: number, letter: string): Row => [
          key,
          ...Array.from({ length: payloads }, (): Value =>
            below(20) === 0 ? null : letter.repeat(below(widest * 1024)),
          ),
        ];
        const build = Array.from({ length: 60 + below(100) }, (_, i) => row(i, "b"));
        const probe = Array.from({ length: 60 + below(100) }, (_, i) => row(i * 2, "p"));
        const types = [INT, ...Array.from({ length: payloads }, () => TEXT)];
        const spec: HashJoinSpec = {
          kind,
          probeTypes: types,
          buildTypes: types,
          probeKeys: [0],
          buildKeys: [0],
          nullSafe: [false],
          residual: null,
          publishes: [],
        };
        const slack = below(7) * 64 * 1024;
        const expected = JSON.stringify(
          canonical(
            oracleJoin(
              {
                kind,
                probeKeys: spec.probeKeys,
                buildKeys: spec.buildKeys,
                nullSafe: spec.nullSafe,
                probeWidth: types.length,
                buildWidth: types.length,
              },
              build,
              probe,
            ),
          ),
        );
        for (const compact of [false, true]) {
          const label = `round ${String(round)}: ${kind}, ${String(payloads)} x ${String(widest)} KiB, slack ${String(slack)}${compact ? ", compact" : ""}`;
          const result = await runJoin({ ...spec, compact }, build, probe, {
            cap: "tight",
            slack,
            batchRows: 16,
          }).catch((error: unknown) => {
            throw new Error(label, { cause: error });
          });
          const same = JSON.stringify(canonical(result.rows)) === expected;
          expect(same, label).toBe(true);
          expect(result.governor.usedBytes, label).toBe(0);
          expect(result.spill.bytesInUse, label).toBe(0);
          reach.reach(kind);
          if (result.join.profile.loans > 0) reach.reach("loans repaid");
          if (compact && result.join.profile.spilledBytes > 0) reach.reach("compact buffers");
        }
        if (payloads > 1) reach.reach("several payloads");
        const rows = [...build, ...probe];
        if (rows.some((r) => r.reduce<number>((n, v) => n + String(v).length, 0) > 65_536))
          reach.reach("row past a page");
        if (rows.some((r) => r.includes(null))) reach.reach("NULL payload");
      }
    });
});
