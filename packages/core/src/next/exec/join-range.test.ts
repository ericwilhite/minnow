/**
 * The sorted index of a range join inside the hash join: every kind, keyed and keyless, resident,
 * partitioned and chunked, against the nested-loop oracle. When the join sorts (before the probe,
 * during it, never) must not change its rows.
 */
import fc from "fast-check";
import { expect, it, vi } from "vitest";
import { createReach, RANGE_JOIN_OPERATOR_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import type { ScalarExpr } from "../ir/ir.js";
import { compileExpr } from "./kernels/compile.js";
import { OutputArena } from "./kernels/vectors.js";
import {
  BOOL,
  INT,
  TEXT,
  canonical,
  oracleJoin,
  residualOf,
  runJoin,
  type Row,
} from "./join-fixtures.js";
import { RangeIndex, joinRangeOf, type JoinRange } from "./join-range.js";
import type { HashJoinKind, HashJoinSpec } from "./join.js";

function spyRangeJoins(
  cb: (event: "built" | "exact" | "narrowed", range: JoinRange) => void,
): () => void {
  // eslint-disable-next-line @typescript-eslint/unbound-method -- Rebound with .apply(RangeIndex, ...) below.
  const origBuild = RangeIndex.buildJob;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- Rebound with .apply(this, ...) below.
  const origLocate = RangeIndex.prototype.locate;
  const s1 = vi.spyOn(RangeIndex, "buildJob").mockImplementation(function* (...args) {
    const index = yield* origBuild.apply(RangeIndex, args);
    if (index !== null) cb("built", index.range);
    return index;
  });
  const s2 = vi.spyOn(RangeIndex.prototype, "locate").mockImplementation(function (
    this: RangeIndex,
    ...args
  ) {
    const exact = origLocate.apply(this, args);
    cb(exact ? "exact" : "narrowed", this.range);
    return exact;
  });
  return () => {
    s1.mockRestore();
    s2.mockRestore();
  };
}

const PROBE = [INT, INT, INT];
const BUILD = [INT, INT, INT, INT, TEXT];
const column = (index: number): ScalarExpr => ({ op: "column", index, type: INT });
const compare = (
  left: ScalarExpr,
  cmp: "<" | "<=" | ">" | ">=",
  right: ScalarExpr,
): ScalarExpr => ({ op: "compare", cmp, left, right, collation: null, type: BOOL });
/** NULL-aware `a cmp b`. */
const holds = (a: unknown, cmp: string, b: unknown): boolean | null => {
  if (typeof a !== "number" || typeof b !== "number") return null;
  return cmp === "<" ? a < b : cmp === "<=" ? a <= b : cmp === ">" ? a > b : a >= b;
};
const both = (a: boolean | null, b: boolean | null): boolean | null =>
  a === false || b === false ? false : a === null || b === null ? null : true;

const P = { id: 0, k: 1, x: 2 };
const B = { id: 0, k: 1, v: 2, w: 3 };

it.each(seedsFor("next-range-join-operator", [0x7a11, 0x7a12]))(
  "joins as the nested loop does, whenever it sorts (seed %i)",
  async (seed) => {
    const reach = createReach<string>("range join operator", RANGE_JOIN_OPERATOR_REACH);
    await fc.assert(
      fc.asyncProperty(
        fc.constantFrom<HashJoinKind>("inner", "left", "right", "full", "semi", "anti"),
        fc.boolean(),
        fc.constantFrom("one", "two", "stab"),
        fc.constantFrom("<", "<=", ">", ">="),
        fc.boolean(),
        fc.integer({ min: 1, max: 50 }),
        fc.integer({ min: 0, max: 4000 }),
        fc.constantFrom(20, 400, 40_000),
        fc.boolean(),
        fc.constantFrom<"auto" | "eager" | "never">("auto", "eager", "never"),
        fc.boolean(),
        fc.nat({ max: 0xffff }),
        fc.boolean(),
        async (
          kind,
          keyed,
          shape,
          cmp,
          strict,
          probes,
          builds,
          domain,
          ordered,
          policy,
          tight,
          salt,
          oldestFirst,
        ) => {
          reach.beginHistory();
          let state = salt * 2 + 1;
          const random = (below: number) => {
            state = (Math.imul(state, 1103515245) + 12345) >>> 0;
            return (state >>> 8) % below;
          };
          const value = () => (random(40) === 0 ? null : random(domain));
          const probe: Row[] = Array.from({ length: probes }, (_, id) => [id, random(2), value()]);
          const build: Row[] = Array.from({ length: builds }, (_, id) => {
            const v = ordered ? Math.floor((id * domain) / builds) : value();
            const w = v === null || random(40) === 0 ? null : v + random(Math.max(2, domain >> 5));
            return [id, random(2), v, w, "x".repeat(tight ? 200 : 3)];
          });
          const width = PROBE.length;
          const lower = strict ? ">" : ">=";
          const upper = strict ? "<" : "<=";
          const v = column(width + B.v);
          const w = column(width + B.w);
          const x = column(P.x);
          const plus = (n: number): ScalarExpr => ({
            op: "call",
            fn: "add",
            args: [
              x,
              {
                op: "literal",
                type: INT,
                value: {
                  form: "flat",
                  type: INT,
                  length: 1,
                  validity: null,
                  data: { layout: "i32", values: Int32Array.of(n) },
                },
              },
            ],
            type: INT,
          });
          const reachTo = Math.max(1, domain >> 4);
          const condition: ScalarExpr =
            shape === "one"
              ? compare(v, cmp, x)
              : {
                  op: "and",
                  args:
                    shape === "two"
                      ? [compare(v, lower, x), compare(v, upper, plus(reachTo))]
                      : [compare(v, upper, x), compare(w, lower, x)],
                  type: BOOL,
                };
          const residual = (p: Row, b: Row): boolean | null => {
            const at = p[P.x];
            if (shape === "one") return holds(b[B.v], cmp, at);
            return shape === "two"
              ? both(
                  holds(b[B.v], lower, at),
                  holds(b[B.v], upper, typeof at === "number" ? at + reachTo : null),
                )
              : both(holds(b[B.v], upper, at), holds(b[B.w], lower, at));
          };
          const arena = new OutputArena({ allocate: () => true, free: () => undefined }, 2048);
          const context = { arena, input: [...PROBE, ...BUILD], params: { slots: [] } };
          const keys = keyed ? [P.k] : [];
          const spec: HashJoinSpec = {
            oldestFirst,
            kind,
            probeTypes: PROBE,
            buildTypes: BUILD,
            probeKeys: keys,
            buildKeys: keyed ? [B.k] : [],
            nullSafe: keys.map(() => false),
            residual: residualOf(width, residual),
            range: joinRangeOf(condition, width, (expr) => compileExpr(expr, context)),
            publishes: [],
          };
          let built = 0;
          const stopSpy = spyRangeJoins((event) => {
            if (event === "built") built++;
          });
          let result: Awaited<ReturnType<typeof runJoin>>;
          try {
            result = await runJoin(spec, build, probe, {
              rangeIndex: policy,
              batchRows: 700,
              blockEvery: 3,
              ...(tight ? { cap: "tight", slack: 200 * 1024 } : {}),
            });
          } finally {
            stopSpy();
          }
          const expected = oracleJoin(
            {
              kind,
              probeKeys: keys,
              buildKeys: keyed ? [B.k] : [],
              nullSafe: spec.nullSafe,
              residual,
              probeWidth: width,
              buildWidth: BUILD.length,
            },
            build,
            probe,
          );
          expect(canonical(result.rows)).toEqual(canonical(expected));
          expect(result.governor.usedBytes).toBe(0);
          if (policy === "never") expect(built).toBe(0);
          if (oldestFirst && kind !== "semi" && kind !== "anti") {
            // A modification takes the first pair of a row it changes.
            const seen = new Map<unknown, number>();
            for (const row of result.rows) {
              const id = row[width + B.id];
              if (row[P.id] === null || typeof id !== "number") continue;
              expect(id).toBeGreaterThan(seen.get(row[P.id]) ?? -1);
              if (seen.has(row[P.id]) && built > 0 && !ordered)
                reach.reach("a run put in build order");
              seen.set(row[P.id], id);
            }
          }
          reach.reach(kind);
          reach.reach(keyed ? "keyed" : "keyless");
          reach.reach(
            shape === "one" ? "one bound" : shape === "two" ? "two bounds" : "stabbing bounds",
          );
          if (build.some((row) => row[B.v] === null)) reach.reach("NULL operand");
          if (built > 0) {
            reach.reach(policy === "eager" ? "sorted before the probe" : "sorted during the probe");
            if (ordered) reach.reach("sorted build order");
            if (result.join.profile.spilledBytes > 0) reach.reach("spilled");
            if (result.join.profile.chunkPasses > 0) reach.reach("chunked");
            const runs = new Map<unknown, number>();
            for (const row of kind === "semi" || kind === "anti" ? [] : expected)
              runs.set(row[P.id], (runs.get(row[P.id]) ?? 0) + 1);
            if (Math.max(0, ...runs.values()) > 2048) reach.reach("resumed run");
          }
          arena.close();
        },
      ),
      { seed, numRuns: 120 },
    );
    reach.assertReached();
  },
  240_000,
);
