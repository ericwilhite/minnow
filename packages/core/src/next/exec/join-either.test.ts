/**
 * The either-or index inside the hash join: an OR of equalities in every kind, keyed and keyless,
 * resident, partitioned and chunked, against the nested-loop oracle. When the join groups its
 * build rows (before the probe, during it, never) must not change its rows.
 */
import fc from "fast-check";
import { expect, it, vi } from "vitest";
import { createReach, EITHER_JOIN_OPERATOR_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import type { ScalarExpr } from "../ir/ir.js";
import type { PhysicalType } from "../types.js";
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
import { EitherIndex, joinEitherOf } from "./join-either.js";
import type { HashJoinKind, HashJoinSpec } from "./join.js";

function spyEitherJoins(cb: (event: "built" | "offered", pairs: number) => void): () => void {
  // eslint-disable-next-line @typescript-eslint/unbound-method -- Rebound with .apply(EitherIndex, ...) below.
  const origBuild = EitherIndex.buildJob;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- Rebound with .call(this, ...) below.
  const origOffer = EitherIndex.prototype.offer;
  const s1 = vi.spyOn(EitherIndex, "buildJob").mockImplementation(function* (...args) {
    const index = yield* origBuild.apply(EitherIndex, args);
    if (index !== null) cb("built", 0);
    return index;
  });
  const s2 = vi.spyOn(EitherIndex.prototype, "offer").mockImplementation(function (
    this: EitherIndex,
    at,
    head,
    out,
    n,
    limit,
    budget,
  ) {
    const next = origOffer.call(this, at, head, out, n, limit, budget);
    cb("offered", next - n);
    return next;
  });
  return () => {
    s1.mockRestore();
    s2.mockRestore();
  };
}

const PROBE = [INT, INT, INT, TEXT, INT];
const BUILD = [INT, INT, INT, TEXT, INT, TEXT];
/** Columns of either side: id, join key, two operands, and one for another condition. */
const C = { id: 0, k: 1, v: 2, t: 3, w: 4 };
const column = (index: number, type: PhysicalType): ScalarExpr => ({ op: "column", index, type });

/** An arm: the columns it compares, and whether it also asks `probe.w < build.w`. */
interface Arm {
  readonly equal: ReadonlyArray<readonly [probe: number, build: number]>;
  readonly less: boolean;
}
const ARMS: ReadonlyArray<Arm["equal"]> = [
  [[C.v, C.v]],
  [[C.t, C.t]],
  [[C.w, C.w]],
  [[C.v, C.w]],
  [
    [C.v, C.v],
    [C.t, C.t],
  ],
];

const and = (parts: ReadonlyArray<boolean | null>): boolean | null =>
  parts.includes(false) ? false : parts.includes(null) ? null : true;
const equals = (a: unknown, b: unknown) => (a === null || b === null ? null : a === b);

it.each(seedsFor("next-either-join-operator", [0x7b11, 0x7b12]))(
  "joins as the nested loop does, whenever it groups its rows (seed %i)",
  async (seed) => {
    const reach = createReach<string>("either-or join operator", EITHER_JOIN_OPERATOR_REACH);
    await fc.assert(
      fc.asyncProperty(
        fc.constantFrom<HashJoinKind>("inner", "left", "right", "full", "semi", "anti"),
        fc.boolean(),
        fc.array(fc.record({ equal: fc.constantFrom(...ARMS), less: fc.boolean() }), {
          minLength: 2,
          maxLength: 3,
        }),
        fc.integer({ min: 1, max: 50 }),
        fc.integer({ min: 0, max: 4000 }),
        fc.constantFrom(1, 20, 400, 40_000),
        fc.constantFrom<"auto" | "eager" | "never">("auto", "eager", "never"),
        fc.boolean(),
        fc.nat({ max: 0xffff }),
        fc.nat({ max: 3 }),
        async (kind, keyed, arms, probes, builds, domain, policy, tight, salt, order) => {
          const oldestFirst = order === 0;
          reach.beginHistory();
          let state = salt * 2 + 1;
          const random = (below: number) => {
            state = (Math.imul(state, 1103515245) + 12345) >>> 0;
            return (state >>> 8) % below;
          };
          const value = () => (random(20) === 0 ? null : random(domain));
          const text = () => {
            const n = value();
            return n === null ? null : `${"t".repeat(n % 90)}${String(n)}`;
          };
          const row = (id: number): Row => [id, random(2), value(), text(), value()];
          const probe = Array.from({ length: probes }, (_, id) => row(id));
          const build = Array.from({ length: builds }, (_, id): Row => [
            ...row(id),
            "x".repeat(tight ? 200 : 3),
          ]);
          const width = PROBE.length;
          const compare = (cmp: "=" | "<", p: number, b: number): ScalarExpr => ({
            op: "compare",
            cmp,
            left: column(p, PROBE[p] ?? INT),
            right: column(width + b, BUILD[b] ?? INT),
            collation: null,
            type: BOOL,
          });
          const condition: ScalarExpr = {
            op: "or",
            args: arms.map(({ equal, less }) => ({
              op: "and",
              args: [
                ...equal.map(([p, b]) => compare("=", p, b)),
                ...(less ? [compare("<", C.w, C.w)] : []),
              ],
              type: BOOL,
            })),
            type: BOOL,
          };
          const holds = ({ equal, less }: Arm, p: Row, b: Row): boolean | null => {
            const [x, y] = [p[C.w], b[C.w]];
            const smaller = typeof x === "number" && typeof y === "number" ? x < y : null;
            return and([
              ...equal.map(([at, to]) => equals(p[at], b[to])),
              ...(less ? [smaller] : []),
            ]);
          };
          const residual = (p: Row, b: Row): boolean | null => {
            const marks = arms.map((arm) => holds(arm, p, b));
            return marks.includes(true) ? true : marks.includes(null) ? null : false;
          };
          const arena = new OutputArena({ allocate: () => true, free: () => undefined }, 2048);
          const context = { arena, input: [...PROBE, ...BUILD], params: { slots: [] } };
          const spec: HashJoinSpec = {
            kind,
            probeTypes: PROBE,
            buildTypes: BUILD,
            probeKeys: keyed ? [C.k] : [],
            buildKeys: keyed ? [C.k] : [],
            nullSafe: keyed ? [false] : [],
            residual: residualOf(width, residual),
            either: joinEitherOf(condition, width, (expr) => compileExpr(expr, context)),
            publishes: [],
            oldestFirst,
          };
          expect(spec.either).not.toBeNull();
          let built = 0;
          let offered = 0;
          const stopSpy = spyEitherJoins((event, pairs) => {
            if (event === "built") built++;
            offered += pairs;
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
              probeKeys: spec.probeKeys,
              buildKeys: spec.buildKeys,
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
          if (built === 0) expect(offered).toBe(0);
          if (oldestFirst && kind !== "semi" && kind !== "anti") {
            // A modification takes the first pair of a row it changes.
            const seen = new Map<unknown, number>();
            for (const row of result.rows) {
              const id = row[width];
              if (row[0] === null || typeof id !== "number") continue;
              expect(id).toBeGreaterThan(seen.get(row[0]) ?? -1);
              if (seen.has(row[0])) {
                reach.reach("oldest rows first");
                if (built > 0) reach.reach("oldest rows first with index");
              }
              seen.set(row[0], id);
            }
          }
          // Each pair at most once, and only pairs some arm's equalities accept.
          const possible = probe.reduce(
            (sum, p) =>
              sum +
              build.filter(
                (b) =>
                  (!keyed || equals(p[C.k], b[C.k]) === true) &&
                  arms.some(({ equal }) => holds({ equal, less: false }, p, b) === true),
              ).length,
            0,
          );
          expect(offered).toBeLessThanOrEqual(possible);
          reach.reach(kind);
          reach.reach(keyed ? "keyed" : "keyless");
          reach.reach(arms.length === 2 ? "two arms" : "three arms");
          if (arms.some(({ equal }) => equal.length > 1)) reach.reach("two equalities in an arm");
          if (arms.some(({ less }) => less)) reach.reach("another condition in an arm");
          if (build.some((cells) => cells[C.v] === null)) reach.reach("NULL operand");
          if (built > 0) {
            reach.reach(
              policy === "eager" ? "grouped before the probe" : "grouped during the probe",
            );
            if (result.join.profile.spilledBytes > 0) reach.reach("spilled");
            if (result.join.profile.chunkPasses > 0) reach.reach("chunked");
            if (
              probe.some((p) =>
                build.some((b) => arms.filter((arm) => holds(arm, p, b) === true).length > 1),
              )
            )
              reach.reach("a pair of several arms");
            if (offered > 0 && domain === 1 && !keyed && builds > 2048)
              reach.reach("resumed group");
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
