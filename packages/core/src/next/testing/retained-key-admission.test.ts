/**
 * Retaining a key read's chunk never raises what the read needs above what it needed without
 * retaining up front (main's sizing: the over-cap retry retains a one-segment table whole), and
 * admission is monotonic in the cap: once a cap fits, every larger cap fits (#82 round 3 review,
 * P2: up-front point retention added its recipe's 9,504 B, refused at 28 MiB a one-row read main
 * served, and a 1 MiB value fitted, was refused, then fitted again one byte higher). Law: the
 * lead's ruling (a cap that fits on main must fit; admission monotonic in the cap) and the
 * executor's admission contract (a query fits its cap or is refused with 53200).
 *
 * Generated: the table's shape (one row; a memtable of more than one chunk; stored groups and a
 * resident key; two memtables), the selected value's width, an unselected row's width in the key's
 * chunk, and the query (one key; an IN list with a second key; keys spread over chunks and groups;
 * an aggregate). Publication is held, so the rows stay resident. For each case the smallest
 * fitting cap is found by bisection with and without up-front retention
 * (`QueryRuntime.retainUpFront`), and caps above it are checked to fit.
 *
 * Retention is opportunistic (the lead's ruling on #82 round 6): a read retains only when the
 * grant is there at once, never waits for it, and takes main's path otherwise. So each case also
 * leaves generated free credit at retention's boundaries (below, at and above a whole and a point
 * recipe) beside another holding, the read's own writer's or another statement's: the read is
 * served wherever main's sizing serves it, waits only where main's waits, and never waits on its
 * own writer (#82 round 6 review, P1: a writable transaction's read waited on its first recipe
 * grant with 803 B free; main's own retry waited the same way on its writer's holding).
 *
 * Both sides are funded: main's retry built the table's segment list uncharged before its
 * admission, and retained a one-segment table whole at no charge; here the retry builds no list
 * (`residentSegmentCount`), and a whole one-segment recipe is charged its measured size
 * (`wholeRecipeBytes` and the runtime's `RECIPE_INSTALL_BYTES`, and for a runtime's first recipe
 * `RECIPE_RUNTIME_BYTES`: about 2,500 B installed at two columns; #82 round 5 review, P2, round 6
 * review, P2, and rounds 8 and 9). The property compares
 * funded sizings; matching main's under-count is not the goal (the lead's ruling on #82 round 4).
 * The fanout shape reads twelve one-segment tables in one query, so twelve whole recipes are
 * charged at once, and every recipe asks at least the object floor plus 8 B a column.
 *
 * Staggered contention (#82 round 8 review, P1): copies of the read started 0 or 1 ms apart on
 * one governor, at caps just above the smallest that fits one, take turns and are each served.
 * The over-cap retry's whole recipe is the read's own need, so it waits like main's retry; tried
 * only, a read that another had just crowded was sized for the worst case (about 30 MB for a
 * one-row key) and refused at once (4 of 32 served at 3.58 MB, main 32 of 32).
 */
import fc from "fast-check";
import { afterAll, expect, it, vi } from "vitest";
import { createReach, RETAINED_KEY_ADMISSION_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { QueryRuntime } from "../exec/run.js";
import {
  Governor,
  GovernorStallError,
  type Grant,
  type MemoryGovernor,
} from "../memory/governor.js";
import { OBJECT_OVERHEAD_BYTES } from "../memory-values.js";
import {
  RECIPE_INSTALL_BYTES,
  RECIPE_RUNTIME_BYTES,
  wholeRecipeBytes,
} from "../access/snapshot.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

const reach = createReach("retained key admission", RETAINED_KEY_ADMISSION_REACH);
afterAll(() => {
  reach.assertReached();
});

interface Case {
  readonly shape:
    "one row" | "chunks" | "stored and resident" | "two memtables" | "many groups" | "fanout";
  readonly width: number;
  /**
   * One key; an IN list with a second resident key; a resident and a stored key, mixed; keys
   * spread over the table's chunks and groups; or an aggregate over two keys.
   */
  readonly form: "key" | "in" | "mixed" | "spread" | "aggregate";
  /** An unselected row written beside the key, in its chunk: its value's width (0: none). */
  readonly other: number;
  /**
   * Free credit left beside a writer's holding (`writerHoldings`) at the roomy cap: retention's
   * grant is there at once, or just not.
   */
  readonly room: number;
  /** Whose holding leaves `room`: the read's writer's, or another statement's. */
  readonly holder: "writer" | "other";
  /** Copies of the read started this many ms apart on one governor; null: none. */
  readonly stagger: 0 | 1 | null;
}

/** A two-column whole recipe, and a one-memtable point recipe at two columns (exec/run.ts). */
/** A key read's whole recipe: its runtime's first. */
const WHOLE = wholeRecipeBytes(2) + RECIPE_INSTALL_BYTES + RECIPE_RUNTIME_BYTES;
const POINT = 8192 + 1024 + 2 * 16;

const caseArb: fc.Arbitrary<Case> = fc.record({
  shape: fc.constantFrom<Case["shape"]>(
    "one row",
    "chunks",
    "stored and resident",
    "two memtables",
    "many groups",
    "fanout",
  ),
  width: fc.constantFrom(1, 64 << 10, 1 << 20, 3 << 20),
  form: fc.constantFrom<Case["form"]>("key", "in", "mixed", "spread", "aggregate"),
  other: fc.constantFrom(0, 64 << 10, 1 << 20, 3 << 20),
  room: fc.oneof(
    fc.constantFrom(128, WHOLE - 1, WHOLE, WHOLE + 1, POINT - 1, POINT, POINT + 1, 4096),
    fc.integer({ min: 0, max: 16_384 }),
  ),
  holder: fc.constantFrom<Case["holder"]>("writer", "other"),
  stagger: fc.constantFrom<Case["stagger"]>(null, 0, 1),
});

/** The review's three one-row widths. */
const PINNED: Array<[Case]> = (
  [
    ...[1, 1 << 20, 3 << 20].map((width): [Omit<Case, "stagger">] => [
      { shape: "one row", width, form: "key", other: 0, room: 128, holder: "writer" },
    ]),
    // #82 round 4 review (P2): a mixed read beside 64 stored groups needed 16,640 B more than main
    // (the retry funded a wrapper for every group).
    [
      {
        shape: "many groups",
        width: 3 << 20,
        form: "mixed",
        other: 0,
        room: 4096,
        holder: "writer",
      },
    ],
    // #82 round 5 review (P2): a 12-table UNION ALL held twelve whole-table recipes, uncharged.
    [{ shape: "fanout", width: 64 << 10, form: "key", other: 0, room: 4096, holder: "writer" }],
    // #82 round 6 review (P1s): a writer's read waited on its first recipe grant with 803 B free
    // where main returned; an unselected 3 MiB row raised the smallest cap; an aggregate over the
    // retained chunk needed more than main.
    [{ shape: "one row", width: 1, form: "key", other: 0, room: WHOLE - 1, holder: "writer" }],
    [{ shape: "chunks", width: 1, form: "in", other: 0, room: POINT - 1, holder: "writer" }],
    [
      {
        shape: "chunks",
        width: 1 << 20,
        form: "key",
        other: 3 << 20,
        room: POINT,
        holder: "writer",
      },
    ],
    [
      {
        shape: "chunks",
        width: 3 << 20,
        form: "aggregate",
        other: 1 << 20,
        room: WHOLE,
        holder: "writer",
      },
    ],
    // Another statement's holding: a retention grant not there at once is not waited for.
    [{ shape: "one row", width: 1, form: "key", other: 0, room: WHOLE - 1, holder: "other" }],
    [{ shape: "chunks", width: 1, form: "key", other: 0, room: POINT - 1, holder: "other" }],
  ] as Array<[Omit<Case, "stagger">]>
)
  .map(([c]): [Case] => [{ ...c, stagger: null }])
  .concat(
    // #82 round 8 review (P1): one-row key reads 0 and 1 ms apart.
    ([0, 1] as const).map((stagger): [Case] => [
      { shape: "one row", width: 1, form: "key", other: 0, room: 4096, holder: "other", stagger },
    ]),
  );

/** Copies of the read in a staggered wave. */
const CONCURRENT = 6;

/** Tables a "fanout" read unions (t and u1 … u11), each of one row. */
const FANOUT = 12;

const MIN_CAP = 2 << 20;
const MAX_CAP = 96 << 20;

async function run(c: Case): Promise<void> {
  let releasePublication: () => void = () => undefined;
  const held = new Promise<void>((resolve) => {
    releasePublication = resolve;
  });
  // Memtables of 4,096 rows, or 2 for "two memtables".
  // Publication is held once the stored rows (if any) are flushed: the rows written after stay
  // resident through the read.
  const holding = { on: false };
  // "many groups": memtables of one row, so 64 stored rows flush to 64 groups.
  const core = await new StorageCore(
    c.shape === "two memtables" ? 2 : c.shape === "many groups" ? 1 : 4096,
    {
      beforeFlushPublish: () => (holding.on ? held : Promise.resolve()),
    },
  ).open();
  const value = "x".repeat(c.width);
  /* eslint-disable @typescript-eslint/unbound-method -- restored in finally */
  const tryAdmit = Governor.prototype.tryAdmit;
  const admit = Governor.prototype.admit;
  /* eslint-enable @typescript-eslint/unbound-method */
  let governor: MemoryGovernor = core.harness.governor;
  try {
    await core.execute("CREATE TABLE t(id INT PRIMARY KEY, v TEXT)");
    if (c.shape === "fanout")
      for (let i = 1; i < FANOUT; i++) {
        await core.execute(`CREATE TABLE u${String(i)}(id INT PRIMARY KEY, v TEXT)`);
        await core.writeBatch("insertBatch", `u${String(i)}`, [{ id: 1, v: "u" }]);
      }
    if (c.shape === "many groups") {
      for (let i = 0; i < 64; i++)
        await core.writeBatch("insertBatch", "t", [{ id: 1000 + i, v: "s" }]);
      await core.harness.path.recycleLog();
      await core.harness.path.quiesce();
    }
    if (c.shape === "stored and resident") {
      await core.writeBatch(
        "insertBatch",
        "t",
        Array.from({ length: 64 }, (_, i) => ({ id: 1000 + i, v: "s" })),
      );
      await core.harness.path.recycleLog();
      await core.harness.path.quiesce();
    }
    holding.on = true;
    if (c.shape === "chunks")
      await core.writeBatch(
        "insertBatch",
        "t",
        Array.from({ length: 3000 }, (_, i) => ({ id: 2000 + i, v: "c" })),
      );
    await core.writeBatch("insertBatch", "t", [{ id: 1, v: value }]);
    if (c.other > 0) await core.writeBatch("insertBatch", "t", [{ id: 7, v: "o".repeat(c.other) }]);
    if (c.shape === "two memtables")
      await core.writeBatch("insertBatch", "t", [
        { id: 2, v: "a" },
        { id: 3, v: "b" },
      ]);
    const sql =
      c.shape === "fanout"
        ? [
            "SELECT v FROM t WHERE id = 1",
            ...Array.from(
              { length: FANOUT - 1 },
              (_, i) => `SELECT v FROM u${String(i + 1)} WHERE id = 1`,
            ),
          ].join(" UNION ALL ")
        : {
            key: "SELECT v FROM t WHERE id = 1",
            in: "SELECT v FROM t WHERE id IN (1, 3)",
            mixed: "SELECT v FROM t WHERE id IN (1, 1000)",
            spread: "SELECT v FROM t WHERE id IN (1, 1031, 2005, 4999)",
            // Every other value sorts below the key's ("x…").
            aggregate: "SELECT max(v) AS v, count(*) AS n FROM t WHERE id IN (1, 3)",
          }[c.form];
    // A writer's holding beside the read, given as the read's own (`writerHoldings`), as a
    // writable transaction's read sees its writer's grants: never waited on.
    let writer: Grant | null = null;
    const prepare = core.executor.prepare.bind(core.executor);
    vi.spyOn(core.executor, "prepare").mockImplementation((plan) => {
      const prepared = prepare(plan);
      return {
        ...prepared,
        execute: (request) =>
          prepared.execute({
            ...request,
            governor,
            ...(writer === null
              ? {}
              : {
                  writerHoldings: () =>
                    writer === null
                      ? null
                      : { grants: [writer], retained: () => writer?.allocated ?? 0 },
                }),
          }),
      };
    });
    /**
     * Rows, or a typed refusal; never a wait (`Governor.stallAfterMs` turns one into an error the
     * expectation rejects). `room`: the free credit a writer's holding leaves at this cap.
     */
    const attempt = async (
      cap: number,
      beside?: { readonly room: number; readonly holder: Case["holder"] },
    ): Promise<"rows" | "refused" | "waited"> => {
      const g = new Governor(cap);
      governor = g;
      let held: Grant | null = null;
      if (beside !== undefined) {
        const bytes = Math.max(0, cap - g.reserveBytes - beside.room);
        held = await g.admit({ label: "a holding beside", minimumBytes: bytes, spillable: false });
        expect(held.allocate(bytes)).toBe(true);
        if (beside.holder === "writer") writer = held;
      }
      try {
        const rows = oracleRows((await core.execute(sql)) as Parameters<typeof oracleRows>[0]);
        expect(
          rows.some((row) => row.v === value),
          "the key's exact value",
        ).toBe(true);
        return "rows";
      } catch (error) {
        if (error instanceof GovernorStallError) return "waited";
        expect(error, "a refusal is typed").toMatchObject({ sqlState: "53200" });
        return "refused";
      } finally {
        held?.close();
        writer = null;
        expect(g.usedBytes, `returned at ${String(cap)}`).toBe(0);
      }
    };
    const fits = async (cap: number): Promise<boolean> => {
      const outcome = await attempt(cap);
      expect(outcome, `no wait at ${String(cap)} with nothing else held`).not.toBe("waited");
      return outcome === "rows";
    };
    const smallest = async (): Promise<number> => {
      let lo = MIN_CAP,
        hi = MAX_CAP;
      if (await fits(lo)) return lo;
      expect(await fits(hi), `fits at ${String(MAX_CAP)}`).toBe(true);
      while (hi - lo > 1) {
        const mid = Math.floor((lo + hi) / 2);
        if (await fits(mid)) hi = mid;
        else lo = mid;
      }
      return hi;
    };
    // Every source recipe asks what main's retry asked: its control and each resident memtable's
    // retained-column references (exec/run.ts), no wrapper for a segment it never reads (#82
    // round 4 review, P2: 65 wrappers funded beside 64 stored groups, 16,640 B more than main).
    // "many groups" flushes memtables of one row: an unselected row is a second resident one.
    const resident =
      c.shape === "two memtables" || (c.shape === "many groups" && c.other > 0) ? 2 : 1;
    const mainRecipe = 8192 + resident * (1024 + 2 * 16);
    let largestRecipe = 0,
      smallestRecipe = Infinity,
      recipes = 0;
    const note = (options: { readonly label?: string; readonly minimumBytes?: number }) => {
      if (options.label?.endsWith("/source-recipe") !== true) return;
      largestRecipe = Math.max(largestRecipe, options.minimumBytes ?? 0);
      smallestRecipe = Math.min(smallestRecipe, options.minimumBytes ?? 0);
      recipes++;
    };
    Governor.prototype.tryAdmit = function (this: Governor, options) {
      note(options);
      return tryAdmit.call(this, options);
    };
    Governor.prototype.admit = function (this: Governor, options) {
      note(options);
      return admit.call(this, options);
    };
    Governor.stallAfterMs = 750;
    QueryRuntime.retainUpFront = false;
    const baseline = await smallest();
    QueryRuntime.retainUpFront = true;
    const retaining = await smallest();
    // A one-segment table's whole recipe is charged its measured state (`wholeRecipeBytes`),
    // which main left uncharged: a read that retains one per table may need that much more (the
    // lead's ruling on #82 round 5), and nothing else.
    const allowance = c.shape === "fanout" ? FANOUT * WHOLE : 0;
    expect(
      retaining,
      `the smallest cap retaining up front (${String(retaining)}) is at most main's sizing's (${String(baseline)}) and the whole recipes' charge (${String(allowance)})`,
    ).toBeLessThanOrEqual(baseline + allowance);
    // Monotonic: every cap above the smallest fits.
    for (const above of [1, 4096, 9503, 9504, 65_536, 1 << 20, baseline - retaining])
      expect(await fits(retaining + above), `fits ${String(above)} B above the smallest`).toBe(
        true,
      );
    expect(largestRecipe, "a source recipe asks no more than main's").toBeLessThanOrEqual(
      mainRecipe,
    );
    // And at least the governor's object floor and its measured state per column: a recipe
    // charged 1 B passed before (#82 round 5 review, P3).
    if (recipes > 0)
      expect(smallestRecipe, "a source recipe asks at least its floor").toBeGreaterThanOrEqual(
        OBJECT_OVERHEAD_BYTES + 8 * 2,
      );
    if (c.stagger !== null) {
      // Copies of the read `stagger` ms apart, at caps where one fits and several do not at once:
      // they take turns, and each is served.
      for (const cap of [retaining + 4096, retaining + Math.floor(retaining / 4)]) {
        const g = new Governor(cap);
        governor = g;
        const seen = { turns: false };
        const watch = setInterval(() => {
          const queued = g.queueLengths;
          if (queued.admissions + queued.session > 0) seen.turns = true;
        }, 0);
        const outcomes = await Promise.all(
          Array.from({ length: CONCURRENT }, async (_, i) => {
            await new Promise((resolve) => setTimeout(resolve, i * (c.stagger ?? 0)));
            try {
              const rows = oracleRows(
                (await core.execute(sql)) as Parameters<typeof oracleRows>[0],
              );
              expect(
                rows.some((row) => row.v === value),
                "the key's exact value",
              ).toBe(true);
              return "rows";
            } catch (error) {
              if (error instanceof GovernorStallError) return "waited";
              expect(error, "a refusal is typed").toMatchObject({ sqlState: "53200" });
              return "refused";
            }
          }),
        ).finally(() => {
          clearInterval(watch);
        });
        expect(g.usedBytes, `returned at ${String(cap)}`).toBe(0);
        expect(
          outcomes,
          `${String(CONCURRENT)} reads ${String(c.stagger)} ms apart at ${String(cap)}, one fitting from ${String(retaining)}: each served`,
        ).toEqual(Array.from({ length: CONCURRENT }, () => "rows"));
        if (seen.turns) reach.reach("staggered reads took turns");
      }
      reach.reach(c.stagger === 0 ? "staggered 0 ms apart" : "staggered 1 ms apart");
    }
    if (c.shape === "fanout") {
      // Every table's recipe charged, at the roomy cap: one admission a table.
      recipes = 0;
      expect(await fits(MAX_CAP)).toBe(true);
      expect(recipes, "a charged recipe for each of the union's tables").toBe(FANOUT);
      reach.reach("fanout charged");
    }
    // Free credit at retention's boundary, beside a writer's holding: retention takes its grant
    // only when it is there at once and never waits for it, so the read is served wherever main's
    // sizing serves it, and refused (typed) otherwise (#82 round 6 review, P1: a writable
    // transaction's read waited on its first recipe grant with 803 B free).
    // Two boundaries: `room` free beside another holding at the roomy cap (its progress reserve
    // still there) and at main's smallest cap. The holding is the read's writer's (a writable
    // transaction's read: a wait on it is never served, so it is refused) or another statement's
    // (a wait on it lasts as long as it does). Retention never waits: the read is served wherever
    // main's sizing serves it, and waits only where main's waits.
    const outcomes = new Set<string>();
    for (const at of [MAX_CAP, baseline]) {
      const beside = { room: c.room, holder: c.holder };
      QueryRuntime.retainUpFront = false;
      const main = await attempt(at, beside);
      QueryRuntime.retainUpFront = true;
      const retained = await attempt(at, beside);
      const where = `at ${String(at)} beside ${c.holder === "writer" ? "its writer" : "another holder"} leaving ${String(c.room)} B`;
      if (main === "rows") expect(retained, `served ${where}, as main was`).toBe("rows");
      if (main !== "waited") expect(retained, `no wait ${where}`).not.toBe("waited");
      if (c.holder === "writer")
        expect(main, `main never waits on its own writer`).not.toBe("waited");
      outcomes.add(`beside ${c.holder === "writer" ? "a writer" : "another holder"}, ${main}`);
    }
    for (const outcome of outcomes)
      if (outcome !== "beside another holder, refused")
        reach.reach(outcome as Parameters<typeof reach.reach>[0]);
    if (c.room < WHOLE) reach.reach("room below a whole recipe");
    if (c.room >= WHOLE && c.room < POINT) reach.reach("room between the recipes");
    reach.reach(`shape ${c.shape}`);
    reach.reach(`form ${c.form}`);
    if (c.other >= 1 << 20) reach.reach("a wide unselected row beside the key");
    if (retaining < baseline) reach.reach("retention lowered the need");
    if (retaining === baseline) reach.reach("retention needed no more");
  } finally {
    Governor.stallAfterMs = null;
    Governor.prototype.tryAdmit = tryAdmit;
    Governor.prototype.admit = admit;
    QueryRuntime.retainUpFront = true;
    vi.restoreAllMocks();
    releasePublication();
    await core.close();
  }
  expect(core.harness.governor.usedBytes).toBe(0);
}

for (const seed of seedsFor("next-retained-key-admission", [0x8211, 0x8212]))
  it(`retaining a key read's chunk never needs more, and admission is monotonic (seed ${String(seed)})`, async () => {
    await fc.assert(
      fc.asyncProperty(caseArb, async (c) => {
        reach.beginHistory();
        await run(c);
      }),
      { seed, numRuns: PINNED.length + 8, endOnFailure: true, examples: PINNED },
    );
  }, 600_000);
