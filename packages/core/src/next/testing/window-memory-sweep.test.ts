/**
 * Window queries over tables on both sides of what the memory limit holds, in fine steps.
 *
 * Law (docs/engine/memory.mdx): a window function that needs more memory than there is spills to
 * storage and finishes, with the same rows. Nothing else runs here and every row is small, so
 * each statement fits once it spills: 53200 is as wrong as any other error.
 *
 * What is refused first depends on the exact number of rows, so one table grows a little at a time.
 * The rows are compared with a model (ranks, neighbours and sums over a permutation), not with
 * another run. exec/window-flags-memory.test.ts refuses each growth of the peer flags in turn.
 */
import { afterAll, expect, it, vi } from "vitest";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
import { createReach, WINDOW_MEMORY_REACH } from "../../testing/reach.js";
import { WindowOperator } from "../exec/window.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";

// The longest sum of a moving start takes six minutes on CI while coverage is measured.
vi.setConfig({ testTimeout: heavyTestTimeout(600_000) });

const MIB = 1 << 20;
const reach = createReach("window memory sweep", WINDOW_MEMORY_REACH);
afterAll(() => reach.assertReached());

/** `ids` in window order (key, then id), `keys` beside them, and each peer group's first and last. */
interface Model {
  readonly ids: Float64Array;
  readonly first: Int32Array;
  readonly last: Int32Array;
  readonly group: Int32Array;
  readonly running: Float64Array;
}
const PRIME = 1_000_003;
/** Three rows a key, in an order unrelated to their ids. */
const KEY = `(g*7919::bigint%${String(PRIME)})/3`;
function modelOf(n: number): Model {
  const packed = new Float64Array(n);
  for (let id = 1; id <= n; id++)
    packed[id - 1] = Math.floor(((id * 7919) % PRIME) / 3) * 2 ** 21 + id;
  packed.sort();
  const model: Model = {
    ids: packed.map((v) => v % 2 ** 21),
    first: new Int32Array(n),
    last: new Int32Array(n),
    group: new Int32Array(n),
    running: new Float64Array(n + 1),
  };
  const key = (i: number): number => Math.floor((packed[i] ?? -1) / 2 ** 21);
  for (let i = 0, from = 0, group = 0; i < n; i++) {
    if (i === 0 || key(i) !== key(i - 1)) {
      from = i;
      group++;
    }
    model.first[i] = from;
    model.group[i] = group;
    model.running[i + 1] = (model.running[i] ?? 0) + (model.ids[i] ?? 0);
  }
  for (let i = n - 1, to = n - 1; i >= 0; i--) {
    if (i < n - 1 && model.first[i + 1] !== model.first[i]) to = i;
    model.last[i] = to;
  }
  return model;
}

type Expected = (model: Model, i: number) => ReadonlyArray<number | null>;
const at = (model: Model, i: number): number | null => model.ids[i] ?? null;
const sum = (model: Model, from: number, to: number): number =>
  (model.running[to + 1] ?? 0) - (model.running[Math.max(0, from)] ?? 0);
const QUERIES: Record<string, { readonly over: string; readonly expected: Expected }> = {
  row_number: {
    over: "row_number() OVER (ORDER BY w,id) a",
    expected: (_, i) => [i + 1],
  },
  rank: {
    over: "rank() OVER (ORDER BY w) a",
    expected: (m, i) => [(m.first[i] ?? 0) + 1],
  },
  dense_rank: {
    over: "dense_rank() OVER (ORDER BY w) a",
    expected: (m, i) => [m.group[i] ?? 0],
  },
  "lag and lead": {
    over: "lag(id) OVER o a,lead(id,2) OVER o b",
    expected: (m, i) => [at(m, i - 1), at(m, i + 2)],
  },
  "sum of peers": {
    over: "sum(id) OVER (ORDER BY w) a",
    expected: (m, i) => [sum(m, 0, m.last[i] ?? 0)],
  },
  "sum of a frame": {
    over: "sum(id) OVER (ORDER BY w,id ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) a",
    expected: (m, i) => [sum(m, i - 3, i)],
  },
  // An amount from a column has no streamed form: the partition keeps its arguments in memory.
  "no streamed form": {
    over: "lag(id,id%3) OVER o a,rank() OVER o b,count(*) OVER o c",
    expected: (m, i) => [at(m, i - ((m.ids[i] ?? 0) % 3)), i + 1, i + 1],
  },
  // Nor has a float sum from a moving start to the partition's end.
  "sum to the end": {
    over: "sum(id::float8) OVER (ORDER BY w,id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) a",
    expected: (m, i) => [sum(m, i, m.ids.length - 1)],
  },
  "several windows": {
    over: "rank() OVER (ORDER BY w) a,lead(id) OVER o b,dense_rank() OVER (ORDER BY id DESC) c",
    expected: (m, i) => [(m.first[i] ?? 0) + 1, at(m, i + 1), m.ids.length + 1 - (m.ids[i] ?? 0)],
  },
};
/** Calls that keep arrays as long as the partition in memory: about 100 bytes a row. */
const UNSTREAMED = ["no streamed form", "sum to the end"];
const STREAMED = Object.keys(QUERIES).filter((name) => !UNSTREAMED.includes(name));

/** MINNOW_WINDOW_SWEEP multiplies the number of sizes, for a finer sweep than CI's. */
const FINER = Number(process.env.MINNOW_WINDOW_SWEEP ?? 1);

/** `always` runs at every size, beside `others` of the rest in turn; at the first, `small`, all do. */
for (const { cap, width, small, from, to, steps, always, others } of [
  // Peer flags take the most of the limit where rows are small, and `rank` needs them.
  {
    cap: 32,
    width: 120,
    small: 3_000,
    from: 92_000,
    to: 168_000,
    steps: 8,
    always: ["rank"],
    others: 1,
  },
  {
    cap: 32,
    width: 330,
    small: 1_500,
    from: 20_000,
    to: 60_000,
    steps: 5,
    always: ["rank"],
    others: 2,
  },
  {
    cap: 64,
    width: 330,
    small: 4_000,
    from: 60_000,
    to: 120_000,
    steps: 3,
    always: ["rank"],
    others: 1,
  },
  {
    cap: 128,
    width: 330,
    small: 9_000,
    from: 130_000,
    to: 230_000,
    steps: 2,
    always: ["rank"],
    others: 1,
  },
  // Up to a quarter of the limit for their arrays: larger partitions may not fit.
  {
    cap: 32,
    width: 120,
    small: 2_000,
    from: 30_000,
    to: 80_000,
    steps: 5,
    always: UNSTREAMED,
    others: 0,
  },
  {
    cap: 32,
    width: 330,
    small: 1_000,
    from: 12_000,
    to: 60_000,
    steps: 4,
    always: UNSTREAMED,
    others: 0,
  },
  // One test a call and size: the sum adds every row of every frame, which takes minutes when
  // coverage is measured.
  ...UNSTREAMED.flatMap((name) =>
    [130_000, 160_000].map((size) => ({
      cap: 64,
      width: 120,
      small: 5_000,
      from: size,
      to: size,
      steps: 1,
      always: [name],
      others: 0,
    })),
  ),
])
  it(`finishes with the right rows at every size (${String(cap)} MiB, rows of ${String(width)} bytes, up to ${String(to)} rows, ${always.join(" and ")})`, async () => {
    const operators: WindowOperator[] = [];
    // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver
    const { finish } = WindowOperator.prototype;
    vi.spyOn(WindowOperator.prototype, "finish").mockImplementation(function (
      this: WindowOperator,
    ) {
      operators.push(this);
      return finish.call(this);
    });
    const db = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      memoryLimitBytes: cap * MIB,
    });
    try {
      await db.execute("CREATE TABLE t(id INT PRIMARY KEY,w TEXT)");
      let rows = 0;
      let turn = 0;
      const last = steps * FINER - 1;
      for (let step = -1; step <= last; step++) {
        // Not a round number of rows, batches or pages.
        const target =
          step < 0
            ? small
            : Math.floor(from + ((to - from) * step) / Math.max(1, last)) + ((step * 379) % 1009);
        while (rows < target) {
          const next = Math.min(target, rows + 10_000);
          await db.execute(
            `INSERT INTO t SELECT g,lpad((${KEY})::text,8,'0')||repeat('y',${String(width - 8)}) FROM generate_series(${String(rows + 1)},${String(next)}) x(g)`,
          );
          rows = next;
        }
        const model = modelOf(rows);
        // The place of each id in window order.
        const place = new Int32Array(rows + 1);
        for (let i = 0; i < rows; i++) place[model.ids[i] ?? 0] = i;
        const run = [...always];
        for (let k = 0; k < (step < 0 ? STREAMED.length : others); k++)
          run.push(STREAMED[turn++ % STREAMED.length] ?? "");
        for (const name of run) {
          const query = QUERIES[name];
          if (query === undefined) throw new Error("No such query");
          reach.beginHistory();
          operators.length = 0;
          const where = `${name}, ${String(rows)} rows`;
          const seen = new Uint8Array(rows + 1);
          let count = 0;
          try {
            for await (const frame of db.queryCursor(
              `SELECT id,length(w)::int l,${query.over} FROM t WINDOW o AS (ORDER BY w,id)`,
            ))
              for (const row of frame.rows() as Array<Record<string, unknown>>) {
                const id = Number(row.id);
                const expected = query.expected(model, place[id] ?? 0);
                const got = [row.a, row.b, row.c].slice(0, expected.length);
                if (
                  seen[id] !== 0 ||
                  row.l !== width ||
                  expected.some((v, k) => (got[k] == null ? null : Number(got[k])) !== v)
                )
                  expect({ id, got, l: row.l, again: seen[id] }, where).toEqual({
                    id,
                    got: expected,
                    l: width,
                    again: 0,
                  });
                seen[id] = 1;
                count++;
              }
          } catch (error) {
            if ((error as { sqlState?: unknown }).sqlState === undefined) throw error;
            throw new Error(`${where}: ${String(error)}`, { cause: error });
          }
          expect(count, where).toBe(rows);
          const profiles = operators.map((operator) => operator.profile);
          expect(profiles.length, where).toBeGreaterThan(0);
          const spilled = profiles.some((p) => p.spilledBytes + p.sort.spilledBytes > 0);
          reach.reach(spilled ? "spilled" : "in memory");
          if (UNSTREAMED.includes(name) && profiles.some((p) => p.spilledPartitions > 0))
            reach.reach("spilled without a streamed form");
        }
      }
    } finally {
      vi.restoreAllMocks();
      await db.close();
    }
  });

it("a call that must keep every value ends with rows or 53200, never another error", async () => {
  // The amount is a column, so each row's result may be any earlier row's text: all of it stays in
  // memory, which a large enough table exceeds. It is refused as an ordinary memory limit.
  const db = await MinnowDatabase.open({
    backend: new MemoryBackend(),
    memoryLimitBytes: 32 * MIB,
  });
  const outcomes: string[] = [];
  try {
    await db.execute("CREATE TABLE t(id INT PRIMARY KEY,w TEXT)");
    let rows = 0;
    for (const target of [2_000, 8_000, 10_205, 12_410, 13_606, 48_439]) {
      await db.execute(
        `INSERT INTO t SELECT g,md5(g::text)||repeat('y',298) FROM generate_series(${String(rows + 1)},${String(target)}) x(g)`,
      );
      rows = target;
      reach.beginHistory();
      let count = 0;
      try {
        for await (const frame of db.queryCursor(
          "SELECT id,length(lag(w,id%3) OVER (ORDER BY w,id)) a FROM t",
        ))
          count += frame.rows().length;
        expect(count).toBe(rows);
        outcomes.push("rows");
      } catch (error) {
        expect((error as { sqlState?: unknown }).sqlState, String(error)).toBe("53200");
        outcomes.push("53200");
        reach.reach("cannot fit");
      }
    }
  } finally {
    await db.close();
  }
  expect(outcomes[0]).toBe("rows");
});
