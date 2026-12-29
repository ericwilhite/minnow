/**
 * Statements that read a cold table at the same time each return their own rows.
 *
 * Law: a statement's result depends on its snapshot, text and parameters (docs, "Concurrency"), not
 * on what else runs. A buffer that two statements share across a wait for storage breaks that.
 */
import { afterAll, expect, it } from "vitest";
import { CONCURRENT_READS_REACH, createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { Governor } from "../memory/governor.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

interface Row {
  readonly id: number;
  readonly k: number;
  readonly n: number | null;
  readonly s: string;
  readonly tag: string;
}
type Column = keyof Row;
interface Case {
  readonly form: (typeof CONCURRENT_READS_REACH)[number];
  readonly sql: string;
  readonly want: ReadonlyArray<Record<string, unknown>>;
}

const MIB = 1024 * 1024;
const GROUPS = 4;
const GROUP_ROWS = 256;
const COLUMNS: readonly Column[] = ["id", "k", "n", "s", "tag"];
const reach = createReach("statements that read at the same time", CONCURRENT_READS_REACH);

function generate(random: () => number, rows: readonly Row[]): Case {
  const int = (below: number) => Math.floor(random() * below);
  const start = int(COLUMNS.length);
  const picked = COLUMNS.map((_, i) => COLUMNS[(start + i) % COLUMNS.length] ?? "id").slice(
    0,
    2 + int(COLUMNS.length - 1),
  );
  const list = picked.join(", ");
  const project = (found: readonly Row[]) =>
    found.map((row) => Object.fromEntries(picked.map((name) => [name, row[name]])));
  const id = 1 + int(rows.length);
  const roll = random();
  if (roll < 0.35)
    return {
      form: "one key",
      sql: `SELECT ${list} FROM t WHERE id = ${String(id)}`,
      want: project(rows.filter((row) => row.id === id)),
    };
  if (roll < 0.55) {
    const ids = [id, 1 + int(rows.length), 1 + int(rows.length)];
    return {
      form: "several keys",
      sql: `SELECT ${list} FROM t WHERE id IN (${ids.join(", ")}) ORDER BY id DESC`,
      want: project(rows.filter((row) => ids.includes(row.id)).reverse()),
    };
  }
  if (roll < 0.7) {
    const to = id + int(12);
    return {
      form: "a range of keys",
      sql: `SELECT ${list} FROM t WHERE id BETWEEN ${String(id)} AND ${String(to)} ORDER BY id`,
      want: project(rows.filter((row) => row.id >= id && row.id <= to)),
    };
  }
  const k = int(97);
  if (roll < 0.85)
    return {
      form: "a second index",
      sql: `SELECT ${list} FROM t WHERE k = ${String(k)} ORDER BY id`,
      want: project(rows.filter((row) => row.k === k)),
    };
  if (roll < 0.93) {
    const tag = `tag-${String(int(5))}`;
    return {
      form: "a scan",
      sql: `SELECT ${list} FROM t WHERE tag = '${tag}' ORDER BY s, id LIMIT 7`,
      want: project(
        rows
          .filter((row) => row.tag === tag)
          .sort((a, b) => (a.s < b.s ? -1 : a.s > b.s ? 1 : a.id - b.id))
          .slice(0, 7),
      ),
    };
  }
  return {
    form: "a join",
    sql: `SELECT a.s AS s, b.id AS id FROM t a JOIN t b ON b.id = a.id WHERE a.k = ${String(k)} ORDER BY b.id`,
    want: rows.filter((row) => row.k === k).map(({ s, id: own }) => ({ s, id: own })),
  };
}

for (const seed of seedsFor("next-concurrent-reads", [7301, 7302, 7303, 7304]))
  it(`each statement returns its own rows (seed ${String(seed)})`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed);
    const rows: Row[] = Array.from({ length: GROUPS * GROUP_ROWS }, (_, i) => ({
      id: i + 1,
      k: Math.floor(random() * 97),
      n: random() < 0.3 ? null : Math.floor(random() * 1e6),
      s: `${String(Math.floor(random() * 1e9))}-${"s".repeat(1 + (i % 60))}`,
      tag: `tag-${String(Math.floor(random() * 5))}`,
    }));
    const core = await new StorageCore(GROUP_ROWS, { merges: { mode: "off" } }).open();
    try {
      await core.execute(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, k INTEGER NOT NULL, n INTEGER, s TEXT NOT NULL, tag TEXT NOT NULL)",
      );
      await core.execute("CREATE INDEX t_k ON t (k)");
      for (let g = 0; g < GROUPS; g++)
        await core.writeBatch(
          "insertBatch",
          "t",
          rows.slice(g * GROUP_ROWS, (g + 1) * GROUP_ROWS).map((row) => ({ ...row })),
        );
      await core.harness.path.recycleLog();
      await core.harness.path.quiesce();
      for (let round = 0; round < 12; round++) {
        // Nothing is cached after this, so the statements below wait for storage in between.
        await core.reopen();
        const governor = new Governor((random() < 0.5 ? 256 : 48) * MIB);
        const cases = Array.from({ length: 4 + Math.floor(random() * 20) }, () =>
          generate(random, rows),
        );
        let running = 0;
        const results = await Promise.all(
          cases.map(async ({ sql }) => {
            if (++running > 1) reach.reach("beside another");
            const result = await core.execute(sql, [], undefined, governor);
            running--;
            if (result.kind !== "rows" || !("batches" in result)) throw new Error("Expected rows");
            return oracleRows(result);
          }),
        );
        for (const [at, { form, sql, want }] of cases.entries()) {
          expect(results[at], `round ${String(round)}: ${sql}`).toEqual(want);
          if (want.length > 0) reach.reach(form);
        }
        expect(governor.usedBytes).toBe(0);
      }
    } finally {
      await core.close();
    }
  });

afterAll(() => {
  reach.assertReached();
});
