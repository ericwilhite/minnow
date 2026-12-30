/**
 * `db.update()` with a key listed twice.
 *
 * Law (docs/engine/index.mdx, "Missing and repeated keys"): when two rows of one `db.update()` have
 * keys that SQL holds equal and that name a stored row, the call fails with the `TypeError` of
 * `typedTable().update()` and changes nothing. A key that no row has changes nothing.
 */
import fc from "fast-check";
import { afterAll, expect, it } from "vitest";
import { createReach } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { BATCH_ROWS } from "../vector/vector.js";
import { MinnowDatabase } from "../owner/database.js";
import type { SqlExecutor } from "../owner/api.js";
import { MemoryBackend } from "../storage/memory-store.js";

const STORED = 5_000;
/** Each type's key number `k`, in two spellings that SQL holds equal. */
const KEYS = {
  INTEGER: { sql: "g", spell: (k: number) => k },
  TEXT: { sql: "'k'||g", spell: (k: number) => `k${String(k)}` },
  "NUMERIC(12,2)": {
    sql: "g",
    spell: (k: number, other: boolean) => `${String(k)}.${other ? "0" : "00"}`,
  },
  UUID: {
    sql: "('00000000-0000-4000-abcd-'||lpad(g::text,12,'0'))::uuid",
    spell: (k: number, other: boolean) => {
      const text = `00000000-0000-4000-abcd-${String(k).padStart(12, "0")}`;
      return other ? text.toUpperCase() : text;
    },
  },
} as const;
type KeyType = keyof typeof KEYS;
const types = Object.keys(KEYS) as KeyType[];

const reach = createReach("a repeated key in db.update()", [
  ...types.map((type) => `${type} refused` as const),
  "equal in another spelling",
  "repeat far from the first",
  "missing key twice",
  "no repeat",
  "returning",
  "columns",
  "trigger",
  "transaction",
]);
afterAll(() => reach.assertReached());

it.each(seedsFor("next-repeated-update-key", [0x2e91, 0x2e92]))(
  "refuses a stored row named twice and changes nothing (seed %i)",
  async (seed) => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      for (const [n, type] of types.entries())
        for (const trigger of [false, true]) {
          const name = `t${String(n)}${trigger ? "_tr" : ""}`;
          await db.execute(`CREATE TABLE ${name}(id ${type} PRIMARY KEY,n INT,v INT)`);
          await db.execute(
            `INSERT INTO ${name} SELECT ${KEYS[type].sql},g,0 FROM generate_series(1,${String(STORED)}) x(g)`,
          );
          if (!trigger) continue;
          await db.execute(`CREATE TABLE ${name}_log(id INT)`);
          await db.execute(
            `CREATE TRIGGER ${name}_t AFTER UPDATE ON ${name} FOR EACH ROW BEGIN INSERT INTO ${name}_log VALUES (NEW.v); END`,
          );
        }
      for (const [n, type] of types.entries())
        await fc.assert(
          fc.asyncProperty(
            fc.record({
              rows: fc.oneof(
                fc.integer({ min: 1, max: 12 }),
                fc.integer({ min: 100, max: 1_000 }),
                fc.integer({ min: 2_100, max: 4_800 }),
              ),
              start: fc.integer({ min: 1, max: STORED }),
              /** The key repeated last: one of the batch, a missing key, or none. */
              repeat: fc.constantFrom("stored", "stored", "missing", "none"),
              at: fc.oneof(fc.constant(0), fc.nat()),
              other: fc.boolean(),
              returning: fc.boolean(),
              columns: fc.boolean(),
              trigger: fc.boolean(),
              transaction: fc.boolean(),
            }),
            async (c) => {
              reach.beginHistory();
              const table = `t${String(n)}${c.trigger ? "_tr" : ""}`;
              const rows = c.trigger ? Math.min(c.rows, 300) : c.rows;
              const keys = Array.from({ length: rows }, (_, i) => 1 + ((c.start + i) % STORED));
              const at = c.at % rows;
              const spelled = keys.map((k) => KEYS[type].spell(k, false));
              if (c.repeat === "stored") spelled.push(KEYS[type].spell(keys[at] ?? 1, c.other));
              if (c.repeat === "missing")
                for (const other of [false, c.other])
                  spelled.push(KEYS[type].spell(STORED + 7, other));
              const v = spelled.map((_, i) => i + 1);
              const input = c.columns
                ? { columns: { id: spelled, v } }
                : spelled.map((id, i) => ({ id, v: i + 1 }));
              const state = async () =>
                (
                  await db.query(
                    `SELECT count(*) c,sum(v) s,sum(n::bigint*v)::text p FROM ${table}`,
                  )
                ).rows();
              await db.execute(`UPDATE ${table} SET v=0`);
              const before = await state();
              const update = (on: SqlExecutor) =>
                on.update(table, input, c.returning ? { returning: ["n", "v"] } : {});
              const run = c.transaction ? db.transaction(update) : update(db);
              if (c.repeat === "stored") {
                await expect(run).rejects.toThrow(
                  new TypeError(
                    `Duplicate key in update: two rows address the same row of ${table}`,
                  ),
                );
                expect(await state()).toEqual(before);
                reach.reach(`${type} refused`);
                if (c.other && KEYS[type].spell(1, true) !== KEYS[type].spell(1, false))
                  reach.reach("equal in another spelling");
                if (rows - at > BATCH_ROWS) reach.reach("repeat far from the first");
              } else {
                const result = await run;
                expect(result.affectedRows).toBe(rows);
                if (c.returning)
                  expect(
                    result
                      .rows()
                      .map((row) => `${String(row.n)}:${String(row.v)}`)
                      .sort(),
                  ).toEqual(keys.map((k, i) => `${String(k)}:${String(i + 1)}`).sort());
                expect(await state()).toEqual([
                  {
                    c: STORED,
                    s: (rows * (rows + 1)) / 2,
                    p: String(keys.reduce((sum, k, i) => sum + k * (i + 1), 0)),
                  },
                ]);
                reach.reach(c.repeat === "missing" ? "missing key twice" : "no repeat");
              }
              if (c.returning) reach.reach("returning");
              if (c.columns) reach.reach("columns");
              if (c.trigger) reach.reach("trigger");
              if (c.transaction) reach.reach("transaction");
            },
          ),
          { seed, numRuns: 24, endOnFailure: true },
        );
    } finally {
      await db.close();
    }
  },
  60_000,
);
