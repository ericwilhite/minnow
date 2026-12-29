/**
 * Primary keys that a MERGE changes, gives up and hands to other rows, and the old keys afterwards.
 *
 * Law: a MERGE ends as the same work in statements of their own does (docs, sql/changing-keys.mdx and
 * sql/dml.mdx): the DELETE, the INSERT, and one UPDATE that gives every row its key. Rows, children,
 * grandchildren, what triggers saw, where each old key leads and whether it may be inserted are the
 * same. One case is refused with 0A000 and changes nothing: a key that goes from a deleted row to
 * another one while children of the deleted row have to be found by it.
 *
 * Generated: rounds of MERGE over one database, so keys that were given up before come back; keys
 * that go from deleted and from changed rows to changed and to new ones; children with the reference
 * beside their key or in it, with a grandchild that references that key; every ON DELETE that finds
 * children; triggers; retention 0; each of the engine's three ways.
 *
 * Limits: the other statements insert under spare keys first, which are not asked for. NO ACTION and
 * RESTRICT refuse the DELETE by itself, so they are pinned below. No table references itself.
 */
import { afterAll, afterEach, describe, expect, it, vi } from "vitest";
import { createReach, MERGE_REKEY_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/database.js";
import { rowHooksTuning } from "../owner/row-trigger-hooks.js";
import { triggerBatchTuning } from "../owner/trigger-batches.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";

vi.setConfig({ testTimeout: heavyTestTimeout(120_000) });

const WAYS = ["as it chooses", "row by row", "native commands"] as const;
const use = (way: (typeof WAYS)[number]): void => {
  triggerBatchTuning.enabled = way === "as it chooses";
  rowHooksTuning.enabled = way !== "native commands";
};
afterEach(() => {
  use("as it chooses");
});

const reach = createReach("merge rekeys", MERGE_REKEY_REACH);
afterAll(() => {
  reach.assertReached();
});

/** Undoes a transaction that went well. */
class Undone extends Error {}
/** "ok" or the SQLSTATE of the refusal. Any other error is a fault, also where both sides have it. */
const stateOf = async (work: Promise<unknown>): Promise<string> => {
  try {
    await work;
  } catch (error) {
    if (error instanceof Undone) return "ok";
    const { sqlState } = error as { sqlState?: unknown };
    if (typeof sqlState !== "string" || sqlState.startsWith("XX")) throw error;
    return sqlState;
  }
  return "ok";
};
const sorted = async (db: MinnowDatabase, sql: string): Promise<string[]> =>
  (await db.query(sql))
    .tuples()
    .map((row) => JSON.stringify(row))
    .sort();

const ACTIONS = ["CASCADE", "SET NULL", "SET DEFAULT"] as const;
const REFERENCES = ["left out", "CASCADE", "NOT ENFORCED"] as const;
/** The parent that no statement touches: the default of the references. */
const KEPT = 7;

interface Round {
  readonly deleted: readonly number[];
  readonly changed: ReadonlyArray<readonly [from: number, to: number]>;
  readonly added: ReadonlyArray<readonly [key: number, value: number]>;
}

const mergeOf = ({ deleted, changed, added }: Round): string => {
  const source = [
    ...deleted.map((id) => [id, 0, 0]),
    ...changed.map(([from, to]) => [from, to, 0]),
    ...added.map(([key, value]) => [-value, key, value]),
  ];
  return `MERGE INTO p USING (VALUES ${source.map((row) => `(${row.join(", ")})`).join(", ")}) s(old, new, v)
    ON p.id + 0 = s.old
    WHEN MATCHED AND s.new = 0 THEN DELETE
    WHEN MATCHED THEN UPDATE SET id = s.new
    WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.new, s.v)`;
};
/** The same work in statements of their own. */
const apartOf = ({ deleted, changed, added }: Round): string[] => {
  const moves = [...changed, ...added.map(([key, value]) => [1_000_000 + value, key] as const)];
  return [
    ...(deleted.length > 0 ? [`DELETE FROM p WHERE id + 0 IN (${deleted.join(", ")})`] : []),
    ...added.map(
      ([, value]) => `INSERT INTO p VALUES (${String(1_000_000 + value)}, ${String(value)})`,
    ),
    ...(moves.length > 0
      ? [
          `UPDATE p SET id = CASE id ${moves.map(([from, to]) => `WHEN ${String(from)} THEN ${String(to)}`).join(" ")} END
           WHERE id + 0 IN (${moves.map(([from]) => String(from)).join(", ")})`,
        ]
      : []),
  ];
};

describe.each(seedsFor("next-merge-rekey", [0x5e01, 0x5e02, 0x5e03, 0x5e04]))("seed %i", (seed) => {
  it.each(WAYS)("a MERGE ends as its parts do: %s", async (way) => {
    const random = mulberry32(seed);
    const pick = (n: number): number => Math.floor(random() * n);
    const chance = (p: number): boolean => random() < p;
    const one = <T>(values: readonly T[]): T => values[pick(values.length)] as T;

    for (let history = 0; history < 12; history++) {
      reach.beginHistory();
      const inKey = chance(0.5);
      const reference = one(REFERENCES);
      const action = inKey ? "CASCADE" : one(ACTIONS);
      const isOff = chance(0.15);
      const hears = chance(0.5);
      const clause =
        reference === "NOT ENFORCED"
          ? // It follows its row, whatever its ON UPDATE says.
            `${one(["ON UPDATE RESTRICT ", "ON UPDATE CASCADE "])}NOT ENFORCED`
          : `ON DELETE ${action}${reference === "CASCADE" ? " ON UPDATE CASCADE" : ""}`;
      const setup = [
        "CREATE TABLE p (id INT PRIMARY KEY, v INT)",
        "CREATE TABLE log (what TEXT, n INT, o INT, r INT)",
        ...(inKey
          ? [
              `CREATE TABLE c (n INT, r INT REFERENCES p (id) ${clause}, PRIMARY KEY (r, n))`,
              `CREATE TABLE g (n INT PRIMARY KEY, r INT, m INT, FOREIGN KEY (r, m) REFERENCES c (r, n) ON DELETE CASCADE${chance(0.5) ? " ON UPDATE CASCADE" : ""})`,
            ]
          : [
              `CREATE TABLE c (n INT PRIMARY KEY, r INT DEFAULT ${String(KEPT)} REFERENCES p (id) ${clause})`,
            ]),
        ...(hears
          ? [
              `CREATE TRIGGER moved AFTER UPDATE ON c FOR EACH ROW BEGIN
                 INSERT INTO log VALUES ('c', NEW.n, OLD.r, NEW.r); END`,
              `CREATE TRIGGER gone AFTER DELETE ON c FOR EACH ROW BEGIN
                 INSERT INTO log VALUES ('gone', OLD.n, OLD.r, NULL); END`,
            ]
          : []),
        ...(inKey && hears
          ? [
              `CREATE TRIGGER below AFTER UPDATE ON g FOR EACH ROW BEGIN
                 INSERT INTO log VALUES ('g', NEW.n, OLD.r, NEW.r); END`,
            ]
          : []),
        `INSERT INTO p SELECT n, n FROM generate_series(1, ${String(KEPT)}) s(n)`,
        `INSERT INTO c (n, r) VALUES ${Array.from({ length: 6 }, (_, n) => `(${String(n)}, ${String(1 + pick(KEPT))})`).join(", ")}`,
        ...(inKey ? ["INSERT INTO g SELECT n + 10, r, n FROM c WHERE n < 5"] : []),
      ];
      const open = async (): Promise<MinnowDatabase> => {
        const db = await MinnowDatabase.open({
          backend: new MemoryBackend(),
          ...(isOff ? { keyForwardRetentionMs: 0 } : {}),
        });
        for (const sql of setup) await db.execute(sql);
        return db;
      };
      const merged = await open();
      const apart = await open();
      const named = new Set(Array.from({ length: KEPT }, (_, n) => n + 1));
      let fresh = 100;
      const told = [...setup];
      try {
        for (let round = 0; round < 4; round++) {
          const live = (await apart.query("SELECT id FROM p WHERE v <> 7 ORDER BY id"))
            .tuples()
            .map(([id]) => Number(id))
            .sort(() => random() - 0.5);
          const deleted = live.splice(0, pick(3));
          const leaving = live.splice(0, pick(4));
          const free = [...deleted, ...leaving];
          const next = (): number => {
            const [key] = chance(0.6) ? free.splice(pick(free.length), 1) : [];
            return key ?? (chance(0.15) ? one([...named]) : fresh++);
          };
          const changed = leaving.map((from) => [from, next()] as const);
          const added = Array.from({ length: pick(3) }, () => [next(), fresh++] as const);
          const work = { deleted, changed, added };
          if (free.length === 0 && deleted.length + changed.length + added.length === 0) continue;
          for (const [, to] of changed) named.add(to);
          for (const [to] of added) named.add(to);

          const taken = [...changed.map(([, to]) => to), ...added.map(([to]) => to)];
          const childOf = async (key: number): Promise<boolean> =>
            (await apart.query(`SELECT n FROM c WHERE r + 0 = ${String(key)}`)).rowCount > 0;
          let isSought = false;
          for (const key of deleted)
            isSought ||=
              reference !== "NOT ENFORCED" && taken.includes(key) && (await childOf(key));
          const children = await Promise.all([...deleted, ...leaving].map(childOf));

          const sql = mergeOf(work);
          told.push(sql);
          const about = (what: string): string =>
            `${what}, ${way}, seed ${String(seed)} history ${String(history)}${isOff ? " retention 0" : ""}\n${told.join(";\n")}`;
          use(way);
          const state = await stateOf(merged.execute(sql));
          const expected = await stateOf(
            apart.transaction(async (tx) => {
              for (const statement of apartOf(work)) await tx.execute(statement);
              if (state !== "ok") throw new Undone();
            }),
          );
          if (isSought && state === "0A000") reach.reach("refused");
          else expect(state, about("state")).toBe(expected);

          const keys = [...named];
          const seen = async (db: MinnowDatabase) => {
            const list = keys.map(String).join(", ");
            const inserts: string[] = [];
            const found: string[][] = [];
            for (const key of keys) {
              found.push(await sorted(db, `SELECT id, v FROM p WHERE id = ${String(key)}`));
              found.push(await sorted(db, `SELECT r, n FROM c WHERE r = ${String(key)}`));
              if (inKey)
                for (const n of [0, 1])
                  found.push(
                    await sorted(
                      db,
                      `SELECT r, n FROM c WHERE r = ${String(key)} AND n = ${String(n)}`,
                    ),
                  );
              inserts.push(
                await stateOf(
                  db.transaction(async (tx) => {
                    await tx.execute(`INSERT INTO p VALUES (${String(key)}, 0)`);
                    throw new Undone();
                  }),
                ),
              );
            }
            return {
              p: await sorted(db, "SELECT * FROM p"),
              c: await sorted(db, "SELECT * FROM c"),
              g: inKey ? await sorted(db, "SELECT * FROM g") : [],
              log: await sorted(db, "SELECT * FROM log"),
              keys: await db.resolveKeys("p", keys),
              childKeys: inKey
                ? await db.resolveKeys(
                    "c",
                    keys.flatMap((key) => [0, 1, 2, 3].map((n) => [key, n])),
                  )
                : [],
              listed: await sorted(db, `SELECT id FROM p WHERE id IN (${list})`),
              found,
              inserts,
            };
          };
          expect(await seen(merged), about(state)).toEqual(await seen(apart));
          expect(await merged.checkIntegrity(), about("integrity")).toMatchObject({
            ok: true,
            brokenKeyForwards: [],
          });

          if (state !== "ok") {
            if (state.startsWith("23")) reach.reach("refused with 23");
            continue;
          }
          const withChildren = children.includes(true);
          reach.reach(way);
          if (withChildren)
            reach.reach(
              inKey
                ? `reference in the key, ${reference}`
                : reference === "NOT ENFORCED"
                  ? reference
                  : `${action}, ${reference}`,
            );
          if (isOff) reach.reach("retention 0");
          if (hears && withChildren) reach.reach("a trigger on the children");
          if (hears && clause.includes("RESTRICT") && children.slice(deleted.length).includes(true))
            reach.reach("a trigger, NOT ENFORCED with RESTRICT");
          for (const [from, to] of changed) {
            if (deleted.includes(to)) reach.reach("a deleted key goes to a changed row");
            else if (leaving.includes(to) && to !== from)
              reach.reach("a changed key goes to a changed row");
          }
          for (const [to] of added)
            if (deleted.includes(to)) reach.reach("a deleted key goes to a new row");
            else if (leaving.includes(to)) reach.reach("a changed key goes to a new row");
          if (round > 0) reach.reach("a later round");
        }
      } finally {
        await merged.close();
        await apart.close();
      }
    }
  });
});

describe.each(WAYS)("MERGE beside a reference without an action, %s", (way) => {
  /** Row 1 is deleted, row 2 takes its key, and each has a child. */
  const handOver = async (onDelete: string) => {
    use(way);
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    await db.execute("CREATE TABLE p (id INT PRIMARY KEY, v TEXT)");
    await db.execute(
      `CREATE TABLE c (id INT PRIMARY KEY, pid INT REFERENCES p (id) ON DELETE ${onDelete})`,
    );
    await db.execute("INSERT INTO p VALUES (1, 'one'), (2, 'two')");
    await db.execute("INSERT INTO c VALUES (10, 1), (20, 2)");
    const state = await stateOf(
      db.execute(
        `MERGE INTO p USING (VALUES (1, 0), (2, 1)) AS s (k, t) ON p.id = s.k
         WHEN MATCHED AND s.t = 0 THEN DELETE WHEN MATCHED THEN UPDATE SET id = s.t`,
      ),
    );
    const seen = {
      state,
      p: (await db.query("SELECT id, v FROM p ORDER BY id")).tuples(),
      c: (await db.query("SELECT id, pid FROM c ORDER BY id")).tuples(),
      keys: await db.resolveKeys("p", [1, 2]),
    };
    await db.close();
    return seen;
  };

  // PostgreSQL checks NO ACTION at the end of the statement, where key 1 has a row again.
  it("NO ACTION: the children find the row that took the key", async () => {
    expect(await handOver("NO ACTION")).toEqual({
      state: "ok",
      p: [[1, "two"]],
      c: [
        [10, 1],
        [20, 1],
      ],
      keys: [1, 1],
    });
  });

  it("RESTRICT: refused, and nothing has changed", async () => {
    const { state, ...rest } = await handOver("RESTRICT");
    expect(state).toMatch(/^23/u);
    expect(rest).toEqual({
      p: [
        [1, "one"],
        [2, "two"],
      ],
      c: [
        [10, 1],
        [20, 2],
      ],
      keys: [1, 2],
    });
  });
});
