/**
 * One column of a child row that foreign-key actions reach over two paths, against PostgreSQL (PGlite).
 *
 * Law: PostgreSQL runs the actions of an UPDATE row by row, and each finds the children by the old key,
 * as the actions before it left them. So Minnow ends with the rows of PostgreSQL, or refuses the
 * statement with 0A000 and changes nothing. It may refuse only where several rows change their keys and
 * the order could tell: an action on the paths writes something else than the key, the paths start
 * from two columns, or a row takes the key that another one had. `mayRefuse` says so from the
 * generated tables, not from the engine's own code. A single changed row is never refused.
 *
 * Generated: r gives a and b their keys, b also through a. c references two or three of r, a and b
 * over one column, UNIQUE or not, alone or with a second one, and d references c and one of the tables
 * above it. Each key has any ON UPDATE mode or none. One to three rows of r change, to new keys, to
 * keys that others leave, or in a circle; by UPDATE or MERGE, with triggers or without, each of the
 * engine's three ways.
 *
 * PostgreSQL checks unique keys row by row, so it accepts a key passed along in one order of the rows
 * only, and a circle in none. Minnow has to end as PostgreSQL does in one of the orders it accepts, and
 * after a circle as PostgreSQL does through free keys.
 *
 * Limits: an action that only asks (NO ACTION, RESTRICT) may find a child before or after its other key
 * has moved it, and a UNIQUE t may be written by two rows for a while. So where several rows change, and
 * a key is passed along or only some of the keys have a clause (one without moves its rows for all rows
 * of r at once), such an action can refuse a statement that PostgreSQL accepts in one order of the rows,
 * with the error of that rule, or accept one that PostgreSQL refuses. Then the rows are those that
 * PostgreSQL has without that key, and its references hold.
 * And a key of d without a clause moves the rows of d for all rows of r at once: where a key above it has
 * CASCADE and acts row by row, the parent in c of a later row has not moved yet (23503). The same goes
 * for c where b is below a. PostgreSQL has it with one row, where c is three steps below r: Minnow checks
 * references later and may accept it.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { createReach, CROSSED_KEYS_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
import {
  inMinnow,
  minnowRuns,
  postgresRuns,
  run,
  trigger,
  WAYS,
  withoutClause,
  type Rows,
  type Text,
} from "./referential-ways.test-support.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { MinnowDatabase } from "../owner/database.js";

vi.setConfig({ testTimeout: heavyTestTimeout(240_000) });

const reach = createReach("foreign-key actions that meet in one column", CROSSED_KEYS_REACH);
let pg: PGlite;
beforeAll(async () => {
  pg = await PGlite.create();
  // PostgreSQL then changes the rows of r in the order in which they were inserted.
  await pg.exec("SET enable_indexscan = off; SET enable_bitmapscan = off");
}, 60_000);
afterAll(async () => {
  await pg.close();
  reach.assertReached();
});
afterEach(() => {
  run("as it chooses");
});

const ACTIONS = ["CASCADE", "SET NULL", "SET DEFAULT", "NO ACTION", "RESTRICT"] as const;
type Action = (typeof ACTIONS)[number] | null;
interface Key {
  readonly table: string;
  readonly columns: string;
  /** The parent table, and the column of it that t references. */
  readonly parent: string;
  readonly column: string;
  readonly action: Action;
}
const orders = <T>(values: readonly T[]): T[][] =>
  values.length < 2
    ? [[...values]]
    : values.flatMap((value, n) =>
        orders([...values.slice(0, n), ...values.slice(n + 1)]).map((rest) => [value, ...rest]),
      );
const tuple = (row: ReadonlyArray<number | null>): string =>
  `(${row.map((value) => String(value ?? "NULL")).join(", ")})`;

const isMoving = ({ action }: Key): boolean => action === null || action === "CASCADE";
const isAsking = ({ action }: Key): boolean => action === "NO ACTION" || action === "RESTRICT";

/** Whether each reference by a key holds, and a child that did not change has the parent row it had. */
function referencesHold(
  key: Key,
  before: readonly Rows[],
  after: readonly Rows[],
  tables: readonly string[],
) {
  const at = (column: string): number =>
    column === "k" ? 1 : column === "u" ? 2 : ["id", "t", "m", "n"].indexOf(column);
  const own = key.columns.split(", ").map(at);
  const theirs = [at(key.column), at(key.parent === "c" ? "id" : "m")];
  const parentOf = (child: readonly unknown[], rows: readonly Rows[]): unknown =>
    rows[tables.indexOf(key.parent)]?.find((parent) =>
      own.every((column, n) => child[column] === parent[theirs[n] ?? 0]),
    )?.[0];
  const table = tables.indexOf(key.table);
  return after[table]?.every((child) => {
    if (own.some((column) => child[column] === null)) return true;
    const parent = parentOf(child, after);
    const was = before[table]?.find(([id]) => id === child[0]) ?? [];
    const isMoved = own.some((column) => child[column] !== was[column]);
    return parent !== undefined && (isMoved || parent === parentOf(was, before));
  });
}

/** A path from a changed column of r to the column t of a table: the keys on it. */
interface Path {
  readonly from: string;
  readonly keys: readonly Key[];
}
const pathsTo = (table: string, keys: readonly Key[], changed: readonly string[]): Path[] =>
  keys
    .filter((key) => key.table === table && !isAsking(key))
    .flatMap((key) => {
      if (key.parent === "r")
        return changed.includes(key.column) ? [{ from: key.column, keys: [key] }] : [];
      return pathsTo(key.parent, keys, changed).map((path) => ({
        from: path.from,
        keys: [...path.keys, key],
      }));
    });
/** Whether the order in which several rows change could tell. */
const mayRefuse = (
  keys: readonly Key[],
  changed: readonly string[],
  passed: readonly string[],
): boolean =>
  ["a", "b", "c", "d"].some((table) => {
    const paths = pathsTo(table, keys, changed);
    return paths.some((one) =>
      paths.some((other) => {
        const above = one.keys.slice(0, -1);
        const isOnePath =
          one.keys.at(-1) === other.keys.at(-1) ||
          (one.keys.length === other.keys.length && above.every((key, n) => key === other.keys[n]));
        return (
          !isOnePath &&
          (one.from !== other.from ||
            ![...one.keys, ...other.keys].every(isMoving) ||
            passed.includes(one.from))
        );
      }),
    );
  });

describe.each(seedsFor("next-crossed-keys", [0x6d01, 0x6d02, 0x6d03]))("seed %i", (seed) => {
  it.each([0, 1, 2, 3])("paths that meet in one column (part %i)", async (part) => {
    const random = mulberry32(seed + part * 0x10000);
    const pick = (n: number): number => Math.floor(random() * n);
    const chance = (p: number): boolean => random() < p;
    const one = <T>(values: readonly T[]): T => values[pick(values.length)] as T;
    const mixed = <T>(values: readonly T[]): T[] => one(orders(values));

    for (let history = 0; history < 25; history++) {
      reach.beginHistory();
      const calm = chance(0.5);
      const second = chance(0.2) ? "u" : "k";
      const keys: Key[] = [];
      const add = (table: string, columns: string, parent: string, column: string): void => {
        const action = chance(0.5) ? null : calm || chance(0.3) ? "CASCADE" : one(ACTIONS);
        keys.push({ table, columns, parent, column, action });
      };
      add("a", "t", "r", "k");
      if (chance(0.3)) add("b", "t", "a", "t");
      else add("b", "t", "r", second);
      const above = [
        ["t", "r", "k"],
        ["t", "a", "t"],
        ["t, m", "a", "t"],
        ["t", "b", "t"],
        ["t, n", "b", "t"],
      ] as const;
      for (const [columns, parent, column] of mixed(above).slice(0, 2 + pick(2)))
        add("c", columns, parent, column);
      const isUnique = chance(0.3);
      const isDeep = chance(0.35);
      if (isDeep) {
        const toChild = [isUnique ? "t" : "t, m", "c", "t"] as const;
        for (const [columns, parent, column] of mixed([toChild, one(above)] as const))
          add("d", columns === "t, n" ? "t, m" : columns, parent, column);
      }

      const ids = [1, 2, 3];
      const values = [10, 20, 30];
      const k = mixed(values);
      const u = second === "u" ? mixed(values) : k;
      const changing = mixed(ids).slice(0, 1 + pick(3));
      const how = one(["new", "new", "passed", "circle"] as const);
      const move = (was: readonly number[]): number[] =>
        was.map((value, n) => {
          const at = changing.indexOf(n + 1);
          if (at < 0) return value;
          const from = changing[at - 1] ?? (how === "circle" ? changing.at(-1) : undefined);
          return how === "new" || from === undefined ? 1000 + (n + 1) * 10 : (was[from - 1] ?? 0);
        });
      const nextK = move(k);
      const nextU = second === "u" && chance(0.7) ? move(u) : u;
      const rows = ids.filter((_, n) => nextK[n] !== k[n] || nextU[n] !== u[n]);
      if (rows.length === 0) continue;
      const sets = (
        [
          ["k", k, nextK],
          ["u", u, nextU],
        ] as const
      ).filter(([, was, is]) => was.some((value, n) => value !== is[n]));
      const changed: readonly string[] = sets.map(([name]) => name);
      const passed = sets.flatMap(([name, was, is]) =>
        is.some((value, n) => value !== was[n] && was.includes(value)) ? [name] : [],
      );
      /** A row can take a value only after the row that has it. */
      const possible = orders(ids).filter((order) =>
        sets.every(([, was, is]) =>
          is.every((value, taker) => {
            const holder = was.indexOf(value);
            return holder < 0 || order.indexOf(holder + 1) <= order.indexOf(taker + 1);
          }),
        ),
      );

      const acts = (key: Key): boolean =>
        !isAsking(key) &&
        (key.parent === "r"
          ? changed.includes(key.column)
          : pathsTo(key.parent, keys, changed).length > 0);
      const table = (name: string, columns: string, has: (key: Key) => boolean): Text => {
        const text = (postgres: boolean): string =>
          `CREATE TABLE ${name} (id INT PRIMARY KEY, t INT DEFAULT 40, ${[
            columns,
            ...keys
              .filter((key) => key.table === name && has(key))
              .map(({ columns: own, parent, column, action }, n) => {
                // Where a pair is referenced, its second column is m, and the id in c.
                const pair = own === "t" ? "" : parent === "c" ? ", id" : ", m";
                const clause = action ?? (postgres ? "CASCADE" : null);
                return `CONSTRAINT ${name}${String(n)} FOREIGN KEY (${own}) REFERENCES ${parent} (${column}${pair})${clause === null ? "" : ` ON UPDATE ${clause}`}`;
              }),
          ].join(", ")})`;
        return [text(false), text(true)];
      };
      const held = mixed(values);
      const children = Array.from({ length: 1 + pick(isUnique ? 3 : 4) }, (_, n) => {
        const t = chance(0.1) ? null : isUnique ? (held[n] ?? null) : one(values);
        return [n + 1, t, chance(0.15) ? null : 1, chance(0.15) ? null : 1] as const;
      });
      const heard = chance(0.3) ? one(["r", "a", "c"]) : null;
      const value = heard === "r" ? "k" : "t";
      // A pair of a or b has m = 1: d takes its only child of c that has the ID 1.
      const isPair = keys.some(
        (key) => key.table === "d" && key.columns !== "t" && key.parent !== "c",
      );
      const setup = (order: readonly number[], has: (key: Key) => boolean = () => true): Text[] => [
        "CREATE TABLE r (id INT PRIMARY KEY, k INT UNIQUE, u INT UNIQUE)",
        table("a", "m INT, UNIQUE (t), UNIQUE (t, m)", has),
        table("b", "m INT, UNIQUE (t), UNIQUE (t, m)", has),
        table("c", `m INT, n INT, UNIQUE (t, id)${isUnique ? ", UNIQUE (t)" : ""}`, has),
        ...(isDeep ? [table("d", "m INT", has)] : []),
        `INSERT INTO r VALUES ${[...order.map((id) => tuple([id, k[id - 1] ?? 0, u[id - 1] ?? 0])), "(4, 40, 40)"].join(", ")}`,
        "INSERT INTO a SELECT id, k, 1 FROM r",
        `INSERT INTO b SELECT id, ${second}, 1 FROM r`,
        `INSERT INTO c VALUES ${children.map(tuple).join(", ")}`,
        ...(isDeep
          ? [`INSERT INTO d SELECT id, t, id FROM c${isPair ? " WHERE id = 1" : ""}`]
          : []),
        "CREATE TABLE log (id INT, o INT, n INT)",
        ...(heard === null
          ? []
          : [
              trigger(
                "zz",
                `AFTER UPDATE ON ${heard}`,
                `INSERT INTO log VALUES (OLD.id, OLD.${value}, NEW.${value})`,
              ),
            ]),
      ];
      const byRow = (next: readonly number[]): string =>
        `CASE id ${rows.map((id) => `WHEN ${String(id)} THEN ${String(next[id - 1])}`).join(" ")} END`;
      const update = `UPDATE r SET ${sets.map(([name, , next]) => `${name} = ${byRow(next)}`).join(", ")} WHERE id IN (${rows.join(", ")})`;
      const merge = `MERGE INTO r USING (VALUES ${rows.map((id) => tuple([id, nextK[id - 1] ?? 0, nextU[id - 1] ?? 0])).join(", ")}) s(i, k, u) ON r.id = s.i WHEN MATCHED THEN UPDATE SET ${changed.map((name) => `${name} = s.${name}`).join(", ")}`;
      const sql = chance(0.7) ? update : merge;
      const tables = ["r", "a", "b", "c", ...(isDeep ? ["d"] : []), "log"];

      const several = rows.length > 1;
      const isRefused = several && mayRefuse(keys, changed, passed);
      const isCircle = possible.length === 0;
      const expected = [];
      for (const order of isCircle ? [] : passed.length > 0 ? possible : [ids])
        expected.push(await postgresRuns(pg, setup(order), update, tables));
      if (isCircle) {
        // (Keys that do nothing here would refuse the free keys.)
        const free = `UPDATE r SET ${changed.map((name) => `${name} = ${name} + 5000`).join(", ")} WHERE id IN (${rows.join(", ")})`;
        const { state, rows: ended } = await postgresRuns(
          pg,
          setup(ids, acts),
          `${free}; ${update}`,
          tables,
        );
        expected.push({ state, rows: ended.slice(0, -1) });
      }
      const asks = keys.some(isAsking);
      const other = keys.find((key) => key.table === "d" && key.parent !== "c");
      if (other !== undefined && expected.every((each) => each.state === "23503"))
        // Minnow may accept it, with the rows that d gets by its key to c alone, if the other key holds.
        for (const order of passed.length > 0 ? possible : [ids]) {
          const byChild = setup(order, (key) => key !== other);
          const ended = await postgresRuns(pg, byChild, update, tables);
          const [parents = [], d = []] = [other.parent, "d"].map(
            (name) => ended.rows[tables.indexOf(name)],
          );
          const holds = d.every(([, t]) => t === null || parents.some(([, key]) => key === t));
          if (ended.state === "ok" && holds) expected.push(ended);
        }
      const moving = keys.filter(acts);
      const isMixed =
        moving.some(({ action }) => action === null) &&
        moving.some(({ action }) => action !== null);
      /** Whether an action that only asks may find the children at another time than in PostgreSQL. */
      const asksApart = several && asks && (isMixed || passed.length > 0);
      if (asksApart && expected.every((each) => each.state.startsWith("23"))) {
        const { rows: before } = await postgresRuns(pg, setup(ids), "SELECT 1", tables);
        for (const order of passed.length > 0 ? possible : [ids]) {
          const without = setup(order, (key) => !isAsking(key));
          const ended = await postgresRuns(pg, without, update, tables);
          const isHeld = keys.every(
            (key) => !isAsking(key) || referencesHold(key, before, ended.rows, tables),
          );
          if (ended.state === "ok" && isHeld) expected.push(ended);
        }
      }
      // The table that r can reach by three keys: d by c, and c where b is below a.
      const late = keys.some((key) => key.table === "b" && key.parent === "a") ? "c" : "d";
      const runsAhead =
        keys.some(({ table: of, action }) => action === null && (of === "d" || of === late)) &&
        keys.some(({ action }) => action === "CASCADE");
      for (const way of WAYS) {
        const { state, before, rows: found } = await minnowRuns(way, setup(ids), sql, tables);
        const about = `${way}, ${state}, PostgreSQL ${expected.map((each) => each.state).join(" or ")}: seed ${String(seed)} part ${String(part)} history ${String(history)}\n${[...setup(ids).map(inMinnow), sql].join(";\n")}`;
        if (state !== "ok") expect(found, about).toEqual(before);
        expect(state === "0A000", about).toBe(isRefused);
        if (isRefused) continue;
        const same = expected.filter((each) => each.state === state);
        if (several && runsAhead && state === "23503") continue;
        if (asksApart && (state === "23503" || state === "23001")) continue;
        if (passed.length > 0 && (asks || isUnique) && state === "23505") continue;
        expect(same.length, about).toBeGreaterThan(0);
        if (state !== "ok") continue;
        const ended = isCircle ? found.slice(0, -1) : found;
        if (!same.some((each) => JSON.stringify(each.rows) === JSON.stringify(ended)))
          expect(ended, about).toEqual(same[0]?.rows);
        if (heard !== null) reach.reach(`a trigger, ${way}`);
      }

      const accepted = expected.some(({ state }) => state === "ok");
      const from = pathsTo("c", keys, changed);
      const isMet = new Set(from.map((path) => path.keys.at(-1))).size > 1;
      if (!accepted || !isMet || !children.some(([, t]) => t !== null)) continue;
      reach.reach(sql === merge ? "MERGE" : "UPDATE");
      if (!several) reach.reach("a single row");
      else if (!isRefused) reach.reach("several rows, one key handed on");
      else if (passed.length > 0)
        reach.reach(isCircle ? "refused: a circle" : "refused: a key is passed along");
      else if (new Set(from.map((path) => path.from)).size > 1) reach.reach("refused: two columns");
      else reach.reach("refused: an action that writes something else");
      if (isDeep) reach.reach("a grandchild");
      if (isUnique) reach.reach("a UNIQUE column");
    }
  });
});

/**
 * The key without a clause moves its rows for both rows of r at once, before the CASCADE reaches the
 * second one. The action of c that only asks then finds the parents of its child in the other order.
 */
describe.each([
  ["a", "b"],
  ["b", "a"],
])("%s has CASCADE, and %s no clause", (cascades, follows) => {
  const TABLES = ["r", "a", "b", "c"];
  const setup = (parents: readonly string[], moves: string, asks: string): Text[] => [
    "CREATE TABLE r (id INT PRIMARY KEY, k INT UNIQUE)",
    ...parents.map((name) =>
      withoutClause(
        (clause) =>
          `CREATE TABLE ${name} (id INT PRIMARY KEY, t INT REFERENCES r (k)${name === cascades ? " ON UPDATE CASCADE" : clause}, m INT, UNIQUE (t, m))`,
      ),
    ),
    `CREATE TABLE c (id INT PRIMARY KEY, t INT, m INT, FOREIGN KEY (t, m) REFERENCES ${moves} (t, m) ON UPDATE CASCADE, FOREIGN KEY (t, m) REFERENCES ${asks} (t, m) ON UPDATE NO ACTION)`,
    "INSERT INTO r VALUES (1, 10), (2, 20)",
    ...parents.map((name) => `INSERT INTO ${name} SELECT id, k, 1 FROM r`),
    "INSERT INTO c VALUES (1, 20, 1)",
  ];
  const asDeclared = [cascades, follows] as const;
  const turned = [follows, cascades] as const;

  it.each([
    ["accepted, where PostgreSQL refuses it", follows, cascades, "ok"],
    ["refused, where PostgreSQL accepts it", cascades, follows, "23503"],
  ])("two rows of r: %s", async (_, moves, asks, state) => {
    const sql = "UPDATE r SET k = k + 100";
    const other = await postgresRuns(pg, setup(turned, moves, asks), sql, TABLES);
    expect(other.state).toBe(state);
    const own = await postgresRuns(pg, setup(asDeclared, moves, asks), sql, TABLES);
    expect(own.state).toBe(state === "ok" ? "23503" : "ok");
    for (const way of WAYS)
      expect(await minnowRuns(way, setup(asDeclared, moves, asks), sql, TABLES), way).toMatchObject(
        other,
      );
  });
  it("one row of r: as in PostgreSQL", async () => {
    for (const [moves, asks] of [asDeclared, turned] as const) {
      const sql = "UPDATE r SET k = k + 100 WHERE id = 2";
      const expected = await postgresRuns(pg, setup(asDeclared, moves, asks), sql, TABLES);
      for (const way of WAYS)
        expect(
          await minnowRuns(way, setup(asDeclared, moves, asks), sql, TABLES),
          way,
        ).toMatchObject(expected);
    }
  });
});

/** t gives a and b their keys; c references a and b by its tenant and a second column, and t itself. */
const tenant = (keys: readonly string[]): Text[] => [
  "CREATE TABLE t (id INT PRIMARY KEY, k INT UNIQUE)",
  ...["a", "b"].map((name) =>
    withoutClause(
      (clause) =>
        `CREATE TABLE ${name} (id INT PRIMARY KEY, t INT REFERENCES t (k)${clause}, m INT, UNIQUE (t, m))`,
    ),
  ),
  withoutClause(
    (clause) =>
      `CREATE TABLE c (id INT PRIMARY KEY, t INT, am INT, bm INT, ${keys
        .map(
          (key, n) =>
            `CONSTRAINT f${String(n)} FOREIGN KEY ${key}${key.includes("ON UPDATE") ? "" : clause}`,
        )
        .join(", ")})`,
  ),
  "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)",
  "INSERT INTO a VALUES (1, 10, 1), (2, 20, 1), (3, 30, 1)",
  "INSERT INTO b VALUES (1, 10, 1), (2, 20, 1), (3, 30, 1)",
  "INSERT INTO c VALUES (1, 10, 1, 1), (2, 20, 1, 1), (3, 20, NULL, 1), (4, 30, 1, NULL)",
];
const BY_A = "(t, am) REFERENCES a (t, m)";
const BY_B = "(t, bm) REFERENCES b (t, m)";
const BY_T = "(t) REFERENCES t (k)";
const SWAP = "UPDATE t SET k = 30 - k WHERE id < 3";

/** Each way ends as PostgreSQL does. */
async function same(setup: readonly Text[], sql: string, tables: readonly string[]) {
  const expected = await postgresRuns(pg, setup, sql, tables);
  expect(expected.state).toBe("ok");
  for (const way of WAYS)
    expect(await minnowRuns(way, setup, sql, tables), way).toMatchObject(expected);
}
/** Each way refuses it and changes nothing. */
async function refuses(setup: readonly Text[], sql: string, tables: readonly string[]) {
  for (const way of WAYS) {
    const { state, before, rows } = await minnowRuns(way, setup, sql, tables);
    expect(state, way).toBe("0A000");
    expect(rows, way).toEqual(before);
  }
}

it.each([
  ["a and b", [BY_A, BY_B]],
  ["a, b and t", [BY_A, BY_B, BY_T]],
  ["t and a", [BY_T, BY_A]],
])("tenants get new keys, one or all of them: by %s", async (_, keys) => {
  for (const where of ["", " WHERE k = 20"])
    await same(tenant(keys), `UPDATE t SET k = k + 100${where}`, ["t", "a", "b", "c"]);
});

it.each([
  ["t and a", [BY_T, BY_A]],
  ["a and t", [BY_A, BY_T]],
  ["a and b", [BY_A, BY_B]],
  ["a and b, one with SET NULL", [BY_A, `${BY_B} ON UPDATE SET NULL`]],
])("two tenants do not swap their keys: by %s", async (_, keys) => {
  await refuses(tenant(keys), SWAP, ["t", "a", "b", "c"]);
});

it("names both foreign keys, the column and what to do", async () => {
  const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  for (const text of tenant([BY_T, BY_A])) await db.execute(inMinnow(text));
  await expect(db.execute(SWAP)).rejects.toThrow(
    'The executor does not support a statement that gives a row of table "t" the key of another one while foreign keys "f0" and "f1" both write column "t" of table "c": give the rows keys that no row had before',
  );
  await db.close();
});

/** With one path, each tenant still takes its rows along. */
it("two tenants swap their keys where one foreign key leads to each table", async () => {
  for (const way of WAYS) {
    const { state, rows } = await minnowRuns(way, tenant([BY_A]), SWAP, ["c"]);
    expect(state, way).toBe("ok");
    expect(rows, way).toEqual([
      [
        [1, 20, 1, 1],
        [2, 10, 1, 1],
        [3, 20, null, 1],
        [4, 30, 1, null],
      ],
    ]);
  }
});

/** r gives p and q the same key. PostgreSQL moves each child by p before q clears what is left. */
it.each(["SET NULL", "SET DEFAULT"])(
  "a child whose second parent table says ON UPDATE %s",
  async (action) => {
    const setup: Text[] = [
      "CREATE TABLE r (id INT PRIMARY KEY, k INT UNIQUE)",
      "CREATE TABLE p (id INT PRIMARY KEY, k INT UNIQUE REFERENCES r (k) ON UPDATE CASCADE)",
      withoutClause(
        (clause) => `CREATE TABLE q (id INT PRIMARY KEY, k INT UNIQUE REFERENCES r (k)${clause})`,
      ),
      withoutClause(
        (clause) =>
          `CREATE TABLE c (id INT PRIMARY KEY, x INT, CONSTRAINT f1 FOREIGN KEY (x) REFERENCES p (k)${clause}, CONSTRAINT f2 FOREIGN KEY (x) REFERENCES q (k) ON UPDATE ${action})`,
      ),
      ...["r", "p", "q", "c"].map((table) => `INSERT INTO ${table} VALUES (1, 10), (2, 20)`),
    ];
    await refuses(setup, "UPDATE r SET k = k + 100", ["r", "p", "q", "c"]);
    await same(setup, "UPDATE r SET k = k + 100 WHERE id = 2", ["r", "p", "q", "c"]);
  },
);

/** Row 2 changes first: child 1 takes the 20 that child 2 still has, and grandchild 1 is not to follow it. */
it("a UNIQUE column with keys of two parent tables gives no grandchild a wrong value", async () => {
  const parent = (name: string, column: string): string =>
    `CREATE TABLE ${name} (id INT PRIMARY KEY, k INT UNIQUE REFERENCES r (${column}) ON UPDATE CASCADE)`;
  const setup: Text[] = [
    "CREATE TABLE r (id INT PRIMARY KEY, k INT UNIQUE, u INT UNIQUE)",
    parent("p", "k"),
    parent("q", "u"),
    "CREATE TABLE c (id INT PRIMARY KEY, x INT UNIQUE, FOREIGN KEY (x) REFERENCES p (k) ON UPDATE SET NULL, FOREIGN KEY (x) REFERENCES q (k) ON UPDATE CASCADE)",
    "CREATE TABLE g (id INT PRIMARY KEY, x INT REFERENCES c (x) ON UPDATE CASCADE)",
    "INSERT INTO r VALUES (1, 20, 30), (2, 10, 20), (3, 30, 10)",
    "INSERT INTO p VALUES (1, 20), (2, 10), (3, 30)",
    "INSERT INTO q VALUES (1, 30), (2, 20), (3, 10)",
    "INSERT INTO c VALUES (1, 10), (2, 20)",
    "INSERT INTO g VALUES (1, 10), (2, 20)",
  ];
  await refuses(
    setup,
    "UPDATE r SET k = CASE id WHEN 1 THEN 1010 WHEN 2 THEN 1020 ELSE 20 END, u = CASE id WHEN 1 THEN 20 WHEN 2 THEN 1010 ELSE 1020 END",
    ["c", "g"],
  );
});

/** a and b take (t, m) from r: a child has one row of r by each, unless t alone is UNIQUE. */
describe("a key of two columns", () => {
  const pair = (unique: string): Text[] => [
    `CREATE TABLE r (id INT PRIMARY KEY, t INT${unique}, m INT, UNIQUE (t, m))`,
    ...["a", "b"].map((name) =>
      withoutClause(
        (clause) =>
          `CREATE TABLE ${name} (id INT PRIMARY KEY, t INT, m INT, UNIQUE (t, m), FOREIGN KEY (t, m) REFERENCES r (t, m)${clause})`,
      ),
    ),
    withoutClause(
      (clause) =>
        `CREATE TABLE c (id INT PRIMARY KEY, t INT, am INT, bm INT, FOREIGN KEY ${BY_A}${clause}, FOREIGN KEY ${BY_B}${clause})`,
    ),
  ];
  const TWO = [
    ...["r", "a", "b"].map((table) => `INSERT INTO ${table} VALUES (1, 10, 1), (2, 10, 2)`),
    "INSERT INTO c VALUES (1, 10, 1, 2), (2, 10, 1, 1)",
  ];

  it("is refused where the column they share changes in two rows", async () => {
    await refuses([...pair(""), ...TWO], "UPDATE r SET t = 20", ["r", "a", "b", "c"]);
  });
  it("is moved where that column stays", async () => {
    await same([...pair(""), ...TWO], "UPDATE r SET m = m + 10", ["r", "a", "b", "c"]);
  });
  it("is moved where both columns are shared", async () => {
    const [root = "", a = "", b = ""] = pair("");
    const setup: Text[] = [
      root,
      a,
      b,
      withoutClause(
        (clause) =>
          `CREATE TABLE c (id INT PRIMARY KEY, t INT, m INT, FOREIGN KEY (t, m) REFERENCES a (t, m)${clause}, FOREIGN KEY (t, m) REFERENCES b (t, m)${clause})`,
      ),
      ...["r", "a", "b", "c"].map((table) => `INSERT INTO ${table} VALUES (1, 10, 1), (2, 10, 2)`),
    ];
    await same(setup, "UPDATE r SET t = t + 10, m = m + 10", ["r", "a", "b", "c"]);
  });
});

/** c is reached by x alone first, and by y through b after that: e gets its y from r, and from c by d. */
it("a path through a table that another path has reached before", async () => {
  const setup: Text[] = [
    "CREATE TABLE r (id INT PRIMARY KEY, k INT UNIQUE, u INT UNIQUE, UNIQUE (k, u))",
    "CREATE TABLE b (id INT PRIMARY KEY, t INT, m INT, UNIQUE (t, m), FOREIGN KEY (t, m) REFERENCES r (k, u))",
    "CREATE TABLE c (id INT PRIMARY KEY, x INT, y INT UNIQUE, FOREIGN KEY (x) REFERENCES r (k), FOREIGN KEY (x, y) REFERENCES b (t, m))",
    "CREATE TABLE d (id INT PRIMARY KEY, y INT UNIQUE REFERENCES c (y))",
    "CREATE TABLE e (id INT PRIMARY KEY, y INT, FOREIGN KEY (y) REFERENCES d (y), FOREIGN KEY (y) REFERENCES r (u))",
    ...["r", "b", "c"].map((table) => `INSERT INTO ${table} VALUES (1, 10, 1), (2, 20, 2)`),
    ...["d", "e"].map((table) => `INSERT INTO ${table} VALUES (1, 1), (2, 2)`),
  ];
  await refuses(setup, "UPDATE r SET k = k + 100, u = 3 - u", ["r", "b", "c", "d", "e"]);
});

/** The child d gets its x from c.g, which changes with c.t, and from a. */
it("a path through a generated column", async () => {
  const setup: Text[] = [
    "CREATE TABLE t (id INT PRIMARY KEY, k INT UNIQUE)",
    "CREATE TABLE a (id INT PRIMARY KEY, t INT UNIQUE REFERENCES t (k) ON UPDATE CASCADE)",
    "CREATE TABLE c (id INT PRIMARY KEY, t INT REFERENCES t (k) ON UPDATE CASCADE, g INT GENERATED ALWAYS AS (t + 0) STORED UNIQUE)",
    "CREATE TABLE d (id INT PRIMARY KEY, x INT, FOREIGN KEY (x) REFERENCES a (t) ON UPDATE CASCADE, FOREIGN KEY (x) REFERENCES c (g) ON UPDATE CASCADE)",
    "INSERT INTO t VALUES (1, 10), (2, 20)",
    "INSERT INTO a VALUES (1, 10), (2, 20)",
    "INSERT INTO c (id, t) VALUES (1, 10), (2, 20)",
    "INSERT INTO d VALUES (1, 10), (2, 20)",
  ];
  await refuses(setup, "UPDATE t SET k = k + 100", ["t", "a", "c", "d"]);
  await same(setup, "UPDATE t SET k = k + 100 WHERE id = 1", ["t", "a", "c", "d"]);
});

/** The rules for DELETE are others: its actions run in PostgreSQL's order. */
it("a DELETE of several rows whose actions meet in one column", async () => {
  const setup: Text[] = [
    "CREATE TABLE t (id INT PRIMARY KEY, k INT UNIQUE)",
    "CREATE TABLE a (id INT PRIMARY KEY, t INT REFERENCES t (k) ON DELETE SET NULL, m INT, UNIQUE (t, m))",
    `CREATE TABLE c (id INT PRIMARY KEY, t INT, am INT, FOREIGN KEY (t) REFERENCES t (k) ON DELETE CASCADE, FOREIGN KEY ${BY_A} ON UPDATE CASCADE)`,
    "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)",
    "INSERT INTO a VALUES (1, 10, 1), (2, 20, 1), (3, 30, 1)",
    "INSERT INTO c VALUES (1, 10, 1), (2, 20, 1), (3, 30, 1), (4, 30, NULL)",
  ];
  await same(setup, "DELETE FROM t WHERE id < 3", ["t", "a", "c"]);
});
