/**
 * Two to four foreign keys of one child table, linked by the columns they share, against PostgreSQL
 * (PGlite).
 *
 * Law: PostgreSQL runs the ON UPDATE actions parent row by parent row, and for each row in the order in
 * which the foreign keys were made. Each action finds the children by the old key as the actions before
 * it left them. A key without a clause, which has the children follow in Minnow, does what ON UPDATE
 * CASCADE does in PostgreSQL. That holds for two keys that share no column too, where a third one links
 * them.
 *
 * Generated: the keys, over one or two of three columns, each with any ON UPDATE mode or none, some NOT
 * ENFORCED; a reference that is UNIQUE or not, with a grandchild; UPDATE, UPDATE ... FROM and MERGE of
 * one to three parent rows, some of which take the key that another one leaves; triggers; each of the
 * engine's three ways.
 *
 * PostgreSQL checks unique keys row by row. Where a row takes the key of another, it accepts only the
 * orders in which that one leaves first. Minnow checks when the statement ends, so it has to end as
 * PostgreSQL does in one of these orders, whatever the order it changes the rows in.
 *
 * There is one exception: two foreign keys take a column from two keys of the parent, or from two parent
 * tables, and a child has another parent row by each. Then an order that Minnow cannot make up for is
 * refused: with 23505, or by the action that finds the child too early.
 *
 * Limits: no rows that swap their keys. Where all linked keys move the children along, Minnow may move
 * a child as a whole: there it may accept what PostgreSQL refuses. PostgreSQL has no key that follows
 * without being enforced: with one, a statement that PostgreSQL refuses is not compared. The child has a
 * trigger only where all its keys are linked: one that is not writes its column at another time.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { createReach, LINKED_KEYS_REACH } from "../../testing/reach.js";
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

vi.setConfig({ testTimeout: heavyTestTimeout(240_000) });

const reach = createReach("foreign keys linked by shared columns", LINKED_KEYS_REACH);
let pg: PGlite;
beforeAll(async () => {
  pg = await PGlite.create();
  // PostgreSQL then changes the rows of p in the order in which they were inserted.
  await pg.exec("SET enable_indexscan = off; SET enable_bitmapscan = off");
}, 60_000);
afterAll(async () => {
  await pg.close();
  reach.assertReached();
});
afterEach(() => {
  run("as it chooses");
});

const ACTIONS = ["CASCADE", "SET NULL", "SET DEFAULT", "RESTRICT", "NO ACTION"] as const;
/** Columns of c, and the key of a parent they may reference. */
const REFERENCES = [
  ["x", "p (k)"],
  ["x", "p (k)"],
  ["x", "p (u)"],
  ["x", "q (k)"],
  ["y", "p (u)"],
  ["z", "p (w)"],
  ["x, y", "p (k, u)"],
  ["y, z", "p (u, w)"],
  ["x, z", "p (k, w)"],
] as const;
interface Key {
  readonly columns: readonly string[];
  readonly to: string;
  /** Null: without a clause, so that the children follow. */
  readonly action: (typeof ACTIONS)[number] | null;
  readonly enforced: boolean;
}
const share = (a: Key, b: Key): boolean => a.columns.some((column) => b.columns.includes(column));
/** The keys that act, in groups linked by shared columns. */
const linked = (keys: readonly Key[]): Key[][] => {
  const left = new Set(keys.filter(({ enforced, action }) => enforced || action === null));
  const groups: Key[][] = [];
  for (const key of left) {
    const group = [key];
    left.delete(key);
    for (const member of group)
      for (const other of left)
        if (share(member, other)) {
          left.delete(other);
          group.push(other);
        }
    groups.push(group);
  }
  return groups;
};
const orders = <T>(values: readonly T[]): T[][] =>
  values.length < 2
    ? [[...values]]
    : values.flatMap((value, n) =>
        orders([...values.slice(0, n), ...values.slice(n + 1)]).map((rest) => [value, ...rest]),
      );
const tuple = (values: ReadonlyArray<number | null>): string =>
  `(${values.map((value) => String(value ?? "NULL")).join(", ")})`;

const SIZES = { 2: "2 keys", 3: "3 keys", 4: "4 keys" } as const;
const PARTS = [0, 1, 2, 3];
describe.each(seedsFor("next-linked-keys", [0x6c01, 0x6c02, 0x6c03]))("seed %i", (seed) => {
  it.each(PARTS)("foreign keys linked by the columns they share (part %i)", async (part) => {
    const random = mulberry32(seed + part * 0x10000);
    const pick = (n: number): number => Math.floor(random() * n);
    const chance = (p: number): boolean => random() < p;
    const one = <T>(values: readonly T[]): T => values[pick(values.length)] as T;

    for (let history = 0; history < 25; history++) {
      reach.beginHistory();
      const keys: Key[] = [];
      const size = one([2, 3, 3, 4] as const);
      do {
        keys.length = 0;
        for (let n = 0; n < size; n++) {
          const [columns, to] = one(REFERENCES);
          const action = chance(0.5) ? null : one(ACTIONS);
          keys.push({ columns: columns.split(", "), to, action, enforced: !chance(0.1) });
        }
      } while (linked(keys).every((group) => group.length < 2));
      const groups = linked(keys);
      const text = ({ columns, to, action, enforced }: Key, n: number): Text => {
        const head = `CONSTRAINT f${String(n)} FOREIGN KEY (${columns.join(", ")}) REFERENCES ${to}`;
        const unchecked = enforced ? "" : " NOT ENFORCED";
        if (action === null) return withoutClause((clause) => head + (clause || unchecked));
        // Not enforced, a named action does nothing.
        return [
          `${head} ON UPDATE ${action}${unchecked}`,
          enforced ? `${head} ON UPDATE ${action}` : "",
        ];
      };

      // The last row stays as it is: it holds the default.
      const count = 4 + pick(2);
      const ids = Array.from({ length: count }, (_, n) => n + 1);
      const changed = ids.slice(0, -1).filter(() => chance(0.6));
      changed.splice(3);
      if (changed.length === 0) changed.push(1);
      const pairs = keys.some(({ columns }) => columns.length > 1);
      // Then a child may have one parent by x and p (k), and another by x and p (u).
      const shift = chance(0.3) ? 1 : 0;
      const old = ids.map((id) => {
        const u = ((id - 1 + shift) % count) * 10 + 10;
        return { id, k: id * 10, u, w: id * 10 };
      });
      const assigned = chance(0.75) ? ["k", "u", "w"] : one([["k"], ["u"], ["k", "w"]]);
      /** Who takes whose key: the second of a pair, that of the first. */
      const passed: Array<readonly [from: number, to: number]> = [];
      const next = new Map<number, readonly [k: number, u: number]>();
      let before: number | null = null;
      for (const id of one(orders(changed))) {
        const from = before !== null && chance(0.5) ? old[before - 1] : undefined;
        const fresh = 1000 + id * 10;
        const u = shift === 0 || chance(0.4) ? (from?.u ?? fresh) : fresh;
        next.set(id, [from?.k ?? fresh, u]);
        if (from && (u !== fresh || assigned.includes("k"))) passed.push([from.id, id]);
        before = id;
      }
      const unique = chance(0.35);
      const standard = chance(0.8) ? ` DEFAULT ${String(count * 10)}` : "";
      const table = (postgres: boolean): string =>
        `CREATE TABLE c (id INT PRIMARY KEY, x INT${standard}${unique ? " UNIQUE" : ""}, y INT${standard}, z INT${standard}, ${keys
          .map(text)
          .map((each) => (typeof each === "string" ? each : each[postgres ? 1 : 0]))
          .filter((each) => each !== "")
          .join(", ")})`;
      const tables = ["p", "c", "log"];
      const setup: Text[] = [
        "CREATE TABLE q (id INT PRIMARY KEY, k INT UNIQUE)",
        "CREATE TABLE p (id INT PRIMARY KEY, k INT UNIQUE, u INT UNIQUE, w INT UNIQUE, UNIQUE (k, u), UNIQUE (u, w), UNIQUE (k, w))",
        [table(false), table(true)],
        "CREATE TABLE log (id INT, o INT, n INT)",
        `INSERT INTO q SELECT n, n * 10 FROM generate_series(1, ${String(count)}) s(n)`,
      ];
      for (const [k] of next.values())
        if (k > 1000 && chance(0.85))
          setup.push(`INSERT INTO q VALUES (${String(k)}, ${String(k)})`);
      const parents = unique
        ? old.filter(() => chance(0.8))
        : Array.from({ length: 2 + pick(4) }, () => one(old));
      if (parents.length === 0) parents.push(...old.slice(0, 1));
      const maybe = (value: number): number | null => (chance(0.12) ? null : value);
      const children = parents.map((row, n) => {
        const other = (): (typeof old)[number] => (pairs || chance(0.7) ? row : one(old));
        return [n + 1, maybe(row.k), maybe(other().u), maybe(other().w)] as const;
      });
      const data = [`INSERT INTO c VALUES ${children.map(tuple).join(", ")}`];
      if (unique) {
        const clause = one(["", " ON UPDATE CASCADE", " ON UPDATE SET NULL"]);
        setup.push(
          withoutClause(
            (follows) =>
              `CREATE TABLE g (id INT PRIMARY KEY, x INT REFERENCES c (x)${clause || follows})`,
          ),
        );
        data.push("INSERT INTO g SELECT id, x FROM c");
        tables.push("g");
      }
      let heard = false;
      for (const [name, key] of [
        ["p", "k"],
        ["c", "x"],
      ] as const) {
        // A key that follows, and is linked to none, moves all its children in the turn of the first.
        if (name === "c" && groups.length > 1) continue;
        if (!chance(0.25)) continue;
        setup.push(
          trigger(
            `t${name}`,
            `${one(["BEFORE", "AFTER"])} UPDATE ON ${name}`,
            `INSERT INTO log VALUES (OLD.id, OLD.${key}, NEW.${key})`,
          ),
        );
        heard = true;
      }

      const list = [...next];
      const where = `id IN (${list.map(([id]) => String(id)).join(", ")})`;
      const byRow = (n: 0 | 1): string =>
        `CASE id ${list.map(([id, row]) => `WHEN ${String(id)} THEN ${String(row[n])}`).join(" ")} END`;
      const set = (value: (n: 0 | 1) => string): string =>
        assigned.map((key) => `${key} = ${value(key === "u" ? 1 : 0)}`).join(", ");
      const update = `UPDATE p SET ${set(byRow)} WHERE ${where}`;
      const source = `(VALUES ${list.map(([id, row]) => tuple([id, ...row])).join(", ")}) s(i, v0, v1)`;
      const sourced = set((n) => `s.v${String(n)}`);
      const form = one(["UPDATE", "UPDATE ... FROM", "MERGE"] as const);
      const sql = {
        UPDATE: update,
        "UPDATE ... FROM": `UPDATE p SET ${sourced} FROM ${source} WHERE p.id = s.i`,
        MERGE: `MERGE INTO p USING ${source} ON p.id = s.i WHEN MATCHED THEN UPDATE SET ${sourced}`,
      }[form];

      const insert = (rows: ReadonlyArray<(typeof old)[number]>): string =>
        `INSERT INTO p VALUES ${rows.map(({ id, k, u, w }) => tuple([id, k, u, w])).join(", ")}`;
      const inOrder = [...setup.slice(0, 5), insert(old), ...setup.slice(5), ...data];
      const label = `seed ${String(seed)} part ${String(part)} history ${String(history)}\n${[...inOrder.map(inMinnow), sql].join(";\n")}`;

      // A single UPDATE that passes no key along changes its rows in the order of their IDs.
      const possible =
        form === "UPDATE" && passed.length === 0
          ? [changed]
          : orders(changed).filter((order) =>
              passed.every(([from, to]) => order.indexOf(from) < order.indexOf(to)),
            );
      const expected = [];
      for (const order of possible) {
        const rest = old.filter(({ id }) => !changed.includes(id));
        const rows = order.flatMap((id) => old.slice(id - 1, id));
        expected.push(
          await postgresRuns(
            pg,
            [...setup.slice(0, 5), insert([...rows, ...rest]), ...setup.slice(5), ...data],
            update,
            tables,
          ),
        );
      }
      for (const { state } of expected)
        expect(state === "ok" || state.startsWith("23"), `${state}: ${label}`).toBe(true);
      const accepted = expected.some(({ state }) => state === "ok");
      const unchecked = keys.some(({ action, enforced }) => !enforced && action === null);
      /** All of a group move a child along: PostgreSQL may refuse what is between two of them. */
      const whole = groups.some((group) => {
        const acting = group.filter(({ to }) => to !== "q (k)");
        const moves = acting.every(({ action }) => action === null || action === "CASCADE");
        return moves && acting.some(({ action }) => action === null) && acting.length > 1;
      });
      /** A row takes a key, and the other keys of the two rows are not the same: 23505 in this order. */
      const crossed = shift > 0 && passed.length > 0;
      /** Each enforced reference to p has its parent row. */
      const intact = ([parents = [], moved = []]: readonly Rows[]): boolean =>
        moved.every((row) =>
          keys.every(({ columns, to, enforced }) => {
            const value = columns.map((column) => row[1 + "xyz".indexOf(column)]);
            if (!enforced || to === "q (k)" || value.includes(null)) return true;
            const names = to.slice(3, -1).split(", ");
            return parents.some((parent) =>
              names.every((name, n) => parent[1 + "kuw".indexOf(name)] === value[n]),
            );
          }),
        );
      for (const way of WAYS) {
        const { state, before: start, rows } = await minnowRuns(way, inOrder, sql, tables);
        const states = expected.map((each) => each.state).join(" or ");
        const about = `${way}, ${state}, PostgreSQL ${states}: ${label}`;
        if (state !== "ok") expect(rows, about).toEqual(start);
        if (unchecked && !accepted) continue;
        const same = expected.filter((each) => each.state === state);
        const found =
          state === "ok"
            ? same.some((each) => JSON.stringify(each.rows) === JSON.stringify(rows))
            : same.length > 0;
        if (whole && !found) {
          // A UNIQUE reference that two keys of the parent write.
          const twice = unique && passed.length > 0;
          expect(["ok", "23503", ...(twice ? ["23505"] : [])], about).toContain(state);
          if (state === "ok") expect(intact(rows), about).toBe(true);
          continue;
        }
        if (crossed && state === "23505") {
          reach.reach("a key is passed along, refused for the order of the rows");
          continue;
        }
        expect(same.length, about).toBeGreaterThan(0);
        if (state !== "ok") continue;
        if (!found) expect(rows, about).toEqual(same[0]?.rows);
        if (heard) reach.reach(`a trigger, ${way}`);
      }

      if (whole) reach.reach("all linked keys move the children");
      reach.reach(SIZES[size]);
      for (const state of ["23001", "23503", "23505"] as const)
        if (expected.some((each) => each.state === state)) reach.reach(`refused with ${state}`);
      if (!accepted || !children.some(([, x]) => x !== null && next.has(x / 10))) continue;
      reach.reach(form);
      if (unchecked) reach.reach("a key that is not enforced");
      if (passed.length > 0) reach.reach("a key is passed along");
      for (const group of groups) {
        const follows = group.filter(({ action }) => action === null);
        const others = group.filter(({ action }) => action !== null);
        if (follows.length === 0 || changed.length < 2) continue;
        for (const { action } of others) {
          if (action === null) continue;
          reach.reach(`${action} beside a key that follows`);
          if (unique && passed.length > 0 && action !== "RESTRICT")
            reach.reach(`${action}, UNIQUE, a key is passed along`);
        }
        if (others.length > 0 && follows.some((key) => others.every((other) => !share(key, other))))
          reach.reach("linked only through a third key");
      }
    }
  });

  /** r gives p and q their keys, from one column of its own or from two, and x of c references both. */
  it.each([4, 5])("foreign keys of one column to two parent tables (part %i)", async (part) => {
    const random = mulberry32(seed + part * 0x10000);
    const pick = (n: number): number => Math.floor(random() * n);
    const one = <T>(values: readonly T[]): T => values[pick(values.length)] as T;
    const mixed = <T>(values: readonly T[]): T[] => one(orders(values));

    for (let history = 0; history < 25; history++) {
      reach.beginHistory();
      const from = one(["k", "u", "u"]);
      const actions = [null, one(ACTIONS), ...(random() < 0.25 ? [one(ACTIONS)] : [])];
      if (random() < 0.5) actions[0] = one(ACTIONS);
      const references = mixed(
        actions.map((action, n) => ({ action, to: ["p (k)", "q (k)", "r (k)"][n] })),
      );
      const unique = random() < 0.5;
      const values = [10, 20, 30];
      const ids = [1, 2, 3];
      let k: number[], u: number[], newK: number[], newU: number[], possible: number[][];
      do {
        k = mixed(values);
        u = mixed(values);
        newK = mixed([...mixed(values).slice(0, 2), 1010, 1020]).slice(0, 3);
        newU = random() < 0.7 ? mixed(newK) : mixed([10, 1010, 1020]);
        const changes = [
          [k, newK],
          [u, newU],
        ] as const;
        // A row can take a value only after the row that has it.
        possible = orders(ids).filter((order) =>
          changes.every(([was, is]) =>
            is.every((value, taker) => {
              const holder = was.indexOf(value);
              return holder < 0 || order.indexOf(holder + 1) <= order.indexOf(taker + 1);
            }),
          ),
        );
      } while (possible.length === 0);
      /** Whether a row takes a value that another one had. */
      const passes = possible.length < orders(ids).length;
      const children = mixed(values).slice(0, 1 + pick(3));
      const rows = `VALUES ${children.map((x, n) => tuple([n + 1, x])).join(", ")}`;
      const setup = (order: readonly number[]): Text[] => [
        "CREATE TABLE r (id INT PRIMARY KEY, k INT UNIQUE, u INT UNIQUE)",
        "CREATE TABLE p (id INT PRIMARY KEY, k INT UNIQUE REFERENCES r (k) ON UPDATE CASCADE)",
        `CREATE TABLE q (id INT PRIMARY KEY, k INT UNIQUE REFERENCES r (${from}) ON UPDATE CASCADE)`,
        withoutClause(
          (clause) =>
            `CREATE TABLE c (id INT PRIMARY KEY, x INT DEFAULT 40${unique ? " UNIQUE" : ""}, ${references
              .map(
                ({ action, to }) =>
                  `FOREIGN KEY (x) REFERENCES ${String(to)}${action === null ? clause : ` ON UPDATE ${action}`}`,
              )
              .join(", ")})`,
        ),
        `CREATE TABLE g (id INT PRIMARY KEY, x INT${unique ? " REFERENCES c (x) ON UPDATE CASCADE" : ""})`,
        `INSERT INTO r VALUES ${[...order.map((id) => tuple([id, k[id - 1] ?? 0, u[id - 1] ?? 0])), "(4, 40, 40)"].join(", ")}`,
        "INSERT INTO p SELECT id, k FROM r",
        `INSERT INTO q SELECT id, ${from} FROM r`,
        `INSERT INTO c ${rows}`,
        `INSERT INTO g ${unique ? rows : "VALUES (1, 1)"}`,
      ];
      const byRow = (next: readonly number[]): string =>
        `CASE id ${next.map((value, n) => `WHEN ${String(n + 1)} THEN ${String(value)}`).join(" ")} END`;
      const sql = `UPDATE r SET k = ${byRow(newK)}, u = ${byRow(newU)} WHERE id < 4`;
      const tables = ["c", "g", "p", "q"];
      const expected = [];
      for (const order of passes ? possible : [ids])
        expected.push(await postgresRuns(pg, setup(order), sql, tables));

      const whole = actions.every((action) => action === null || action === "CASCADE");
      for (const way of WAYS) {
        const { state, before, rows: found } = await minnowRuns(way, setup(ids), sql, tables);
        const about = `${way}, ${state}, PostgreSQL ${expected.map((each) => each.state).join(" or ")}: seed ${String(seed)} part ${String(part)} history ${String(history)}\n${[...setup(ids).map(inMinnow), sql].join(";\n")}`;
        if (state !== "ok") expect(found, about).toEqual(before);
        const same = expected.filter((each) => each.state === state);
        if (whole) {
          // A child with two parent rows ends with one of the two (docs, sql/dml.mdx).
          expect(["ok", "23503", "23505"], about).toContain(state);
          const [c = [], , p = [], q = []] = found;
          if (state === "ok")
            for (const [, x] of c)
              for (const parent of [p, q])
                expect(x === null || parent.some(([, key]) => key === x), about).toBe(true);
          continue;
        }
        // Two rows of r may give a child its two parents: an order that PostgreSQL cannot run.
        if (state !== "ok" && passes && from === "u") {
          expect(state.startsWith("23"), about).toBe(true);
          if (expected.some((each) => each.state === "ok"))
            reach.reach("two parent tables, refused for the order of the rows");
          continue;
        }
        // A UNIQUE reference has two writers.
        if (state === "23505" && passes && unique) continue;
        expect(same.length, about).toBeGreaterThan(0);
        if (state !== "ok") continue;
        if (!same.some((each) => JSON.stringify(each.rows) === JSON.stringify(found)))
          expect(found, about).toEqual(same[0]?.rows);
        if (passes)
          reach.reach(
            from === "u"
              ? "two parent tables, a key is passed along"
              : "two parent tables, one source, a key is passed along",
          );
      }
    }
  });
});

const P = "CREATE TABLE p (id INT PRIMARY KEY, k INT UNIQUE, u INT UNIQUE, UNIQUE (k, u))";
const ROWS = "INSERT INTO p VALUES (1, 10, 10), (2, 20, 20), (3, 30, 30)";
const FOLLOWS = "FOREIGN KEY (x) REFERENCES p (k)";
/** Rows change in this order: in Minnow, row 1 takes the key of row 2 before that one leaves it. */
const TAKER_FIRST: Text = [
  "INSERT INTO p VALUES (1, 10, 10), (2, 20, 20)",
  "INSERT INTO p VALUES (2, 20, 20), (1, 10, 10)",
];
/** With a trigger on the grandchild, native commands run the statement in that way. */
const HEARD: readonly Text[] = [
  "CREATE TABLE log (id INT)",
  trigger("t", "AFTER UPDATE ON g", "INSERT INTO log VALUES (NEW.id)"),
];

/** The smallest of the links: x and y have no key in common, but each shares a column with (x, y). */
it.each([
  [
    "SET NULL",
    [
      [1, 110, 110],
      [2, 120, 120],
    ],
  ],
  [
    "SET DEFAULT",
    [
      [1, 110, 110],
      [2, 120, 120],
    ],
  ],
  [
    "NO ACTION",
    [
      [1, 110, 110],
      [2, 120, 120],
    ],
  ],
  [
    "RESTRICT",
    [
      [1, 110, 110],
      [2, 120, 120],
    ],
  ],
])("a key over (x, y) moves a child before ON UPDATE %s over x finds it", async (action, moved) => {
  const setup: Text[] = [
    P,
    withoutClause(
      (clause) =>
        `CREATE TABLE c (id INT PRIMARY KEY, x INT, y INT, FOREIGN KEY (x, y) REFERENCES p (k, u)${clause}, FOREIGN KEY (x) REFERENCES p (k) ON UPDATE ${action}, FOREIGN KEY (y) REFERENCES p (u)${clause})`,
    ),
    ROWS,
    "INSERT INTO c VALUES (1, 10, 10), (2, 20, 20)",
  ];
  const sql = "UPDATE p SET k = k + 100, u = u + 100 WHERE id < 3";
  const expected = await postgresRuns(pg, setup, sql, ["p", "c"]);
  expect(expected.rows[1]).toEqual(moved);
  for (const way of WAYS)
    expect(await minnowRuns(way, setup, sql, ["p", "c"]), way).toMatchObject(expected);
});

/** A UNIQUE reference, where one row takes the key that another leaves: one order of rows allows it. */
it.each(["CASCADE", "SET NULL", "SET DEFAULT", "NO ACTION", "RESTRICT"])(
  "a key passed along, with a UNIQUE reference and ON UPDATE %s after a key that follows",
  async (action) => {
    const setup: Text[] = [
      P,
      withoutClause(
        (clause) =>
          `CREATE TABLE c (id INT PRIMARY KEY, x INT UNIQUE, ${FOLLOWS}${clause}, FOREIGN KEY (x) REFERENCES p (k) ON UPDATE ${action})`,
      ),
      ROWS,
      "INSERT INTO c VALUES (1, 10), (2, 20), (3, 30)",
      "CREATE TABLE g (id INT PRIMARY KEY, x INT REFERENCES c (x) ON UPDATE CASCADE)",
      "INSERT INTO g VALUES (1, 10), (3, 30)",
    ];
    const merge = (rows: string): string =>
      `MERGE INTO p USING (VALUES ${rows}) s(i, v) ON p.id = s.i WHEN MATCHED THEN UPDATE SET k = s.v`;
    const tables = ["p", "c", "g"];
    const expected = await postgresRuns(pg, setup, merge("(1, 1010), (3, 10)"), tables);
    expect(expected.state).toBe("ok");
    for (const way of WAYS)
      for (const rows of ["(1, 1010), (3, 10)", "(3, 10), (1, 1010)"])
        expect(await minnowRuns(way, setup, merge(rows), tables), way).toMatchObject(expected);
  },
);

/**
 * Rows of p that swap their keys, and a trigger that writes c. Unique keys are checked when the statement
 * ends, and all children move at once, as with one key: the other one shares no column,
 * never acts, or moves the children along too.
 */
it.each([
  ["over another column", "FOREIGN KEY (y) REFERENCES p (u) ON UPDATE NO ACTION"],
  ["that is not enforced", `${FOLLOWS} ON UPDATE NO ACTION NOT ENFORCED`],
  ["with CASCADE", `${FOLLOWS} ON UPDATE CASCADE`],
])("a key %s does not keep rows from swapping their keys", async (_, other) => {
  const setup: Text[] = [
    P,
    `CREATE TABLE c (id INT PRIMARY KEY, x INT UNIQUE, y INT, n INT DEFAULT 0, ${FOLLOWS}, ${other})`,
    ROWS,
    "INSERT INTO c (id, x, y) VALUES (1, 10, 10), (2, 20, 20)",
    "CREATE TRIGGER t AFTER UPDATE ON p FOR EACH ROW BEGIN UPDATE c SET n = n + 1 WHERE id = OLD.id; END",
  ];
  for (const way of WAYS) {
    const { state, rows } = await minnowRuns(way, setup, "UPDATE p SET k = 30 - k WHERE id < 3", [
      "c",
    ]);
    expect(state, way).toBe("ok");
    expect(rows, way).toEqual([
      [
        [1, 20, 10, 1],
        [2, 10, 20, 1],
      ],
    ]);
  }
});

/** PostgreSQL refuses it: after the first key, x is new and y is not (docs, sql/dml.mdx). */
it.each(["", " ON UPDATE CASCADE"])(
  "a key over x%s, then one over (x, y): both columns move",
  async (clause) => {
    const setup: Text[] = [
      P,
      `CREATE TABLE c (id INT PRIMARY KEY, x INT, y INT, ${FOLLOWS}${clause}, FOREIGN KEY (x, y) REFERENCES p (k, u))`,
      ROWS,
      "INSERT INTO c VALUES (1, 10, 10), (2, 20, 20)",
    ];
    for (const way of WAYS) {
      const { state, rows } = await minnowRuns(
        way,
        setup,
        "UPDATE p SET k = k + 100, u = u + 100 WHERE id < 3",
        ["c"],
      );
      expect(state, way).toBe("ok");
      expect(rows, way).toEqual([
        [
          [1, 110, 110],
          [2, 120, 120],
        ],
      ]);
    }
  },
);

/**
 * Row 1 takes the k that row 2 leaves, which is the u of row 1 too: child 2 has row 2 as its parent by
 * one key, and row 1 by the other. PostgreSQL accepts it where row 2 is changed first.
 */
it.each(["SET NULL", "SET DEFAULT", "NO ACTION", "RESTRICT"])(
  "a child of the row that takes a key and of the one that leaves it, with ON UPDATE %s",
  async (action) => {
    for (const taker of [1, 2]) {
      const other = 3 - taker;
      const setup: Text[] = [
        P,
        withoutClause(
          (clause) =>
            `CREATE TABLE c (id INT PRIMARY KEY, x INT DEFAULT 40, ${FOLLOWS}${clause}, FOREIGN KEY (x) REFERENCES p (u) ON UPDATE ${action})`,
        ),
        `INSERT INTO p VALUES (${String(taker)}, 10, 20), (${String(other)}, 20, 30), (3, 30, 10), (4, 40, 40)`,
        "INSERT INTO c VALUES (1, 10), (2, 20)",
      ];
      const change = (first: number, second: number): string =>
        `MERGE INTO p USING (VALUES (${String(first)}), (${String(second)})) s(i) ON p.id = s.i WHEN MATCHED THEN UPDATE SET k = CASE p.id WHEN ${String(taker)} THEN 20 ELSE 1030 END, u = CASE p.id WHEN ${String(taker)} THEN 1020 ELSE 1030 END`;
      const accepted = await postgresRuns(pg, setup, change(other, taker), ["c"]);
      const update = `UPDATE p SET k = CASE id WHEN ${String(taker)} THEN 20 ELSE 1030 END, u = CASE id WHEN ${String(taker)} THEN 1020 ELSE 1030 END WHERE id < 3`;
      for (const way of WAYS) {
        const { state, before, rows } = await minnowRuns(way, setup, update, ["c"]);
        // An UPDATE meets row 1 first.
        if (taker === 1) expect(state, way).toBe("23505");
        else expect({ state, rows }, way).toEqual(accepted);
        if (state !== "ok") expect(rows, way).toEqual(before);
      }
    }
  },
);

/** The pair (k, u) of row 2 is not taken, only its k, and x alone is UNIQUE. */
it("a key passed along to a UNIQUE column that is a part of the foreign key", async () => {
  const setup: Text[] = [
    P,
    withoutClause(
      (clause) =>
        `CREATE TABLE c (id INT PRIMARY KEY, x INT UNIQUE, y INT, FOREIGN KEY (x, y) REFERENCES p (k, u)${clause}, FOREIGN KEY (y) REFERENCES p (u) ON UPDATE RESTRICT)`,
    ),
    TAKER_FIRST,
    "INSERT INTO c VALUES (1, 10, 10), (2, 20, 20)",
    "CREATE TABLE g (id INT PRIMARY KEY, x INT REFERENCES c (x) ON UPDATE CASCADE)",
    "INSERT INTO g VALUES (1, 10), (2, 20)",
    ...HEARD,
  ];
  const sql = "UPDATE p SET k = CASE id WHEN 1 THEN 20 ELSE 1020 END";
  const expected = await postgresRuns(pg, setup, sql, ["p", "c", "g"]);
  expect(expected.state).toBe("ok");
  for (const way of WAYS)
    expect(await minnowRuns(way, setup, sql, ["p", "c", "g"]), way).toMatchObject(expected);
});

/** Nothing references (x, y), so it does not matter that two keys write it. */
it("a key passed along to a UNIQUE pair that two foreign keys write", async () => {
  const setup: Text[] = [
    P,
    "CREATE TABLE c (id INT PRIMARY KEY, x INT, y INT, UNIQUE (x, y), FOREIGN KEY (x) REFERENCES p (k) ON UPDATE CASCADE, FOREIGN KEY (y) REFERENCES p (u) ON UPDATE CASCADE)",
    TAKER_FIRST,
    "INSERT INTO c VALUES (1, 10, 10), (2, 20, 20)",
    "CREATE TABLE log (id INT)",
    trigger("t", "AFTER UPDATE ON p", "INSERT INTO log VALUES (NEW.id)"),
  ];
  const sql =
    "UPDATE p SET k = CASE id WHEN 1 THEN 20 ELSE 1020 END, u = CASE id WHEN 1 THEN 20 ELSE 1020 END";
  const expected = await postgresRuns(pg, setup, sql, ["p", "c"]);
  expect(expected.state).toBe("ok");
  for (const way of WAYS)
    expect(await minnowRuns(way, setup, sql, ["p", "c"]), way).toMatchObject(expected);
});

/**
 * Row 2 changes first: child 1 takes the 20 that child 2 still has. Row 3 then moves the children off
 * 20 by the other key, of another parent table, and grandchild 1 is not to go with grandchild 2.
 */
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
  const sql =
    "UPDATE r SET k = CASE id WHEN 1 THEN 1010 WHEN 2 THEN 1020 ELSE 20 END, u = CASE id WHEN 1 THEN 20 WHEN 2 THEN 1010 ELSE 1020 END";
  for (const way of WAYS) {
    const { state, before, rows } = await minnowRuns(way, setup, sql, ["c", "g"]);
    expect(state, way).toBe("23505");
    expect(rows, way).toEqual(before);
  }
});

/** Child 1 has row 1 of p as its parent, and row 2 of q: PostgreSQL clears it where that changes first. */
it.each([
  ["SET NULL", null],
  ["SET DEFAULT", 40],
])("a child with parents in two tables, by ON UPDATE CASCADE and %s", async (action, value) => {
  const setup = (order: string): Text[] => [
    "CREATE TABLE r (id INT PRIMARY KEY, k INT UNIQUE, u INT UNIQUE)",
    "CREATE TABLE p (id INT PRIMARY KEY, k INT UNIQUE REFERENCES r (k) ON UPDATE CASCADE)",
    "CREATE TABLE q (id INT PRIMARY KEY, k INT UNIQUE REFERENCES r (u) ON UPDATE CASCADE)",
    `CREATE TABLE c (id INT PRIMARY KEY, x INT DEFAULT 40, FOREIGN KEY (x) REFERENCES p (k) ON UPDATE CASCADE, FOREIGN KEY (x) REFERENCES q (k) ON UPDATE ${action})`,
    `INSERT INTO r VALUES ${order}, (4, 40, 40)`,
    "INSERT INTO p SELECT id, k FROM r",
    "INSERT INTO q SELECT id, u FROM r",
    "INSERT INTO c VALUES (1, 10)",
  ];
  const sql =
    "UPDATE r SET k = CASE id WHEN 1 THEN 20 ELSE 1030 END, u = CASE id WHEN 1 THEN 20 ELSE 1020 END WHERE id < 3";
  const accepted = await postgresRuns(pg, setup("(2, 20, 10), (1, 10, 20)"), sql, ["c"]);
  expect(accepted).toEqual({ state: "ok", rows: [[[1, value]]] });
  for (const way of WAYS) {
    const { state, before, rows } = await minnowRuns(way, setup("(1, 10, 20), (2, 20, 10)"), sql, [
      "c",
    ]);
    expect(state, way).toBe("23505");
    expect(rows, way).toEqual(before);
  }
});

/** Both parents of a child take their key from one row: the order of the rows does not matter. */
it("a child with parents in two tables that one row gives their keys", async () => {
  const setup = (order: string): Text[] => [
    "CREATE TABLE r (k INT PRIMARY KEY)",
    "CREATE TABLE p (k INT PRIMARY KEY REFERENCES r (k) ON UPDATE CASCADE)",
    "CREATE TABLE q (k INT PRIMARY KEY REFERENCES r (k) ON UPDATE CASCADE)",
    "CREATE TABLE c (id INT PRIMARY KEY, x INT, FOREIGN KEY (x) REFERENCES p (k) ON UPDATE CASCADE, FOREIGN KEY (x) REFERENCES q (k) ON UPDATE SET NULL)",
    `INSERT INTO r VALUES ${order}`,
    "INSERT INTO p SELECT k FROM r",
    "INSERT INTO q SELECT k FROM r",
    "INSERT INTO c VALUES (1, 10), (2, 20)",
  ];
  const sql = "UPDATE r SET k = CASE k WHEN 10 THEN 20 ELSE 1020 END";
  const expected = await postgresRuns(pg, setup("(20), (10)"), sql, ["c"]);
  expect(expected.state).toBe("ok");
  for (const way of WAYS)
    expect(await minnowRuns(way, setup("(10), (20)"), sql, ["c"]), way).toMatchObject(expected);
});

/** Only a parent table that the statement writes can move a child off the key it took. */
it("a UNIQUE column with a second key to a table that the statement does not write", async () => {
  const setup: Text[] = [
    P,
    "CREATE TABLE z (k INT PRIMARY KEY)",
    "INSERT INTO z VALUES (10), (20), (1020)",
    "CREATE TABLE c (id INT PRIMARY KEY, x INT UNIQUE, FOREIGN KEY (x) REFERENCES p (k) ON UPDATE CASCADE, FOREIGN KEY (x) REFERENCES z (k) ON UPDATE SET NULL)",
    "CREATE TABLE g (id INT PRIMARY KEY, x INT REFERENCES c (x) ON UPDATE CASCADE)",
    TAKER_FIRST,
    "INSERT INTO c VALUES (1, 10), (2, 20)",
    "INSERT INTO g VALUES (1, 10), (2, 20)",
    ...HEARD,
  ];
  const sql = "UPDATE p SET k = CASE id WHEN 1 THEN 20 ELSE 1020 END";
  const expected = await postgresRuns(pg, setup, sql, ["p", "c", "g"]);
  expect(expected.state).toBe("ok");
  for (const way of WAYS)
    expect(await minnowRuns(way, setup, sql, ["p", "c", "g"]), way).toMatchObject(expected);
});
