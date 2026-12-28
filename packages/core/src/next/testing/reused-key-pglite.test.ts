/**
 * A MERGE that deletes a row and gives its key to another one, and the children that reference it,
 * against PostgreSQL (PGlite).
 *
 * Law: where Minnow accepts such a statement, PostgreSQL's rows, whichever way the engine runs it.
 * While children of the deleted row have to be found by that key (ON DELETE CASCADE, SET NULL or SET
 * DEFAULT), it is refused with 0A000 and changes nothing (docs, sql/dml.mdx). It is not refused for
 * a key without children, nor where another row takes no deleted key.
 *
 * Generated: every ON DELETE and ON UPDATE mode or none; one or two foreign keys of the child, or a
 * grandchild; a key taken by a row that changes or by a new one, with and without children; keys that
 * go from one changed row to another; triggers of both tables; each of the engine's three ways.
 *
 * Limits: PostgreSQL gets the rows in an order its unique keys allow, deleted ones first. The default
 * of a reference is a key that stays, except in the pinned test. A child with two keys has no trigger:
 * the log would show which key came first. Where both refuse, only the class of the error is compared.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { createReach, REUSED_KEY_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/database.js";
import { rowHooksTuning } from "../owner/row-trigger-hooks.js";
import { triggerBatchTuning } from "../owner/trigger-batches.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";

vi.setConfig({ testTimeout: heavyTestTimeout(240_000) });

const reach = createReach("reused keys", REUSED_KEY_REACH);
let pg: PGlite;
beforeAll(async () => {
  pg = await PGlite.create();
  // The rows of a join in the order of its source.
  await pg.exec("SET enable_hashjoin = off; SET enable_mergejoin = off");
}, 60_000);
afterAll(async () => {
  await pg.close();
  reach.assertReached();
});
const run = (way: Way): void => {
  triggerBatchTuning.enabled = way === "as it chooses";
  rowHooksTuning.enabled = way !== "native commands";
};
afterEach(() => {
  run("as it chooses");
});

const WAYS = ["as it chooses", "row by row", "native commands"] as const;
type Way = (typeof WAYS)[number];
type Rows = readonly unknown[][];
/** The same statement in both dialects. */
type Text = string | readonly [minnow: string, postgres: string];

const stateOf = (work: Promise<unknown>): Promise<string> =>
  work.then(
    () => "ok",
    (error: unknown) => {
      const { sqlState, code } = error as Record<string, string | undefined>;
      return sqlState ?? code ?? String(error);
    },
  );
const inMinnow = (text: Text): string => (typeof text === "string" ? text : text[0]);
const inPostgres = (text: Text): string => (typeof text === "string" ? text : text[1]);

const trigger = (name: string, when: string, body: string): Text => {
  const head = `CREATE TRIGGER ${name} ${when} FOR EACH ROW`;
  return [
    `${head} BEGIN ${body}; END`,
    `CREATE FUNCTION ${name}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ${body}; RETURN COALESCE(NEW, OLD); END $$; ${head} EXECUTE FUNCTION ${name}()`,
  ];
};

async function postgres(setup: readonly Text[], sql: string, tables: readonly string[]) {
  await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public");
  for (const text of setup) await pg.exec(inPostgres(text));
  const state = await stateOf(pg.exec(sql));
  const rows: Rows[] = [];
  for (const table of tables)
    rows.push((await pg.query<unknown[]>(read(table), [], { rowMode: "array" })).rows);
  return { state, rows };
}

async function minnow(way: Way, setup: readonly Text[], sql: string, tables: readonly string[]) {
  const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  try {
    for (const text of setup) await db.execute(inMinnow(text));
    const all = async (): Promise<Rows[]> => {
      const rows: Rows[] = [];
      for (const table of tables) rows.push((await db.query(read(table))).tuples());
      return rows;
    };
    const before = await all();
    run(way);
    const state = await stateOf(db.execute(sql));
    run("as it chooses");
    return { state, before, rows: await all() };
  } finally {
    await db.close();
  }
}

const read = (table: string): string =>
  `SELECT * FROM ${table} ORDER BY ${table === "log" ? "id, o, n" : "id"}`;

const DELETES = ["CASCADE", "SET NULL", "SET DEFAULT", "RESTRICT", "NO ACTION"] as const;
const UPDATES = [
  "left out",
  "CASCADE",
  "CASCADE",
  "SET NULL",
  "SET DEFAULT",
  "RESTRICT",
  "NO ACTION",
] as const;
/** Whether the action has to find the children of a deleted row. */
const finds = (
  action: (typeof DELETES)[number],
): action is "CASCADE" | "SET NULL" | "SET DEFAULT" =>
  action !== "RESTRICT" && action !== "NO ACTION";

/** The histories of a seed, some to a test: each runs four times. */
const PARTS = [0, 1, 2, 3];
describe.each(seedsFor("next-reused-key", [0x4e01, 0x4e02, 0x4e03]))("seed %i", (seed) => {
  it.each(PARTS)("a deleted key goes to another row (part %i)", async (part) => {
    const random = mulberry32(seed + part * 0x10000);
    const pick = (n: number): number => Math.floor(random() * n);
    const chance = (p: number): boolean => random() < p;
    const one = <T>(values: readonly T[]): T => values[pick(values.length)] as T;

    for (let history = 0; history < 15; history++) {
      reach.beginHistory();
      const count = 5 + pick(4);
      /** Parents by id; the last one stays as it is: it holds the default. */
      const keyOf = (id: number): number => id * 10;
      const ids = Array.from({ length: count - 1 }, (_, n) => n + 1).sort(() => random() - 0.5);
      const doomed = ids.splice(0, 1 + pick(2));
      const changed = ids.splice(0, 1 + pick(ids.length));
      const free = doomed.map(keyOf);
      const taken = new Map<number, "UPDATE" | "INSERT">();
      const source: Array<readonly [id: number, key: number]> = doomed.map((id) => [id, 0]);
      const take = (by: "UPDATE" | "INSERT"): number | undefined => {
        const [key] = free.splice(pick(free.length), 1);
        if (key !== undefined && doomed.includes(key / 10)) taken.set(key, by);
        return key;
      };
      const added = chance(0.5) ? [[500, take("INSERT") ?? 5000] as const] : [];
      let passed = false;
      for (const id of changed) {
        const key = chance(0.6) ? take("UPDATE") : undefined;
        passed ||= key !== undefined && !taken.has(key);
        source.push([id, key ?? 1000 + id]);
        free.push(keyOf(id));
      }
      source.push(...added);

      const shape = one(["one key", "one key", "two keys", "a grandchild"] as const);
      const clause = () => ({ del: one(DELETES), upd: one(UPDATES) });
      const x = clause();
      const y = clause();
      const reference = (column: string, table: string, { del, upd }: typeof x): Text => {
        const text = (action: string): string =>
          `FOREIGN KEY (${column}) REFERENCES ${table} ON DELETE ${del}${action === "left out" ? "" : ` ON UPDATE ${action}`}`;
        // (Without the clause, Minnow has the children follow.)
        return [text(upd), text(upd === "left out" ? "CASCADE" : upd)];
      };
      const table = (head: string, ...keys: readonly Text[]): Text => [
        `CREATE TABLE ${head}, ${keys.map(inMinnow).join(", ")})`,
        `CREATE TABLE ${head}, ${keys.map(inPostgres).join(", ")})`,
      ];
      const last = String(keyOf(count));
      const setup: Text[] = [
        "CREATE TABLE p (id INT PRIMARY KEY, k INT UNIQUE)",
        "CREATE TABLE log (id INT, o INT, n INT)",
        table(
          `c (id INT PRIMARY KEY, x INT DEFAULT ${last}${shape === "a grandchild" ? " UNIQUE" : ""}, y INT DEFAULT ${last}`,
          reference("x", "p (k)", x),
          ...(shape === "two keys" ? [reference("y", "p (k)", y)] : []),
        ),
        `INSERT INTO p SELECT n, n * 10 FROM generate_series(1, ${String(count)}) s(n)`,
      ];
      const tables = ["p", "c", "log"];
      // Half of the keys that go to another row have no children.
      const childless = new Set([...taken.keys()].filter(() => chance(0.4)));
      // An ON UPDATE that refuses is met without children of the changed rows too.
      if (chance(x.upd === "RESTRICT" || x.upd === "NO ACTION" ? 0.8 : 0.1))
        for (const id of changed) childless.add(keyOf(id));
      const keys = Array.from({ length: count }, (_, n) => keyOf(n + 1)).filter(
        (key) => !childless.has(key),
      );
      const children =
        shape === "a grandchild"
          ? keys.map((key) => ({ x: key, y: key }))
          : Array.from({ length: count + 2 }, () => ({ x: one(keys), y: one(keys) }));
      setup.push(
        `INSERT INTO c VALUES ${children.map((row, n) => `(${String(n)}, ${String(row.x)}, ${String(row.y)})`).join(", ")}`,
      );
      if (shape === "a grandchild") {
        setup.push(
          table(`g (id INT PRIMARY KEY, x INT DEFAULT ${last}`, reference("x", "c (x)", y)),
        );
        setup.push("INSERT INTO g SELECT id, x FROM c");
        tables.push("g");
      }
      const heard: string[] = [];
      for (const [name, key] of [
        ["p", "k"],
        ["c", "x"],
      ] as const) {
        if (!chance(0.4) || (name === "c" && shape === "two keys")) continue;
        const event = one(["UPDATE", "DELETE"]);
        const now = event === "DELETE" ? "NULL" : `NEW.${key}`;
        setup.push(
          trigger(
            `t${name}`,
            `${one(["BEFORE", "AFTER"])} ${event} ON ${name}`,
            `INSERT INTO log VALUES (OLD.id, OLD.${key}, ${now})`,
          ),
        );
        heard.push(name);
      }
      const sql = `MERGE INTO p USING (VALUES ${source.map(([id, key]) => `(${String(id)}, ${String(key)})`).join(", ")}) s(n, k) ON p.id = s.n WHEN MATCHED AND p.id IN (${doomed.join(", ")}) THEN DELETE WHEN MATCHED THEN UPDATE SET k = s.k WHEN NOT MATCHED THEN INSERT VALUES (s.n, s.k)`;

      /** The keys that go to another row while an action has to find children by them. */
      const sought = [...taken.keys()].filter(
        (key) =>
          (finds(x.del) && children.some((row) => row.x === key)) ||
          (shape === "two keys" && finds(y.del) && children.some((row) => row.y === key)),
      );
      const label = `seed ${String(seed)} part ${String(part)} history ${String(history)}\n${[...setup.map(inMinnow), sql].join(";\n")}`;
      const expected = await postgres(setup, sql, tables);
      const isRefused = expected.state !== "ok";
      expect(isRefused && !expected.state.startsWith("23"), label).toBe(false);
      for (const way of WAYS) {
        const { state, before, rows } = await minnow(way, setup, sql, tables);
        const about = `${way}, ${state}, PostgreSQL ${expected.state}: ${label}`;
        if (sought.length > 0)
          expect(isRefused ? ["0A000", "23"] : ["0A000"], about).toContain(
            state.startsWith("23") ? "23" : state,
          );
        else expect(state.slice(0, 2), about).toBe(expected.state.slice(0, 2));
        expect(rows, about).toEqual(state === "ok" ? expected.rows : before);
        if (state === "0A000" && heard.length > 0) reach.reach(`refused, a trigger, ${way}`);
        if (state === "ok" && heard.length > 0 && taken.size > 0)
          reach.reach(`accepted, a trigger, ${way}`);
      }

      if (sought.length > 0 && !isRefused) {
        for (const [key, by] of taken)
          if (sought.includes(key)) reach.reach(`refused, the key goes to an ${by}`);
        if (shape === "one key") {
          if (finds(x.del)) reach.reach(`refused, ON DELETE ${x.del}`);
          reach.reach(`refused, ON UPDATE ${x.upd}`);
        } else reach.reach(`refused, ${shape}`);
      } else if (!isRefused && taken.size > 0) {
        for (const by of taken.values()) reach.reach(`accepted, the key goes to an ${by}`);
        reach.reach(`accepted, ON DELETE ${x.del}`);
        reach.reach(`accepted, ON UPDATE ${x.upd}`);
        if (children.some((row) => taken.has(row.x))) reach.reach("accepted, with children");
        if (shape !== "one key") reach.reach(`accepted, ${shape}`);
      } else if (!isRefused) reach.reach("accepted, no deleted key is taken");
      if (!isRefused && sought.length === 0 && passed)
        reach.reach("accepted, a changed key is taken");
      if (isRefused) reach.reach("PostgreSQL refuses it");
    }
  });
});

const PARENTS: readonly Text[] = [
  "CREATE TABLE p (id INT PRIMARY KEY, k INT UNIQUE)",
  "CREATE TABLE log (id INT, o INT, n INT)",
  "INSERT INTO p VALUES (1, 10), (2, 20), (3, 30)",
];
const TAKES =
  "MERGE INTO p USING (VALUES (1), (2)) s(n) ON p.id = s.n WHEN MATCHED AND p.id = 1 THEN DELETE WHEN MATCHED THEN UPDATE SET k = 10";
const LISTENS = trigger("t", "AFTER UPDATE ON c", "INSERT INTO log VALUES (NEW.id, OLD.x, NEW.x)");

describe.each(WAYS)("%s", (way) => {
  it("keeps the children of the row that took a deleted key beside a key that clears", async () => {
    const setup = [
      ...PARENTS,
      "CREATE TABLE c (id INT PRIMARY KEY, x INT REFERENCES p (k) ON DELETE CASCADE ON UPDATE CASCADE)",
      "CREATE TABLE d (id INT PRIMARY KEY, x INT REFERENCES p (k) ON UPDATE SET NULL)",
      "INSERT INTO c VALUES (1, 10), (2, 20), (3, 30)",
    ];
    const refused = await minnow(way, setup, TAKES, ["p", "c"]);
    expect(refused.state).toBe("0A000");
    expect(refused.rows).toEqual(refused.before);
    // Without a child of the deleted row there is nothing to tell apart.
    const childless = [...setup, "DELETE FROM c WHERE id = 1"];
    const accepted = await minnow(way, childless, TAKES, ["p", "c"]);
    expect(accepted).toMatchObject(await postgres(childless, TAKES, ["p", "c"]));
    expect(accepted.state).toBe("ok");
  });

  it("refuses the key of a deleted row for a new one while its children are cleared", async () => {
    const setup = [
      ...PARENTS,
      "CREATE TABLE c (id INT PRIMARY KEY, x INT REFERENCES p (k) ON DELETE SET NULL)",
      "INSERT INTO c VALUES (1, 10), (2, 20)",
      LISTENS,
    ];
    const sql =
      "MERGE INTO p USING (VALUES (1), (9)) s(n) ON p.id = s.n WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT VALUES (9, 10)";
    const { state, before, rows } = await minnow(way, setup, sql, ["p", "c", "log"]);
    expect(state).toBe("0A000");
    expect(rows).toEqual(before);
  });

  it("refuses it above a grandchild for the same reason, not for a unique key", async () => {
    const setup = [
      ...PARENTS,
      "CREATE TABLE c (id INT PRIMARY KEY, x INT UNIQUE REFERENCES p (k) ON DELETE CASCADE)",
      "CREATE TABLE g (id INT PRIMARY KEY, x INT REFERENCES c (x) ON DELETE CASCADE)",
      "INSERT INTO c VALUES (1, 10), (2, 20), (3, 30)",
      "INSERT INTO g VALUES (1, 10), (2, 20), (3, 30)",
    ];
    const { state, before, rows } = await minnow(way, setup, TAKES, ["p", "c", "g"]);
    expect(state).toBe("0A000");
    expect(rows).toEqual(before);
  });

  it("deletes a child that a default gave the deleted key", async () => {
    const setup = [
      ...PARENTS,
      "CREATE TABLE c (id INT PRIMARY KEY, x INT DEFAULT 20 REFERENCES p (k) ON DELETE CASCADE ON UPDATE SET DEFAULT)",
      "INSERT INTO c VALUES (1, 30)",
    ];
    // Row 3 changes first: its child has the key of row 2 when that row's action runs.
    const sql =
      "MERGE INTO p USING (VALUES (3), (2), (1)) s(n) ON p.id = s.n WHEN MATCHED AND p.id = 2 THEN DELETE WHEN MATCHED THEN UPDATE SET k = CASE p.id WHEN 3 THEN 31 ELSE 20 END";
    const expected = await postgres(setup, sql, ["p", "c"]);
    expect(expected).toEqual({
      state: "ok",
      rows: [
        [
          [1, 20],
          [3, 31],
        ],
        [],
      ],
    });
    expect(await minnow(way, setup, sql, ["p", "c"])).toMatchObject(expected);
  });

  it.each([
    [1, 2],
    [2, 1],
  ])("RESTRICT asks for the children of the deleted row alone: %i, %i", async (gone, next) => {
    // (The two orders, as an action may run before the other row's or after it.)
    const setup = [
      ...PARENTS,
      "CREATE TABLE c (id INT PRIMARY KEY, x INT REFERENCES p (k) ON DELETE RESTRICT ON UPDATE CASCADE)",
      `INSERT INTO c VALUES (1, ${String(next * 10)})`,
      trigger("t", "AFTER UPDATE ON p", "INSERT INTO log VALUES (NEW.id, OLD.k, NEW.k)"),
    ];
    const sql = `MERGE INTO p USING (VALUES (${String(gone)}), (${String(next)})) s(n) ON p.id = s.n WHEN MATCHED AND p.id = ${String(gone)} THEN DELETE WHEN MATCHED THEN UPDATE SET k = ${String(gone * 10)}`;
    const tables = ["p", "c", "log"];
    const expected = await postgres(setup, sql, tables);
    expect(expected.rows[1]).toEqual([[1, gone * 10]]);
    expect(await minnow(way, setup, sql, tables)).toMatchObject(expected);
    const child = `INSERT INTO c VALUES (2, ${String(gone * 10)})`;
    const refused = await minnow(way, [...setup, child], sql, tables);
    expect(refused.state).toBe("23001");
    expect(refused.rows).toEqual(refused.before);
  });

  it.each([
    ["no trigger", []],
    ["a trigger", [trigger("t", "AFTER UPDATE ON p", "INSERT INTO log VALUES (NEW.id)")]],
  ])("a key that references itself changes, and is not swapped: %s", async (_, triggers) => {
    const setup = [
      "CREATE TABLE p (id INT PRIMARY KEY REFERENCES p (id) ON UPDATE CASCADE)",
      "CREATE TABLE log (id INT)",
      "INSERT INTO p VALUES (1), (2)",
      ...triggers,
    ];
    for (const sql of ["UPDATE p SET id = id + 10", "UPDATE p SET id = 3 - id"])
      expect(await minnow(way, setup, sql, ["p"]), sql).toMatchObject(
        await postgres(setup, sql, ["p"]),
      );
  });

  it("two keys that reference each other change, and are not swapped", async () => {
    const setup = [
      "CREATE TABLE p (id INT PRIMARY KEY, a INT UNIQUE, b INT UNIQUE, FOREIGN KEY (a) REFERENCES p (b) ON UPDATE CASCADE, FOREIGN KEY (b) REFERENCES p (a) ON UPDATE CASCADE)",
      "INSERT INTO p VALUES (1, 1, 1), (2, 2, 2)",
    ];
    const swapped = await minnow(way, setup, "UPDATE p SET a = 3 - a", ["p"]);
    expect(swapped).toMatchObject(await postgres(setup, "UPDATE p SET a = 3 - a", ["p"]));
    expect(swapped.state).toBe("23505");
  });

  it.each(["", " ON UPDATE CASCADE"])(
    "a child of two keys stays with both parents beside a DELETE%s",
    async (clause) => {
      const setup: Text[] = [
        "CREATE TABLE p (id INT PRIMARY KEY, k INT UNIQUE, u INT UNIQUE)",
        ...[clause].map((own): Text => {
          const text = (action: string): string =>
            `CREATE TABLE c (id INT PRIMARY KEY, x INT REFERENCES p (k) ON DELETE CASCADE${action}, y INT REFERENCES p (u) ON DELETE CASCADE${action}, g INT GENERATED ALWAYS AS (x + y) STORED UNIQUE)`;
          return [text(own), text(" ON UPDATE CASCADE")];
        }),
        "INSERT INTO p VALUES (4, 4, 104), (1, 1000, 101), (2, 1001, 102)",
        "INSERT INTO c (id, x, y) VALUES (2, 1001, 104)",
      ];
      const sql =
        "MERGE INTO p USING (VALUES (1), (2), (4)) s(n) ON p.id = s.n WHEN MATCHED AND p.id = 1 THEN DELETE WHEN MATCHED THEN UPDATE SET u = CASE p.id WHEN 2 THEN 101 ELSE 102 END";
      const expected = await postgres(setup, sql, ["p", "c"]);
      expect(expected.rows[1]).toEqual([[2, 1001, 102, 1103]]);
      expect(await minnow(way, setup, sql, ["p", "c"])).toMatchObject(expected);
    },
  );

  it("two foreign keys over one column write a child once", async () => {
    const setup: Text[] = [
      ...PARENTS,
      ...[""].map((): Text => {
        const text = (action: string): string =>
          `CREATE TABLE c (id INT PRIMARY KEY, x INT REFERENCES p (k)${action}, CONSTRAINT also FOREIGN KEY (x) REFERENCES p (k)${action})`;
        return [text(""), text(" ON UPDATE CASCADE")];
      }),
      "INSERT INTO c VALUES (1, 10), (2, 20)",
      LISTENS,
    ];
    const sql = "UPDATE p SET k = 40 WHERE id = 1";
    const expected = await postgres(setup, sql, ["c", "log"]);
    expect(expected.rows).toEqual([
      [
        [1, 40],
        [2, 20],
      ],
      [[1, 10, 40]],
    ]);
    expect(await minnow(way, setup, sql, ["c", "log"])).toMatchObject(expected);
  });
});

/**
 * Native commands move the children of one row after those of another. Where rows swap keys, the row
 * that took a key must hold it until the other's children have moved. Where an action or a trigger may
 * write it again, the statement is refused for the unique key, as by PostgreSQL.
 */
const BOTH = "ON DELETE CASCADE ON UPDATE CASCADE";
const SWAPS: ReadonlyArray<readonly [name: string, setup: readonly string[], sql: string]> = [
  [
    "two foreign keys write a child's unique key",
    [
      "CREATE TABLE p (id INT PRIMARY KEY, k INT UNIQUE, u INT UNIQUE)",
      `CREATE TABLE c (id INT PRIMARY KEY, x INT REFERENCES p (k) ${BOTH}, y INT REFERENCES p (u) ${BOTH}, UNIQUE (x, y))`,
      `CREATE TABLE g (id INT PRIMARY KEY, x INT, y INT, FOREIGN KEY (x, y) REFERENCES c (x, y) ${BOTH})`,
      "CREATE TRIGGER t AFTER UPDATE ON g FOR EACH ROW BEGIN INSERT INTO log VALUES (NEW.id); END",
      "INSERT INTO p VALUES (1, 10, 10), (2, 20, 20), (3, 30, 30), (4, 40, 40)",
      "INSERT INTO c VALUES (1, 10, 20), (2, 40, 40), (3, 30, 30), (4, 10, 30)",
      "INSERT INTO g SELECT id, x, y FROM c",
    ],
    "UPDATE p SET k = 50 - k, u = 50 - u",
  ],
  [
    "a trigger writes a child's unique key",
    [
      "CREATE TABLE p (id INT PRIMARY KEY, k INT UNIQUE)",
      `CREATE TABLE c (id INT PRIMARY KEY, x INT UNIQUE REFERENCES p (k) ${BOTH})`,
      `CREATE TABLE g (id INT PRIMARY KEY, x INT REFERENCES c (x) ${BOTH})`,
      "CREATE TRIGGER t AFTER UPDATE ON p FOR EACH ROW BEGIN UPDATE c SET x = NULL WHERE id = 1; END",
      "INSERT INTO p VALUES (1, 10), (2, 20)",
      "INSERT INTO c VALUES (1, 10), (2, 20)",
      "INSERT INTO g SELECT id, x FROM c",
    ],
    "UPDATE p SET k = 30 - k",
  ],
  [
    "the statement and an action write one unique key",
    [
      `CREATE TABLE p (id INT PRIMARY KEY, k INT UNIQUE, a INT UNIQUE REFERENCES p (k) ${BOTH})`,
      `CREATE TABLE g (id INT PRIMARY KEY, x INT REFERENCES p (a) ${BOTH})`,
      "CREATE TRIGGER t AFTER UPDATE ON g FOR EACH ROW BEGIN INSERT INTO log VALUES (NEW.id); END",
      "INSERT INTO p VALUES (1, 10, NULL), (2, 20, NULL), (3, 30, NULL)",
      "UPDATE p SET a = CASE id WHEN 1 THEN 30 WHEN 2 THEN 10 ELSE 20 END",
      "INSERT INTO g SELECT id, a FROM p",
    ],
    "UPDATE p SET k = CASE id WHEN 1 THEN 20 WHEN 2 THEN 10 ELSE 30 END, a = CASE id WHEN 1 THEN 20 WHEN 2 THEN NULL ELSE 30 END",
  ],
];
it.each(SWAPS)("a swap by native commands: %s", async (_, statements, sql) => {
  const setup = ["CREATE TABLE log (id INT)", ...statements];
  const tables = ["p", "g"];
  const { state, before, rows } = await minnow("native commands", setup, sql, tables);
  expect(state).toBe("23505");
  expect(rows).toEqual(before);
});

it("MERGE takes values from one sequence in two places only where rows are written together", async () => {
  const setup = (...more: readonly Text[]): Text[] => [
    ...PARENTS,
    "CREATE SEQUENCE s START 100",
    "CREATE TABLE c (id INT PRIMARY KEY, x INT REFERENCES p (k))",
    "INSERT INTO c VALUES (1, 10), (2, 20)",
    ...more,
  ];
  // One value for each row, but in two clauses.
  const sql =
    "MERGE INTO p USING (VALUES (1), (2)) v(n) ON p.id = v.n WHEN MATCHED AND p.id = 1 THEN UPDATE SET k = nextval('s') WHEN MATCHED THEN UPDATE SET k = nextval('s')";
  const one =
    "MERGE INTO p USING (VALUES (1), (2)) v(n) ON p.id = v.n WHEN MATCHED THEN UPDATE SET k = nextval('s')";
  const nests = [
    "CREATE TABLE again (id INT)",
    LISTENS,
    trigger("u", "AFTER INSERT ON log", "INSERT INTO again VALUES (NEW.id)"),
  ];
  // (Which row comes first is open.)
  const keys = (rows: readonly Rows[]): unknown[] => (rows[0] ?? []).map(([, key]) => key).sort();
  const together = await minnow("as it chooses", setup(), sql, ["p"]);
  expect(together.state).toBe("ok");
  expect(keys(together.rows)).toEqual([100, 101, 30]);
  for (const way of ["row by row", "native commands"] as const) {
    const refused = await minnow(way, setup(...nests), sql, ["p", "c"]);
    expect(refused.state).toBe("0A000");
    expect(refused.rows).toEqual(refused.before);
    const accepted = await minnow(way, setup(...nests), one, ["p"]);
    expect(accepted.state).toBe("ok");
    expect(keys(accepted.rows)).toEqual([100, 101, 30]);
  }
});
