/**
 * Triggers of child tables whose order shows without any of them touching a reference, against
 * PostgreSQL (PGlite).
 *
 * Law (docs, sql/triggers.mdx, "Execution order & foreign-key actions"): PostgreSQL's AFTER queue. For
 * each changed row it has the foreign-key actions and the AFTER triggers by name. An action fires the
 * BEFORE triggers of its children in its turn; their AFTER triggers and actions go to the end of the
 * queue. A reference without a clause, whose children follow in Minnow, does what ON UPDATE CASCADE does
 * there.
 *
 * Generated: a parent, two child tables and grandchildren, some children with two references, with a
 * trigger on each or none, BEFORE or AFTER; bodies that change one common row, take values from one
 * sequence, note the row as they find it, or change and delete other children; parent rows that get
 * fresh keys, pass them down, up or in a circle, take those of rows that a MERGE deletes, or leave
 * theirs to rows that it inserts; the statement itself, or a trigger body that runs it; each of the
 * engine's three ways.
 *
 * PostgreSQL checks unique keys row by row. Where it refuses the order in which it finds the rows, the
 * result is that of an order it accepts. For MERGE, that asks for no order, it is that of any of them.
 * Where it accepts none, the statement is refused. But where no two triggers share anything, the rows may
 * swap their keys: the result is that of PostgreSQL if it first gives them keys that no row had.
 *
 * Limits: where a key is taken before it is free, no trigger is BEFORE UPDATE on the parent. Minnow runs
 * those in the order in which it finds the rows.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { createReach, TRIGGER_ROUNDS_REACH } from "../../testing/reach.js";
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
  type Text,
} from "./referential-ways.test-support.js";

vi.setConfig({ testTimeout: heavyTestTimeout(240_000) });

const reach = createReach("the rounds of triggers and actions", TRIGGER_ROUNDS_REACH);
let pg: PGlite;
beforeAll(async () => {
  pg = await PGlite.create();
  // PostgreSQL then changes the rows of p in the order in which they were inserted, or a MERGE lists them.
  await pg.exec(
    ["indexscan", "bitmapscan", "hashjoin", "mergejoin", "material"]
      .map((way) => `SET enable_${way} = off`)
      .join("; "),
  );
}, 60_000);
afterAll(async () => {
  await pg.close();
  reach.assertReached();
});
afterEach(() => {
  run("as it chooses");
});

const IDS = [1, 2, 3, 4] as const;
const orders = <T>(values: readonly T[]): T[][] =>
  values.length < 2
    ? [[...values]]
    : values.flatMap((value, n) =>
        orders([...values.slice(0, n), ...values.slice(n + 1)]).map((rest) => [value, ...rest]),
      );

const FACTORS = { p: 3, l: 5, m: 7, g: 11 } as const;
type Table = keyof typeof FACTORS;
const BODIES = {
  "changes a common row": (table: Table) =>
    `UPDATE common SET v = (v * ${String(FACTORS[table])} + OLD.id) % 100003`,
  "takes from a common sequence": (table: Table) =>
    `INSERT INTO taken (o, n) VALUES (${String(FACTORS[table])}, OLD.id)`,
  "notes the row": (table: Table) =>
    `INSERT INTO log VALUES (OLD.id, ${String(FACTORS[table])}, OLD.n)`,
  "changes a child of the next row": () => "UPDATE l SET n = n * 10 + OLD.id WHERE id = OLD.id + 1",
  "deletes a child of the next row": () => "DELETE FROM l WHERE id = OLD.id + 1",
  "changes children that have a parent": () =>
    "UPDATE m SET n = n * 10 + OLD.id WHERE x IS NOT NULL",
  "deletes children that have a parent": () =>
    "DELETE FROM m WHERE x IS NOT NULL AND id <> OLD.id + 1",
} as const;
type Kind = keyof typeof BODIES;
const SHARED = ["changes a common row", "takes from a common sequence"] as const;
const OF_ANY = [...SHARED, "notes the row"] as const;
const OF_NEXT = ["changes a child of the next row", "deletes a child of the next row"] as const;
const OF_CHILDREN = [
  "changes children that have a parent",
  "deletes children that have a parent",
] as const;

/** The new keys; null for a row that is deleted. */
const SHAPES = {
  "fresh keys": [1010, 1020, 1030, 1040],
  down: [0, 10, 20, 30],
  up: [20, 30, 40, 50],
  circle: [20, 30, 40, 10],
  "the keys of deleted rows": [null, 10, null, 30],
  "rows inserted with the keys of deleted rows": [null, 20, null, 40],
  "rows inserted with the keys of moved rows": [110, 20, 130, 40],
} as const;

const PARTS = [0, 1, 2, 3];
describe.each(seedsFor("next-trigger-rounds", [0x7f01, 0x7f02, 0x7f03]))("seed %i", (seed) => {
  it.each(PARTS)("triggers that share what is not a reference (part %i)", async (part) => {
    const random = mulberry32(seed + part * 0x10000);
    const pick = (n: number): number => Math.floor(random() * n);
    const chance = (p: number): boolean => random() < p;
    const one = <T>(values: readonly T[]): T => values[pick(values.length)] as T;

    for (let history = 0; history < 14; history++) {
      reach.beginHistory();
      const shape = one(Object.keys(SHAPES) as Array<keyof typeof SHAPES>);
      const keys = SHAPES[shape];
      const inserts = shape.startsWith("rows inserted");
      const deletes = keys.some((key) => key === null);
      const isMerge = inserts || deletes;
      const taken = shape === "up" || shape === "circle" || shape.endsWith("moved rows");
      const clause = (): string => one(["", "", " ON UPDATE CASCADE"]);
      /** The key that goes from row to row only asks for the rows of l: none may have one that changes. */
      const asks = deletes && (inserts || chance(0.4));
      const [ofL, ofM, ofG] = [asks ? " ON UPDATE NO ACTION" : clause(), clause(), clause()];
      const onDelete = one([" ON DELETE CASCADE", " ON DELETE SET NULL"]);
      /** Two keys of the parent move the rows of l. */
      const byTwo = !isMerge && chance(0.3);
      /** Each of them moves the rows of g too. */
      const both = byTwo && chance(0.5);
      const tables: Text[] = [
        "CREATE TABLE p (id INT PRIMARY KEY, k INT UNIQUE, n INT, kk INT UNIQUE)",
        withoutClause(
          (follows) =>
            `CREATE TABLE l (id INT PRIMARY KEY, x INT UNIQUE REFERENCES p (k)${ofL || follows}, n INT, y INT${byTwo ? ` REFERENCES p (kk)${ofL || follows}` : ""}${both ? ", UNIQUE (x, y)" : ""})`,
        ),
        withoutClause(
          (follows) =>
            // Where rows of p are deleted, m has their children.
            `CREATE TABLE m (id INT PRIMARY KEY, x INT REFERENCES p ${deletes ? `(id)${onDelete}` : "(k)"}${ofM || follows}, n INT)`,
        ),
        withoutClause(
          (follows) =>
            `CREATE TABLE g (id INT PRIMARY KEY, x INT, n INT, y INT, FOREIGN KEY ${both ? "(x, y) REFERENCES l (x, y)" : "(x) REFERENCES l (x)"} ON DELETE CASCADE${ofG || follows})`,
        ),
        "CREATE TABLE common (id INT PRIMARY KEY, v INT)",
        "CREATE TABLE taken (id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, o INT, n INT)",
        "CREATE TABLE log (id INT, o INT, n INT)",
        "CREATE TABLE q (id INT PRIMARY KEY, n INT)",
      ];
      const rest: Text[] = ["INSERT INTO common VALUES (1, 1)", "INSERT INTO q VALUES (1, 1)"];
      const insert = (table: Table, rows: ReadonlyArray<readonly number[]>): string[] =>
        rows.length === 0
          ? []
          : [`INSERT INTO ${table} VALUES ${rows.map((row) => `(${row.join(", ")})`).join(", ")}`];
      const children = one(orders(IDS)).filter((id) => keys[id - 1] !== null && (!asks || inserts));
      const [some] = children;
      rest.push(
        ...insert(
          "l",
          children.map((id) => [id, id * 10, id, id * 10 + 5]),
        ),
        ...insert(
          "g",
          children
            .filter((id) => id === some || chance(0.6))
            .map((id) => [id, id * 10, id, id * 10 + 5]),
        ),
        ...insert(
          "m",
          [1, 2, 3, 4, 5, 6].map((n) => [n, (1 + pick(4)) * (deletes ? 1 : 10), n]),
        ),
      );

      // Without triggers that fire others, a MERGE goes another way through the engine.
      const onlyOfP = inserts && chance(0.5);
      const events = (table: Table): readonly string[] => {
        if (table === "m" && deletes && onDelete === " ON DELETE CASCADE") return ["DELETE"];
        if (table !== "p" || !isMerge) return ["UPDATE"];
        const both = [inserts ? "INSERT" : "UPDATE", deletes ? "DELETE" : "UPDATE"];
        return onlyOfP || chance(0.5) ? both : [one(both)];
      };
      const shared = chance(0.6) ? one(OF_ANY) : null;
      const fired: Array<readonly [table: Table, timing: "BEFORE" | "AFTER", kind: Kind]> = [];
      for (const table of ["p", "l", "m", "g"] as const) {
        if (onlyOfP ? table !== "p" : !chance(table === "g" ? 0.35 : 0.65)) continue;
        if (asks && (table === "l" || table === "g")) continue;
        for (const event of events(table)) {
          const other = one([...OF_NEXT, ...OF_CHILDREN, ...(deletes ? OF_CHILDREN : [])]);
          const kind = table === "p" && chance(0.4) ? other : (shared ?? one(OF_ANY));
          const isBefore = table === "p" ? !taken && !deletes && chance(0.15) : chance(0.45);
          const timing = isBefore ? "BEFORE" : "AFTER";
          const body = BODIES[kind](table);
          fired.push([table, timing, kind]);
          rest.push(
            trigger(
              `"${one(["A1", "zz"])}_${table}_${event}"`,
              `${timing} ${event} ON ${table}`,
              event === "INSERT" ? body.replaceAll("OLD.", "NEW.") : body,
            ),
          );
        }
      }

      const names = ["p", "l", "m", "g", "common", "taken", "log"];
      /** (A body cannot be a MERGE, and the triggers of what it writes cannot fire a third level.) */
      const inBody =
        !isMerge &&
        fired.every(([, , kind]) => OF_ANY.some((each) => each === kind)) &&
        chance(0.4);
      /** `by`: what each new key is raised by. */
      const scenario = (rows: readonly number[], by = 0) => {
        const to = keys.map((k) => (k === null ? null : k + by));
        const values = to.map((k, n) => `(${String(n + 1)}, ${String(k ?? "NULL")}::int)`);
        const when = to.map((k, n) => `WHEN ${String(n + 1)} THEN ${String(k)}`).join(" ");
        const listed = inserts
          ? [values[0], `(5, ${String(10 + by)})`, values[2], `(6, ${String(30 + by)})`]
          : values;
        const inserted = "WHEN NOT MATCHED THEN INSERT (id, k, n) VALUES (s.i, s.v, s.i)";
        const matched = !inserts
          ? "WHEN MATCHED AND s.v IS NULL THEN DELETE WHEN MATCHED THEN UPDATE SET k = s.v"
          : `WHEN MATCHED THEN ${deletes ? "DELETE" : "UPDATE SET k = s.v"} ${inserted}`;
        const change = isMerge
          ? `MERGE INTO p USING (VALUES ${rows.map((id) => listed[id - 1]).join(", ")}) s(i, v) ON p.id = s.i ${matched}`
          : `UPDATE p SET k = CASE id ${when} END${byTwo ? `, kk = CASE id ${when} END + 5` : ""}`;
        const setup: Text[] = [
          ...tables,
          ...insert(
            "p",
            rows.map((id) => [id, id * 10, id, id * 10 + 5]),
          ),
          ...rest,
          ...(inBody ? [trigger("runs_it", "AFTER UPDATE ON q", change)] : []),
        ];
        return { setup, sql: inBody ? "UPDATE q SET n = 2" : change };
      };
      const accepts = (rows: readonly number[]) => {
        const { setup, sql } = scenario(rows);
        return postgresRuns(pg, setup, sql, names);
      };
      /** The rows get keys that none had, in the same order, and then those they are to have. */
      const inTwoSteps = (rows: readonly number[]) => {
        const { setup, sql } = scenario(rows, 1000);
        const back = [
          "p.k",
          "p.kk",
          "l.x",
          "l.y",
          "g.x",
          ...(both ? ["g.y"] : []),
          ...(deletes ? [] : ["m.x"]),
        ].map((name) => {
          const [table = "", key = ""] = name.split(".");
          return `UPDATE ${table} SET ${key} = ${key} - 1000 WHERE ${key} >= 1000`;
        });
        return postgresRuns(
          pg,
          setup,
          [
            sql,
            "SET session_replication_role = replica",
            ...back,
            "RESET session_replication_role",
          ].join("; "),
          names,
        );
      };
      const order = shape === "down" ? IDS : one(orders(IDS));
      const { setup, sql } = scenario(order);
      const label = `seed ${String(seed)} part ${String(part)} history ${String(history)}\n${[...setup.map(inMinnow), sql].join(";\n")}`;

      const kinds = fired.map(([, , kind]) => kind);
      const below = fired.filter(([table]) => table !== "p");
      /** No two triggers share a table that one of them changes, or a sequence; none changes a child. (One that two keys fire shares with itself.) */
      const isApart =
        SHARED.every((kind) => kinds.filter((each) => each === kind).length < 2) &&
        fired.every(
          ([table, , kind]) =>
            kind === "notes the row" ||
            (SHARED.some((each) => each === kind) &&
              !(byTwo && table === "l") &&
              !(both && table === "g")),
        );
      const wanted = [];
      if (!isMerge && !taken) wanted.push(await accepts(order));
      else if (isApart)
        for (const rows of isMerge ? orders(IDS) : [order]) wanted.push(await inTwoSteps(rows));
      else if (shape === "up") wanted.push(await accepts([...IDS].reverse()));
      else if (isMerge)
        for (const rows of orders(IDS)) {
          const found = await accepts(rows);
          if (found.state !== "23505") wanted.push(found);
        }
      /** Two children may not have one key even for a moment, and no body asks for an order (docs, sql/ddl.mdx). */
      const alone = taken && isApart && ofL !== "";
      for (const way of WAYS) {
        const got = await minnowRuns(way, setup, sql, names);
        const about = `${way}, ${got.state}, PostgreSQL ${wanted.map(({ state }) => state).join(" or ")}: ${label}`;
        if (got.state !== "ok") expect(got.rows, about).toEqual(got.before);
        if (alone && got.state === "23505") continue;
        if (wanted.length === 0) {
          expect(got.state, about).toBe("0A000");
          reach.reach(`a circle is refused, ${way}`);
          continue;
        }
        const same = wanted.filter(({ state }) => state === got.state);
        expect(same.length, about).toBeGreaterThan(0);
        if (got.state !== "ok") continue;
        if (!same.some(({ rows }) => JSON.stringify(rows) === JSON.stringify(got.rows)))
          expect(got.rows, about).toEqual(same[0]?.rows);

        if (shape === "circle") {
          if (below.length > 0) reach.reach("a circle that no body can tell");
          continue;
        }
        const isEarly = [1, 3].some(
          (id) => order.findIndex((n) => n === id) > order.findIndex((n) => n === id + 1),
        );
        if (onlyOfP && !isApart && isEarly)
          reach.reach(
            `rows inserted before their keys are free, ${deletes ? "of deleted rows" : "of moved rows"}`,
          );
        if (below.length === 0) continue;
        reach.reach(`${shape}, ${way}`);
        if (byTwo && kinds.some((kind) => kind !== "notes the row"))
          reach.reach(`children moved by two keys, ${way}`);
        if (asks) reach.reach(`a key that no action goes by, ${way}`);
        if (both && fired.some(([table, , kind]) => table === "g" && kind !== "notes the row"))
          reach.reach(`grandchildren moved by two ways, ${way}`);
        if (inBody) reach.reach(`in a trigger body, ${way}`);
        for (const kind of SHARED) {
          const own = fired.filter(([, , each]) => each === kind);
          const has = (table: Table, timing: "BEFORE" | "AFTER"): boolean =>
            own.some(([each, when]) => each === table && when === timing);
          if (has("p", "AFTER") && (has("l", "BEFORE") || has("m", "BEFORE")))
            reach.reach(`${kind}: the parent's trigger, and a BEFORE trigger of a child`);
          if (has("l", "AFTER") && has("m", "AFTER"))
            reach.reach(`${kind}: AFTER triggers of two children`);
          if (has("l", "BEFORE") && has("m", "BEFORE"))
            reach.reach(`${kind}: BEFORE triggers of two children`);
          if ((has("l", "AFTER") || has("m", "AFTER")) && has("g", "BEFORE"))
            reach.reach(`${kind}: a child's trigger, and a BEFORE trigger of a grandchild`);
        }
        for (const [, , kind] of fired) reach.reach(kind);
      }
    }
  });
});

/** The numbers show whether the foreign-key action or the trigger had its turn first. */
describe.each(["BEFORE", "AFTER"] as const)("%s UPDATE, beside SET DEFAULT", (timing) => {
  it.each([
    ["p", ""],
    ["p", " ON UPDATE CASCADE"],
    ["l", ""],
    ["l", " ON UPDATE CASCADE"],
  ] as const)("a trigger on %s, and a key%s", async (table, clause) => {
    const setup: Text[] = [
      "CREATE SEQUENCE sq START 500",
      "CREATE TABLE p (id INT PRIMARY KEY, k INT UNIQUE)",
      withoutClause(
        (follows) =>
          `CREATE TABLE l (id INT PRIMARY KEY, x INT REFERENCES p (k)${clause || follows})`,
      ),
      "CREATE TABLE m (id INT PRIMARY KEY, x INT DEFAULT nextval('sq') REFERENCES p (k) ON UPDATE SET DEFAULT)",
      "CREATE TABLE taken (id INT PRIMARY KEY, o INT)",
      "INSERT INTO p VALUES (1, 10), (2, 20), (3, 30)",
      "INSERT INTO p SELECT i, i FROM generate_series(500, 520) s(i)",
      "INSERT INTO l VALUES (1, 10), (2, 20), (3, 30)",
      "INSERT INTO m VALUES (1, 10), (2, 20), (3, 30)",
      trigger(
        "takes",
        `${timing} UPDATE ON ${table}`,
        "INSERT INTO taken VALUES (nextval('sq'), OLD.id)",
      ),
    ];
    const tables = ["p", "l", "m", "taken"];
    const sql = "UPDATE p SET k = k + 1000 WHERE id < 4";
    const expected = await postgresRuns(pg, setup, sql, tables);
    expect(expected.state).toBe("ok");
    // A BEFORE trigger of the rows themselves has its turns ahead of all actions.
    const isEarly = timing === "BEFORE" && table === "p";
    for (const way of WAYS) {
      expect(await minnowRuns(way, setup, sql, tables), way).toMatchObject(expected);
      const swap = await minnowRuns(way, setup, "UPDATE p SET k = 30 - k WHERE id < 3", tables);
      expect(swap.state, way).toBe(isEarly ? "ok" : "0A000");
      if (!isEarly) expect(swap.rows, way).toEqual(swap.before);
    }
  });
});

/** Triggers that touch the children, the parent and a third table; those of the child fire for both. */
const SIDES = {
  "no trigger": [],
  "a trigger on the parent": [
    trigger("zz_p", "AFTER UPDATE ON p", "UPDATE l SET n = n * 2 + OLD.id WHERE x = NEW.k"),
  ],
  "a trigger on the child": [
    trigger("zz_l", "AFTER UPDATE ON l", "UPDATE p SET n = n * 3 + OLD.id WHERE k = NEW.x"),
    trigger("b_l", "BEFORE UPDATE ON l", "INSERT INTO log VALUES (OLD.id, OLD.x, OLD.n)"),
  ],
  "triggers on both": [
    trigger("zz_p", "AFTER UPDATE ON p", "UPDATE l SET n = n * 2 + OLD.id WHERE x = NEW.k"),
    trigger("b_l", "BEFORE UPDATE ON l", BODIES["changes a common row"]("l")),
    trigger("zz_l", "AFTER UPDATE ON l", BODIES["changes a common row"]("m")),
  ],
} as const;
/** Rows whose new keys are free, as when a server gives them theirs, are never refused for a trigger. */
describe.each(["one row", "hundreds of rows"] as const)("%s to free keys", (size) => {
  it.each(Object.keys(SIDES) as Array<keyof typeof SIDES>)("%s", async (side) => {
    const count = size === "one row" ? 1 : 300;
    const setup: Text[] = [
      "CREATE TABLE p (id INT PRIMARY KEY, k INT UNIQUE, n INT)",
      withoutClause(
        (follows) => `CREATE TABLE l (id INT PRIMARY KEY, x INT REFERENCES p (k)${follows}, n INT)`,
      ),
      "CREATE TABLE common (id INT PRIMARY KEY, v INT)",
      "CREATE TABLE log (id INT, o INT, n INT)",
      "INSERT INTO common VALUES (1, 1)",
      "INSERT INTO p SELECT i, -i, i FROM generate_series(1, 400) s(i)",
      "INSERT INTO l SELECT i, -((i - 1) % 400 + 1), i FROM generate_series(1, 600) s(i)",
      ...SIDES[side],
    ];
    const sql = `UPDATE p SET k = 1000 - k WHERE id <= ${String(count)}`;
    const tables = ["p", "l", "common", "log"];
    const expected = await postgresRuns(pg, setup, sql, tables);
    expect(expected.state).toBe("ok");
    reach.beginHistory();
    for (const way of WAYS)
      expect(await minnowRuns(way, setup, sql, tables), way).toMatchObject(expected);
    reach.reach(`${size} to free keys, ${side}`);
  });
});
