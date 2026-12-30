/**
 * Two foreign keys over one column of the child, against PostgreSQL (PGlite).
 *
 * Law: PostgreSQL runs the actions parent row by parent row, and for each row in the order in which the
 * foreign keys were made. Each action finds the children by the old key as the actions before it left
 * them. So an earlier key can refuse, clear or default a child that the later one would have moved
 * along, and a child that no longer has the old key is left alone.
 *
 * Generated: every ON DELETE and ON UPDATE mode or none, for both keys; both to one key, to two keys of
 * one table, to two tables, or one within a composite key; NULL references; one or several rows a
 * statement, keys that go from one changed row to the next; a unique reference with a grandchild;
 * triggers of both tables; UPDATE and DELETE; each of the engine's three ways.
 *
 * Limits: a row takes the key of a row changed before it, never of one after it. The default is a key
 * that stays, or NULL. In two cases only the references are checked, or that a refusal (23503) changed
 * nothing. Where a key over one column moves a child before a composite key does, PostgreSQL refuses the
 * pair in between; Minnow may move both columns at once. And where both keys follow, but two different
 * rows that the statement changes, the child ends with either: PostgreSQL's choice is the order of rows.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { createReach, SHARED_COLUMN_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
import {
  inMinnow,
  inPostgres,
  minnowRuns as minnow,
  postgresRuns,
  run,
  trigger,
  WAYS,
  withoutClause,
  type Text,
} from "./referential-ways.test-support.js";

vi.setConfig({ testTimeout: heavyTestTimeout(240_000) });

const reach = createReach("two foreign keys over one column", SHARED_COLUMN_REACH);
let pg: PGlite;
beforeAll(async () => {
  pg = await PGlite.create();
}, 60_000);
afterAll(async () => {
  await pg.close();
  reach.assertReached();
});
afterEach(() => {
  run("as it chooses");
});

const ACTIONS = ["CASCADE", "SET NULL", "SET DEFAULT", "RESTRICT", "NO ACTION"] as const;
const UPDATES = ["left out", "left out", ...ACTIONS] as const;
const SHAPES = ["one key", "two keys", "two tables", "a composite key"] as const;

/** The histories of a seed, some to a test: each runs four times. */
const PARTS = [0, 1, 2, 3];
describe.each(seedsFor("next-shared-column", [0x5c01, 0x5c02, 0x5c03]))("seed %i", (seed) => {
  it.each(PARTS)("the actions of two foreign keys over one column (part %i)", async (part) => {
    const random = mulberry32(seed + part * 0x10000);
    const pick = (n: number): number => Math.floor(random() * n);
    const chance = (p: number): boolean => random() < p;
    const one = <T>(values: readonly T[]): T => values[pick(values.length)] as T;

    for (let history = 0; history < 20; history++) {
      reach.beginHistory();
      const shape = one(SHAPES);
      const event = chance(0.75) ? "UPDATE" : "DELETE";
      const unique = chance(0.25);
      const x = { del: one(ACTIONS), upd: one(UPDATES) };
      const y = { del: one(ACTIONS), upd: one(UPDATES) };

      /** The rows of p by id: k and u. The last one stays as it is: it holds the default. */
      const count = 4 + pick(3);
      const ids = Array.from({ length: count }, (_, n) => n + 1);
      const changed = ids.slice(0, -1).filter(() => chance(0.5));
      if (changed.length === 0) changed.push(1);
      // Where u differs from k, a child has one parent by the first key and another by the second.
      const shift = shape === "two keys" && chance(0.4) ? 1 : 0;
      const old = ids.map((id) => ({ k: id * 10, u: ((id - 1 + shift) % count) * 10 + 10 }));
      const freed: number[] = [];
      const next = changed.map((id) => {
        const taken = freed.length > 0 && chance(0.3) ? freed.splice(0, 1)[0] : undefined;
        freed.push(id * 10);
        const k = taken ?? 1000 + id * 10;
        return { id, k, u: shift === 0 || chance(0.5) ? k : (old[id - 1]?.u ?? k) };
      });

      const reference = (n: 0 | 1): Text => {
        const { del, upd } = n === 0 ? x : y;
        const target =
          n === 0 || shape === "one key"
            ? "(x) REFERENCES p (k)"
            : shape === "two keys"
              ? "(x) REFERENCES p (u)"
              : shape === "two tables"
                ? "(x) REFERENCES q (k)"
                : "(x, y) REFERENCES p (k, u)";
        const text = (action: string): string =>
          `CONSTRAINT f${String(n)} FOREIGN KEY ${target} ON DELETE ${del}${action === "left out" ? "" : ` ON UPDATE ${action}`}`;
        // (Without the clause, Minnow has the children follow.)
        return [text(upd), text(upd === "left out" ? "CASCADE" : upd)];
      };
      // The key made first is not always the one over the first table or column.
      const keys = chance(0.5) ? [reference(0), reference(1)] : [reference(1), reference(0)];
      const [first, second] = inMinnow(keys[0] ?? "").includes("CONSTRAINT f0") ? [x, y] : [y, x];
      const standard = chance(0.8) ? ` DEFAULT ${String(count * 10)}` : "";
      const head = `CREATE TABLE c (id INT PRIMARY KEY, x INT${standard}${unique ? " UNIQUE" : ""}, y INT${standard}`;
      const setup: Text[] = [
        "CREATE TABLE p (id INT PRIMARY KEY, k INT UNIQUE, u INT UNIQUE, UNIQUE (k, u))",
        "CREATE TABLE q (id INT PRIMARY KEY, k INT UNIQUE)",
        "CREATE TABLE log (id INT, o INT, n INT)",
        [
          `${head}, ${keys.map(inMinnow).join(", ")})`,
          `${head}, ${keys.map(inPostgres).join(", ")})`,
        ],
        `INSERT INTO p VALUES ${old.map(({ k, u }, n) => `(${String(n + 1)}, ${String(k)}, ${String(u)})`).join(", ")}`,
        // Most of the new keys exist in the other table too.
        `INSERT INTO q SELECT n, n * 10 FROM generate_series(1, ${String(count)}) s(n)`,
        ...next
          .filter(({ k }) => k > 1000 && chance(0.8))
          .map(({ k }) => `INSERT INTO q VALUES (${String(k)}, ${String(k)})`),
      ];
      const values = ids.map((id) => id * 10);
      const parents: Array<number | null> = unique
        ? values.filter(() => chance(0.6))
        : Array.from({ length: 1 + pick(5) }, () => one(values));
      if (chance(0.3)) parents.push(null);
      const children = parents.map((value) => ({ x: value, y: chance(0.2) ? null : value }));
      if (children.length === 0) children.push({ x: 10, y: 10 });
      setup.push(
        `INSERT INTO c VALUES ${children.map((row, n) => `(${String(n)}, ${String(row.x ?? "NULL")}, ${String(row.y ?? "NULL")})`).join(", ")}`,
      );
      const tables = ["p", "c", "log"];
      if (unique) {
        setup.push(
          "CREATE TABLE g (id INT PRIMARY KEY, x INT REFERENCES c (x) ON DELETE CASCADE ON UPDATE CASCADE)",
          "INSERT INTO g SELECT id, x FROM c",
        );
        tables.push("g");
      }
      let heard = false;
      for (const [name, key] of [
        ["p", "k"],
        ["c", "x"],
      ] as const) {
        if (!chance(0.3)) continue;
        const on = one(["UPDATE", "DELETE"]);
        setup.push(
          trigger(
            `t${name}`,
            `${one(["BEFORE", "AFTER"])} ${on} ON ${name}`,
            `INSERT INTO log VALUES (OLD.id, OLD.${key}, ${on === "DELETE" ? "NULL" : `NEW.${key}`})`,
          ),
        );
        heard = true;
      }
      const list = changed.join(", ");
      const byRow = (key: "k" | "u"): string =>
        `CASE id ${next.map((row) => `WHEN ${String(row.id)} THEN ${String(row[key])}`).join(" ")} END`;
      const sql =
        event === "DELETE"
          ? `DELETE FROM p WHERE id IN (${list})`
          : `UPDATE p SET k = ${byRow("k")}, u = ${byRow("u")} WHERE id IN (${list})`;

      const label = `seed ${String(seed)} part ${String(part)} history ${String(history)}\n${[...setup.map(inMinnow), sql].join(";\n")}`;
      const expected = await postgresRuns(pg, setup, sql, tables);
      const accepted = expected.state === "ok";
      expect(accepted || expected.state.startsWith("23"), `${expected.state}: ${label}`).toBe(true);
      const follows = (action: string): boolean => action === "left out" || action === "CASCADE";
      const bothFollow = event === "UPDATE" && follows(x.upd) && follows(y.upd);
      /** The first key alone moves x to a pair that no parent has. */
      const halfMoved = bothFollow && shape === "a composite key" && first === x;
      /** A child follows two rows: which one it ends with depends on the order of the rows. */
      const twoParents =
        bothFollow &&
        shift > 0 &&
        next.some(({ id }) =>
          children.some(
            (row) =>
              row.x === old[id - 1]?.k &&
              next.some((other) => other.id !== id && row.x === old[other.id - 1]?.u),
          ),
        );
      if (twoParents) reach.reach("UPDATE, a child of two rows");
      for (const way of WAYS) {
        const { state, before, rows } = await minnow(way, setup, sql, tables);
        const about = `${way}, ${state}, PostgreSQL ${expected.state}: ${label}`;
        if ((halfMoved || twoParents) && [state, expected.state].includes("ok")) {
          expect(["ok", "23503"], about).toContain(state);
          if (state === "ok") {
            const [parents = [], moved = []] = rows;
            const refers = ([, k, u]: readonly unknown[]): boolean =>
              k === null ||
              (parents.some((row) => row[1] === k && (twoParents || u === null || row[2] === u)) &&
                (halfMoved || parents.some((row) => row[2] === k)));
            expect(moved.every(refers), about).toBe(true);
            if (halfMoved) reach.reach("UPDATE, a composite key moved whole");
          } else expect(rows, about).toEqual(before);
          continue;
        }
        expect(state, about).toBe(expected.state);
        expect(rows, about).toEqual(accepted ? expected.rows : before);
        if (accepted && heard) reach.reach(`a trigger, ${way}`);
      }

      const keysBefore = new Set(changed.map((id) => id * 10));
      const found = children.filter((row) => row.x !== null && keysBefore.has(row.x)).length;
      if (found === 0) continue;
      if (event === "UPDATE") {
        reach.reach(`UPDATE, first ${first.upd}`);
        reach.reach(`UPDATE, second ${second.upd}`);
        if (second.upd === "left out" && changed.length > 1) {
          if (first.upd !== "left out" && first.upd !== "CASCADE")
            reach.reach(`UPDATE of several rows, ${first.upd} before a key without a clause`);
        }
      } else {
        reach.reach(`DELETE, first ${first.del}`);
        reach.reach(`DELETE, second ${second.del}`);
      }
      if (expected.state === "23001" || expected.state === "23503")
        reach.reach(`${event}, refused with ${expected.state}`);
      if (!accepted) continue;
      reach.reach(`${event}, ${shape}`);
      if (found > 1 && changed.length > 1) reach.reach(`${event}, several rows`);
      if (unique) reach.reach(`${event}, a unique reference`);
      if (children.some((row) => row.x === null)) reach.reach(`${event}, a NULL reference`);
      if (event === "UPDATE" && next.some(({ k }) => k < 1000))
        reach.reach("UPDATE, a key goes to the next row");
    }
  });
});

/** An earlier key that acts on the children of the second changed row, not of the first. */
it.each([
  ["NO ACTION", "23503"],
  ["RESTRICT", "23001"],
  ["SET NULL", "ok"],
  ["SET DEFAULT", "ok"],
])("%s acts before a key without a clause moves the children: %s", async (action, state) => {
  const setup: Text[] = [
    "CREATE TABLE p (id INT PRIMARY KEY, k INT UNIQUE)",
    withoutClause(
      (clause) =>
        `CREATE TABLE c (id INT PRIMARY KEY, x INT DEFAULT 30, CONSTRAINT a FOREIGN KEY (x) REFERENCES p (k) ON UPDATE ${action}, CONSTRAINT b FOREIGN KEY (x) REFERENCES p (k)${clause})`,
    ),
    "INSERT INTO p VALUES (1, 10), (2, 20), (3, 30)",
    "INSERT INTO c VALUES (1, 20)",
  ];
  const sql = "UPDATE p SET k = k + 100 WHERE id < 3";
  const expected = await postgresRuns(pg, setup, sql, ["p", "c"]);
  expect(expected.state).toBe(state);
  for (const way of WAYS)
    expect(await minnow(way, setup, sql, ["p", "c"]), way).toMatchObject(expected);
});
