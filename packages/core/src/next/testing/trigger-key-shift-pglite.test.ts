/**
 * Trigger bodies that find children by a key which the same statement changes, against PostgreSQL
 * (PGlite).
 *
 * Law (docs, sql/triggers.mdx, "Execution order & foreign-key actions"): AFTER triggers and foreign-key
 * actions run in PostgreSQL's AFTER queue, for each changed row by trigger name, and then the next row's.
 * So a body finds the children of the rows before it moved, and those of the rows after it not yet. A
 * reference without a clause, whose children follow in Minnow, does what ON UPDATE CASCADE does there.
 *
 * Generated: a parent table whose rows get fresh keys, pass keys up or down, along a chain or in a
 * circle; UPDATE, MERGE and ON CONFLICT DO UPDATE, some of which insert or delete a row too; bodies that
 * read, change, clear, delete and insert children by the old or the new key, before and after the action
 * by name; children with triggers of their own, which find grandchildren or other children of the parent by
 * a key of theirs, also where no trigger of the parent does; each of the engine's three ways.
 *
 * PostgreSQL checks unique keys row by row, so it accepts only the orders in which a row leaves a key
 * before another one takes it. Where it accepts the order the statement asks for, the rows are the same.
 * Else, and for MERGE, which asks for none, they are those of one of the orders that it accepts. Where
 * it accepts none, the statement is refused, unless no body can tell.
 *
 * Limits: what native commands refuse whatever the keys (docs, "A few forms are not supported yet") is
 * only checked to change nothing. A body that finds a child by its id finds one of its own row:
 * PostgreSQL asks for the parent of a child whenever the transaction has written that child before, also
 * where the reference stays as it is, and then refuses one whose turn to move is still to come.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { createReach, TRIGGER_KEY_SHIFT_REACH } from "../../testing/reach.js";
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

const reach = createReach("trigger bodies beside moving references", TRIGGER_KEY_SHIFT_REACH);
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

const orders = <T>(values: readonly T[]): T[][] =>
  values.length < 2
    ? [[...values]]
    : values.flatMap((value, n) =>
        orders([...values.slice(0, n), ...values.slice(n + 1)]).map((rest) => [value, ...rest]),
      );

/** What a body does with the children that hold the key `k`. */
const BODIES = {
  reads: (k: string) =>
    `INSERT INTO log VALUES (OLD.id, (SELECT MIN(id) FROM l WHERE x = ${k}), (SELECT SUM(n) FROM l WHERE x = ${k}))`,
  updates: (k: string) => `UPDATE l SET n = n * 3 + ${k} WHERE x = ${k}`,
  clears: (k: string) => `UPDATE l SET x = NULL WHERE x = ${k}`,
  deletes: (k: string) => `DELETE FROM l WHERE x = ${k}`,
  inserts: (k: string) => `INSERT INTO l VALUES (100 + OLD.id, ${k}, 7)`,
  "leaves the references alone": (k: string) => `UPDATE l SET n = n * 3 + ${k} WHERE id = OLD.id`,
} as const;
const DOES = [
  "reads",
  "updates",
  "updates",
  "clears",
  "deletes",
  "deletes",
  "inserts",
  "leaves the references alone",
] as const;
const SHAPES = ["fresh keys", "down", "up", "chain", "circle"] as const;
/** What happens to a row of p: its new key, or null for a row that is deleted. */
type Change = readonly [id: number, key: number | null];
const keyOf = (id: number): number => id * 10;

const PARTS = [0, 1, 2, 3];
describe.each(seedsFor("next-trigger-key-shift", [0x7e01, 0x7e02, 0x7e03]))("seed %i", (seed) => {
  it.each(PARTS)("bodies find children by a key that changes (part %i)", async (part) => {
    const random = mulberry32(seed + part * 0x10000);
    const pick = (n: number): number => Math.floor(random() * n);
    const chance = (p: number): boolean => random() < p;
    const one = <T>(values: readonly T[]): T => values[pick(values.length)] as T;

    for (let history = 0; history < 25; history++) {
      reach.beginHistory();
      const ids = Array.from({ length: 4 + pick(2) }, (_, n) => n + 1);
      const changed = ids.filter(() => chance(0.7)).slice(0, 4);
      if (changed.length < 2) changed.splice(0, 2, 1, 2);
      const shape = one(SHAPES);
      const cycle = shape === "chain" || shape === "circle" ? one(orders(changed)) : changed;
      const fresh = (id: number): number => 1000 + keyOf(id);
      const before = (n: number): number | undefined => cycle.at(shape === "up" ? n + 1 : n - 1);
      const next = new Map<number, number | null>();
      for (const [n, id] of cycle.entries()) {
        const isEnd = shape === "up" ? n === cycle.length - 1 : n === 0 && shape !== "circle";
        next.set(id, shape === "fresh keys" || isEnd ? fresh(id) : keyOf(before(n) ?? 0));
      }

      const form = one(["UPDATE", "MERGE", "ON CONFLICT"] as const);
      /** The first of a chain may leave by being deleted, and a new row may take the last key. */
      const [first = 0] = cycle;
      const last = shape === "up" ? first : cycle.at(-1);
      const extra = shape === "circle" ? 0 : random();
      const deleted = form === "MERGE" && extra > 0.75 && shape !== "up" ? first : null;
      if (deleted !== null) next.set(deleted, null);
      const inserted = form !== "UPDATE" && deleted === null && extra > 0.5 ? 9 : null;
      if (inserted !== null) next.set(inserted, chance(0.7) ? keyOf(last ?? 0) : fresh(inserted));

      const unique = chance(0.35);
      const clause = one(["", "", " ON UPDATE CASCADE"]);
      const onDelete = one(["", " ON DELETE CASCADE"]);
      const setup: Text[] = [
        "CREATE TABLE p (id INT PRIMARY KEY, k INT UNIQUE, n INT)",
        withoutClause(
          (follows) =>
            `CREATE TABLE l (id INT PRIMARY KEY, x INT${unique ? " UNIQUE" : ""} REFERENCES p (k)${onDelete}${clause || follows}, n INT)`,
        ),
        // Grandchildren, or other children of p.
        withoutClause(
          (follows) =>
            `CREATE TABLE g (id INT PRIMARY KEY, x INT REFERENCES ${unique ? "l (x) ON DELETE CASCADE" : `p (k)${onDelete}`}${follows}, n INT)`,
        ),
        "CREATE TABLE log (id INT, o INT, n INT)",
      ];
      const tables = ["p", "l", "g", "log"];
      const base = setup.length;
      const order = chance(0.5) ? ids : one(orders(ids));
      const parents = (rows: readonly number[]): string[] =>
        rows.map((id) => `INSERT INTO p VALUES (${[id, keyOf(id), id].join(", ")})`);
      const rest: Text[] = [];
      // Row n of l is one of row n of p.
      const children = unique ? ids : [...ids, ...ids.filter(() => chance(0.6))];
      for (const [n, id] of children.entries()) {
        const row = [n + 1, keyOf(id), n + 1].join(", ");
        rest.push(`INSERT INTO l VALUES (${row})`);
        if (chance(0.8)) rest.push(`INSERT INTO g VALUES (${row})`);
      }

      const does = new Set<keyof typeof BODIES>();
      const looked: Array<`${(typeof DOES)[number]} by ${"OLD" | "NEW"}.k`> = [];
      /** The parent's triggers then have no part in it: one of the children looks up by its key. */
      const isNested = chance(0.25);
      const names = isNested ? [] : chance(0.4) ? ['"A1"', "zz"] : [one(['"A1"', "zz"])];
      /** Where no body can tell, a circle is allowed. */
      const isApart = shape === "circle" && !isNested && chance(0.3);
      for (const name of names) {
        const kind = isApart ? "leaves the references alone" : one(DOES);
        does.add(kind);
        const k = one(["OLD.k", "OLD.k", "NEW.k"] as const);
        rest.push(trigger(name, "AFTER UPDATE ON p", BODIES[kind](k)));
        looked.push(`${kind} by ${k}`);
      }
      const other = one(["updates", "deletes", "clears"] as const);
      if (deleted !== null && !isNested && chance(0.6)) {
        does.add(other);
        rest.push(trigger("row_deleted", "AFTER DELETE ON p", BODIES[other]("OLD.k")));
      }
      if (inserted !== null && !isNested && chance(0.6)) {
        does.add(other);
        rest.push(trigger("row_inserted", "AFTER INSERT ON p", BODIES[other]("NEW.k")));
      }
      const heard = new Set<"UPDATE" | "DELETE" | "INSERT" | "grandchildren" | "other children">();
      const x = one(["OLD.x", "OLD.x", "NEW.x"] as const);
      const below = one([
        `UPDATE g SET n = n * 3 + ${x} WHERE x = ${x}`,
        `DELETE FROM g WHERE x = ${x}`,
      ]);
      for (const [name, event, body] of [
        [
          "lu",
          "UPDATE",
          isNested || chance(0.5) ? below : "INSERT INTO log VALUES (OLD.id, OLD.x, NEW.x)",
        ],
        ["ld", "DELETE", "INSERT INTO log VALUES (OLD.id, OLD.x, OLD.n)"],
        ["li", "INSERT", "INSERT INTO log VALUES (NEW.id, NEW.x, NEW.n)"],
      ] as const)
        if (event === "UPDATE" && (isNested || isApart) ? isNested : chance(0.3)) {
          rest.push(trigger(name, `AFTER ${event} ON l`, body));
          heard.add(body !== below ? event : unique ? "grandchildren" : "other children");
        }

      const list: Change[] = [
        ...order.filter((id) => next.has(id)).map((id): Change => [id, next.get(id) ?? null]),
        ...(inserted === null ? [] : [[inserted, next.get(inserted) ?? null] as const]),
      ];
      const statement = (kind: typeof form, rows: readonly Change[]): string => {
        const values = rows.map(([id, k]) => `(${String(id)}, ${String(k ?? "NULL::int")})`);
        const when = rows.map(([id, k]) => `WHEN ${String(id)} THEN ${String(k)}`).join(" ");
        const remove =
          deleted === null ? "" : `WHEN MATCHED AND p.id = ${String(deleted)} THEN DELETE `;
        return {
          UPDATE: `UPDATE p SET k = CASE id ${when} END WHERE id IN (${rows.map(([id]) => String(id)).join(", ")})`,
          MERGE: `MERGE INTO p USING (VALUES ${values.join(", ")}) s(i, v) ON p.id = s.i ${remove}WHEN MATCHED THEN UPDATE SET k = s.v WHEN NOT MATCHED THEN INSERT (id, k) VALUES (s.i, s.v)`,
          "ON CONFLICT": `INSERT INTO p (id, k) VALUES ${values.join(", ")} ON CONFLICT (id) DO UPDATE SET k = EXCLUDED.k`,
        }[kind];
      };
      const sql = statement(form, list);
      const setupOf = (rows: readonly number[]): Text[] => [
        ...setup.slice(0, base),
        ...parents(rows),
        ...rest,
      ];
      const inOrder = setupOf(order);
      const label = `seed ${String(seed)} part ${String(part)} history ${String(history)}\n${[...inOrder.map(inMinnow), sql].join(";\n")}`;

      const asked = await postgresRuns(pg, inOrder, sql, tables);
      const accepted = [];
      if (form === "MERGE" || asked.state !== "ok")
        for (const rows of orders(list)) {
          const held = new Set(rows.flatMap(([id]) => (id === inserted ? [] : [id])));
          const isFree = rows.every(([id, k]) => {
            held.delete(id);
            return ![...held].some((each) => keyOf(each) === k);
          });
          if (!isFree) continue;
          // Of a MERGE with ON CONFLICT the order is known. It deletes none: then it is that of p.
          const known = rows.flatMap(([id]) => (id === inserted ? [] : [id]));
          accepted.push(
            deleted === null
              ? await postgresRuns(pg, inOrder, statement("ON CONFLICT", rows), tables)
              : await postgresRuns(
                  pg,
                  setupOf([...known, ...ids.filter((id) => !next.has(id))]),
                  statement("MERGE", rows),
                  tables,
                ),
          );
        }

      const taken = new Set(list.map(([, k]) => k));
      const meets = [...does].some((kind) => kind !== "leaves the references alone");
      /** A body that changes only n still fires the trigger that logs the reference. */
      const tells =
        meets || heard.has("grandchildren") || heard.has("other children") || heard.has("UPDATE");
      /** Native commands run it, which have neither ON CONFLICT nor queries of their own. */
      const nested = heard.size > 0;
      const beyond = nested && (form === "ON CONFLICT" || does.has("reads"));
      /** Children of a deleted row, and those of the row that takes its key (docs, sql/dml.mdx). */
      const reused = deleted !== null && onDelete !== "" && taken.has(keyOf(deleted));
      /** The row hooks do not wait with an inserted row until its key is free. */
      const early = inserted !== null && asked.state !== "ok";
      /** Two children may not have one key even for a moment, and no body asks for an order (docs, sql/ddl.mdx). */
      const alone = unique && clause !== "" && !tells;
      for (const way of WAYS) {
        const got = await minnowRuns(way, inOrder, sql, tables);
        const states = [asked, ...accepted].map(({ state }) => state).join(" or ");
        const about = `${way}, ${got.state}, PostgreSQL ${states}: ${label}`;
        if (got.state !== "ok") expect(got.rows, about).toEqual(got.before);
        if (got.state === "0A000" && (beyond || reused || early)) continue;
        if (asked.state === "ok" && form !== "MERGE") {
          expect(got, about).toMatchObject(asked);
        } else if (alone && got.state === "23505") {
          continue;
        } else if (accepted.length === 0) {
          if (tells) expect(got.state, about).toBe("0A000");
          else expect(got.state, about).toBe("ok");
        } else {
          const same = accepted.filter(({ state }) => state === got.state);
          expect(same.length, about).toBeGreaterThan(0);
          if (got.state !== "ok") continue;
          if (!same.some(({ rows }) => JSON.stringify(rows) === JSON.stringify(got.rows)))
            expect(got.rows, about).toEqual(same[0]?.rows);
        }
        if (got.state !== "ok") {
          if (accepted.length === 0) reach.reach(`a circle is refused, ${way}`);
          continue;
        }
        if (!tells) {
          if (shape === "circle") reach.reach("a circle that no body can tell");
          continue;
        }
        if (shape !== "circle") reach.reach(`${shape}, ${way}`);
        for (const each of looked) reach.reach(each);
        reach.reach(`${form}, ${way}`);
        if (asked.state !== "ok") reach.reach(`a key is taken before it is free, ${way}`);
        for (const each of heard) reach.reach(`children with a trigger: ${each}`);
        if (isNested && shape !== "fresh keys")
          reach.reach(`only a child's trigger can tell, ${way}`);
        if (names.length > 1) reach.reach("a body on either side of the action");
        if (inserted !== null) reach.reach("a row is inserted too");
        if (deleted !== null && taken.has(keyOf(deleted)))
          reach.reach("a row takes the key of a deleted one");
      }
    }
  });
});

/**
 * x takes its value from p and from q, and the trigger changes q with p. PostgreSQL refuses to change the
 * rows in the order they have here where that one passes a key to a row before it is free.
 */
it.each(["", " UNIQUE"])(
  "a trigger that moves a second key of the child (x INT%s)",
  async (unique) => {
    const tables = ["p", "q", "l"];
    const setup = (rows: string): Text[] => [
      "CREATE TABLE p (id INT PRIMARY KEY, k INT UNIQUE)",
      "CREATE TABLE q (id INT PRIMARY KEY, k INT UNIQUE)",
      withoutClause(
        (clause) =>
          `CREATE TABLE l (id INT PRIMARY KEY, x INT${unique} REFERENCES p (k)${clause}, FOREIGN KEY (x) REFERENCES q (k)${clause})`,
      ),
      `INSERT INTO p VALUES ${rows}`,
      `INSERT INTO q VALUES ${rows}`,
      "INSERT INTO l VALUES (1, 10), (2, 20), (3, 30)",
      trigger("zz", "AFTER UPDATE ON p", "UPDATE q SET k = NEW.k WHERE id = OLD.id"),
    ];
    const up = "(1, 10), (2, 20), (3, 30)";
    const down = "(3, 30), (2, 20), (1, 10)";
    for (const [change, order] of [
      ["k - 10", up],
      ["k + 10", down],
    ] as const) {
      const sql = `UPDATE p SET k = ${change}`;
      const expected = await postgresRuns(pg, setup(order), sql, tables);
      expect(expected.state).toBe("ok");
      for (const way of WAYS)
        for (const rows of [up, down])
          expect(await minnowRuns(way, setup(rows), sql, tables), way).toMatchObject(expected);
    }
    for (const way of WAYS) {
      const { state, before, rows } = await minnowRuns(
        way,
        setup(up),
        "UPDATE p SET k = 40 - k",
        tables,
      );
      expect(state, way).toBe("0A000");
      expect(rows, way).toEqual(before);
    }
  },
);
