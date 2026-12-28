/**
 * Primary keys that a MERGE changes, gives up and hands to other rows: the rows against PostgreSQL
 * (PGlite), the old keys against a model.
 *
 * Law: rows, children and what triggers saw are PostgreSQL's; a reference without ON UPDATE follows
 * as with ON UPDATE CASCADE (docs, sql/changing-keys.mdx). Two statements that PostgreSQL accepts
 * are refused: with 0A000 one that gives the key of a deleted row to another while references to the
 * deleted row have to be found by it (docs, sql/dml.mdx), and with 23505 one that gives a row a key
 * that another row left. Old keys lead where `OldKeys` says, in the transaction, after it, after a
 * rollback, a compaction and a reopen; each finds its row and is refused to a new one.
 *
 * Generated: rounds of MERGE over one database; every ON DELETE and ON UPDATE of the children, or
 * none; a parent that references itself; triggers of both tables; keys that go from deleted and from
 * changed rows to changed and to new ones, and in a circle; each of the engine's three ways.
 *
 * Limits: PostgreSQL gets the rows in an order its unique keys allow. For a circle there is none, so
 * there it runs statements over spare keys, only where every reference follows and nothing hears.
 * Where both refuse, only the class of the error is compared. No key expires.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import { createReach, MERGE_REKEY_PGLITE_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/database.js";
import { rowHooksTuning } from "../owner/row-trigger-hooks.js";
import { triggerBatchTuning } from "../owner/trigger-batches.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";

vi.setConfig({ testTimeout: heavyTestTimeout(240_000) });

const reach = createReach("merge rekeys, PGlite", MERGE_REKEY_PGLITE_REACH);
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

const WAYS = ["as it chooses", "row by row", "native commands"] as const;
const use = (way: (typeof WAYS)[number]): void => {
  triggerBatchTuning.enabled = way === "as it chooses";
  rowHooksTuning.enabled = way !== "native commands";
};
afterEach(() => {
  use("as it chooses");
});

/** Undoes a transaction that went well. */
class Undone extends Error {}
/** "ok" or the SQLSTATE of the refusal; any other error is a fault. */
const stateOf = async (work: Promise<unknown>): Promise<string> => {
  try {
    await work;
  } catch (error) {
    if (error instanceof Undone) return "ok";
    const { sqlState, code } = error as { sqlState?: unknown; code?: unknown };
    const state = sqlState ?? code;
    if (typeof state !== "string" || !/^(?!XX)[0-9A-Z]{5}$/u.test(state)) throw error;
    return state;
  }
  return "ok";
};
const theirRows = async (sql: string): Promise<unknown[][]> =>
  (await pg.query<unknown[]>(sql, [], { rowMode: "array" })).rows;
const theirKeys = async (sql: string): Promise<number[]> =>
  (await theirRows(sql)).map(([key]) => Number(key));

/** Where every key that a row left leads. */
class OldKeys {
  readonly #ends = new Map<number, number>();
  get all(): number[] {
    return [...this.#ends.keys()];
  }
  has(key: number): boolean {
    return this.#ends.has(key);
  }
  current(key: number): number {
    return this.#ends.get(key) ?? key;
  }
  /** Rows went `from` one key `to` another, all at once; `held` are the keys with a row now. */
  move(moves: ReadonlyMap<number, number>, held: ReadonlySet<number>): void {
    // What led to a row still does.
    for (const [old, end] of this.#ends) this.#ends.set(old, moves.get(end) ?? end);
    // A key that a row has is no old key.
    for (const [from, to] of moves) if (!held.has(from)) this.#ends.set(from, to);
  }
}

const ON_DELETE = ["CASCADE", "SET NULL", "SET DEFAULT", "NO ACTION", "RESTRICT"] as const;
const ON_UPDATE = ["left out", ...ON_DELETE] as const;
const TO_ITSELF = ["none", "none", "none", "left out", "CASCADE", "SET NULL"] as const;
const follows = (onUpdate: string): boolean => ["none", "left out", "CASCADE"].includes(onUpdate);
const TABLES = {
  "SELECT id, v, up FROM p ORDER BY v": "parents",
  "SELECT n, r FROM c ORDER BY n": "children",
  "SELECT what, n, o, r FROM log ORDER BY what, n, o, r": "what triggers saw",
};

for (const seed of seedsFor("next-merge-rekey-pglite", [0x5e11, 0x5e12, 0x5e13, 0x5e14]))
  it(`a MERGE hands keys on as PostgreSQL does, and every old key leads on (seed ${String(seed)})`, async () => {
    const random = mulberry32(seed);
    const pick = (n: number): number => Math.floor(random() * n);
    const chance = (p: number): boolean => random() < p;
    const one = <T>(values: readonly T[]): T => values[pick(values.length)] as T;

    for (let history = 0; history < 16; history++) {
      reach.beginHistory();
      const way = one(WAYS);
      const size = one([7, 7, 7, 7, 7, 7, 7, 200]);
      const [onDelete, onUpdate, toItself] = [one(ON_DELETE), one(ON_UPDATE), one(TO_ITSELF)];
      const heard = (["c", "p"] as const).filter(() => chance(0.4));
      const children = Array.from({ length: size }, (_, n) => [n, 1 + pick(size)] as const);
      const setupOf = (isOurs: boolean): string[] => {
        const update = (action: string): string => {
          if (action !== "left out") return ` ON UPDATE ${action}`;
          return isOurs ? "" : " ON UPDATE CASCADE";
        };
        return [
          `CREATE TABLE p (id INT PRIMARY KEY, v INT, up INT${toItself === "none" ? "" : ` REFERENCES p (id) ON DELETE SET NULL${update(toItself)}`})`,
          // The default is the parent that no statement touches.
          `CREATE TABLE c (n INT PRIMARY KEY, r INT DEFAULT ${String(size)} REFERENCES p (id) ON DELETE ${onDelete}${update(onUpdate)})`,
          "CREATE TABLE log (what TEXT, n INT, o INT, r INT)",
          ...heard.map((table) => {
            const [name, key] = table === "c" ? ["n", "r"] : ["v", "id"];
            const body = `INSERT INTO log VALUES ('${table}', NEW.${name}, OLD.${key}, NEW.${key});`;
            const head = `CREATE TRIGGER hears_${table} AFTER UPDATE ON ${table} FOR EACH ROW`;
            return isOurs
              ? `${head} BEGIN ${body} END`
              : `CREATE FUNCTION tells_${table}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ${body} RETURN NEW; END $$;
                 ${head} EXECUTE FUNCTION tells_${table}()`;
          }),
          `INSERT INTO p SELECT n, n, ${toItself === "none" ? "NULL" : "CASE WHEN n % 3 = 0 THEN n - 1 END"} FROM generate_series(1, ${String(size)}) s(n)`,
          `INSERT INTO c VALUES ${children.map((row) => `(${row.join(", ")})`).join(", ")}`,
        ];
      };
      const backend = new MemoryBackend();
      let db = await MinnowDatabase.open({ backend });
      try {
        const told = setupOf(true);
        for (const sql of told) await db.execute(sql);
        await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public");
        for (const sql of setupOf(false)) await pg.exec(sql);

        const old = new OldKeys();
        const named = new Set(Array.from({ length: size }, (_, n) => n + 1));
        let fresh = 10_000;
        for (let round = 0; round < 5; round++) {
          // ── The statement: deleted rows first, and a key is free once its row has left it. ──
          const live = (await theirKeys(`SELECT id FROM p WHERE v <> ${String(size)} ORDER BY id`))
            .map((key) => ({ key, at: random() }))
            .sort((a, b) => a.at - b.at)
            .map(({ key }) => key);
          const some = Math.ceil(live.length * one([0.3, 0.6]));
          const deleted = live.splice(0, chance(0.6) ? pick(some + 1) : 0);
          const leaving = live.splice(0, 1 + pick(some));
          const free = [...deleted];
          const next = (): number => {
            if (free.length > 0 && chance(0.65)) return free.splice(pick(free.length), 1)[0] ?? 0;
            return old.all.length > 0 && chance(0.05) ? one(old.all) : fresh++;
          };
          const isCircle =
            follows(onUpdate) &&
            follows(toItself) &&
            heard.length === 0 &&
            leaving.length > 1 &&
            chance(0.3);
          const moves = new Map<number, number>();
          for (const [k, from] of leaving.entries()) {
            moves.set(from, isCircle ? (leaving[(k + 1) % leaving.length] ?? 0) : next());
            if (!isCircle) free.push(from);
          }
          const added = Array.from({ length: pick(3) }, () => [next(), fresh++] as const);
          const source = [
            ...deleted.map((key) => [key, 0, 0]),
            ...[...moves].map(([from, to]) => [from, to, 0]),
            ...added.map(([key, value]) => [-value, key, value]),
          ];
          if (source.length === 0) continue;
          const sql = `MERGE INTO p USING (VALUES ${source.map((row) => `(${row.join(", ")})`).join(", ")}) s(old, new, v)
            ON p.id = s.old
            WHEN MATCHED AND s.new = 0 THEN DELETE
            WHEN MATCHED THEN UPDATE SET id = s.new
            WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.new, s.v)`;
          told.push(sql);
          const about = (what: string): string =>
            `${what}, ${way}, seed ${String(seed)} history ${String(history)}\n${told.join(";\n")}`;

          // ── What it means. ──
          const taken = [...moves.values(), ...added.map(([key]) => key)];
          const held = new Set(await theirKeys("SELECT id FROM p"));
          const withChildren = new Set(await theirKeys("SELECT r FROM c WHERE r IS NOT NULL"));
          const above = new Set(
            await theirKeys(
              `SELECT up FROM p WHERE up IS NOT NULL AND NOT id = ANY ('{${deleted.join(", ")}}'::int[])`,
            ),
          );
          const isRetired = taken.some((key) => old.has(key));
          const isSought = deleted.some(
            (key) =>
              taken.includes(key) &&
              (above.has(key) ||
                (withChildren.has(key) && onDelete !== "NO ACTION" && onDelete !== "RESTRICT")),
          );

          // ── Both run it. ──
          await pg.exec("BEGIN");
          const list = (keys: Iterable<unknown>): string => [...keys].join(", ");
          const theirs = await stateOf(
            pg.exec(
              isCircle
                ? [
                    ...(deleted.length > 0 ? [`DELETE FROM p WHERE id IN (${list(deleted)})`] : []),
                    `UPDATE p SET id = -id WHERE id IN (${list(leaving)})`,
                    `UPDATE p SET id = s.new FROM (VALUES ${list([...moves].map(([from, to]) => `(${String(-from)}, ${String(to)})`))}) s(old, new) WHERE id = s.old`,
                    ...added.map(
                      ([key, value]) =>
                        `INSERT INTO p (id, v) VALUES (${String(key)}, ${String(value)})`,
                    ),
                  ].join(";\n")
                : sql,
            ),
          );
          const [ofParents = "", ofChildren = ""] = Object.keys(TABLES);
          const ourRows = async (): Promise<unknown[]> => [
            (await db.query(ofParents)).tuples(),
            (await db.query(ofChildren)).tuples(),
          ];
          const before = await ourRows();
          const known = [...named];
          const knownNow = await db.resolveKeys("p", known);
          use(way);
          let undone: { readonly state: string; readonly keys: unknown } | null = null;
          if (chance(0.4)) {
            let keys: unknown = null;
            const state = await stateOf(
              db.transaction(async (tx) => {
                await tx.execute(sql);
                keys = await tx.resolveKeys("p", known);
                throw new Undone();
              }),
            );
            undone = { state, keys };
            expect(await ourRows(), about("rows after a rollback")).toEqual(before);
            expect(await db.resolveKeys("p", known), about("rolled back")).toEqual(knownNow);
          }
          const ours = await stateOf(db.execute(sql));
          use("as it chooses");
          if (undone !== null) expect(undone.state, about("in a transaction")).toBe(ours);

          reach.reach(way);
          for (const table of heard)
            reach.reach(table === "c" ? "a trigger of the children" : "a trigger of the parent");
          if (toItself !== "none") reach.reach("a parent that references itself");
          if (leaving.some((key) => withChildren.has(key)))
            reach.reach(`children of a changed key, ON UPDATE ${onUpdate}`);
          if (deleted.some((key) => withChildren.has(key)))
            reach.reach(`children of a deleted key, ON DELETE ${onDelete}`);

          if (ours !== "ok") {
            await pg.exec("ROLLBACK");
            told.pop();
            expect(await ourRows(), about("rows after a refusal")).toEqual(before);
            expect(await db.resolveKeys("p", known), about("refused")).toEqual(knownNow);
            if (ours === "0A000") {
              expect(isSought, about("refused with 0A000")).toBe(true);
              reach.reach("refused with 0A000");
            } else if (theirs === "ok") {
              expect([ours, isRetired], about("refused")).toEqual(["23505", true]);
              reach.reach("a retired key is refused");
            } else {
              expect(ours.slice(0, 2), about("refused")).toBe(theirs.slice(0, 2));
              reach.reach("both refuse");
            }
            continue;
          }
          expect(theirs, about("PostgreSQL")).toBe("ok");
          expect(isRetired, about("a retired key was taken")).toBe(false);
          await pg.exec("COMMIT");

          // ── Rows as PostgreSQL has them, old keys as the model has them. ──
          for (const [query, what] of Object.entries(TABLES))
            expect((await db.query(query)).tuples(), about(what)).toEqual(await theirRows(query));
          const led = old.all.filter((key) => moves.has(old.current(key)));
          for (const key of [...deleted, ...leaving]) held.delete(key);
          for (const key of taken) {
            held.add(key);
            named.add(key);
          }
          old.move(moves, held);
          if (undone !== null) {
            expect(undone.keys, about("old keys in the transaction")).toEqual(
              known.map((key) => old.current(key)),
            );
            reach.reach("rolled back first");
          }
          const keys = [...named];
          const wanted = keys.map((key) => old.current(key));
          expect(await db.resolveKeys("p", keys), about("old keys")).toEqual(wanted);
          if (chance(0.4)) {
            const isCompacted = chance(0.5);
            if (isCompacted) await db.compact();
            await db.close();
            db = await MinnowDatabase.open({ backend });
            expect(await db.resolveKeys("p", keys), about("reopened")).toEqual(wanted);
            reach.reach(isCompacted ? "compacted and reopened" : "reopened");
          }
          for (const key of old.all.slice(-6)) {
            const end = String(old.current(key));
            for (const [table, column] of [
              ["p", "id"],
              ["c", "r"],
            ] as const) {
              const by = (value: string): string =>
                `SELECT count(*)::int FROM ${table} WHERE ${column} = ${value}`;
              expect(
                (await db.query(by("$1::int"), [key])).tuples(),
                about(`${table} by the old key ${String(key)}`),
              ).toEqual(await theirRows(by(end)));
            }
            expect(
              await stateOf(db.execute("INSERT INTO p (id, v) VALUES ($1, 0)", [key])),
              about(`a new row with the old key ${String(key)}`),
            ).toBe("23505");
          }
          expect(await db.checkIntegrity(), about("integrity")).toMatchObject({
            ok: true,
            brokenKeyForwards: [],
          });

          if (size > 7) reach.reach("hundreds of rows");
          if (led.length > 0) reach.reach("a row with old keys changes its key again");
          if (isCircle) reach.reach("keys go in a circle");
          for (const key of moves.values())
            if (deleted.includes(key)) reach.reach("a deleted key goes to a changed row");
            else if (moves.has(key) && !isCircle)
              reach.reach("a changed key goes to a changed row");
          for (const [key] of added)
            if (deleted.includes(key)) reach.reach("a deleted key goes to a new row");
            else if (moves.has(key)) reach.reach("a changed key goes to a new row");
        }
      } finally {
        use("as it chooses");
        await db.close();
      }
    }
  });
