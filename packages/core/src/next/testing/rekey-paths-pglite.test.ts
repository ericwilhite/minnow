/**
 * Primary keys that change where a new key reaches one column of a child over two paths: the rows
 * against PostgreSQL (PGlite), the old keys against the model.
 *
 * Law: a statement that Minnow accepts ends with PostgreSQL's rows (docs, sql/changing-keys.mdx,
 * "References move with the row"; a reference without ON UPDATE and one NOT ENFORCED follow as with
 * ON UPDATE CASCADE). One that it refuses changes nothing, old keys included. With 0A000 it may
 * refuse only what docs, sql/dml.mdx, "When two foreign keys write one column", names: several rows,
 * and a key that another one had, an action that does not hand on the key, or a part of a key.
 * An old key leads to its row, whatever statement moved that row (`KeyModel`), and is refused to
 * others. The model learns of changed keys only from PostgreSQL's rows before and after.
 *
 * Generated: r gives s, a, c and d their first key column, over s and a too. One to three foreign keys
 * of c share it, and it may be a part of c's own key. Keys change in one to three rows of r, to new
 * keys, to those of others and in a circle, by UPDATE, UPDATE FROM, MERGE and `update()`, by
 * current and by old keys; s and a change their second column or move to another row of r; rows of c
 * are written with old keys, by upsert too; a trigger writes one. Transactions that roll back, compactions, reopens,
 * each of the engine's three ways, forwarding on and off.
 *
 * (`m` is never the same in two rows: a pair (t, m) that an action puts together is no old key.)
 *
 * Where all keys follow, PostgreSQL may check its foreign keys at the end only.
 *
 * Limits: PostgreSQL enforces every key. A history ends where one that is NOT ENFORCED is left without a
 * parent; then the enforced ones have to have theirs. PostgreSQL gets keys passed along over free ones, and none with NO ACTION or RESTRICT. Where both refuse, only the class of the
 * error is compared. Some orders of several actions are refused with 23503 (docs, sql/dml.mdx).
 * mergeKey, expiry, crashes and live results are left to the mutable-keys suites.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import { createReach, REKEY_PATHS_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import type { KeyChange, KeyInput } from "../owner/api.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
import {
  KeyModel,
  keyOf,
  sure,
  token,
  withKey,
  type Cell,
  type Key,
  type Reference,
  type Row,
  type Table,
} from "./mutable-keys-model.test-support.js";
import {
  inMinnow,
  inPostgres,
  run,
  trigger,
  WAYS,
  type Text,
  withoutClause,
} from "./referential-ways.test-support.js";

vi.setConfig({ testTimeout: heavyTestTimeout(240_000) });

const reach = createReach("keys that change over two paths", REKEY_PATHS_REACH);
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

const HISTORIES = 5;
const STEPS = 14;
const RETENTION = 864_000_000;
const DEFAULT = 90;

/** Every table has `n`, which never changes: it tells a row from the others whatever its key is. */
interface Shape extends Table {
  readonly columns: readonly string[];
}
const stateOf = (error: unknown): string => {
  const { sqlState, code } = error as { sqlState?: string; code?: string };
  const state = sqlState ?? code;
  if (state === undefined || !/^(?!XX)[0-9A-Z]{5}$/u.test(state)) throw error;
  return state;
};
const follows = ({ enforced, onUpdate }: Reference): boolean =>
  !enforced || onUpdate === "FOLLOW" || onUpdate === "CASCADE";

class Draw {
  readonly #random: () => number;
  constructor(seed: number) {
    this.#random = mulberry32(seed);
  }
  below(n: number): number {
    return Math.floor(this.#random() * n);
  }
  chance(p: number): boolean {
    return this.#random() < p;
  }
  one<T>(values: readonly T[]): T {
    return values[this.below(values.length)] as T;
  }
  some<T>(values: readonly T[], count: number): T[] {
    const left = [...values];
    return Array.from({ length: Math.min(count, left.length) }, () =>
      sure(left.splice(this.below(left.length), 1)[0]),
    );
  }
}

function shapes(draw: Draw): Shape[] {
  const isPlain = draw.chance(0.6);
  const reference = (columns: readonly string[], to: string): Reference => {
    const enforced = !draw.chance(0.2);
    const action = isPlain
      ? draw.one(["FOLLOW", "FOLLOW", "CASCADE"] as const)
      : draw.one([
          "FOLLOW",
          "CASCADE",
          "SET NULL",
          "SET DEFAULT",
          "NO ACTION",
          "RESTRICT",
        ] as const);
    // What a NOT ENFORCED key says does not count.
    const onUpdate = enforced ? action : draw.one(["FOLLOW", "RESTRICT", "SET NULL"] as const);
    return { columns, to, enforced, onUpdate, onDelete: "CASCADE" };
  };
  const table = (
    name: string,
    columns: readonly string[],
    key: readonly string[],
    references: readonly Reference[],
  ): Shape => ({
    name,
    columns: ["n", ...columns],
    key,
    references,
    unique: [],
    plain: ["n"],
    checked: false,
    logged: false,
  });
  const sKey = draw.chance(0.6) ? ["t", "m"] : ["t"];
  const s = table("s", ["t", "m"], sKey, [reference(["t"], "r")]);
  const aKey = draw.chance(0.6) ? ["t", "m"] : ["t"];
  const above = sKey.length === 1 && draw.chance(0.4) ? "s" : "r";
  const a = table("a", ["t", "m"], aKey, [reference(["t"], above)]);
  const to = {
    r: () => reference(["t"], "r"),
    s: () => reference(sKey.length === 1 ? ["t"] : ["t", "sm"], "s"),
    a: () => reference(aKey.length === 1 ? ["t"] : ["t", "am"], "a"),
  };
  const parents = draw.some(["r", "s", "a"] as const, 1 + draw.below(3));
  const isInKey = draw.chance(0.5);
  const c = table(
    "c",
    ["t", "sm", "am", "k"],
    isInKey ? ["t", "k"] : ["k"],
    parents.map((name) => to[name]()),
  );
  const d = table(
    "d",
    ["t", "k"],
    ["n"],
    [
      // Rows of c are deleted: a key that is NOT ENFORCED would leave its rows as they are.
      { ...reference(isInKey ? ["t", "k"] : ["k"], "c"), enforced: true },
      reference(["t"], "r"),
    ],
  );
  return [table("r", ["t"], ["t"], []), s, a, c, ...(draw.chance(0.5) ? [d] : [])];
}

/** Rows of r whose key changes write the key they had: an old one, unless another row took it. */
const HEARD = withoutClause(
  (clause) => `CREATE TABLE w (n INT, t INT, FOREIGN KEY (t) REFERENCES r (t)${clause})`,
);
const hears = (retention: number): Text => {
  const writes = (key: string): Text =>
    trigger("heard", "AFTER UPDATE ON r", `INSERT INTO w VALUES (NEW.n, ${key})`);
  if (retention === 0) return writes("NEW.t");
  const now = "SELECT r.t FROM r JOIN was USING (t) WHERE was.n = NEW.n";
  return [inMinnow(writes("OLD.t")), inPostgres(writes(`COALESCE((${now}), NEW.t)`))];
};

const definition = ({ name, columns, key, references }: Shape): Text => {
  const defaults = references.some(({ onUpdate }) => onUpdate === "SET DEFAULT");
  const text = (postgres: boolean): string =>
    `CREATE TABLE ${name} (${[
      ...columns.map(
        (column) =>
          `${column} INT${column === "n" ? " NOT NULL UNIQUE" : ""}${column === "t" && defaults ? ` DEFAULT ${String(DEFAULT)}` : ""}`,
      ),
      `PRIMARY KEY (${key.join(", ")})`,
      ...references.map((reference, at) => {
        const { columns: own, to, enforced, onUpdate } = reference;
        const parentKey = to === "c" ? own : own.length === 1 ? ["t"] : ["t", "m"];
        const action = postgres && follows(reference) ? "CASCADE" : onUpdate;
        return `CONSTRAINT ${name}${String(at)} FOREIGN KEY (${own.join(", ")}) REFERENCES ${to} (${parentKey.join(", ")})${enforced || postgres ? " ON DELETE CASCADE" : ""}${action === "FOLLOW" ? "" : ` ON UPDATE ${action}`}${postgres ? " DEFERRABLE" : enforced ? "" : " NOT ENFORCED"}`;
      }),
    ].join(", ")})`;
  return [text(false), text(true)];
};

type State = ReadonlyMap<string, readonly Row[]>;
interface Statement {
  readonly table: string;
  /** Minnow's, by old keys where it can. */
  readonly run: (db: Pick<MinnowDatabase, "execute" | "update">) => Promise<unknown>;
  readonly text: string;
  /** The same by current keys; the last one is what the statement does, the others free its keys. */
  readonly postgres: readonly string[];
  readonly changes: number;
  /** Whether it may meet a rule of "When two foreign keys write one column". */
  readonly mayRefuse: boolean;
  /** Whether PostgreSQL has a say: not where the statement sets an old key. */
  readonly isOld?: boolean;
  readonly reached: ReadonlyArray<(typeof REKEY_PATHS_REACH)[number]>;
}

class History {
  readonly model: KeyModel;
  /** Every key that a row of a table ever had. */
  readonly keys = new Map<string, Map<string, Key>>();
  readonly #tables: readonly Shape[];
  readonly #backend = new MemoryBackend();
  #db!: MinnowDatabase;
  #told: KeyChange[] = [];
  #expected: KeyChange[] = [];
  #state: State = new Map();
  #heard: ReadonlyArray<readonly Cell[]> = [];
  #fresh = 1000;
  #n = 100;

  constructor(
    readonly draw: Draw,
    readonly retention: number,
    readonly isHeard: boolean,
    readonly about: string,
  ) {
    this.#tables = shapes(draw);
    this.model = new KeyModel(this.#tables, retention);
    for (const { name } of this.#tables) this.keys.set(name, new Map());
  }

  async open(): Promise<void> {
    await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public");
    await this.#connect();
    const { draw } = this;
    const setup: Text[] = this.#tables.map(definition);
    const row = (cells: readonly Cell[]): string =>
      `(${cells.map((cell) => String(cell ?? "NULL")).join(", ")})`;
    const tenants = [10, 20, 30];
    setup.push(
      `INSERT INTO r VALUES ${[...tenants, DEFAULT].map((t, n) => row([n + 1, t])).join(", ")}`,
      ...["s", "a"].map(
        (name) =>
          `INSERT INTO ${name} VALUES ${[...tenants, DEFAULT].map((t, n) => row([n + 1, t, 100 + n])).join(", ")}`,
      ),
    );
    const children = Array.from({ length: 3 + draw.below(4) }, (_, n) => {
      const tenant = draw.below(tenants.length);
      const part = (): Cell => (draw.chance(0.2) ? null : 100 + tenant);
      return [n + 1, tenants[tenant] ?? null, part(), part(), n + 1];
    });
    setup.push(`INSERT INTO c VALUES ${children.map(row).join(", ")}`);
    if (this.#tables.some(({ name }) => name === "d"))
      setup.push("INSERT INTO d SELECT n, t, k FROM c");
    if (this.isHeard) setup.push(HEARD, hears(this.retention));
    // The keys of r before the statement, which PostgreSQL's trigger looks up.
    await pg.exec("CREATE TABLE was (n INT, t INT)");
    for (const text of setup) {
      await this.#db.execute(inMinnow(text));
      await pg.exec(inPostgres(text));
    }
    this.#adopt(await this.#theirs(), 0);
    await this.#compare("at the start");
  }
  async close(): Promise<void> {
    await this.#db.close();
  }
  async #connect(): Promise<void> {
    this.#db = await MinnowDatabase.open({
      backend: this.#backend,
      keyForwardRetentionMs: this.retention,
    });
    await this.#db.onKeyChanges((changes) => void this.#told.push(...changes));
  }

  #table(name: string): Shape {
    return sure(this.#tables.find((one) => one.name === name));
  }
  #rows(name: string): readonly Row[] {
    return sure(this.#state.get(name));
  }
  /** A key that `key` of `name` is the current one of: an old key, or itself. */
  #alias(name: string, key: Key): Key {
    const known = [...sure(this.keys.get(name)).values()].filter(
      (one) => !this.model.has(name, one) && token(this.model.current(name, one)) === token(key),
    );
    return known.length > 0 && this.draw.chance(0.6) ? this.draw.one(known) : key;
  }
  /** `row` as Minnow stores it: references in the order they were made, by their current keys. */
  #stored(table: Shape, row: Row): Row {
    let next = row;
    for (const { columns, to } of table.references) {
      const key = keyOf(next, columns);
      if (key !== null) next = withKey(next, columns, this.model.current(to, key));
    }
    return next;
  }

  // ── The model learns from PostgreSQL ─────────────────────────────────────────────────────
  async #theirs(): Promise<State> {
    const state = new Map<string, readonly Row[]>();
    for (const { name } of this.#tables)
      state.set(name, (await pg.query<Row>(`SELECT * FROM ${name} ORDER BY n`)).rows);
    return state;
  }
  #adopt(next: State, retention: number): void {
    const { model } = this;
    for (const { name, key: columns } of this.#tables) {
      const forwards = sure(model.forwards.get(name));
      const was = new Map((this.#state.get(name) ?? []).map((row) => [row.n, row]));
      const rows = sure(model.rows.get(name));
      rows.clear();
      const moved = new Map<string, Key>();
      for (const row of sure(next.get(name))) {
        const key = sure(keyOf(row, columns));
        rows.set(token(key), row);
        sure(this.keys.get(name)).set(token(key), key);
        const old = was.get(row.n ?? null);
        const from = old === undefined ? null : keyOf(old, columns);
        if (from !== null && token(from) !== token(key)) moved.set(token(from), key);
      }
      for (const [from, forward] of forwards)
        forwards.set(from, { ...forward, to: moved.get(token(forward.to)) ?? forward.to });
      for (const [from, to] of moved)
        if (retention > 0 && !rows.has(from)) {
          const key = from.split("/").map(Number);
          forwards.set(from, { from: key, to, until: Infinity });
          this.#expected.push({
            table: name,
            from: key.length === 1 ? sure(key[0]) : [...key],
            to: to.length === 1 ? sure(to[0]) : [...to],
          });
        }
      for (const key of rows.keys()) forwards.delete(key);
    }
    this.#state = next;
  }

  // ── What must hold after every statement ─────────────────────────────────────────────────
  async #compare(about: string): Promise<void> {
    const text = `${this.about}, ${about}`;
    for (const { name, columns } of this.#tables) {
      const ours = (await this.#db.query(`SELECT * FROM ${name} ORDER BY n`)).tuples();
      expect(ours, `${name}: ${text}`).toEqual(
        this.#rows(name).map((row) => columns.map((column) => row[column] ?? null)),
      );
      const keys = [...sure(this.keys.get(name)).values()];
      expect(
        await this.#db.resolveKeys(name, keys.map(input)),
        `old keys of ${name}: ${text}`,
      ).toEqual(keys.map((key) => input(this.model.current(name, key))));
    }
    if (this.isHeard) {
      const sql = "SELECT n, t FROM w ORDER BY n, t";
      expect((await this.#db.query(sql)).tuples(), `w: ${text}`).toEqual(this.#heard);
    }
    // One foreign key of the column alone, or the key itself: a constant leads to the current key.
    for (const { name, references, key } of this.#tables) {
      const byKey = key.length === 1 && key[0] === "t";
      const alone = references.filter(({ columns }) => columns.length === 1 && columns[0] === "t");
      if (!byKey && alone.length === 0) continue;
      const old = this.draw.one([...sure(this.keys.get("r")).values()]);
      const parents = byKey ? [name] : alone.map(({ to }) => to);
      const end =
        parents
          .map((parent) => this.model.current(parent, old))
          .find((current) => token(current) !== token(old)) ?? old;
      const { rowCount } = await this.#db.query(
        `SELECT n FROM ${name} WHERE t = ${String(old[0])}`,
      );
      expect(rowCount, `${name} WHERE t = ${String(old[0])}: ${text}`).toBe(
        this.#rows(name).filter((row) => row.t === end[0]).length,
      );
    }
  }
  async #told_(about: string): Promise<void> {
    const sorted = (all: readonly KeyChange[]): string[] =>
      all.map((one) => JSON.stringify(one)).sort();
    await vi.waitFor(
      () => {
        expect(sorted(this.#told), `${this.about}, ${about}`).toEqual(sorted(this.#expected));
      },
      { timeout: 20_000, interval: 1 },
    );
    this.#told = [];
    this.#expected = [];
  }

  // ── Statements ───────────────────────────────────────────────────────────────────────────
  /** New keys for one to three rows of r. */
  #tenants(): Statement {
    const { draw } = this;
    const rows = draw.some(
      this.#rows("r").filter(({ t }) => t !== DEFAULT),
      1 + draw.below(3),
    );
    // Over free keys, NO ACTION and RESTRICT would refuse what is there again at the end.
    const asks = this.#tables.some(({ references }) =>
      references.some(
        ({ enforced, onUpdate }) =>
          enforced && (onUpdate === "NO ACTION" || onUpdate === "RESTRICT"),
      ),
    );
    const how =
      rows.length < 2 || asks ? "new" : draw.one(["new", "new", "passed", "circle"] as const);
    const next = rows.map((_, at) => {
      const from = rows[at - 1] ?? (how === "circle" ? rows.at(-1) : undefined);
      return how === "new" || from === undefined ? this.#fresh++ : sure(from.t);
    });
    const isPassed = how !== "new";
    const cases = (values: readonly number[]): string =>
      `CASE n ${rows.map(({ n }, at) => `WHEN ${String(n)} THEN ${String(values[at])}`).join(" ")} END`;
    const olds = rows.map(({ t }) => sure(this.#alias("r", [sure(t)])[0]));
    const form = draw.one(["UPDATE", "FROM", "MERGE", "update()"] as const);
    const source = `(VALUES ${rows.map(({ n }, at) => `(${String(n)}, ${String(next[at])})`).join(", ")})`;
    const sql = {
      UPDATE: `UPDATE r SET t = ${cases(next)} WHERE t IN (${olds.join(", ")})`,
      FROM: `UPDATE r SET t = s.t FROM ${source} s(n, t) WHERE r.n = s.n`,
      MERGE: `MERGE INTO r USING ${source} s(n, t) ON r.n = s.n WHEN MATCHED THEN UPDATE SET t = s.t`,
      "update()": "",
    }[form];
    const where = `WHERE n IN (${rows.map(({ n }) => String(n)).join(", ")})`;
    const spare = next.map((_, at) => 50_000 + this.#fresh + at);
    const isOld = olds.some((old, at) => old !== rows[at]?.t);
    return {
      table: "r",
      text: form === "update()" ? `update r ${olds.join()} to ${next.join()}` : sql,
      run: (db) =>
        form === "update()"
          ? db.update("r", { keys: olds, changes: { t: next } })
          : db.execute(sql),
      postgres: [
        ...(isPassed
          ? [
              ...(this.isHeard ? ["ALTER TABLE r DISABLE TRIGGER heard"] : []),
              `UPDATE r SET t = ${cases(spare)} ${where}`,
              ...(this.isHeard ? ["ALTER TABLE r ENABLE TRIGGER heard"] : []),
            ]
          : []),
        `UPDATE r SET t = ${cases(next)} ${where}`,
      ],
      changes: rows.length,
      mayRefuse: isPassed || !this.#follows,
      reached: [
        form,
        ...(isOld && (form === "UPDATE" || form === "update()")
          ? (["named by old keys"] as const)
          : []),
        rows.length === 1
          ? "one row"
          : how === "new"
            ? "several rows, new keys"
            : how === "passed"
              ? "a key passed along"
              : "a circle",
      ],
    };
  }
  /** Rows of s or a get another second column, or another row of r. */
  #parts(): Statement | null {
    const { draw } = this;
    const table = this.#table(draw.one(["s", "a"]));
    const rows = draw.some(
      this.#rows(table.name).filter(({ t }) => t !== DEFAULT && t !== null),
      1 + draw.below(2),
    );
    if (rows.length === 0) return null;
    const moves = draw.chance(0.3);
    const tenant = sure(draw.one(this.#rows("r").filter(({ t }) => t !== DEFAULT)).t);
    // Every row gets a value that no row has had: PostgreSQL would refuse to pass one along.
    const m = this.#fresh;
    this.#fresh += 1 + Math.max(...rows.map(({ n }) => sure(n)));
    const where = `WHERE n IN (${rows.map(({ n }) => String(n)).join(", ")})`;
    const text = (t: number): string =>
      `UPDATE ${table.name} SET ${moves ? `t = ${String(t)}, ` : ""}m = ${String(m)} + n ${where}`;
    const given = this.#alias("r", [tenant]);
    const sql = text(sure(given[0]));
    return {
      table: table.name,
      text: sql,
      run: (db) => db.execute(sql),
      postgres: [text(tenant)],
      changes: rows.length,
      mayRefuse: true,
      isOld: moves && table.key.length === 1 && this.model.retired(table.name, given) !== null,
      reached: [moves ? "a parent moves to another tenant" : "a second key column changes"],
    };
  }
  /** Rows of c written with old keys, by key or by reference. */
  #children(): Statement | null {
    const { draw } = this;
    const table = this.#table("c");
    const tenant = draw.one(this.#rows("r").filter(({ t }) => t !== DEFAULT));
    const old = this.#alias("r", [sure(tenant.t)]);
    const partOf = (name: string): Cell => {
      const parent = this.#rows(name).filter(({ t }) => t === tenant.t);
      return parent.length === 0 || draw.chance(0.25) ? null : (draw.one(parent).m ?? null);
    };
    /** The states a row given with `old` reaches. */
    const reachedBy = (given: Row): Array<(typeof REKEY_PATHS_REACH)[number]> => {
      if (token(old) === token([sure(tenant.t)])) return [];
      const isPart = table.references.some(
        ({ columns, to }) =>
          columns.length === 2 &&
          keyOf(given, columns) === null &&
          this.#table(to).key.length === 2,
      );
      return [
        "a child written with an old key",
        ...(isPart ? (["a child written with an old key beside a NULL"] as const) : []),
      ];
    };
    const kind = draw.one(["insert", "insert", "move", "delete"] as const);
    if (kind === "insert") {
      const n = this.#n++;
      const given: Row = { n, t: sure(old[0]), sm: partOf("s"), am: partOf("a"), k: n };
      const stored = this.#stored(table, given);
      const text = (row: Row): string =>
        `INSERT INTO c VALUES (${table.columns.map((column) => String(row[column] ?? "NULL")).join(", ")})`;
      return {
        table: "c",
        text: text(given),
        run: (db) => db.execute(text(given)),
        postgres: [text(stored)],
        changes: 1,
        mayRefuse: false,
        reached: reachedBy(given),
      };
    }
    const row = this.#rows("c").length === 0 ? null : draw.one(this.#rows("c"));
    if (row === null) return null;
    if (kind === "delete") {
      const key = sure(keyOf(row, table.key));
      const text = (of: Key): string =>
        `DELETE FROM c WHERE ${table.key.map((column, at) => `${column} = ${String(of[at])}`).join(" AND ")}`;
      const named = this.#alias("c", key);
      return {
        table: "c",
        text: text(named),
        run: (db) => db.execute(text(named)),
        postgres: [text(key)],
        changes: 1,
        mayRefuse: false,
        reached: token(named) === token(key) ? [] : ["a child found by its old key"],
      };
    }
    const next: Row = { ...row, t: sure(old[0]), sm: partOf("s"), am: partOf("a") };
    const stored = this.#stored(table, next);
    // ON CONFLICT DO UPDATE does not set a column of the primary key (docs, sql/dml.mdx).
    const isUpsert = table.key[0] === "k" && draw.chance(0.6);
    const written = ["t", "sm", "am"];
    const text = (to: Row): string =>
      isUpsert
        ? `INSERT INTO c VALUES (${table.columns.map((column) => String(to[column] ?? "NULL")).join(", ")}) ON CONFLICT (n) DO UPDATE SET ${written.map((column) => `${column} = excluded.${column}`).join(", ")}`
        : `UPDATE c SET ${written.map((column) => `${column} = ${String(to[column] ?? "NULL")}`).join(", ")} WHERE n = ${String(row.n)}`;
    const key = sure(keyOf(stored, table.key));
    // As the statement gives it, and with the current references in it.
    const isOld = [sure(keyOf(next, table.key)), key].some(
      (one) =>
        token(one) !== token(sure(keyOf(row, table.key))) && this.model.retired("c", one) !== null,
    );
    return {
      table: "c",
      text: text(next),
      run: (db) => db.execute(text(next)),
      postgres: [text(stored)],
      changes: 1,
      mayRefuse: false,
      isOld,
      reached: [...(isUpsert ? (["upsert"] as const) : []), ...reachedBy(next)],
    };
  }
  /** A row of r takes the old key of another one, or gets its own back. */
  #taken(): Statement | null {
    const { draw } = this;
    const olds = [...sure(this.keys.get("r")).values()].filter(
      (key) => this.model.retired("r", key) !== null,
    );
    if (olds.length === 0) return null;
    const row = draw.one(this.#rows("r").filter(({ t }) => t !== DEFAULT));
    const sql = draw.one([
      `UPDATE r SET t = ${String(draw.one(olds)[0])} WHERE n = ${String(row.n)}`,
      `INSERT INTO r VALUES (${String(this.#n++)}, ${String(draw.one(olds)[0])})`,
    ]);
    return {
      table: "r",
      text: sql,
      run: (db) => db.execute(sql),
      postgres: [],
      changes: 1,
      mayRefuse: false,
      isOld: true,
      reached: [],
    };
  }

  get #isEnforced(): boolean {
    return this.#tables.every(({ references }) => references.every(({ enforced }) => enforced));
  }
  get #follows(): boolean {
    return this.#tables.every(({ references }) => references.every(follows));
  }
  /** Runs it in a transaction that stays open. */
  async #postgres(
    { postgres }: Statement,
    checks: "IMMEDIATE" | "DEFERRED" = "IMMEDIATE",
  ): Promise<string> {
    const sql = [
      "BEGIN",
      `SET CONSTRAINTS ALL ${checks}`,
      "DELETE FROM was",
      "INSERT INTO was SELECT n, t FROM r",
      ...postgres,
      "SET CONSTRAINTS ALL IMMEDIATE",
    ];
    return pg.exec(sql.join(";\n")).then(() => "ok", stateOf);
  }

  /** Every enforced reference has its parent row. */
  async #isIntact(): Promise<boolean> {
    for (const { name, references } of this.#tables)
      for (const { columns, to, enforced } of references) {
        if (!enforced) continue;
        const pairs = columns.map((column, at) => [column, this.#table(to).key[at]] as const);
        const { rowCount } = await this.#db.query(
          `SELECT n FROM ${name} WHERE ${columns.map((column) => `${column} IS NOT NULL`).join(" AND ")} AND NOT EXISTS (SELECT 1 FROM ${to} parent WHERE ${pairs.map(([own, key]) => `parent.${sure(key)} = ${name}.${own}`).join(" AND ")})`,
        );
        if (rowCount > 0) return false;
      }
    return true;
  }

  /** False when PostgreSQL has nothing more to say. */
  async step(): Promise<boolean> {
    const { draw } = this;
    const statement =
      draw.one([
        () => this.#tenants(),
        () => this.#tenants(),
        () => this.#tenants(),
        () => this.#parts(),
        () => this.#children(),
        () => this.#children(),
        () => this.#taken(),
      ])() ?? this.#tenants();
    const way = draw.one(WAYS);
    const about = `${way}, ${statement.text}\n${this.#tables.map((table) => inMinnow(definition(table))).join(";\n")}\n${JSON.stringify([...this.#state])}`;
    if (draw.chance(0.15)) {
      // All that it did, forwards included, is gone with its transaction.
      class Undone extends Error {}
      run(way);
      await this.#db
        .transaction(async (tx) => {
          await statement.run(tx);
          throw new Undone();
        })
        .catch((error: unknown) => {
          if (!(error instanceof Undone)) stateOf(error);
        });
      run("as it chooses");
      await this.#compare(`rolled back, ${about}`);
      reach.reach("rolled back first");
    }
    run(way);
    const state = await statement.run(this.#db).then(() => "ok", stateOf);
    run("as it chooses");
    if (statement.isOld === true) {
      expect(state, about).toBe("23505");
      reach.reach("an old key is refused");
    } else if (state === "0A000") {
      expect(statement.changes > 1 && statement.mayRefuse, about).toBe(true);
      reach.reach("refused with 0A000");
    } else {
      let theirs = await this.#postgres(statement);
      // Where all keys follow, Minnow may move a child as a whole, and PostgreSQL ask between two keys.
      if (theirs === "23503" && state === "ok" && this.#follows) {
        await pg.exec("ROLLBACK");
        theirs = await this.#postgres(statement, "DEFERRED");
        if (theirs === "ok") reach.reach("accepted between two keys");
      }
      if (theirs === "23503" && state === "ok" && !this.#isEnforced) {
        await pg.exec("ROLLBACK");
        expect(await this.#isIntact(), about).toBe(true);
        reach.reach("a reference that is not enforced has no parent");
        return false;
      }
      if (theirs === "ok" && state === "ok") {
        await pg.exec("COMMIT");
        this.#adopt(await this.#theirs(), this.retention);
        if (this.isHeard)
          this.#heard = (
            await pg.query<Cell[]>("SELECT n, t FROM w ORDER BY n, t", [], { rowMode: "array" })
          ).rows;
        for (const reached of statement.reached) reach.reach(reached);
        reach.reach(way);
        if (this.isHeard && statement.table === "r") reach.reach("a trigger writes an old key");
      } else {
        await pg.exec("ROLLBACK");
        const isInTurn = state === "23503" && statement.changes > 1;
        if (!isInTurn)
          expect(state.slice(0, 2), `${theirs} in PostgreSQL: ${about}`).toBe(theirs.slice(0, 2));
      }
    }
    if (draw.chance(0.08)) await this.#db.compact();
    if (draw.chance(0.05)) {
      await this.#told_(about);
      await this.#db.close();
      await this.#connect();
      reach.reach("reopened");
    }
    await this.#compare(about);
    await this.#told_(about);
    return true;
  }
}
const input = (key: Key): KeyInput => (key.length === 1 ? sure(key[0]) : [...key]);

for (const seed of seedsFor("next-rekey-paths", [0x7b01, 0x7b02, 0x7b03, 0x7b04, 9203, 9210]))
  it(`keys change over two paths (seed ${String(seed)})`, async () => {
    for (let at = 0; at < HISTORIES; at++) {
      reach.beginHistory();
      const draw = new Draw(seed * 1000 + at);
      const retention = draw.chance(0.2) ? 0 : RETENTION;
      if (retention === 0) reach.reach("forwarding off");
      const history = new History(
        draw,
        retention,
        draw.chance(0.4),
        `seed ${String(seed)} history ${String(at)}`,
      );
      await history.open();
      try {
        for (let step = 0; step < STEPS && (await history.step()); step++);
      } finally {
        await history.close();
      }
    }
  });

/** Law: docs, engine/memory.mdx: a statement ends within the limit, or fails with 53200 and changes nothing. */
it.each([22, 24, 32, 48])(
  "8,000 keys and their children over two paths with %i MiB",
  async (mib) => {
    const db = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      memoryLimitBytes: mib * 1024 * 1024,
    });
    try {
      for (const sql of [
        "CREATE TABLE tenants (id INT PRIMARY KEY)",
        `CREATE TABLE sites (tenant_id INT REFERENCES tenants (id) ON UPDATE CASCADE, site INT,
         PRIMARY KEY (tenant_id, site))`,
        `CREATE TABLE visits (tenant_id INT REFERENCES tenants (id), site INT, n INT,
         PRIMARY KEY (tenant_id, n),
         FOREIGN KEY (tenant_id, site) REFERENCES sites (tenant_id, site) ON UPDATE CASCADE)`,
        "INSERT INTO tenants SELECT n FROM generate_series(1, 8000) s(n)",
        "INSERT INTO sites SELECT id, 1 FROM tenants",
        "INSERT INTO visits SELECT id, 1, 1 FROM tenants",
        "INSERT INTO visits SELECT id, 1, 2 FROM tenants",
      ])
        await db.execute(sql);
      const state = await db
        .execute("UPDATE tenants SET id = id + 10000")
        .then(() => "ok", stateOf);
      expect(["ok", "53200"]).toContain(state);
      if (mib === 48) expect(state).toBe("ok");
      const first = state === "ok" ? 10_001 : 1;
      for (const [table, rows] of [
        ["sites", 8000],
        ["visits", 16_000],
      ] as const) {
        const sql = `SELECT min(tenant_id), max(tenant_id) FROM ${table}`;
        expect((await db.query(sql)).tuples()).toEqual([[first, first + 7999]]);
        expect((await db.query(`SELECT site FROM ${table}`)).rowCount).toBe(rows);
        expect(await db.resolveKeys(table, [[1, 1], [8000, 1]])).toEqual([[first, 1], [first + 7999, 1]]); // prettier-ignore
      }
      // A small statement goes through after it, by an old key where there is one.
      await db.execute("UPDATE tenants SET id = 50000 WHERE id = 1");
      expect((await db.query("SELECT n FROM visits WHERE tenant_id = 50000")).rowCount).toBe(2);
      expect(await db.checkIntegrity()).toMatchObject({ ok: true });
    } finally {
      await db.close();
    }
  },
);
