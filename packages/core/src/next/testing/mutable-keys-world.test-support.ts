/**
 * The engine side of the mutable-key suites: a schema whose keys are the model's small numbers, one
 * owner on a simulated disk with two connections, and a clock that the test moves.
 */
import { vi } from "vitest";
import type { KeyChange, KeyValue, Param, SqlExecutor } from "../owner/api.js";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { createLocalChannel, type LocalPort } from "../owner/local-port.js";
import { openOwner, type Owner } from "../owner/native-boot.js";
import { SimBackend, SimDisk } from "../storage/sim-disk.js";
import {
  FALLBACK,
  FORBIDDEN,
  type Cell,
  type Change,
  type Key,
  type Row,
  type Table,
  sure,
} from "./mutable-keys-model.test-support.js";
import { KINDS, numberOf, type Constants, type Kind } from "./mutable-keys-forms.test-support.js";

/** A table of the model with the column types the engine gets. Columns not in `kinds` are INTEGER. */
export interface Shaped extends Table {
  readonly kinds: Readonly<Record<string, Kind>>;
  readonly indexed: boolean;
  /** The generated column: text built from the key, a flag for one key, or none of the key. */
  readonly mark: "text" | "flag" | "plain";
}

export const kindOf = (table: Shaped, column: string): Kind => table.kinds[column] ?? KINDS.integer;
export const columnsOf = (table: Table): string[] => [
  ...new Set([
    ...table.key,
    ...table.references.flatMap(({ columns }) => columns),
    ...table.unique,
    ...table.plain,
  ]),
];
/** The key column that tells the rows of a table apart: the last one. */
export const lastKey = (table: Table): string => sure(table.key.at(-1));

/** The generated column: it compares with a temporary key, and never follows one. */
export const markOf = (table: Shaped, row: Row): string | number => {
  if (table.mark === "plain") return sure(row.v) + 1;
  const n = sure(row[lastKey(table)]);
  if (table.mark === "flag") return n === -1 ? 1 : 0;
  return n === -1 ? "temporary" : `#${String(kindOf(table, lastKey(table)).js(n))}`;
};
const marking = (table: Shaped): string => {
  if (table.mark === "plain") return "INTEGER GENERATED ALWAYS AS (v + 1) STORED";
  const last = lastKey(table);
  const temporary = `${last} = ${kindOf(table, last).literal(-1)}`;
  return table.mark === "flag"
    ? `INTEGER GENERATED ALWAYS AS (CASE WHEN ${temporary} THEN 1 ELSE 0 END) STORED`
    : `TEXT GENERATED ALWAYS AS (CASE WHEN ${temporary} THEN 'temporary' ELSE '#' || CAST(${last} AS TEXT) END) STORED`;
};

/** `postgres` says ON UPDATE CASCADE where Minnow follows by itself, and has its own triggers. */
export function definitions(tables: readonly Shaped[], postgres = false): string[] {
  const all: string[] = ["CREATE TABLE changes (event TEXT, source TEXT, old TEXT, new TEXT)"];
  for (const table of tables) {
    const last = lastKey(table);
    const defaults = new Set(
      table.references
        .filter((one) => one.onUpdate === "SET DEFAULT" || one.onDelete === "SET DEFAULT")
        .flatMap(({ columns }) => columns),
    );
    all.push(
      `CREATE TABLE ${table.name} (${[
        ...columnsOf(table).map((column) => {
          const { sql, literal } = kindOf(table, column);
          return `${column} ${sql}${defaults.has(column) ? ` DEFAULT ${literal(FALLBACK)}` : ""}`;
        }),
        `mark ${marking(table)}`,
        `PRIMARY KEY (${table.key.join(", ")})`,
        ...(table.checked
          ? [
              `CHECK (${sure(table.key[0])} <> ${kindOf(table, sure(table.key[0])).literal(FORBIDDEN)})`,
            ]
          : []),
        ...table.unique.map((column) => `UNIQUE (${column})`),
        ...table.references.map(
          ({ columns, to, enforced, onUpdate, onDelete }) =>
            `FOREIGN KEY (${columns.join(", ")}) REFERENCES ${to}${
              enforced
                ? ` ON DELETE ${onDelete}${onUpdate !== "FOLLOW" ? ` ON UPDATE ${onUpdate}` : postgres ? " ON UPDATE CASCADE" : ""}`
                : " NOT ENFORCED"
            }`,
        ),
      ].join(", ")})`,
      `CREATE VIEW seen_${table.name} AS SELECT n, ${columnsOf(table)
        .map((column) => `${column} AS seen_${column}`)
        .join(", ")} FROM ${table.name}`,
    );
    if (table.indexed)
      for (const { columns } of table.references)
        all.push(
          `CREATE INDEX ${table.name}_${columns.join("_")} ON ${table.name} (${columns.join(", ")})`,
        );
    if (!table.logged) continue;
    for (const [event, old, next] of [
      ["insert", false, true],
      ["update", true, true],
      ["delete", true, false],
    ] as const) {
      const name = `${table.name}_${event}`;
      const body = `BEGIN INSERT INTO changes VALUES ('${event}', '${table.name}', ${
        old ? `CAST(OLD.${last} AS TEXT)` : "NULL"
      }, ${next ? `CAST(NEW.${last} AS TEXT)` : "NULL"});`;
      const head = `CREATE TRIGGER ${name} AFTER ${event.toUpperCase()} ON ${table.name} FOR EACH ROW`;
      if (postgres)
        all.push(
          `CREATE OR REPLACE FUNCTION ${name}() RETURNS trigger LANGUAGE plpgsql AS $$ ${body} RETURN NULL; END $$`,
          `${head} EXECUTE FUNCTION ${name}()`,
        );
      else all.push(`${head} ${body} END`);
    }
  }
  return all;
}

/** How the values of a statement are written. */
export type Writing = "literals" | "parameters" | "casts" | "negated";
export class Values {
  readonly params: Param[] = [];
  constructor(readonly writing: Writing) {}
  readonly #param = (value: Param): string => `$${String(this.params.push(value))}`;
  put(kind: Kind, n: Cell): string {
    if (n === null) return "NULL";
    if (this.writing === "parameters") return this.#param(kind.js(n));
    if (this.writing === "casts")
      return n % 2 === 0
        ? `CAST(${this.#param(kind.js(n))} AS ${kind.sql})`
        : `CAST(${kind.literal(n)} AS ${kind.sql})`;
    const plain = kind.js(n);
    if (
      this.writing === "negated" &&
      n < 0 &&
      (typeof plain === "number" || typeof plain === "bigint")
    )
      return n % 2 === 0 ? `-(${String(-plain)})` : `-CAST(${this.#param(-plain)} AS ${kind.sql})`;
    return kind.literal(n);
  }
  list(kind: Kind, keys: readonly number[]): string {
    return this.writing === "parameters" || this.writing === "casts"
      ? this.#param(keys.map((n) => kind.js(n)))
      : `ARRAY[${keys.map((n) => `CAST(${kind.literal(n)} AS ${kind.sql})`).join(", ")}]`;
  }
  constants(kinds: readonly Kind[], a: Key, b: Key): Constants {
    // Read only where a form uses it: an unused parameter is an error.
    const at = (key: Key): string[] => {
      const parts = kinds.map(() => "");
      kinds.forEach((kind, k) =>
        Object.defineProperty(parts, k, { get: () => this.put(kind, sure(key[k])) }),
      );
      return parts;
    };
    const list = (): string => this.list(sure(kinds[0]), [sure(b[0]), sure(a[0])]);
    return {
      a: at(a),
      b: at(b),
      get list() {
        return list();
      },
    };
  }
}

export const DAY = 86_400_000;
export type Ending = "close" | "kill" | "power loss";

interface Tab {
  readonly protocol: ProtocolClient;
  readonly db: MinnowDatabaseClient;
  port: LocalPort;
}

export class World {
  readonly disk: SimDisk;
  readonly #backend: SimBackend;
  #owner!: Owner;
  #offset = 0;
  readonly tabs: Tab[] = [];
  readonly #clock: { mockRestore(): void };

  private constructor(
    readonly tables: readonly Shaped[],
    seed: number,
    private retention: number | undefined,
  ) {
    this.disk = new SimDisk({ seed });
    this.#backend = new SimBackend(this.disk);
    const real = Date.now.bind(Date);
    this.#clock = vi.spyOn(Date, "now").mockImplementation(() => real() + this.#offset);
  }
  static async open(
    tables: readonly Shaped[],
    { seed = 1, retention }: { seed?: number; retention?: number } = {},
  ): Promise<World> {
    const world = new World(tables, seed, retention);
    await world.#start();
    for (const sql of definitions(tables)) await world.db.execute(sql);
    return world;
  }

  async #start(): Promise<void> {
    this.#owner = await openOwner({
      backend: this.#backend,
      ...(this.retention === undefined ? {} : { keyForwardRetentionMs: this.retention }),
    });
    if (this.tabs.length === 0) for (let k = 0; k < 2; k++) this.tabs.push(await this.#tab());
    else for (const tab of this.tabs) await this.#connect(tab);
  }
  async #tab(): Promise<Tab> {
    const protocol = new ProtocolClient();
    // The next owner is made by `reopen`; until then requests wait.
    const channel = createLocalChannel();
    this.#owner.accept(channel.port2);
    await protocol.connect(channel.port1);
    const db = new MinnowDatabaseClient(protocol, { ready: Promise.resolve() });
    return { protocol, db, port: channel.port1 };
  }
  async #connect(tab: Tab): Promise<void> {
    const channel = createLocalChannel();
    this.#owner.accept(channel.port2);
    tab.port = channel.port1;
    await tab.protocol.reconnect(channel.port1);
  }

  get db(): MinnowDatabaseClient {
    return sure(this.tabs[0]).db;
  }
  get now(): number {
    return this.#offset;
  }
  async compact(): Promise<void> {
    await this.db.compact();
  }
  pass(ms: number): void {
    this.#offset += ms;
  }
  /** Another owner takes the store; the tabs stay, and reconnect. */
  async reopen(ending: Ending, retention = this.retention): Promise<void> {
    this.retention = retention;
    const last = this.#owner;
    if (ending === "kill") this.disk.kill();
    if (ending === "power loss") this.disk.powerLoss();
    for (const { port } of this.tabs) port.close();
    await last.close().catch(() => undefined);
    this.#backend.restart();
    await this.#start();
  }
  /** Cuts a tab off; what happens now reaches it when the owner changes. */
  cutOff(tab: number): void {
    sure(this.tabs[tab]).port.close();
  }
  /** The owner still hears a tab, but no answer reaches it until the owner changes. */
  loseAnswers(tab: number): void {
    sure(this.tabs[tab]).port.onmessage = () => undefined;
  }
  async close(): Promise<void> {
    try {
      for (const { db } of this.tabs) await db.close().catch(() => undefined);
      await this.#owner.close();
    } finally {
      this.#clock.mockRestore();
    }
  }

  // ── Reading back ──────────────────────────────────────────────────────────────────────────
  async rows(table: Shaped, from: SqlExecutor = this.db): Promise<Row[]> {
    const result = await from.query(`SELECT * FROM ${table.name} ORDER BY n`);
    return result.rows().map((row) => {
      const read = Object.fromEntries(
        columnsOf(table).map((column) => [column, numberOf(kindOf(table, column), row[column])]),
      );
      if (row.mark !== markOf(table, read))
        throw new Error(`${table.name}: ${String(row.mark)} beside ${JSON.stringify(read)}`);
      return read;
    });
  }
  async found(
    sql: string,
    params: readonly Param[],
    from: SqlExecutor = this.db,
  ): Promise<number[]> {
    const result = await from.query<{ n: number }>(sql, params);
    return result
      .rows()
      .map(({ n }) => n)
      .sort((a, b) => a - b);
  }
  input(table: Shaped, key: Key): KeyValue | readonly KeyValue[] {
    const values = key.map((n, at) => kindOf(table, sure(table.key[at])).js(n));
    return values.length === 1 ? (values[0] as KeyValue) : (values as KeyValue[]);
  }
  notice({ table: name, from, to }: Change): KeyChange {
    const table = sure(this.tables.find((one) => one.name === name));
    return { table: name, from: this.input(table, from), to: this.input(table, to) };
  }
  /** Every table name a user can list. */
  async listed(): Promise<string[]> {
    const described = await this.db.describeCatalog();
    const { tables } = await this.db.catalog();
    return [...new Set([...described.tables, ...tables].map(({ name }) => name))].sort();
  }
}
