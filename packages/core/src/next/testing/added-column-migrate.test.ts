/**
 * `db.migrate()` after SQL's `ALTER TABLE ... ADD COLUMN ... DEFAULT`.
 *
 * Law (docs, Schema, "Backfilling a new non-null column"): a backfill is the value a schema
 * declares for the rows that are there when it adds a column. What SQL's ADD COLUMN gave those
 * rows is not one, so a schema that names no backfill removes and changes nothing: a migration
 * repeated on each start of an app returns no steps the second time, and no stored value changes.
 * A backfill that a schema did declare stays frozen: dropping or changing it is refused.
 *
 * Generated: tables that SQL or a schema made; ADD COLUMN of twelve types with literal, computed and
 * clock defaults and NOT NULL; then SET DEFAULT, DROP DEFAULT, RENAME (by SQL and by the schema),
 * inserts, compactions, reopens, exports into a new store; and migrations between them, each run twice, with a schema
 * default that is the same, another or none.
 *
 * Limits: one owner over an in-memory store; a table made by an earlier unreleased build keeps no
 * mark of where its value came from, and is treated as declared.
 */
import { afterAll, expect, it, vi } from "vitest";
import {
  column,
  schema,
  table,
  type AnyTable,
  type SchemaDefinition,
} from "../../engine/schema.js";
import { heavyTestTimeout } from "../../engine/storage-test-helpers.js";
import { ADDED_MIGRATE_REACH, createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { Harness } from "../write/test-support.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import { StorageCore } from "./storage-core.js";

vi.setConfig({ testTimeout: heavyTestTimeout(60_000) });
const reach = createReach("next-added-column-migrate", ADDED_MIGRATE_REACH);

type AnyColumn = AnyTable["columns"][string];
interface Kind {
  readonly type: string;
  /** The schema's column, with one of two defaults, or none. */
  readonly make: (use?: 0 | 1) => AnyColumn;
  /** Defaults in SQL: the first two are those of `make`. */
  readonly literals: readonly [string, string, ...string[]];
  readonly computed: readonly string[];
  /** The same column with a backfill: the value of the first literal, and another. */
  readonly backfills?: readonly [AnyColumn, AnyColumn];
}
const made = (build: (use?: 0 | 1) => unknown) => build as (use?: 0 | 1) => AnyColumn;
const both = (...columns: readonly [unknown, unknown]) =>
  columns as unknown as readonly [AnyColumn, AnyColumn];
/** `value(0)` and `value(1)` as defaults of a nullable column. */
const withDefaults = <T>(plain: () => { default: (value: T) => unknown }, a: T, b: T) =>
  made((use) => (use === undefined ? plain() : plain().default(use === 0 ? a : b)));

const KINDS: readonly Kind[] = [
  {
    type: "INTEGER",
    make: withDefaults(() => column.integer().nullable(), 5, 3),
    literals: ["5", "3", "-7"],
    computed: ["1 + 2", "length('abcd')"],
    backfills: both(column.integer().backfill(5), column.integer().backfill(6)),
  },
  {
    type: "SMALLINT",
    make: withDefaults(() => column.smallint().nullable(), 1, 2),
    literals: ["1", "2"],
    computed: ["3 + 4"],
  },
  {
    type: "BIGINT",
    make: withDefaults(() => column.bigint().nullable(), 5n, 9007199254740993n),
    literals: ["5", "9007199254740993"],
    computed: ["-9223372036854775808"],
  },
  {
    type: "TEXT",
    make: withDefaults(() => column.string().nullable(), "x", "why"),
    literals: ["'x'", "'why'", "''"],
    computed: ["upper('x')", "repeat('ab', 40)"],
    backfills: both(column.string().backfill("x"), column.string().backfill("z")),
  },
  {
    type: "BOOLEAN",
    make: withDefaults(() => column.boolean().nullable(), true, false),
    literals: ["true", "false"],
    computed: ["1 < 2"],
    backfills: both(column.boolean().backfill(true), column.boolean().backfill(false)),
  },
  {
    type: "DOUBLE PRECISION",
    make: withDefaults(() => column.double().nullable(), 1.5, 2),
    literals: ["1.5", "2"],
    computed: ["sqrt(2)", "'NaN'"],
  },
  {
    type: "REAL",
    make: withDefaults(() => column.real().nullable(), 1.5, 0.1),
    literals: ["1.5", "0.1"],
    computed: ["1.5::real * 2"],
  },
  {
    type: "TIMESTAMPTZ",
    make: withDefaults(
      () => column.datetime().nullable(),
      new Date("2020-01-02T00:00:00Z"),
      new Date("2021-01-02T00:00:00.5Z"),
    ),
    literals: ["'2020-01-02 00:00:00+00'", "'2021-01-02 00:00:00.5+00'"],
    computed: ["now()", "CURRENT_TIMESTAMP", "now() + INTERVAL '1 day'"],
  },
  {
    type: "DATE",
    make: withDefaults(() => column.date().nullable(), "2020-01-02", "2021-03-04"),
    literals: ["'2020-01-02'", "'2021-03-04'"],
    computed: ["CURRENT_DATE", "DATE '2020-01-31' + 1"],
  },
  {
    type: "NUMERIC(10,2)",
    make: withDefaults(
      () => column.numeric({ precision: 10, scale: 2 }).nullable(),
      "1.50",
      "12.00",
    ),
    literals: ["1.50", "12"],
    computed: ["10 / 3.0"],
  },
  {
    type: "UUID",
    make: withDefaults(
      () => column.uuid().nullable(),
      "00000000-0000-0000-0000-0000000000ff",
      "00000000-0000-0000-0000-0000000000fe",
    ),
    literals: ["'00000000-0000-0000-0000-0000000000ff'", "'00000000-0000-0000-0000-0000000000fe'"],
    computed: ["md5('x')::uuid"],
  },
  {
    type: "INTEGER[]",
    make: made(() => column.array("INTEGER").nullable()),
    literals: ["'{1,2}'", "'{}'"],
    computed: ["ARRAY[1, NULL, 3]"],
  },
];

interface Column {
  name: string;
  readonly kind: Kind;
  /** The literal existing rows have, if a schema could name it. */
  readonly first: boolean;
}

for (const seed of seedsFor("next-added-column-migrate", [1, 2, 3, 4, 5, 6, 7, 8]))
  it(`a repeated migration changes nothing, seed ${String(seed)}`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed),
      int = (n: number) => Math.floor(random() * n),
      chance = (p: number) => random() < p,
      pick = <T>(list: readonly T[]): T => list[int(list.length)] as T;
    let owner = await publicOwner({ memtableRows: 64 });
    const connect = () => new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    let db = connect();
    const trace: string[] = [];
    const run = async (sql: string) => {
      trace.push(sql);
      await db.execute(sql);
    };
    const reopen = async () => {
      trace.push("-- reopen");
      await db.close();
      await owner.close();
      owner = await publicOwner({ core: owner.core });
      db = connect();
      reach.reach("reopened");
    };
    const rows = async () => (await db.query("SELECT * FROM t ORDER BY id")).rows();
    const at = () => trace.join(";\n");

    const id = () => column.integer().unique();
    const bySchema = chance(0.5);
    const live: Column[] = [];
    let named = 0,
      nextId = 1;
    /** The schema's `t`: what the column `name` is, or its usual declaration. */
    const definition = (
      other: Readonly<Record<string, AnyColumn>> = {},
    ): SchemaDefinition<readonly AnyTable[]> =>
      schema([
        table("t", {
          id: id(),
          ...(bySchema ? { kept: column.string().backfill("old") } : {}),
          ...Object.fromEntries(live.map(({ name, kind }) => [name, kind.make()])),
          ...other,
        }),
      ]);
    const insert = async () => {
      const count = pick([1, 2, 100]);
      await run(
        `INSERT INTO t(id${bySchema ? ", kept" : ""}) SELECT n${bySchema ? ", 'new'" : ""} FROM generate_series(${String(nextId)}, ${String(nextId + count - 1)}) x(n)`,
      );
      nextId += count;
    };

    if (bySchema) await db.migrate(schema([table("t", { id: id() })]));
    else await run("CREATE TABLE t(id INTEGER PRIMARY KEY)");
    if (bySchema) await run("INSERT INTO t(id) SELECT n FROM generate_series(1001, 1002) x(n)");
    if (bySchema) {
      await db.migrate(definition());
      reach.reach("a table of a schema");
    }
    if (!bySchema) await insert();

    const addColumn = async () => {
      const kind = pick(KINDS),
        name = `c${String(++named)}`;
      const literal = chance(0.5);
      const value = literal ? pick(kind.literals) : pick(kind.computed);
      const some = !chance(0.1);
      await run(
        `ALTER TABLE t ADD COLUMN ${name} ${kind.type}${some ? ` DEFAULT ${value}` : ""}${some && chance(0.3) ? " NOT NULL" : ""}`,
      );
      live.push({ name, kind, first: some && value === kind.literals[0] });
      if (some) reach.reach(literal ? "literal default" : "computed default");
    };
    const rename = (c: Column) => {
      const from = c.name;
      c.name = `r${String(++named)}`;
      return from;
    };
    /** The law. */
    const migrates = async () => {
      const before = await rows();
      const chosen = live.map((c) => ({ c, use: pick([undefined, undefined, 0, 1] as const) }));
      const renamed = live.length > 0 && chance(0.3) ? pick(live) : null;
      const from = renamed === null ? "" : rename(renamed);
      const wanted = definition(
        Object.fromEntries(
          chosen.map(({ c, use }) => {
            const declared = c.kind.make(use) as unknown as {
              renamedFrom: (x: string) => AnyColumn;
            };
            return [c.name, c === renamed ? declared.renamedFrom(from) : declared];
          }),
        ) as unknown as Readonly<Record<string, AnyColumn>>,
      );
      trace.push(
        `-- migrate ${chosen.map(({ c, use }) => `${c.name}:${String(use)}`).join(" ")} renamed ${from}`,
      );
      const told = (row: Readonly<Record<string, unknown>>) =>
        Object.fromEntries(
          Object.entries(row).map(([name, value]) => [
            name === from ? (renamed?.name ?? "") : name,
            value,
          ]),
        );
      const first = await db.migrate(wanted).catch((error: unknown) => {
        throw new Error(`${String(error)}\n${at()}`, { cause: error });
      });
      expect(
        first.steps.filter(
          ({ kind }) => !["alter-default", "widen-nullable", "rename-column"].includes(kind),
        ),
        at(),
      ).toEqual([]);
      if (first.steps.some(({ kind }) => kind === "alter-default"))
        reach.reach("a migration that changed a default");
      if (first.steps.some(({ kind }) => kind === "rename-column"))
        reach.reach("renamed by the schema");
      expect(await rows(), at()).toEqual(before.map(told));
      if (chance(0.5)) await reopen();
      const second = await db.migrate(wanted).catch((error: unknown) => {
        throw new Error(`the second: ${String(error)}\n${at()}`, { cause: error });
      });
      expect(second.steps, at()).toEqual([]);
      expect(await rows(), at()).toEqual(before.map(told));
    };

    const steps: ReadonlyArray<() => Promise<void>> = [
      addColumn,
      addColumn,
      addColumn,
      async () => {
        if (live.length === 0) return;
        const c = pick(live);
        await run(
          `ALTER TABLE t ALTER COLUMN ${c.name} SET DEFAULT ${pick([...c.kind.literals, ...c.kind.computed])}`,
        );
        reach.reach("SET DEFAULT");
      },
      async () => {
        if (live.length === 0) return;
        await run(`ALTER TABLE t ALTER COLUMN ${pick(live).name} DROP DEFAULT`);
        reach.reach("DROP DEFAULT");
      },
      async () => {
        if (live.length === 0) return;
        const c = pick(live),
          from = rename(c);
        await run(`ALTER TABLE t RENAME COLUMN ${from} TO ${c.name}`);
        reach.reach("RENAME");
      },
      async () => {
        await insert().catch((error: unknown) => {
          // A NOT NULL column that has lost its default.
          expect(error, at()).toMatchObject({ sqlState: "23502" });
        });
      },
      async () => {
        trace.push("-- compact");
        await db.compact();
      },
      reopen,
      async () => {
        trace.push("-- export and import");
        await db.close();
        await owner.close();
        const target = new MemoryBackend(),
          from = await MinnowDatabase.open({ backend: owner.core.harness.backend }),
          copy = await MinnowDatabase.open({ backend: target });
        await copy.importSnapshot(await from.exportSnapshot());
        await from.close();
        await copy.close();
        const harness = new Harness("strict", "memory", 64);
        Object.assign(harness, { backend: target });
        owner = await publicOwner({ core: new StorageCore(undefined, undefined, harness) });
        db = connect();
        reach.reach("exported and imported");
      },
      migrates,
      migrates,
    ];
    try {
      await addColumn();
      for (let step = 0; step < 14; step++) await pick(steps)();
      await migrates();

      // A schema may name a backfill for the value SQL gave: the same is accepted, another refused.
      for (const c of live) {
        if (c.kind.backfills === undefined || !c.first) continue;
        // (A column with a backfill is NOT NULL.)
        if ((await rows()).some((row) => row[c.name] === null)) continue;
        const [same, other] = c.kind.backfills;
        await expect(db.migrate(definition({ [c.name]: other })), at()).rejects.toThrow(
          `Backfills cannot change: t.${c.name}`,
        );
        await db.migrate(definition({ [c.name]: same }));
        expect((await db.migrate(definition({ [c.name]: same }))).steps, at()).toEqual([]);
        await db.migrate(definition());
        expect((await db.migrate(definition())).steps, at()).toEqual([]);
        reach.reach("a schema that names SQL's value");
      }
      if (bySchema) {
        const before = await rows();
        const plain = schema([
          table("t", { ...definition().tables[0]?.columns, kept: column.string() }),
        ]);
        await expect(db.migrate(plain), at()).rejects.toThrow(
          "Backfills cannot be removed: t.kept",
        );
        await expect(
          db.migrate(definition({ kept: column.string().backfill("other") })),
          at(),
        ).rejects.toThrow("Backfills cannot change: t.kept");
        expect(await rows(), at()).toEqual(before);
        reach.reach("a declared backfill stays");
      }
    } finally {
      await db.close();
      await owner.close();
    }
    expect(owner.core.harness.governor.usedBytes).toBe(0);
  });

afterAll(() => reach.assertReached());
