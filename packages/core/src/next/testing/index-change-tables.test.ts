/**
 * Several tables whose index builds hold one another's flushes, in any order and any number.
 *
 * Law: `#coFlushBatch` (write/engine.ts): an idle writer finds a flush for every row it has frozen.
 * The root a flush makes claims an LSN below each index build that no table's flush covers, so
 * tables whose indexes changed in the same commits flush together or not at all. If the search
 * misses the set that works, those rows are never flushed, they grow with every later write, and
 * a statement that waits for their memory never ends (next/README.md, "Holder priority").
 *
 * Found by review (2026-12-23): the search added each table once, to cover the first build that
 * held the root, and never took it further. A table that joined for an earlier build and had a
 * later one of its own (its index replaced twice) kept every table from flushing for good.
 */
import { afterAll, describe, expect, it, vi } from "vitest";
import { createReach, INDEX_CHANGE_TABLES_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { Harness, powerLossImage } from "../write/test-support.js";
import type { SimDisk } from "../storage/sim-disk.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import { StorageCore } from "./storage-core.js";

vi.setConfig({ testTimeout: 60_000 });

const SUITE = "index changes of several tables";
const reach = createReach(SUITE, INDEX_CHANGE_TABLES_REACH);

type Durability = "strict" | "relaxed";

/** An owner with 8-row memtables whose next flush can be held before it publishes. */
async function open(durability: Durability = "strict", disk?: SimDisk) {
  let arm: (() => Promise<void>) | null = null;
  const harness = new Harness(durability, "sim", 8, disk, {
    beforeFlushPublish: async () => {
      const held = arm;
      arm = null;
      await held?.();
    },
  });
  // The log's sync can be held too: the commits meanwhile are not durable.
  let syncing: Promise<void> | null = null;
  const openStore = harness.backend.open.bind(harness.backend);
  harness.backend.open = async (lease) => {
    const session = await openStore(lease);
    const flushLog = session.flushLog.bind(session);
    session.flushLog = async () => {
      await syncing;
      await flushLog();
    };
    return session;
  };
  const owner = await publicOwner({ core: new StorageCore(undefined, undefined, harness) });
  const db = new MinnowDatabaseClient(owner.client, {
    ready: Promise.resolve(),
    status: () => "ready",
    subscribeStatus: () => () => undefined,
    close: () => owner.close(),
  });
  const { path } = harness;
  return {
    db,
    path,
    harness,
    close: () => owner.close(),
    commit: (statements: readonly string[]) =>
      db.transaction(async (tx) => {
        for (const sql of statements) await tx.execute(sql);
      }),
    /** Keeps later commits from being durable; returns what lets them be. */
    holdLog: (): (() => void) => {
      let go: () => void = () => undefined;
      syncing = new Promise((resolve) => (go = resolve));
      return () => {
        syncing = null;
        go();
      };
    },
    /** Holds the flush of what is in memory now, if one starts; returns what lets it publish. */
    holdFlush: async (): Promise<() => Promise<void>> => {
      const gate: { open: (() => void) | null } = { open: null };
      const reached = new Promise<void>((resolve) => {
        arm = () =>
          new Promise<void>((release) => {
            gate.open = release;
            resolve();
          });
      });
      const spill = path.reclaimIdleForRetry();
      await Promise.race([reached, spill]);
      arm = null;
      return async () => {
        gate.open?.();
        await spill;
      };
    },
  };
}
type Open = Awaited<ReturnType<typeof open>>;

/** The idle writer's reclaim, as a waiting request asks for it: nothing stays unflushed. */
async function expectFlushed({ path }: Open, when: string) {
  for (let round = 0; round < 4 && (await path.reclaimIdleForRetry()); round++);
  const { frozenMemtables } = path.stats();
  expect(
    { frozenMemtables, pendingIndexBuilds: path.pendingIndexBuilds },
    `${when}: an idle writer keeps no rows or index builds that only a flush returns`,
  ).toEqual({ frozenMemtables: 0, pendingIndexBuilds: 0 });
}

const replace = (...tables: readonly string[]) =>
  tables.flatMap((t) => [`DROP INDEX ${t}_k`, `CREATE INDEX ${t}_k ON ${t} (k)`]);

/** `tables` with an index on `k` and one stored row each, and a row of `x` only in memory. */
async function tablesWithRows(store: Open, tables: readonly string[]) {
  for (const t of tables) {
    await store.db.execute(`CREATE TABLE ${t} (id INT PRIMARY KEY, k TEXT)`);
    await store.db.execute(`INSERT INTO ${t} VALUES (1, 'a')`);
    await store.db.execute(`CREATE INDEX ${t}_k ON ${t} (k)`);
  }
  await expectFlushed(store, "set up");
  await store.db.execute("INSERT INTO x VALUES (2, 'b')");
}

describe("index changes of several tables behind one flush", () => {
  const many = Array.from({ length: 6 }, (_, k) => `t${String(k)}`);
  const cases: ReadonlyArray<
    readonly [name: string, tables: readonly string[], commits: ReadonlyArray<readonly string[]>]
  > = [
    [
      "an emptied table, both replaced twice",
      ["x", "y"],
      [["DELETE FROM y"], replace("x", "y"), replace("x", "y")],
    ],
    [
      "emptied in the first replacement, then alone, then both",
      ["x", "y"],
      [["DELETE FROM y", ...replace("x")], replace("y"), replace("x", "y")],
    ],
    ["one, the other, then both", ["x", "y"], [replace("x"), replace("y"), replace("x", "y")]],
    [
      "a truncated table, both replaced twice",
      ["x", "y"],
      [["TRUNCATE y"], replace("x", "y"), replace("x", "y")],
    ],
    [
      "a chain: each commit replaces the last one's table and the next",
      ["x", ...many],
      [
        many.map((t) => `DELETE FROM ${t}`),
        ...["x", ...many].map((t, k, all) => replace(t, ...all.slice(k + 1, k + 2))),
      ],
    ],
    [
      "seven tables, five times, in turning order",
      ["x", ...many],
      [
        many.slice(0, 3).map((t) => `DELETE FROM ${t}`),
        ...Array.from({ length: 5 }, (_, k) =>
          replace(...[...many.slice(k), ...many.slice(0, k), "x"]),
        ),
      ],
    ],
  ];
  it.each(cases)("flushes every row: %s", async (_name, tables, commits) => {
    const store = await open();
    try {
      await tablesWithRows(store, tables);
      const release = await store.holdFlush();
      for (const statements of commits) await store.commit(statements);
      await release();
      await expectFlushed(store, "after the changes");
      for (let k = 0; k < 4; k++)
        await store.db.execute(
          `INSERT INTO x SELECT g, 'q' FROM generate_series(${String(100 + k * 10)}, ${String(107 + k * 10)}) s(g)`,
        );
      await expectFlushed(store, "after later rows");
      expect((await store.db.query("SELECT count(*) AS n FROM x WHERE k = 'q'")).rows()).toEqual([
        { n: 32 },
      ]);
      expect(await store.db.checkIntegrity()).toMatchObject({ ok: true });
    } finally {
      await store.close();
    }
  });

  it("flushes every row when power was lost before the held flush published", async () => {
    let store = await open();
    try {
      await tablesWithRows(store, ["x", "y"]);
      const release = await store.holdFlush();
      await store.commit(replace("x", "y"));
      await store.db.execute("INSERT INTO x SELECT g, 'n' FROM generate_series(100, 108) s(g)");
      await store.commit(replace("x", "y"));
      const disk = powerLossImage(store.harness.disk);
      await release();
      await store.close();
      store = await open("strict", disk);
      await expectFlushed(store, "reopened");
      expect((await store.db.query("SELECT count(*) AS n FROM x WHERE k = 'n'")).rows()).toEqual([
        { n: 9 },
      ]);
      expect(await store.db.checkIntegrity()).toMatchObject({ ok: true });
    } finally {
      await store.close();
    }
  });

  // An app may wait for a query inside its transaction: rows that only the transaction's end
  // lets flush would then be memory that nobody returns.
  const beside: ReadonlyArray<
    readonly [name: string, writes: string, commits: ReadonlyArray<readonly string[]>]
  > = [
    ["a table outside the changes", "z", [["DELETE FROM y"], replace("x", "y")]],
    ["a table with a later index of its own", "z", [replace("x", "y"), replace("z")]],
    ["a table whose index was dropped again", "y", [replace("x", "y"), ["DROP INDEX y_k"]]],
  ];
  it.each(beside)(
    "flushes committed rows while a transaction that writes %s stays open",
    async (_name, written, commits) => {
      const store = await open();
      try {
        await tablesWithRows(store, ["x", "y", "z"]);
        const release = await store.holdFlush();
        for (const statements of commits) await store.commit(statements);
        await store.db.execute("INSERT INTO x SELECT g, 'n' FROM generate_series(100, 116) s(g)");
        await store.db.transaction(async (tx) => {
          await tx.execute(`INSERT INTO ${written} VALUES (2, 'open')`);
          await release();
          await store.path.quiesce();
          expect(store.path.stats().frozenMemtables, "committed rows still in memory").toBe(0);
          await tx.execute(`INSERT INTO ${written} VALUES (3, 'open')`);
        });
        await expectFlushed(store, "after the transaction");
        const kept = await store.db.query(`SELECT id FROM ${written} WHERE k = 'open' ORDER BY id`);
        expect(kept.rows()).toEqual([{ id: 2 }, { id: 3 }]);
        expect(await store.db.checkIntegrity()).toMatchObject({ ok: true });
      } finally {
        await store.close();
      }
    },
  );

  // Relaxed commits return before the log is durable, so the flush that needs them looks too
  // early. Nothing else may have to come: no write, and no request for memory.
  it.each([
    ["an index replaced", [replace("x", "y")]],
    ["an index dropped, which leaves no rows of its own", [["DROP INDEX x_k"]]],
    [
      "a column added while a dropped table still holds the root",
      [["ALTER TABLE x ADD COLUMN c INT", ...replace("y")], ["DROP TABLE y"]],
    ],
  ])("flushes by itself once the log is durable: %s", async (_name, commits) => {
    const store = await open("relaxed");
    try {
      await tablesWithRows(store, ["x", "y"]);
      const release = await store.holdFlush();
      const sync = store.holdLog();
      for (const statements of commits) await store.commit(statements);
      const released = release();
      await new Promise((resolve) => setTimeout(resolve, 50));
      expect(store.path.stats().frozenMemtables, "nothing is durable to flush for").not.toBe(0);
      sync();
      await released;
      await vi.waitFor(
        () => {
          expect(store.path.stats().frozenMemtables).toBe(0);
        },
        { timeout: 5_000 },
      );
      expect((await store.db.query("SELECT id FROM x WHERE k = 'b'")).rows()).toEqual([{ id: 2 }]);
    } finally {
      await store.close();
    }
  });

  // A root carries only durable commits. One that carried half of a commit the log then lost would
  // bring back that half alone, and the next commit takes the same LSN.
  it("keeps a commit that is not durable out of the root, with both of its tables", async () => {
    const store = await open("relaxed");
    try {
      await tablesWithRows(store, ["x", "y"]);
      const release = await store.holdFlush();
      await store.commit(replace("x", "y"));
      await store.path.flush();
      const sync = store.holdLog();
      // Into the memtables the replaced indexes were built in: one prefix covers both commits.
      await store.commit(["INSERT INTO x VALUES (3, 'late')", "INSERT INTO y VALUES (3, 'late')"]);
      const released = release();
      await new Promise((resolve) => setTimeout(resolve, 100));
      const disk = powerLossImage(store.harness.disk);
      sync();
      await released;
      await expectFlushed(store, "durable");
      const lost = await open("relaxed", disk);
      try {
        const late = async (t: string) =>
          (await lost.db.query(`SELECT id FROM ${t} WHERE id = 3`)).rows();
        expect(await late("x"), "one commit, two tables").toEqual(await late("y"));
        expect((await lost.db.query("SELECT id FROM x WHERE id = 2")).rows()).toEqual([{ id: 2 }]);
        expect(await lost.db.checkIntegrity()).toMatchObject({ ok: true });
      } finally {
        await lost.close();
      }
    } finally {
      await store.close();
    }
  });

  const seeds = seedsFor(
    SUITE,
    Array.from({ length: 32 }, (_, k) => k + 1),
  );
  it.each(seeds)("flushes every row and keeps every index right (seed %i)", async (seed) => {
    reach.beginHistory();
    const random = mulberry32(seed);
    const below = (n: number) => Math.floor(random() * n);
    const pick = <T>(values: readonly T[]): T => values[below(values.length)] as T;
    const durability: Durability = seed % 4 === 0 ? "relaxed" : "strict";
    const names = Array.from({ length: 2 + below(4) }, (_, k) => `t${String(k)}`);
    /** The rows and the names of the indexes on `k` that the commits so far left. */
    const shadow = new Map(
      names.map((name) => [name, { rows: new Map<number, string>(), indexes: new Set<string>() }]),
    );
    const of = (name: string) => {
      const table = shadow.get(name);
      if (table === undefined) throw new Error(`no table ${name}`);
      return table;
    };
    let next = 1;
    const create = (name: string) => {
      const index = `${name}_k${String(next++)}`;
      of(name).indexes.add(index);
      return `CREATE INDEX ${index} ON ${name} (k)`;
    };
    const insert = (name: string, count: number) => {
      const rows = Array.from({ length: count }, () => [next++, `k${String(below(6))}`] as const);
      for (const [id, k] of rows) of(name).rows.set(id, k);
      return `INSERT INTO ${name} (id, k) VALUES ${rows.map(([id, k]) => `(${String(id)}, '${k}')`).join(", ")}`;
    };
    /** One change of `name`, and the statements that make it. */
    const change = (name: string): string[] => {
      const { rows, indexes } = of(name);
      const kind = below(12);
      if (kind < 5) {
        const index = [...indexes][0];
        return index === undefined
          ? [create(name)]
          : [`DROP INDEX ${index}`, `CREATE INDEX ${index} ON ${name} (k)`];
      }
      if (kind === 5) return [create(name)];
      if (kind === 6 && indexes.size > 0) {
        const index = pick([...indexes]);
        indexes.delete(index);
        return [`DROP INDEX ${index}`];
      }
      if (kind === 7) {
        rows.clear();
        return [`DELETE FROM ${name}`];
      }
      if (kind === 8) {
        rows.clear();
        reach.reach("a table emptied by TRUNCATE between index changes");
        return [`TRUNCATE ${name}`];
      }
      if (kind === 9) return [`ALTER TABLE ${name} ADD COLUMN c${String(next++)} INT`];
      if (kind === 10 && below(2) === 0) {
        rows.clear();
        indexes.clear();
        reach.reach("a table dropped and made again between index changes");
        return [
          `DROP TABLE ${name}`,
          `CREATE TABLE ${name} (id INT PRIMARY KEY, k TEXT)`,
          create(name),
        ];
      }
      return [insert(name, 1 + below(10))];
    };
    const committed = () => new Map(names.map((name) => [name, new Map(of(name).rows)]));
    const agree = async (store: Open, when: string, expected = committed()) => {
      for (const [name, rows] of expected) {
        expect(
          (await store.db.query(`SELECT id, k FROM ${name} ORDER BY id`)).rows(),
          `${when}: ${name}`,
        ).toEqual([...rows].sort(([a], [b]) => a - b).map(([id, k]) => ({ id, k })));
        const ids = await store.db.query(`SELECT id FROM ${name} WHERE k = 'k1' ORDER BY id`);
        expect(ids.rows(), `${when}: ${name} by its index`).toEqual(
          [...rows]
            .filter(([, k]) => k === "k1")
            .map(([id]) => ({ id }))
            .sort((a, b) => a.id - b.id),
        );
      }
      expect(await store.db.checkIntegrity(), when).toMatchObject({ ok: true });
    };
    let store = await open(durability);
    try {
      for (const name of names) {
        await store.db.execute(`CREATE TABLE ${name} (id INT PRIMARY KEY, k TEXT)`);
        await store.db.execute(insert(name, 1 + below(5)));
        await store.db.execute(create(name));
      }
      await expectFlushed(store, "set up");
      for (let round = 0; round < 3; round++) {
        const when = `round ${String(round)}`;
        await store.db.execute(insert(pick(names), 1));
        const release = await store.holdFlush();
        const changed = new Map<string, number>();
        for (let commit = 2 + below(4); commit > 0; commit--) {
          const own = names.filter(() => below(3) > 0);
          const statements = own.flatMap((name) => {
            const made = change(name);
            if (made.some((sql) => sql.startsWith("CREATE INDEX")))
              changed.set(name, (changed.get(name) ?? 0) + 1);
            return made;
          });
          if (statements.length > 0) await store.commit(statements);
        }
        if ([...changed.values()].filter((count) => count > 1).length > 1)
          reach.reach("several tables indexed in two or more commits behind one flush");
        if (store.path.pendingIndexBuilds > 2 * names.length)
          reach.reach("more than two builds a table waiting");
        const ending = below(3);
        if (ending === 0 && durability === "strict") {
          const disk = powerLossImage(store.harness.disk);
          await release();
          await store.close();
          store = await open(durability, disk);
          if (store.path.pendingIndexBuilds > 0) reach.reach("builds replayed after power loss");
        } else if (ending === 1) {
          const before = committed();
          const images: SimDisk[] = [];
          await store.db.transaction(async (tx) => {
            const name = pick(names);
            await tx.execute(insert(name, 1));
            await release();
            await store.path.quiesce();
            await tx.execute(insert(name, 9));
            if (durability === "strict") images.push(powerLossImage(store.harness.disk));
          });
          reach.reach("flushed beside an open transaction");
          for (const disk of images) {
            const lost = await open(durability, disk);
            try {
              await agree(lost, `${when}, power lost beside an open transaction`, before);
              await expectFlushed(lost, `${when}, power lost beside an open transaction`);
            } finally {
              await lost.close();
            }
            reach.reach("power lost beside an open transaction");
          }
        } else {
          await release();
          if (durability === "relaxed") reach.reach("commits not durable yet");
        }
        await expectFlushed(store, when);
        await agree(store, when);
      }
    } finally {
      await store.close();
    }
  });

  afterAll(() => {
    reach.assertReached();
  });
});
