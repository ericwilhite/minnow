/**
 * A write that already runs waits for the room of its next row, as its row reads do.
 *
 * Law (next/memory/README.md, "A required step", and GOVERNOR-WAIT-POLICY point 5): a write that
 * fits once a finite holder releases waits and is served; its wait ends with its cancellation; what
 * nothing could serve is refused with 53200. PostgreSQL: a statement has its effect once, or none.
 *
 * Another holder takes every free byte whenever the statement reads its next rows, or whenever one
 * of its steps takes room.
 */
import { afterEach, expect, it, vi } from "vitest";
import { BatchInputSource } from "../exec/batch-input.js";
import { directChunkReads } from "../exec/scan.js";
import type { Governor, Grant } from "../memory/governor.js";
import { ProtocolClient } from "../owner/client.js";
import { composeEngine } from "../owner/compose.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { OwnerServer } from "../owner/server.js";
import { StorageCore } from "./storage-core.js";

async function open() {
  const core = await new StorageCore().open();
  const engine = composeEngine({
    planner: core.lowerer,
    writePath: core.harness.path,
    governor: core.harness.governor,
    spill: core.spill,
    reads: directChunkReads,
  });
  const server = new OwnerServer(engine, { ownerId: "starts-over", epoch: 1, build: "test" });
  const channel = new MessageChannel();
  const client = new ProtocolClient();
  server.accept(channel.port2);
  await client.connect(channel.port1);
  const db = new MinnowDatabaseClient(client, { ready: Promise.resolve() });
  const close = async () => {
    const drain = server.quiesce("closing");
    await drain.drained;
    client.close();
    await engine.close();
    drain.finish();
    channel.port1.close();
    channel.port2.close();
    await core.close();
  };
  return { db, governor: core.harness.governor, close };
}

/**
 * Before each `method` of `prototype` that `when` accepts, takes every free byte, until `ms` after
 * the first time.
 */
function starve<K extends string>(
  governor: Governor,
  ms: number,
  prototype: Record<K, (...args: never[]) => unknown>,
  method: K,
  when: (...args: never[]) => boolean = () => true,
) {
  const holders = new Set<Grant>();
  let over = false;
  let taking = false;
  const state = {
    taken: 0,
    holders: () => [...holders],
    release: () => {
      over = true;
      for (const holder of holders) holder.close();
      holders.clear();
    },
  };
  const real = prototype[method];
  const take = () => {
    if (over || taking) return;
    taking = true;
    if (state.taken++ === 0) setTimeout(state.release, ms);
    const holder = governor.tryAdmit({ label: "another query", minimumBytes: 1, spillable: true });
    if (holder !== null) {
      for (let step = governor.capBytes; step >= 1; step >>>= 1) while (holder.tryGrow(step));
      holder.allocate(holder.held);
      holders.add(holder);
    }
    taking = false;
  };
  prototype[method] = function (this: unknown, ...args: never[]) {
    if (when(...args)) take();
    return real.apply(this, args);
  };
  undo.push(state.release, () => {
    prototype[method] = real;
  });
  return state;
}
const undo: Array<() => void> = [];
const starveRows = (governor: Governor, ms: number) =>
  starve(governor, ms, BatchInputSource.prototype, "next");
const starveSteps = (governor: Governor, ms: number, least = 32_768) => {
  const grant = governor.tryAdmit({ label: "any grant", minimumBytes: 1, spillable: true });
  if (grant === null) throw new Error("nothing is free");
  grant.close();
  const prototype = Object.getPrototypeOf(grant) as Pick<Grant, "allocate">;
  return starve(governor, ms, prototype, "allocate", (bytes: number) => bytes >= least);
};

afterEach(() => {
  for (const step of undo.splice(0)) step();
});

const WIDE = "w".repeat(200_000);
const row = (id: number, pad: string) => ({ id, pad });
const rowsOf = async (db: MinnowDatabaseClient, sql: string) => (await db.query(sql)).tuples();

type Db = Pick<MinnowDatabaseClient, "execute" | "insert" | "upsert">;
const WRITES = {
  insert: (db: Db) => db.insert("t", [row(1, WIDE)]),
  upsert: (db: Db) => db.upsert("t", [row(1, WIDE)]),
} as const;
const names = Object.keys(WRITES) as Array<keyof typeof WRITES>;

for (const name of names)
  for (const triggers of [false, true])
    for (const place of ["alone", "first in a transaction", "later in a transaction"] as const)
      it(`${name}${triggers ? " with a trigger" : ""}, ${place}`, async () => {
        const { db, governor, close } = await open();
        try {
          await db.execute("CREATE TABLE t (id INT PRIMARY KEY, pad TEXT)");
          await db.execute("CREATE TABLE log (id INT)");
          await db.execute("INSERT INTO t VALUES (0, 'zero')");
          if (triggers)
            await db.execute(
              `CREATE TRIGGER seen AFTER INSERT ON t FOR EACH ROW
               BEGIN INSERT INTO log (id) VALUES (NEW.id); END`,
            );
          let other: ReturnType<typeof starveRows> | undefined;
          if (place === "alone") {
            other = starveRows(governor, 100);
            await WRITES[name](db);
          } else
            await db.transaction(async (tx) => {
              if (place === "later in a transaction")
                await tx.execute("INSERT INTO log (id) VALUES (-1)");
              other = starveRows(governor, 100);
              await WRITES[name](tx);
            });
          expect(other?.taken).toBeGreaterThan(0);
          expect(await rowsOf(db, "SELECT id, length(pad) FROM t ORDER BY id")).toEqual([
            [0, 4],
            [1, WIDE.length],
          ]);
          expect(await rowsOf(db, "SELECT id FROM log ORDER BY id")).toEqual([
            ...(place === "later in a transaction" ? [[-1]] : []),
            ...(triggers ? [[1]] : []),
          ]);
        } finally {
          await close();
        }
      });

it("a wait ends with the write's cancellation, and the write leaves nothing", async () => {
  const { db, governor, close } = await open();
  try {
    await db.execute("CREATE TABLE t (id INT PRIMARY KEY, pad TEXT)");
    const other = starveRows(governor, 600_000);
    const stop = new AbortController();
    const write = db.insert("t", [row(1, WIDE)], { signal: stop.signal });
    await vi.waitFor(() => {
      expect(other.taken).toBeGreaterThan(0);
    });
    setTimeout(() => {
      stop.abort(new Error("enough"));
    }, 50);
    await expect(write).rejects.toThrow("enough");
    other.release();
    expect(await rowsOf(db, "SELECT count(*)::int FROM t")).toEqual([[0]]);
    await db.insert("t", [row(1, WIDE)]);
  } finally {
    await close();
  }
});

it("a write does not wait for what an open cursor keeps until its caller reads on", async () => {
  const { db, governor, close } = await open();
  try {
    await db.execute("CREATE TABLE t (id INT PRIMARY KEY, pad TEXT)");
    const other = starveRows(governor, 600_000);
    undo.push(governor.waitForCaller(() => ({ grants: other.holders() })));
    await expect(db.insert("t", [row(1, WIDE)])).rejects.toMatchObject({
      sqlState: "53200",
      overCap: false,
    });
    expect(other.taken).toBeGreaterThan(0);
    other.release();
    await db.insert("t", [row(1, WIDE)]);
    expect(await rowsOf(db, "SELECT count(*)::int FROM t")).toEqual([[1]]);
  } finally {
    await close();
  }
});

const STEPS = {
  "INSERT INTO t VALUES (1, repeat($1, 200000) || 'x')": [
    [0, 4],
    [1, 200_001],
  ],
  "INSERT INTO t SELECT id + 1, repeat(pad, 50000) || 'x' FROM t": [
    [0, 4],
    [1, 200_001],
  ],
  "UPDATE t SET pad = repeat(pad, 50000) || 'x'": [[0, 200_001]],
  "DELETE FROM t WHERE length(repeat(pad, 50000) || 'x') = 200001": [],
  "DELETE FROM t USING t b WHERE repeat(t.pad, 50000) = repeat(b.pad, 50000)": [],
} as const;
// After another write: the first statement of a transaction is tried a second time when refused.
for (const [sql, rows] of Object.entries(STEPS))
  it(`an expression over one row: ${sql}`, async () => {
    const { db, governor, close } = await open();
    try {
      await db.execute("CREATE TABLE t (id INT PRIMARY KEY, pad TEXT)");
      await db.execute("CREATE TABLE log (id INT)");
      await db.execute("INSERT INTO t VALUES (0, 'zero')");
      let taken = 0;
      await db.transaction(async (tx) => {
        await tx.execute("INSERT INTO log (id) VALUES (-1)");
        const other = starveSteps(governor, 100);
        await tx.execute(sql, sql.includes("$1") ? ["w"] : []);
        ({ taken } = other);
      });
      expect(taken).toBeGreaterThan(0);
      expect(await rowsOf(db, "SELECT id, length(pad) FROM t ORDER BY id")).toEqual(rows);
      expect(await rowsOf(db, "SELECT id FROM log")).toEqual([[-1]]);
    } finally {
      await close();
    }
  });

// Statements that go row by row: what their AFTER triggers keep, and a body that runs a query.
const ROW_BY_ROW = {
  "UPDATE with a body that asks": (tx: Db) => tx.execute("UPDATE s SET pad = 'new' WHERE id <= 40"),
  "upsert of old rows": (tx: Db) =>
    tx.upsert(
      "s",
      Array.from({ length: 40 }, (_, i) => row(i + 1, "new")),
    ),
  MERGE: (tx: Db) =>
    tx.execute(
      "MERGE INTO s USING t ON s.id = t.id AND t.id <= 40 WHEN MATCHED THEN UPDATE SET pad = 'new'",
    ),
} as const;
for (const [name, write] of Object.entries(ROW_BY_ROW))
  it(`row triggers: ${name}`, async () => {
    const { db, governor, close } = await open();
    try {
      for (const table of ["s", "t"]) {
        await db.execute(`CREATE TABLE ${table} (id INT PRIMARY KEY, pad TEXT)`);
        await db.execute(
          `INSERT INTO ${table} SELECT i, 'old' || i FROM generate_series(1, 3000) x(i)`,
        );
      }
      await db.execute("CREATE TABLE log (id INT, was TEXT, others INT)");
      await db.execute(
        `CREATE TRIGGER seen AFTER UPDATE ON s FOR EACH ROW
         BEGIN INSERT INTO log VALUES (NEW.id, OLD.pad, (SELECT count(*)::int FROM t)); END`,
      );
      await db.compact();
      let taken = 0;
      await db.transaction(async (tx) => {
        await tx.execute("INSERT INTO log VALUES (-1, '', 0)");
        const other = starveSteps(governor, 100, 1024);
        await write(tx);
        ({ taken } = other);
      });
      expect(taken).toBeGreaterThan(0);
      expect(await rowsOf(db, "SELECT count(*)::int FROM s WHERE pad = 'new'")).toEqual([[40]]);
      expect(await rowsOf(db, "SELECT * FROM log WHERE id > 0 ORDER BY id")).toEqual(
        Array.from({ length: 40 }, (_, i) => [i + 1, `old${String(i + 1)}`, 3000]),
      );
    } finally {
      await close();
    }
  });

// The holder's room goes to the write first, and a request behind it asks for what is idle.
const BESIDE = {
  insert: WRITES.insert,
  upsert: WRITES.upsert,
  values: (tx: Db) => tx.execute("INSERT INTO t VALUES (1, repeat($1, 200000) || 'x')", ["w"]),
  projection: (tx: Db) => tx.execute(Object.keys(STEPS)[1] ?? ""),
  filter: (tx: Db) => tx.execute("DELETE FROM t WHERE length(repeat(pad, 50000) || 'x') = 200001"),
  "join key": (tx: Db) =>
    tx.execute("DELETE FROM t USING t b WHERE repeat(t.pad, 50000) = repeat(b.pad, 50000)"),
} as const;
for (const [name, write] of Object.entries(BESIDE))
  for (const less of [50_000, 150_000, 400_000])
    it(`${name} beside a request that waits for all but ${String(less)} bytes`, async () => {
      const { db, governor, close } = await open();
      try {
        await db.execute("CREATE TABLE t (id INT PRIMARY KEY, pad TEXT)");
        await db.execute("CREATE TABLE log (id INT)");
        await db.execute("INSERT INTO t VALUES (0, 'zero')");
        let served: Promise<void> | undefined;
        await db.transaction(async (tx) => {
          await tx.execute("INSERT INTO log (id) VALUES (-1)");
          const batch = name === "insert" || name === "upsert";
          const other = batch ? starveRows(governor, 100) : starveSteps(governor, 100);
          const writing = write(tx);
          await vi.waitFor(() => {
            expect(other.taken).toBeGreaterThan(0);
          });
          const minimumBytes = other.holders().reduce((sum, grant) => sum + grant.held, -less);
          served = governor
            .admit({ label: "live query", minimumBytes, spillable: true })
            .then((grant) => {
              grant.close();
            });
          await writing;
        });
        await served;
        expect(await rowsOf(db, "SELECT id FROM log")).toEqual([[-1]]);
      } finally {
        await close();
      }
    });

it("a scalar subquery of a write waits as the write does", async () => {
  const { db, governor, close } = await open();
  try {
    await db.execute("CREATE TABLE t (id INT PRIMARY KEY, pad TEXT)");
    await db.execute("CREATE TABLE log (id INT)");
    await db.execute("INSERT INTO t VALUES (0, 'zero')");
    let taken = 0;
    await db.transaction(async (tx) => {
      await tx.execute("INSERT INTO log (id) VALUES (-1)");
      const other = starveSteps(governor, 100);
      await tx.execute("UPDATE t SET pad = (SELECT repeat('q', 3000000) || 'x')");
      ({ taken } = other);
    });
    expect(taken).toBeGreaterThan(0);
    expect(await rowsOf(db, "SELECT id, length(pad) FROM t ORDER BY id")).toEqual([[0, 3_000_001]]);
  } finally {
    await close();
  }
});
