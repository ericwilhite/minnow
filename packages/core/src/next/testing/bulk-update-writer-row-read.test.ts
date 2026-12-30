/**
 * A bulk UPDATE whose write path row read cannot fit beside its own writer is refused (53200), never
 * left waiting, and the database goes on reading and writing.
 *
 * Law (GOVERNOR-WAIT-POLICY point 5, next/memory/README.md): a waiting request that no finite
 * holder's release can serve is refused with 53200. While a statement holds the writer turn and
 * the writer runs no work of its own, what the writer keeps is what stays
 * (`LentHoldings.retained`, `WriteCredits.retainedWhileOpen`); the rest must really come back.
 *
 * At a 256 MiB cap with 60 rows of 5 MiB, a bulk UPDATE refused, smaller UPDATEs and
 * reads, and then the bulk UPDATE again must not hang or queue later statements behind it: the
 * writer's figure must include FTS mutation records an UPDATE leaves on the writer's metadata
 * account until a publication covers them (1 KiB here). The
 * safety order counted them as finite, the row read's retry (`#retryReadWithBudget`) clamped its
 * ask to exactly what that order said could come back, and waited for 1 KiB nothing would free:
 * no flush runs while the statement holds the turn.
 *
 * The stall detector turns a wait that makes no progress into a typed `GovernorStallError`, so the
 * defect fails fast here instead of timing out.
 *
 * The same stall check, three more ways, each before a bulk UPDATE on the
 * production owner (`openOwner`): an open live query, an earlier UPDATE in the same transaction,
 * and `checkIntegrity`. Each leaves bytes the governor must not count as finite when nothing will
 * free them: the live runtime's per-subscription records (19,442 B in its cache, which nothing evicts), the
 * transaction's rollback pin on the writer's metadata account (346 B), and the idle credit the
 * storage space's startup budget kept after the audit (76,731 B, a spillable grant whose reclaim
 * did nothing). With the stall detector off (production) each hung forever, and every later read
 * and write queued behind it. Fixed by the writer's conservative metadata figure
 * (`WritePathImpl.#stayingMetadataBytes`), the startup budget returning its idle credit on a
 * reclaim request (native-boot.ts `returnIdleOnReclaim`), and the write path wait's no-progress
 * backstop (`WritePathImpl.#admitBeside`), which refuses a wait nothing running could still serve.
 * Each is run with the stall detector on (5 s) and off (production): refused 53200, deterministic
 * (`overCap`), within `REFUSED_WITHIN_MS`, and the database reads and writes at once.
 *
 * Limits: the outcome of each bulk UPDATE (applied or refused) depends on the cap and the engine's
 * sizing; the law is that it settles quickly and leaves the database usable. The generated side of
 * the same law (FTS records, a transaction's earlier write, a live query and `checkIntegrity`
 * beside the writer) is `servable-beside-writer.test.ts`.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { column, schema, table } from "../../engine/schema.js";
import { Governor } from "../memory/governor.js";
import { classifyError } from "../owner/classify-error.js";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { openOwner } from "../owner/native-boot.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { SimBackend, SimDisk } from "../storage/sim-disk.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: 300_000 });

const MiB = 1 << 20;
const ROWS = 60;
const SETTLE_MS = 30_000;
/**
 * A refusal takes about 0.2 s of work, and ten times that where CI measures coverage. The waits it
 * rules out never end, or end with the stall detector's own error.
 */
const REFUSED_WITHIN_MS = process.env.CI === undefined ? 2_000 : 10_000;
const t = table(
  "t",
  { id: column.integer(), n: column.integer().nullable(), body: column.text().nullable() },
  { primaryKey: ["id"] },
);
const u = table(
  "u",
  { id: column.integer(), v: column.integer().nullable() },
  { primaryKey: ["id"] },
);

const STEPS: Record<string, string> = {
  count: "SELECT count(*) AS c, sum(n) AS s FROM t",
  upAll: "UPDATE t SET n = n + 1",
  up10: "UPDATE t SET n = n + 1 WHERE id BETWEEN 1 AND 10",
  up1: "UPDATE t SET n = n + 1 WHERE id = 5",
  sumLen: "SELECT sum(length(body)) AS s FROM t",
  ordId: "SELECT id, n FROM t ORDER BY id DESC LIMIT 3",
  ordLen: "SELECT id FROM t ORDER BY length(body), id LIMIT 3",
  sub: "SELECT id, length(body) AS l FROM (SELECT * FROM t) s WHERE id <= 2",
  grp: "SELECT left(body, 1) AS k, count(*) AS c FROM t GROUP BY 1 ORDER BY 1 LIMIT 3",
  scan: "SELECT id, length(body) AS l FROM t",
};

let previousStall: number | null = null;
beforeEach(() => {
  previousStall = Governor.stallAfterMs;
  Governor.stallAfterMs = 5_000;
});
afterEach(() => {
  Governor.stallAfterMs = previousStall;
});

/** Settles `work` within `SETTLE_MS`, or says it hung. */
async function settled(label: string, work: Promise<unknown>): Promise<unknown> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const hung = new Promise<never>((_, reject) => {
    timer = setTimeout(() => {
      reject(new Error(`${label} did not settle within ${String(SETTLE_MS)} ms`));
    }, SETTLE_MS);
  });
  try {
    return await Promise.race([
      work.then(
        () => null,
        (error: unknown) => error,
      ),
      hung,
    ]);
  } finally {
    clearTimeout(timer);
  }
}

const sequences = [
  {
    name: "a refused one, smaller ones and reads",
    plan: [
      "count",
      "upAll",
      "up10",
      "up1",
      "count",
      "sumLen",
      "ordId",
      "ordLen",
      "sub",
      "grp",
      "scan",
      "count",
      "upAll",
    ],
  },
  { name: "its shortest form", plan: ["up10", "up1", "count", "upAll"] },
] as const;

it.each(sequences)(
  "a bulk UPDATE of 60 rows of 5 MiB at the default cap settles after $name",
  async ({ plan }) => {
    const owner = await publicOwner({});
    expect(owner.core.harness.governor.capBytes).toBe(256 * MiB);
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await db.migrate(schema([t]));
      for (let id = 1; id <= ROWS; id++)
        await db.insert("t", [{ id, n: 0, body: String(id % 10).repeat(5 * MiB) }]);
      // The sum of `n` each applied UPDATE adds: a refused one adds nothing (atomic).
      const adds: Record<string, number> = { upAll: ROWS, up10: 10, up1: 1 };
      let expected = 0;
      for (const step of plan) {
        const sql = STEPS[step] ?? step;
        const error = await settled(step, db.execute(sql));
        if (error === null) {
          expected += adds[step] ?? 0;
          continue;
        }
        // Only the bulk UPDATE may be refused, and only as a typed memory refusal: never a stall.
        expect(
          step,
          `${step} failed: ${error instanceof Error ? error.message : "a non-Error"}`,
        ).toBe("upAll");
        expect(error).toMatchObject({
          name: "MemoryAdmissionError",
          code: "MINNOW_MEMORY_ADMISSION",
          sqlState: "53200",
        });
      }
      // The database is usable at once: a read and a one-row write are served, and every applied
      // UPDATE (and none of the refused ones) is visible.
      const count = await settled(
        "count after",
        db.query(STEPS.count ?? "").then((result) => {
          expect(result.rows()).toEqual([{ c: ROWS, s: expected }]);
        }),
      );
      expect(count).toBeNull();
      expect(await settled("up1 after", db.execute(STEPS.up1 ?? ""))).toBeNull();
      expect((await db.query(STEPS.count ?? "")).rows()).toEqual([{ c: ROWS, s: expected + 1 }]);
    } finally {
      await owner.close();
    }
  },
);

/** The production owner (`openOwner` over a memory backend) and a client over a real port. */
async function productionOwner() {
  const owner = await openOwner({ backend: new MemoryBackend(), memoryLimitBytes: 256 * MiB });
  const closers: Array<() => void> = [];
  /** Another client of the same owner, over its own port (another tab). */
  const connect = async () => {
    const channel = new MessageChannel();
    owner.accept(channel.port2);
    const protocol = new ProtocolClient();
    await protocol.connect(channel.port1);
    closers.push(() => {
      protocol.close();
      channel.port1.close();
      channel.port2.close();
    });
    return new MinnowDatabaseClient(protocol, { ready: Promise.resolve() });
  };
  const db = await connect();
  return {
    owner,
    db,
    connect,
    async close() {
      for (const close of closers) close();
      await owner.close();
    },
  };
}

/** Subscribes to a live query and waits for its first result; returns its closing. */
async function openLive(db: Db, sql: string, params: readonly unknown[] = []) {
  const store = db.liveQuery(sql, params as never);
  let ready: () => void = () => undefined;
  const first = new Promise<void>((resolve) => {
    ready = resolve;
  });
  const stop = store.subscribe(() => {
    if (store.getSnapshot().status === "ready") ready();
  });
  if (store.getSnapshot().status === "ready") ready();
  await first;
  return {
    rows: () => store.getSnapshot().rows,
    async close() {
      stop();
      await store.close();
    },
  };
}

type Db = MinnowDatabaseClient;

const triggers: ReadonlyArray<{
  readonly name: string;
  /** Runs before the bulk UPDATE; returns what to undo after. */
  readonly before: (db: Db) => Promise<() => void>;
  readonly bulk: (db: Db) => Promise<unknown>;
}> = [
  {
    name: "an open live query",
    async before(db) {
      const store = db.liveQuery("SELECT id, v FROM u WHERE id <= 5 ORDER BY id");
      // Subscribed for the whole test: its result and per-subscription records stay.
      let ready: () => void = () => undefined;
      const first = new Promise<void>((resolve) => {
        ready = resolve;
      });
      const stop = store.subscribe(() => {
        if (store.getSnapshot().status === "ready") ready();
      });
      if (store.getSnapshot().status === "ready") ready();
      await first;
      expect(store.getSnapshot().rows).toHaveLength(5);
      return stop;
    },
    bulk: (db) => db.execute(STEPS.upAll ?? ""),
  },
  {
    name: "an earlier UPDATE in the same transaction",
    before: () => Promise.resolve(() => undefined),
    bulk: (db) =>
      db.transaction(async (tx) => {
        await tx.execute(STEPS.up1 ?? "");
        await tx.execute(STEPS.upAll ?? "");
      }),
  },
  {
    name: "checkIntegrity first",
    async before(db) {
      expect((await db.checkIntegrity()).ok).toBe(true);
      return () => undefined;
    },
    bulk: (db) => db.execute(STEPS.upAll ?? ""),
  },
];

describe.each([
  { mode: "with the stall detector on", stallAfterMs: 5_000 },
  { mode: "in production (no stall detector)", stallAfterMs: null },
])("a bulk UPDATE beside its own writer, $mode", ({ stallAfterMs }) => {
  beforeEach(() => {
    Governor.stallAfterMs = stallAfterMs;
  });

  it.each(triggers)(
    "is refused 53200 at once after $name, and the database stays usable",
    async ({ before, bulk }) => {
      const opened = await productionOwner();
      const { owner, db } = opened;
      try {
        expect(owner.governor.capBytes).toBe(256 * MiB);
        await db.migrate(schema([t, u]));
        for (let id = 1; id <= ROWS; id++)
          await db.insert("t", [{ id, n: 0, body: String(id % 10).repeat(5 * MiB) }]);
        await db.insert(
          "u",
          Array.from({ length: 20 }, (_, i) => ({ id: i + 1, v: i })),
        );
        const after = await before(db);
        try {
          const started = performance.now();
          const error = await settled("bulk UPDATE", bulk(db));
          const ms = performance.now() - started;
          expect(error).toMatchObject({
            name: "MemoryAdmissionError",
            code: "MINNOW_MEMORY_ADMISSION",
            sqlState: "53200",
            overCap: true,
          });
          expect(ms, "the refusal took too long").toBeLessThan(REFUSED_WITHIN_MS);
          // Nothing of the refused statement (or its transaction) applied; a read and a one-row
          // write are served at once.
          const count = await settled(
            "count after",
            db.query(STEPS.count ?? "").then((result) => {
              expect(result.rows()).toEqual([{ c: ROWS, s: 0 }]);
            }),
          );
          expect(count).toBeNull();
          expect(await settled("up1 after", db.execute(STEPS.up1 ?? ""))).toBeNull();
          expect((await db.query(STEPS.count ?? "")).rows()).toEqual([{ c: ROWS, s: 1 }]);
        } finally {
          after();
        }
      } finally {
        await opened.close();
      }
    },
  );
});

/**
 * The same bulk UPDATE beside an open live query, and a read from a second client
 * issued during its wait. The live query's per-subscription records stay while it is open, and
 * no eviction returns them, so the safety order must not count them as finite (otherwise it finds
 * the wait servable and never refuses it). Only the write path's no-progress backstop did, and only while
 * nothing else was queued: the second client's `SELECT count(*)`, queued behind the wait, turned
 * the backstop off, and both stayed pending for 31 s and more (forever in production).
 *
 * Law (GOVERNOR-WAIT-POLICY point 5): a wait no finite holder's release can serve is refused
 * with 53200. An open subscription is not a finite holder: only its client closing it frees its
 * records (`EvictableCache.pinnedBytes`). The UPDATE cannot fit even with no live query open
 * (60 × 5 MiB at 256 MiB), so its refusal is deterministic (`overCap`).
 */
describe.each([
  { mode: "with the stall detector on", stallAfterMs: 5_000 },
  { mode: "in production (no stall detector)", stallAfterMs: null },
])("a bulk UPDATE beside a live query and a second client's read, $mode", ({ stallAfterMs }) => {
  beforeEach(() => {
    Governor.stallAfterMs = stallAfterMs;
  });

  it("refuses the UPDATE at once and serves the read", async () => {
    const opened = await productionOwner();
    const { owner, db } = opened;
    try {
      expect(owner.governor.capBytes).toBe(256 * MiB);
      await db.migrate(schema([t, u]));
      for (let id = 1; id <= ROWS; id++)
        await db.insert("t", [{ id, n: 0, body: String(id % 10).repeat(5 * MiB) }]);
      await db.insert(
        "u",
        Array.from({ length: 20 }, (_, i) => ({ id: i + 1, v: i })),
      );
      const live = await openLive(db, "SELECT id, v FROM u WHERE id <= 5 ORDER BY id");
      const other = await opened.connect();
      try {
        expect(live.rows()).toHaveLength(5);
        const governor = owner.governor;
        if (!(governor instanceof Governor)) throw new Error("expected the owner's Governor");
        const started = performance.now();
        // Read through an object: a callback sets it (a plain `let` reads as never changing).
        const progress = { done: false };
        let waited = false;
        const update = settled("bulk UPDATE", db.execute(STEPS.upAll ?? "")).finally(() => {
          progress.done = true;
        });
        // The read is issued while the UPDATE waits for memory (or once it settled, if it was
        // refused before it could be seen waiting).
        while (!progress.done) {
          const queued = governor.queueLengths;
          if (queued.session + queued.admissions > 0) {
            waited = true;
            break;
          }
          await new Promise((resolve) => setTimeout(resolve, 1));
        }
        const count = settled(
          "second client's count",
          other.query("SELECT count(*) AS c FROM t").then((result) => {
            expect(result.rows()).toEqual([{ c: ROWS }]);
          }),
        );
        const [error, read] = await Promise.all([update, count]);
        const ms = performance.now() - started;
        expect(read).toBeNull();
        expect(error).toMatchObject({
          name: "MemoryAdmissionError",
          code: "MINNOW_MEMORY_ADMISSION",
          sqlState: "53200",
          overCap: true,
        });
        expect(ms, "the UPDATE and the read took too long").toBeLessThan(REFUSED_WITHIN_MS);
        if (process.env.MINNOW_TRACE_WAIT === "1")
          console.log(`bulk UPDATE seen waiting: ${String(waited)}, ${ms.toFixed(0)} ms`);
        // Nothing of the refused UPDATE applied, and the database writes at once.
        expect(await settled("up1 after", db.execute(STEPS.up1 ?? ""))).toBeNull();
        expect((await other.query(STEPS.count ?? "")).rows()).toEqual([{ c: ROWS, s: 1 }]);
      } finally {
        await live.close();
      }
    } finally {
      await opened.close();
    }
  });

  /**
   * 21 rows of 5 MiB fit at the default cap, but not beside a live query whose
   * 5 MiB parameter its subscription keeps. That refusal must be transient (`overCap: false`,
   * `retryable: true`), since closing the live query lets the identical UPDATE succeed.
   * Law: `MemoryAdmissionError.overCap` (memory-values.ts)
   * is deterministic only when the request fails the same way on every retry; memory a live query
   * keeps returns when it closes, so the refusal is transient (`classifyError`: retryable).
   */
  it("refuses an UPDATE only a live query's held memory blocks as transient, and runs it once the live query closes", async () => {
    const opened = await productionOwner();
    const { owner, db } = opened;
    const rows = 21;
    try {
      expect(owner.governor.capBytes).toBe(256 * MiB);
      await db.migrate(schema([t]));
      for (let id = 1; id <= rows; id++)
        await db.insert("t", [{ id, n: 0, body: String(id % 10).repeat(5 * MiB) }]);
      const live = await openLive(db, "SELECT length($1) AS l", ["x".repeat(5 * MiB)]);
      let closed = false;
      try {
        expect(live.rows()).toEqual([{ l: 5 * MiB }]);
        const started = performance.now();
        const error = await settled("UPDATE beside the live query", db.execute(STEPS.upAll ?? ""));
        expect(performance.now() - started, "the refusal took too long").toBeLessThan(
          REFUSED_WITHIN_MS,
        );
        expect(error).toMatchObject({
          name: "MemoryAdmissionError",
          sqlState: "53200",
          overCap: false,
        });
        expect(classifyError(error)).toMatchObject({ kind: "transient", retryable: true });
        expect((await db.query(STEPS.count ?? "")).rows()).toEqual([{ c: rows, s: 0 }]);
        await live.close();
        closed = true;
        // The identical UPDATE, once the live query is closed: it fits, and applies to every row.
        expect(await settled("UPDATE after close", db.execute(STEPS.upAll ?? ""))).toBeNull();
        expect((await db.query(STEPS.count ?? "")).rows()).toEqual([{ c: rows, s: rows }]);
      } finally {
        if (!closed) await live.close();
      }
    } finally {
      await opened.close();
    }
  });
});

it("commits UPDATE t SET v = v + 1 over 200,000 rows within a 32 MiB cap and preserves every row across reopen", async () => {
  const backend = new SimBackend(new SimDisk());
  const runSession = async (fn: (client: ProtocolClient) => Promise<void>) => {
    const owner = await openOwner({ backend, memoryLimitBytes: 32 * MiB });
    const channel = new MessageChannel();
    const client = new ProtocolClient();
    try {
      owner.accept(channel.port2);
      await client.connect(channel.port1);
      await fn(client);
    } finally {
      client.close();
      await owner.close();
    }
  };
  await runSession(async (client) => {
    await client.query("CREATE TABLE t200k (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
    for (let start = 0; start < 200_000; start += 10_000) {
      const vals: string[] = [];
      for (let i = start; i < start + 10_000; i++) vals.push(`(${String(i)}, ${String(i)})`);
      await client.query(`INSERT INTO t200k VALUES ${vals.join(",")}`);
    }
    await client.query("UPDATE t200k SET v = v + 1");
    const check = await client.query("SELECT COUNT(*) AS c, SUM(v) AS s FROM t200k");
    expect(check.rows()).toEqual([[200_000, (200_000 * 200_001) / 2]]);
  });
  await runSession(async (client) => {
    const check = await client.query("SELECT COUNT(*) AS c, SUM(v) AS s FROM t200k");
    expect(check.rows()).toEqual([[200_000, (200_000 * 200_001) / 2]]);
  });
});

it("commits 60,000-row INSERT ... SELECT ... ON CONFLICT DO UPDATE within a 22 MiB cap", async () => {
  const prevStall = Governor.stallAfterMs;
  Governor.stallAfterMs = 15_000;
  const backend = new MemoryBackend();
  const owner = await openOwner({ backend, memoryLimitBytes: 22 * MiB, durability: "strict" });
  const channel = new MessageChannel();
  const client = new ProtocolClient();
  try {
    owner.accept(channel.port2);
    await client.connect(channel.port1);
    const N = 60_000;
    await client.query(
      "CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL, g INT, u INT, pad TEXT)",
    );
    await client.query("CREATE UNIQUE INDEX t_u ON t(u)");
    await client.query("CREATE INDEX t_g ON t(g, v)");
    for (let a = 1; a <= N; a += 20_000) {
      await client.query(
        `INSERT INTO t SELECT i, i % 101, (i * 7919) % 997, i * 2, md5(i::text) FROM generate_series(${String(a)}, ${String(Math.min(N, a + 19_999))}) AS s(i)`,
      );
    }
    await client.query(
      `INSERT INTO t SELECT id + ${String(N / 2)}, v, g, u + ${String(N)}, pad FROM t ON CONFLICT (id) DO UPDATE SET v = t.v + excluded.v, pad = excluded.pad || 'x'`,
    );
    const check = await client.query("SELECT count(*), sum(length(pad)) FROM t");
    expect(check.rows()).toEqual([[90_000, 90_000 * 32 + 30_000]]);
  } finally {
    Governor.stallAfterMs = prevStall;
    client.close();
    await owner.close();
  }
});
