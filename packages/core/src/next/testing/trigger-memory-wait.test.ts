/**
 * A statement that runs row triggers never waits for memory it holds itself.
 *
 * Law: memory/governor.ts `NativeGrantGroupOptions.holdings` (a request that could never be served
 * beside what its own statement keeps is refused, 53200, not left waiting) and
 * apps/site/content/docs/engine/transactions.mdx ("queues briefly until memory frees (or returns
 * `53200`").
 *
 * `TriggerBatches` admits its own grant (`triggers#N`), which `StatementImpl.waitingHoldings` reports
 * and the executing query did not: the governor took it for other work that runs, and the
 * statement's own read waited for it for good, with every later writer behind it.
 */
import { beforeEach, expect, it, vi } from "vitest";
import type { Grant } from "../memory/governor.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { MinnowDatabase } from "../owner/database.js";
import { bodyRowsTuning } from "../owner/body-rows.js";
import { TriggerBatches, triggerBatchTuning } from "../owner/trigger-batches.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { StatementImpl } from "../write/transaction.js";
import { publicOwner } from "./public-owner.test.fixture.js";

const MiB = 1024 * 1024;
/**
 * 1, as a subquery that only the writer can run beside triggers. Without it a statement that the
 * writer has no memory for goes on through storage, for a minute at these sizes.
 */
const ONE = "(SELECT 1)";

// Set anew before each test, never after one: a test that timed out still runs beside the next.
beforeEach(() => {
  bodyRowsTuning.enabled = true;
  triggerBatchTuning.enabled = true;
});

/** "done", its SQLSTATE, or "waits for good" when nothing in the governor moves for 3 s. */
async function endOf(
  governor: { readonly progressStamp: number },
  stop: AbortController,
  run: () => Promise<unknown>,
): Promise<string> {
  let outcome: string | undefined;
  const work = run().then(
    () => (outcome ??= "done"),
    (error: unknown) => (outcome ??= String((error as { sqlState?: string }).sqlState)),
  );
  for (let quiet = 0, stamp = -1; outcome === undefined;) {
    await Promise.race([work, new Promise((resolve) => setTimeout(resolve, 100))]);
    quiet = governor.progressStamp === stamp ? quiet + 1 : 0;
    stamp = governor.progressStamp;
    if (quiet >= 30) outcome = "waits for good";
  }
  stop.abort();
  await work;
  return outcome;
}

for (const cap of [22, 23])
  it(`a DELETE with a row trigger in a transaction ends at ${String(cap)} MiB`, async () => {
    const db = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      memoryLimitBytes: cap * MiB,
    });
    const stop = new AbortController();
    try {
      for (const sql of [
        "CREATE TABLE t (id INT PRIMARY KEY, u INT UNIQUE, g INT, v INT NOT NULL, pad TEXT)",
        "CREATE INDEX t_g ON t(g, v)",
        "CREATE TABLE lg (i INT, v INT)",
        "CREATE TRIGGER td AFTER DELETE ON t FOR EACH ROW BEGIN INSERT INTO lg VALUES (OLD.id, OLD.v); END",
        "INSERT INTO t SELECT i, i, i % 17, i, 'p' || i FROM generate_series(1, 4000) s(i)",
      ])
        await db.execute(sql);
      let timer: ReturnType<typeof setTimeout> | undefined;
      const work = db.transaction((tx) =>
        tx.execute("DELETE FROM t WHERE id BETWEEN 334 AND 352", [], { signal: stop.signal }),
      );
      // Done, or refused with 53200: either ends the wait.
      const ended = work.then(
        () => "ended",
        () => "ended",
      );
      const outcome = await Promise.race([
        ended,
        new Promise<string>((resolve) => {
          timer = setTimeout(() => {
            resolve("still waiting after 5 s");
          }, 5_000);
        }),
      ]);
      clearTimeout(timer);
      stop.abort();
      await ended;
      expect(outcome).toBe("ended");
    } finally {
      stop.abort();
      await db.close();
    }
  }, 30_000);

/**
 * MERGE, ON CONFLICT and RETURNING fire row triggers as they write each row, and keep what their
 * AFTER bodies need in a grant of their own (`trigger rows#N`). Nothing reported it, so the
 * statement's own query waited for it for good. A first try that was refused memory never closed
 * it either: each such statement kept 10 KB until the page closed, and as "other work" that would
 * give memory back it left every later wait without an end.
 *
 * 11,000 rows waited; 64,000 are refused where the rows of the triggers no longer fit. Batches of
 * triggers keep no row back.
 */
for (const [rows, way] of [
  [8_000, "row by row"],
  [11_000, "row by row"],
  [14_000, "row by row"],
  [32_000, "row by row"],
  [64_000, "row by row"],
  [11_000, "in batches"],
  [64_000, "in batches"],
] as const)
  it(`a MERGE of ${String(rows)} rows with a row trigger ends and gives everything back, ${way}`, async () => {
    triggerBatchTuning.enabled = way === "in batches";
    const owner = await publicOwner({ capBytes: 22 * MiB });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const { governor } = owner.core.harness;
    const stop = new AbortController();
    try {
      for (const sql of [
        "CREATE TABLE t (id INT PRIMARY KEY, a INT, c TEXT)",
        "CREATE TABLE lg (id INT, o INT, n INT)",
        "CREATE TRIGGER tu AFTER UPDATE ON t FOR EACH ROW BEGIN INSERT INTO lg VALUES (NEW.id, OLD.a, NEW.a); END",
      ])
        await db.execute(sql);
      for (let from = 1; from <= rows; from += 3_000)
        await db.execute(
          `INSERT INTO t SELECT i, i, md5(i::text) FROM generate_series(${String(from)}, ${String(Math.min(rows, from + 2_999))}) s(i)`,
        );
      const outcome = await endOf(governor, stop, () =>
        db.execute(
          `MERGE INTO t USING (SELECT i AS k FROM generate_series(1, ${String(rows)}) s(i)) s ON t.id = s.k WHEN MATCHED THEN UPDATE SET a = a + ${ONE}`,
          [],
          { signal: stop.signal },
        ),
      );
      const isRefused = rows === 64_000 && way === "row by row";
      expect(outcome).toBe(isRefused ? "53200" : "done");
      const written = isRefused ? 0 : rows;
      expect((await db.query("SELECT count(*)::int, sum(n - o)::int FROM lg")).tuples()[0]).toEqual(
        [written, written === 0 ? null : written],
      );
    } finally {
      stop.abort();
      await db.close();
      await owner.close();
    }
    expect(governor.usedBytes).toBe(0);
  }, 60_000);

/**
 * The same wait one level down. The query of a trigger's body reads for the same transaction, and
 * the rows it gives are the statement's own while the body writes them. When they were in no list
 * and the write had to grow, the governor waited for the body and the body for the write. A body now
 * copies its rows into memory that the statement names, and its query ends before it writes.
 *
 * The cursor decides the outcome. Its last frames are sent and not read, and while the owner keeps
 * their memory the MERGE is refused where it needs that room: 53200, and no row changes. That is
 * certain for rows of 300 bytes. Short ones may fit beside the frames, and then the MERGE has all
 * its effect. The owner takes back what nobody has read for `ABANDONED_STREAM_MS`
 * (owner/protocol.ts), 30 s, and the MERGE then has the room to finish. A slow machine reaches that
 * limit, so each case here sets its own.
 *
 * This body's rows need no query (owner/body-rows.ts); the test asks for one all the same.
 */
for (const [cap, width, takenBack, ends] of [
  [22.5, 300, false, ["53200"]],
  [24, 300, false, ["53200"]],
  [22.5, 1, false, ["53200", "done"]],
  [23.5, 1, false, ["53200", "done"]],
  [23, 1, true, ["done"]],
] as const)
  it(`a MERGE that must grow while a trigger's body runs over rows of ${String(width)} bytes ends at ${String(cap)} MiB beside a cursor${takenBack ? " whose memory the owner takes back" : ""}`, async () => {
    const owner = await publicOwner({
      capBytes: cap * MiB,
      // The MERGE needs seconds, on any machine, before it is refused.
      abandonedStreamMs: takenBack ? 200 : 1e9,
    });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const { governor } = owner.core.harness;
    const stop = new AbortController();
    bodyRowsTuning.enabled = false;
    triggerBatchTuning.enabled = false;
    try {
      for (const sql of [
        "CREATE TABLE t (id INT PRIMARY KEY, a INT, c TEXT)",
        "CREATE INDEX t_a ON t(a)",
        "CREATE TABLE lg (id INT, o INT, n INT)",
        ...[0, 1, 2, 3].map(
          (part) =>
            `INSERT INTO t SELECT i, i, repeat('x', ${String(width)}) || (i % 1000) FROM generate_series(${String(part * 5000 + 1)}, ${String(part * 5000 + 5000)}) s(i)`,
        ),
        "CREATE TRIGGER tu AFTER UPDATE ON t FOR EACH ROW BEGIN INSERT INTO lg VALUES (NEW.id, OLD.a, NEW.a); END",
      ])
        await db.execute(sql);
      const cursor = db.queryCursor("SELECT id, c FROM t ORDER BY id")[Symbol.asyncIterator]();
      const first = (await cursor.next()) as IteratorYieldResult<{ readonly rowCount: number }>;
      const outcome = await endOf(governor, stop, () =>
        db.execute(
          `MERGE INTO t USING (SELECT i AS k FROM generate_series(1, 40001) s(i)) s ON t.id = s.k WHEN MATCHED AND t.id % 5 = 0 THEN DELETE WHEN MATCHED THEN UPDATE SET a = a + ${ONE} WHEN NOT MATCHED THEN INSERT VALUES (s.k, 1, repeat('x', ${String(width)}))`,
          [],
          { signal: stop.signal },
        ),
      );
      expect(ends).toContain(outcome);
      // Every frame was sent before the MERGE, so the cursor loses no row either way.
      let read = first.value.rowCount;
      for (let next = await cursor.next(); next.done !== true; next = await cursor.next())
        read += next.value.rowCount;
      expect(read).toBe(20_000);
      await db.execute("INSERT INTO lg VALUES (0, 1, 1)");
      // 20,000 rows (i, i): every fifth goes, the others gain 1 and are logged, 20,001 are new.
      const old = (20_000 * 20_001) / 2;
      const kept = old - 5 * ((4_000 * 4_001) / 2) + 16_000;
      expect(
        (
          await db.query(
            "SELECT (SELECT count(*)::int FROM t), (SELECT sum(a)::int FROM t), (SELECT count(*)::int FROM lg), (SELECT sum(n - o)::int FROM lg)",
          )
        ).tuples()[0],
      ).toEqual(outcome === "done" ? [36_001, kept + 20_001, 16_001, 16_000] : [20_000, old, 1, 0]);
    } finally {
      stop.abort();
      await db.close();
      await owner.close();
    }
    expect(governor.usedBytes).toBe(0);
  }, 240_000);

/**
 * The other way round: the query of a trigger's body waits, and did not say what the statement that
 * fired the trigger keeps. A request for that memory (a live query's next run) was then let go
 * first, as if the statement did not have it, and nothing was served again.
 */
for (const beyond of [0.5, 1])
  it(`a trigger's body goes before a request for ${String(beyond)} MiB that its own statement keeps`, async () => {
    const owner = await publicOwner({ capBytes: 22 * MiB });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const { governor } = owner.core.harness;
    const stop = new AbortController();
    triggerBatchTuning.enabled = false;
    try {
      for (const sql of [
        "CREATE TABLE t (id INT PRIMARY KEY, a INT)",
        "CREATE TABLE lg (id INT, o INT, n INT)",
        "INSERT INTO t SELECT i, i FROM generate_series(1, 3000) s(i)",
        "CREATE TRIGGER tu AFTER UPDATE ON t FOR EACH ROW BEGIN INSERT INTO lg VALUES (NEW.id, OLD.a, NEW.a); END",
      ])
        await db.execute(sql);
      const bodies = vi.spyOn(StatementImpl.prototype, "readOwn");
      let other: Promise<unknown> | undefined;
      const outcome = await endOf(governor, stop, async () => {
        const merge = db.execute(
          "MERGE INTO t USING (SELECT i AS k FROM generate_series(1, 3000) s(i)) s ON t.id = s.k WHEN MATCHED THEN UPDATE SET a = a + 1",
          [],
          { signal: stop.signal },
        );
        while (bodies.mock.calls.length < 10)
          await Promise.race([merge, new Promise((resolve) => setImmediate(resolve))]);
        other = governor
          .admit({
            label: "another query",
            minimumBytes: governor.capBytes - governor.usedBytes + beyond * MiB,
            spillable: false,
            signal: stop.signal,
            holdings: () => ({ grants: [] }),
          })
          .then((grant) => {
            grant.close();
          });
        await merge;
        // The statement gave its memory back.
        await other;
      });
      await other?.catch(() => undefined);
      expect(bodies.mock.calls.length).toBeGreaterThanOrEqual(3_000);
      bodies.mockRestore();
      expect(outcome).toBe("done");
      expect((await db.query("SELECT count(*)::int FROM lg")).tuples()[0]).toEqual([3_000]);
    } finally {
      vi.restoreAllMocks();
      stop.abort();
      await db.close();
      await owner.close();
    }
    expect(governor.usedBytes).toBe(0);
  }, 60_000);

/**
 * The same for the statement's own query before it has read a row: what its triggers keep beside it
 * is named by every request that waits, so none is taken for other work that will give memory back.
 */
for (const [kind, sql] of [
  ["an UPDATE (batches)", "UPDATE t SET a = a + 1 WHERE id <= 2000"],
  [
    "a MERGE (row by row)",
    "MERGE INTO t USING (SELECT i AS k FROM generate_series(1, 200) s(i)) s ON t.id = s.k WHEN MATCHED THEN UPDATE SET a = a + 1",
  ],
] as const)
  it(`every wait of ${kind} names what its triggers keep`, async () => {
    const owner = await publicOwner({ capBytes: 22 * MiB });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const { governor } = owner.core.harness;
    triggerBatchTuning.enabled = !kind.includes("row by row");
    try {
      for (const setup of [
        "CREATE TABLE t (id INT PRIMARY KEY, a INT)",
        "CREATE TABLE lg (id INT, o INT, n INT)",
        "INSERT INTO t SELECT i, i FROM generate_series(1, 3000) s(i)",
        "CREATE TRIGGER tu AFTER UPDATE ON t FOR EACH ROW BEGIN INSERT INTO lg VALUES (NEW.id, OLD.a, NEW.a); END",
      ])
        await db.execute(setup);
      const tryAdmit = governor.tryAdmit.bind(governor);
      const admitGroup = governor.admitGroup.bind(governor);
      let kept: Grant | null = null;
      const filled: Array<Promise<void>> = [];
      const named: boolean[] = [];
      // Nothing is free while the statement's query starts, so its requests wait.
      const fill = (grant: Grant | undefined) => {
        if (kept !== null || grant === undefined) return;
        kept = grant;
        const rest = tryAdmit({
          label: "another query",
          minimumBytes: governor.capBytes - governor.reserveBytes - governor.usedBytes,
          spillable: false,
        });
        expect(rest).not.toBeNull();
        filled.push(
          new Promise((resolve) => {
            setTimeout(() => {
              rest?.close();
              resolve();
            }, 100);
          }),
        );
      };
      const start = TriggerBatches.start.bind(TriggerBatches);
      vi.spyOn(TriggerBatches, "start").mockImplementation((options, idle) => {
        const batches = start(options, idle);
        fill(batches?.grants[0]);
        return batches;
      });
      vi.spyOn(governor, "tryAdmit").mockImplementation((options) => {
        const grant = tryAdmit(options);
        if (options.label.startsWith("trigger rows#")) fill(grant ?? undefined);
        return grant;
      });
      vi.spyOn(governor, "admitGroup").mockImplementation((options) => {
        if (kept !== null && options.holdings !== undefined)
          named.push([...options.holdings().grants].includes(kept));
        return admitGroup(options);
      });
      await db.execute(sql);
      await Promise.all(filled);
      expect(named.length).toBeGreaterThan(0);
      expect(named.every(Boolean)).toBe(true);
    } finally {
      vi.restoreAllMocks();
      await db.close();
      await owner.close();
    }
    expect(governor.usedBytes).toBe(0);
  }, 30_000);

/**
 * Law: next/README.md, "Row triggers in batches": what a statement costs is its own, not one plan and
 * one statement for each row. Only memory that cannot be had is a reason to go row by row, and what
 * the writer keeps idle can be had (`reclaimIdleForRetry`).
 *
 * The rows written before were still in the memtables and the cursor kept most of the rest, so the
 * batches found no memory and 9,000 parents took 31 s one at a time instead of 0.2 s.
 */
it("ON DELETE SET DEFAULT beside an open cursor runs in batches once idle memory is given back", async () => {
  const db = await MinnowDatabase.open({
    backend: new MemoryBackend(),
    memoryLimitBytes: 22 * MiB,
  });
  try {
    for (const sql of [
      "CREATE TABLE p (id INT PRIMARY KEY)",
      "CREATE TABLE c (id INT PRIMARY KEY, a INT DEFAULT NULL REFERENCES p(id) ON DELETE SET DEFAULT)",
      "CREATE INDEX c_a ON c(a)",
      "CREATE TABLE t (id INT PRIMARY KEY, a INT, c TEXT)",
      "CREATE INDEX t_a ON t(a)",
      "INSERT INTO p SELECT i FROM generate_series(1, 2000) s(i)",
      "INSERT INTO c SELECT i, i FROM generate_series(1, 2000) s(i)",
      ...[0, 1, 2, 3].map(
        (part) =>
          `INSERT INTO t SELECT i, i, md5(i::text) FROM generate_series(${String(part * 3000 + 1)}, ${String(part * 3000 + 3000)}) s(i)`,
      ),
    ])
      await db.execute(sql);
    const cursor = db.queryCursor("SELECT id, c FROM t ORDER BY id")[Symbol.asyncIterator]();
    await cursor.next();
    const start = vi.spyOn(TriggerBatches, "start");
    const { affectedRows } = await db.execute("DELETE FROM p WHERE id <= 500");
    const starts = start.mock.results.map((result) => result.value !== null);
    start.mockRestore();
    await cursor.return?.();
    expect(affectedRows).toBe(500);
    // The first try must find no memory, or this no longer tests what it is for.
    expect(starts).toEqual([false, true]);
    expect(
      (await db.query("SELECT count(*)::int, count(a)::int, min(a) FROM c")).tuples()[0],
    ).toEqual([2000, 1500, 501]);
  } finally {
    vi.restoreAllMocks();
    await db.close();
  }
}, 30_000);

/**
 * Row by row, the memory of a rule is reserved before it runs, and what a rule builds can be larger.
 * While other work holds the rest of the memory it cannot grow either: the rule then waits for the
 * room it asked for and is computed again. The writer computes a CHECK once more while it writes the
 * row, and cannot start again: the room of the first time is still there, whether it was asked for
 * twice or given at once.
 */
for (const refused of ["always", "once the row is written"])
  for (const rule of [
    "CHECK (upper(name || CAST(k AS TEXT)) <> 'x')",
    "label TEXT GENERATED ALWAYS AS (upper(name) || CAST(k AS TEXT)) STORED",
  ])
    it(`waits for the memory of long text beside triggers of triggers: ${rule.slice(0, 5)}, refused ${refused}`, async () => {
      const owner = await publicOwner({ capBytes: 24 * MiB });
      const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
      const { governor } = owner.core.harness;
      try {
        triggerBatchTuning.enabled = false;
        for (const sql of [
          "CREATE TABLE log (id INT PRIMARY KEY)",
          "CREATE TABLE again (id INT)",
          "CREATE TABLE p (id INT PRIMARY KEY, k INT UNIQUE)",
          `CREATE TABLE c (id INT PRIMARY KEY, k INT, name TEXT, ${rule}, FOREIGN KEY (k) REFERENCES p (k) ON UPDATE CASCADE)`,
          "INSERT INTO p VALUES (1, 1)",
          "INSERT INTO c (id, k, name) VALUES (1, 1, repeat('é', 30000))",
          "CREATE TRIGGER a AFTER UPDATE ON c FOR EACH ROW BEGIN INSERT INTO log VALUES (NEW.id); END",
          "CREATE TRIGGER b AFTER INSERT ON log FOR EACH ROW BEGIN INSERT INTO again VALUES (NEW.id); END",
        ])
          await db.execute(sql);
        const grow = governor.grow.bind(governor);
        let refusals = 0,
          grown = 0,
          isWritten = false;
        vi.spyOn(governor, "grow").mockImplementation((grant, ...rest) => {
          if (grant.label !== "native root rules") return grow(grant, ...rest);
          if (refused !== "always" && !isWritten) {
            grown++;
            return grow(grant, ...rest);
          }
          refusals++;
          return false;
        });
        // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its own `this` below
        const open = StatementImpl.prototype.openNativeCommands;
        vi.spyOn(StatementImpl.prototype, "openNativeCommands").mockImplementation(function (
          this: StatementImpl,
          ...args
        ) {
          const adapter = open.apply(this, args);
          const prepare = adapter.prepare.bind(adapter);
          adapter.prepare = (...row) => {
            isWritten = grown > 0;
            return prepare(...row);
          };
          return adapter;
        });
        await db.execute("UPDATE p SET k = 2");
        expect(refused === "always" ? refusals : grown).toBeGreaterThan(0);
        expect((await db.query("SELECT k::int, length(name)::int FROM c")).tuples()).toEqual([
          [2, 30_000],
        ]);
        expect((await db.query("SELECT id::int FROM again")).tuples()).toEqual([[1]]);
      } finally {
        vi.restoreAllMocks();
        await db.close();
        await owner.close();
      }
      expect(governor.usedBytes).toBe(0);
    });

for (const cap of [22, 23])
  it(`runs a CHECK that builds long text for several rows at ${String(cap)} MiB`, async () => {
    const db = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      memoryLimitBytes: cap * MiB,
    });
    try {
      for (const sql of [
        "CREATE TABLE log (id INT PRIMARY KEY)",
        "CREATE TABLE again (id INT)",
        "CREATE TABLE p (id INT PRIMARY KEY, k INT UNIQUE)",
        "CREATE TABLE c (id INT PRIMARY KEY, k INT, name TEXT, CHECK (upper(name || CAST(k AS TEXT)) <> 'x'), FOREIGN KEY (k) REFERENCES p (k) ON UPDATE CASCADE)",
        "INSERT INTO p VALUES (1, 1), (2, 2), (3, 3)",
        "CREATE TRIGGER a AFTER UPDATE ON c FOR EACH ROW BEGIN INSERT INTO log VALUES (NEW.id); END",
        "CREATE TRIGGER b AFTER INSERT ON log FOR EACH ROW BEGIN INSERT INTO again VALUES (NEW.id); END",
        "INSERT INTO c SELECT g, g % 3 + 1, repeat('é', 100000) FROM generate_series(1, 6) s(g)",
        "UPDATE p SET k = k + 10",
      ])
        await db.execute(sql);
      expect((await db.query("SELECT id::int, k::int FROM c ORDER BY id")).tuples()).toEqual(
        [1, 2, 3, 4, 5, 6].map((id) => [id, (id % 3) + 11]),
      );
      expect((await db.query("SELECT count(*)::int FROM again")).tuples()).toEqual([[6]]);
    } finally {
      await db.close();
    }
  });
