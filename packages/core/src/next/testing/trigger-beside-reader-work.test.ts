/**
 * Work-count regressions for writes with row triggers beside idle state and concurrent readers,
 * and for integrity checks beside DDL when idle flushes create cache misses.
 *
 * Laws:
 * - next/README.md ("Row triggers in batches"): a statement with batchable row triggers reclaims
 *   idle writer state before falling back row by row, so work stays proportional to batches, not
 *   rows.
 * - write/credits.ts (`nativeCommitBytes`, `reclaimNativeStep`) and memory/README.md ("Admission
 *   order (R*)"): a row-by-row native step keeps its commit window intact instead of dumping it to
 *   queued readers and re-admitting it on every few rows.
 * - Storage guide ("Checking integrity"): `checkIntegrity()` completes beside concurrent DDL even
 *   when reads go through `PageCache.withReadSlab` or `Space.#metadata`.
 */
import { afterEach, expect, it, vi } from "vitest";
import { heavyTestTimeout } from "../../engine/storage-test-helpers.js";
import { ProtocolClient } from "../owner/client.js";
import { NativeCommandRoot } from "../owner/command-root.js";
import { MinnowDatabaseClient as DatabaseClient } from "../owner/database-client.js";
import { triggerBatchTuning, triggerBatchWork } from "../owner/trigger-batches.js";
import { WriteCredits } from "../write/credits.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import { StorageCore } from "./storage-core.js";

vi.setConfig({ testTimeout: heavyTestTimeout(60_000) });

const MIB = 1024 * 1024;
const GROUPS = 97;
const READ_SQL = "SELECT pad, count(*)::int AS c FROM b GROUP BY pad ORDER BY c, pad LIMIT 5";
const UPDATE_SQL =
  "UPDATE a SET v = v + s.c FROM (SELECT g, count(*)::int AS c FROM a GROUP BY g) s " +
  "WHERE s.g = a.g";

afterEach(() => {
  vi.restoreAllMocks();
  triggerBatchTuning.enabled = true;
});

async function setupReported(rows: number, otherTables: number) {
  const owner = await publicOwner({ capBytes: 22 * MIB });
  const { port1, port2 } = new MessageChannel();
  owner.server.accept(port2);
  const proto = new ProtocolClient();
  await proto.connect(port1);
  const db = new DatabaseClient(owner.client, { ready: Promise.resolve() });
  const other = new DatabaseClient(proto, { ready: Promise.resolve() });
  const names = ["a", "b", ...Array.from({ length: otherTables }, (_, k) => `e${String(k)}`)];
  for (const name of names) {
    const count = name.length > 1 ? 1_000 : rows;
    await db.execute(
      `CREATE TABLE ${name} (id INT PRIMARY KEY, u INT, g INT, v INT NOT NULL, pad TEXT)`,
    );
    await db.execute(`CREATE UNIQUE INDEX ${name}_u ON ${name} (u)`);
    await db.execute(`CREATE INDEX ${name}_g ON ${name} (g, v)`);
    await db.execute(
      `INSERT INTO ${name} SELECT i, i * 2, i % ${String(GROUPS)}, 0, ` +
        `md5(i::text) || repeat('p', i % 300) FROM generate_series(1, ${String(count)}) s(i)`,
    );
  }
  await db.execute("CREATE TABLE l (n INT)");
  await db.execute(
    "CREATE TRIGGER tr AFTER UPDATE ON a FOR EACH ROW BEGIN INSERT INTO l VALUES (NEW.id); END",
  );
  await owner.core.harness.path.quiesce();
  return {
    owner,
    db,
    other,
    close: async () => {
      await other.close();
      await db.close();
      await owner.close();
    },
  };
}

it.each([
  { beside: "nobody", otherTables: 0 },
  { beside: "a reader", otherTables: 0 },
  { beside: "a reader", otherTables: 3 },
] as const)(
  "reclaims idle state and runs the 6,000-row trigger UPDATE in batches beside $beside ($otherTables other tables)",
  async ({ beside, otherTables }) => {
    const env = await setupReported(6_000, otherTables);
    try {
      const { path } = env.owner.core.harness;
      const reclaim = vi.spyOn(path, "reclaimIdleForRetry");
      const nativeRoot = vi.spyOn(NativeCommandRoot, "create");
      Object.assign(triggerBatchWork, {
        statements: 0,
        batches: 0,
        events: 0,
        writes: 0,
        fallbacks: 0,
      });
      const stop = new AbortController();
      let reads = 0;
      const writer = env.db.execute(UPDATE_SQL).finally(() => {
        stop.abort();
      });
      const reader = (async () => {
        if (beside !== "a reader") return;
        while (!stop.signal.aborted) {
          try {
            const res = await env.other.query(READ_SQL);
            expect(res.rows()).toHaveLength(5);
            reads++;
          } catch (error) {
            if ((error as { sqlState?: string }).sqlState !== "53200") throw error;
          }
          await new Promise((resolve) => setTimeout(resolve, 1));
        }
      })();
      await Promise.all([writer, reader]);
      expect(triggerBatchWork).toMatchObject({
        statements: 1,
        events: 6_000,
        fallbacks: 0,
      });
      expect(triggerBatchWork.batches).toBeGreaterThanOrEqual(1);
      expect(triggerBatchWork.batches).toBeLessThanOrEqual(4);
      expect(triggerBatchWork.writes).toBe(triggerBatchWork.batches);
      expect(nativeRoot).toHaveBeenCalledTimes(0);
      expect(reclaim.mock.calls.length).toBeGreaterThanOrEqual(1);
      if (beside === "a reader") expect(reads).toBeGreaterThan(0);
    } finally {
      await env.close();
    }
  },
);

it("row-by-row trigger steps keep their commit window instead of dumping it per row beside a reader", async () => {
  triggerBatchTuning.enabled = false;
  const env = await setupReported(2_000, 3);
  try {
    const { path, governor } = env.owner.core.harness;
    await path.reclaimIdleForRetry();
    await path.quiesce();

    // Count actual queued waits (not immediate serves) and commit-window dumps (> 1 MiB).
    let queuedMetaWaits = 0;
    let commitDumps = 0;
    const hooked = new WeakSet<WriteCredits>();
    const origPrep = Reflect.get(WriteCredits.prototype, "prepareNativeMinimum");
    vi.spyOn(WriteCredits.prototype, "prepareNativeMinimum").mockImplementation(function (
      this: WriteCredits,
      ...args: Parameters<WriteCredits["prepareNativeMinimum"]>
    ) {
      if (!hooked.has(this)) {
        hooked.add(this);
        const origRelease = this.commits.release.bind(this.commits);
        this.commits.release = (bytes: number) => {
          if (bytes >= MIB) commitDumps++;
          origRelease(bytes);
        };
      }
      return origPrep.apply(this, args);
    });
    const origAdmitGroup = governor.admitGroup.bind(governor);
    vi.spyOn(governor, "admitGroup").mockImplementation((options) => {
      const before = governor.queueLengths.holders + governor.queueLengths.admissions;
      const pending = origAdmitGroup(options);
      if (
        options.label === "complete grow write path metadata" &&
        governor.queueLengths.holders + governor.queueLengths.admissions > before
      ) {
        queuedMetaWaits++;
      }
      return pending;
    });

    const stop = new AbortController();
    let reads = 0;
    const writer = env.db.execute(UPDATE_SQL).finally(() => {
      stop.abort();
    });
    const reader = (async () => {
      while (!stop.signal.aborted) {
        try {
          const res = await env.other.query(READ_SQL);
          expect(res.rows()).toHaveLength(5);
          reads++;
        } catch (error) {
          if ((error as { sqlState?: string }).sqlState !== "53200") throw error;
        }
        await new Promise((resolve) => setTimeout(resolve, 2));
      }
    })();
    await Promise.all([writer, reader]);
    expect(reads).toBeGreaterThan(0);
    // Before the fix, 2,000 rows dumped the commit window and queued ~800 times.
    expect(commitDumps).toBeLessThanOrEqual(40);
    expect(queuedMetaWaits).toBeLessThanOrEqual(40);
  } finally {
    await env.close();
  }
});

it("checkIntegrity completes beside concurrent DDL even when triggered inside a slab read", async () => {
  const core = new StorageCore(256);
  let onRead = () => Promise.resolve();
  const { backend } = core.harness;
  const openStore = backend.open.bind(backend);
  vi.spyOn(backend, "open").mockImplementation(async (lease) => {
    const session = await openStore(lease);
    const readDataInto = session.readDataInto.bind(session);
    session.readDataInto = async (...args) => {
      await onRead();
      await readDataInto(...args);
    };
    return session;
  });
  await core.open();
  const { path } = core.harness;
  try {
    for (const name of ["t0", "t1"]) {
      await core.execute(`CREATE TABLE ${name}(id INT PRIMARY KEY, v INT)`);
      await core.execute(`CREATE INDEX ${name}_v ON ${name}(v)`);
      await core.execute(
        `INSERT INTO ${name} SELECT n, n % 7 FROM generate_series(1, 1000) AS x(n)`,
      );
    }
    await path.reclaimIdleForRetry();
    await path.quiesce();
    // Cold cache: the first reads come from PageCache.withReadSlab / Space.#metadata.
    let reads = 0;
    const side: Array<Promise<void>> = [];
    onRead = () => {
      if (reads++ !== 0) return Promise.resolve();
      onRead = () => Promise.resolve();
      side.push(
        (async () => {
          await core.execute("DROP TABLE t1");
          await core.execute("CREATE TABLE t2(id INT PRIMARY KEY, v INT)");
          await core.execute("INSERT INTO t2 SELECT n, n FROM generate_series(1, 200) AS x(n)");
          await path.quiesce();
        })(),
      );
      return Promise.resolve();
    };
    const report = await path.checkIntegrity({ verifyIndexes: true });
    await Promise.all(side);
    expect(reads).toBeGreaterThan(0);
    expect(report.issues).toEqual([]);
    expect(report.ok).toBe(true);
  } finally {
    await core.close();
  }
});
