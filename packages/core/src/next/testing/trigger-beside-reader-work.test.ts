/**
 * A large UPDATE with a row trigger at a 22 MiB cap, alone and beside a client that reads over and
 * over. It counts the work done, not seconds.
 *
 * Laws:
 * - next/README.md, "Row triggers in batches": memory the writer keeps idle is no reason to go row
 *   by row. It is reclaimed, and the batches are tried once more; nothing of the first try stays.
 * - owner/trigger-batches.ts, `ROW_BY_ROW_ROWS`: a large statement that memory refused is not run
 *   again row by row.
 * - The same section: when other statements hold all the memory, the batches wait for it, as the
 *   row by row path would. A cancelled statement does not go on waiting.
 * - memory/README.md, "Bounded fairness": no request waits for good while others are served. A query
 *   does not wait for all the rows of a statement that goes row by row.
 *
 * Limits: one owner on the memory store.
 */
import { afterEach, expect, it, vi } from "vitest";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
import { ProtocolClient } from "../owner/client.js";
import { NativeCommandRoot } from "../owner/command-root.js";
import { MinnowDatabaseClient as DatabaseClient } from "../owner/database-client.js";
import { rowHooksTuning } from "../owner/row-trigger-hooks.js";
import {
  ROW_BY_ROW_ROWS,
  TriggerBatches,
  triggerBatchTuning,
  triggerBatchWork,
} from "../owner/trigger-batches.js";
import { type Grant, MemoryAdmissionError } from "../memory/governor.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: heavyTestTimeout(60_000) });

const MIB = 1024 * 1024;
const GROUPS = 97;
const READ_SQL = "SELECT pad, count(*)::int AS c FROM b GROUP BY pad ORDER BY c, pad LIMIT 5";
/** Adds the size of its group to every row. The groups can keep more, which takes more memory. */
const updateSql = (more = "") =>
  `UPDATE a SET v = v + s.c FROM (SELECT g, count(*)::int AS c${more} FROM a GROUP BY g) s ` +
  "WHERE s.g = a.g";

afterEach(() => {
  vi.restoreAllMocks();
  triggerBatchTuning.enabled = true;
  rowHooksTuning.enabled = true;
});

/** The tables `a` (with the trigger) and `b`, `otherTables` more, and two clients. */
async function setup(rows: number, otherTables: number) {
  const owner = await publicOwner({ capBytes: 22 * MIB });
  const { port1, port2 } = new MessageChannel();
  owner.server.accept(port2);
  const protocol = new ProtocolClient();
  await protocol.connect(port1);
  const db = new DatabaseClient(owner.client, { ready: Promise.resolve() });
  const other = new DatabaseClient(protocol, { ready: Promise.resolve() });
  const names = ["a", "b", ...Array.from({ length: otherTables }, (_, k) => `e${String(k)}`)];
  for (const name of names) {
    const count = name === "a" ? rows : name === "b" ? 6_000 : 1_000;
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
  Object.assign(triggerBatchWork, {
    statements: 0,
    batches: 0,
    events: 0,
    writes: 0,
    fallbacks: 0,
  });
  return {
    owner,
    db,
    /** Runs `work` while the other client reads over and over; the reads that ended before it. */
    async besideReader(work: Promise<unknown>): Promise<number> {
      let running = true,
        reads = 0;
      const isRunning = () => running;
      const ended = work.finally(() => {
        running = false;
      });
      const reading = (async () => {
        while (isRunning()) {
          const result = await other.query(READ_SQL);
          expect(result.rows()).toHaveLength(5);
          if (isRunning()) reads++;
          await new Promise((resolve) => setTimeout(resolve, 1));
        }
      })();
      await Promise.all([ended, reading]);
      return reads;
    },
    /** Every row was changed once, and logged once. */
    async expectUpdated(): Promise<void> {
      const sizes = Array.from({ length: GROUPS }, (_, g) =>
        Math.floor((rows - g) / GROUPS + (g === 0 ? 0 : 1)),
      );
      const sum = sizes.reduce((total, size) => total + size ** 2, 0);
      const read = async (sql: string) => (await db.query(sql)).tuples()[0];
      expect(await read("SELECT sum(v)::int FROM a")).toEqual([sum]);
      expect(await read("SELECT count(*)::int, count(DISTINCT n)::int FROM l")).toEqual([
        rows,
        rows,
      ]);
      expect(await db.checkIntegrity()).toMatchObject({ ok: true });
    },
    async close() {
      await other.close();
      await db.close();
      await owner.close();
    },
  };
}

it.each([
  { rows: 6_000, beside: "nobody", otherTables: 0 },
  { rows: 12_000, beside: "nobody", otherTables: 0 },
  { rows: 6_000, beside: "a reader", otherTables: 0 },
  { rows: 6_000, beside: "a reader", otherTables: 3 },
] as const)(
  "an UPDATE of $rows rows runs its trigger in batches beside $beside, $otherTables other tables",
  async ({ rows, beside, otherTables }) => {
    const env = await setup(rows, otherTables);
    try {
      // Lists, so that the first try does not fit beside the writer's idle memory.
      const update = env.db.execute(updateSql(", string_agg(DISTINCT left(pad, 9), ',') AS p"));
      if (beside === "a reader") await env.besideReader(update);
      else await update;
      expect(triggerBatchWork.fallbacks).toBe(0);
      // Alone, the first try must be refused, or this no longer tests what it is for.
      if (beside === "nobody") expect(triggerBatchWork.statements).toBe(2);
      await env.expectUpdated();
    } finally {
      await env.close();
    }
  },
);

it("a large UPDATE that memory refused twice does not go row by row", async () => {
  rowHooksTuning.enabled = false;
  const env = await setup(12_000, 0);
  try {
    // Rows that are not flushed yet: idle state to reclaim, so there is a second try.
    await env.db.execute(
      "INSERT INTO b SELECT i, i, 0, 0, md5(i::text) FROM generate_series(20000, 26000) s(i)",
    );
    const { governor } = env.owner.core.harness;
    const rowByRow = vi.spyOn(NativeCommandRoot, "create");
    const start = TriggerBatches.start.bind(TriggerBatches);
    let starts = 0;
    vi.spyOn(TriggerBatches, "start").mockImplementation((options, anyway) => {
      // Another query has most of the memory when the second try starts.
      const free = governor.capBytes - governor.reserveBytes - governor.usedBytes;
      const taken =
        ++starts === 1
          ? null
          : governor.tryAdmit({
              label: "another query",
              minimumBytes: free - 2 * MIB,
              spillable: false,
            });
      const triggers = start(options, anyway);
      taken?.close();
      if (triggers === null) return null;
      // Refused once it has changed more rows than are run again row by row.
      const attach = triggers.attach.bind(triggers),
        run = triggers.run.bind(triggers);
      let changed = () => 0;
      vi.spyOn(triggers, "attach").mockImplementation((statement) => {
        changed = () => statement.changedRows;
        attach(statement);
      });
      vi.spyOn(triggers, "run").mockImplementation(() =>
        changed() > ROW_BY_ROW_ROWS
          ? Promise.reject(new MemoryAdmissionError("trigger bodies", MIB, 0))
          : run(),
      );
      return triggers;
    });
    await expect(
      env.db.transaction((tx) => tx.execute("UPDATE a SET v = v + 1")),
    ).rejects.toMatchObject({ sqlState: "53200" });
    expect(starts).toBe(2);
    expect(rowByRow).not.toHaveBeenCalled();
    expect(
      (await env.db.query("SELECT sum(v)::int, (SELECT count(*)::int FROM l) FROM a")).tuples(),
    ).toEqual([[0, 0]]);
  } finally {
    await env.close();
  }
});

it.each(["ends", "goes on until the UPDATE is cancelled"] as const)(
  "an UPDATE whose triggers find no memory free waits while another query %s",
  async (query) => {
    rowHooksTuning.enabled = false;
    const env = await setup(1_500, 0);
    const stop = new AbortController();
    let other: Grant | null = null;
    let update: Promise<void> = Promise.resolve();
    try {
      const { governor } = env.owner.core.harness;
      const rowByRow = vi.spyOn(NativeCommandRoot, "create");
      const start = TriggerBatches.start.bind(TriggerBatches);
      vi.spyOn(TriggerBatches, "start").mockImplementation((options, anyway) => {
        if (anyway !== true) return null;
        // Once the idle memory is reclaimed, another query has all there is.
        other ??= governor.tryAdmit({
          label: "another query",
          minimumBytes: governor.capBytes - governor.reserveBytes - governor.usedBytes,
          spillable: false,
        });
        return start(options, anyway);
      });
      const waits = vi.spyOn(TriggerBatches, "startLater");
      let outcome = "waits";
      update = env.db.execute("UPDATE a SET v = v + 1", [], { signal: stop.signal }).then(
        () => {
          outcome = "done";
        },
        () => {
          outcome = "cancelled";
        },
      );
      await vi.waitFor(() => {
        expect(waits, "the batches wait for memory").toHaveBeenCalled();
      });
      expect(rowByRow, "row by row").not.toHaveBeenCalled();
      if (query === "ends") (other as Grant | null)?.close();
      else stop.abort();
      const ends = query === "ends" ? "done" : "cancelled";
      await vi.waitFor(
        () => {
          expect(outcome).toBe(ends);
        },
        { timeout: 10_000 },
      );
      (other as Grant | null)?.close();
      expect(rowByRow, "row by row").not.toHaveBeenCalled();
      expect(triggerBatchWork.fallbacks).toBe(0);
      const rows = query === "ends" ? 1_500 : 0;
      expect(
        (await env.db.query("SELECT sum(v)::int, (SELECT count(*)::int FROM l) FROM a")).tuples(),
      ).toEqual([[rows, rows]]);
    } finally {
      stop.abort();
      (other as Grant | null)?.close();
      await update;
      await env.close();
    }
  },
);

it("an UPDATE whose triggers are refused the memory they wait for goes row by row", async () => {
  const env = await setup(300, 0);
  try {
    vi.spyOn(TriggerBatches, "start").mockReturnValue(null);
    vi.spyOn(TriggerBatches, "startLater").mockRejectedValue(
      new MemoryAdmissionError("triggers", MIB, 0),
    );
    await env.db.execute("UPDATE a SET v = v + 1");
    expect(triggerBatchWork.fallbacks).toBe(1);
    expect(
      (await env.db.query("SELECT sum(v)::int, (SELECT count(*)::int FROM l) FROM a")).tuples(),
    ).toEqual([[300, 300]]);
  } finally {
    await env.close();
  }
});

it.each(["the ordinary writer", "native commands"])(
  "a query does not wait for all the rows of an UPDATE that goes row by row on %s",
  async (path) => {
    triggerBatchTuning.enabled = false;
    rowHooksTuning.enabled = path === "the ordinary writer";
    // Few of the table's rows: what the query waits for is memory, which the whole table takes.
    const env = await setup(2_000, 0);
    const changed = 200;
    try {
      const reads = await env.besideReader(
        env.db.execute(`${updateSql()} AND a.id <= ${String(changed)}`),
      );
      expect(reads).toBeGreaterThanOrEqual(5);
      expect(
        (
          await env.db.query(
            "SELECT count(*)::int, (SELECT count(*)::int FROM l) FROM a WHERE v > 0",
          )
        ).tuples(),
      ).toEqual([[changed, changed]]);
      expect(await env.db.checkIntegrity()).toMatchObject({ ok: true });
    } finally {
      await env.close();
    }
  },
);
