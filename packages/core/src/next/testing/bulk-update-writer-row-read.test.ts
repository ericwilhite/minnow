/**
 * A bulk UPDATE whose write path row read cannot fit beside its own writer is refused (53200), never
 * left waiting, and the database goes on reading and writing.
 *
 * Law (GOVERNOR-WAIT-POLICY point 5, next/memory/README.md): a waiting request that no finite
 * holder's release can serve is refused with 53200. While a statement holds the writer turn and
 * the writer runs no work of its own, what the writer keeps is what stays
 * (`LentHoldings.retained`, `WriteCredits.retainedWhileOpen`); the rest must really come back.
 *
 * The defect (Fable High, final triad review): 60 rows of 5 MiB at the default 256 MiB cap, a bulk
 * UPDATE refused, smaller UPDATEs and reads, then the bulk UPDATE again hung forever, and every
 * later statement queued behind it. The writer's figure left out the FTS mutation records an
 * UPDATE leaves on the writer's metadata account until a publication covers them (1 KiB here). The
 * safety order counted them as finite, the row read's retry (`#retryReadWithBudget`) clamped its
 * ask to exactly what that order said could come back, and waited for 1 KiB nothing would free:
 * no flush runs while the statement holds the turn.
 *
 * The stall detector turns a wait that makes no progress into a typed `GovernorStallError`, so the
 * defect fails fast here instead of timing out.
 *
 * The same hang, three more ways (Fable High, class review), each before a bulk UPDATE on the
 * production owner (`openOwner`): an open live query, an earlier UPDATE in the same transaction,
 * and `checkIntegrity`. Each left bytes the governor counted as finite that nothing would free: the
 * live runtime's per-subscription records (19,442 B in its cache, which nothing evicts), the
 * transaction's rollback pin on the writer's metadata account (346 B), and the idle credit the
 * storage space's startup budget kept after the audit (76,731 B, a spillable grant whose reclaim
 * did nothing). With the stall detector off (production) each hung forever, and every later read
 * and write queued behind it. Fixed by the writer's conservative metadata figure
 * (`WritePathImpl.#stayingMetadataBytes`), the startup budget returning its idle credit on a
 * reclaim request (native-boot.ts `returnIdleOnReclaim`), and the write path wait's no-progress
 * backstop (`WritePathImpl.#admitBeside`), which refuses a wait nothing running could still serve.
 * Each is run with the stall detector on (5 s) and off (production): refused 53200, deterministic
 * (`overCap`), in under 2 s, and the database reads and writes at once.
 *
 * Limits: the outcome of each bulk UPDATE (applied or refused) depends on the cap and the engine's
 * sizing; the law is that it settles quickly and leaves the database usable. The generated side of
 * the same law (FTS records, a transaction's earlier write, a live query and `checkIntegrity`
 * beside the writer) is `servable-beside-writer.test.ts`.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { column, schema, table } from "../../engine/schema.js";
import { Governor } from "../memory/governor.js";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { openOwner } from "../owner/native-boot.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: 300_000 });

const MiB = 1 << 20;
const ROWS = 60;
const SETTLE_MS = 30_000;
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
    name: "the review's sequence",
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
  const owner = await openOwner({ backend: new MemoryBackend() });
  const channel = new MessageChannel();
  owner.accept(channel.port2);
  const protocol = new ProtocolClient();
  await protocol.connect(channel.port1);
  const db = new MinnowDatabaseClient(protocol, { ready: Promise.resolve() });
  return {
    owner,
    db,
    async close() {
      protocol.close();
      channel.port1.close();
      channel.port2.close();
      await owner.close();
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
          expect(ms, "the refusal took too long").toBeLessThan(2_000);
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
