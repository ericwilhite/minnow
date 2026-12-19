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
 * Limits: the outcome of each bulk UPDATE (applied or refused) depends on the cap and the engine's
 * sizing; the law is that it settles quickly and leaves the database usable. The generated side of
 * the same law (FTS records beside the writer) is `servable-beside-writer.test.ts`.
 */
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { column, schema, table } from "../../engine/schema.js";
import { Governor } from "../memory/governor.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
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
  Governor.stallAfterMs = 2_000;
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
