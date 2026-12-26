/**
 * Memory classification of hash-join key expressions and join residual predicates.
 * Law: apps/site/content/docs/engine/errors.mdx ("Quick error guide" for MemoryAdmissionError)
 * and apps/site/content/docs/engine/memory.mdx: `overCap` is `true` iff retrying the same
 * statement on an idle database cannot help; contention (other queries/cursors) and full-storage
 * passing holds must report `overCap: false` (`retryable: true`).
 */
import { describe, expect, it } from "vitest";
import { schema } from "../../engine/schema.js";
import { Governor } from "../memory/governor.js";
import { classifyError } from "../owner/classify-error.js";
import {
  DETERMINISTIC,
  MiB,
  TRANSIENT,
  productionOwner,
  t,
  timed,
  type Db,
  useMemoryWaitHarness,
} from "./cursor-caller-wait.test-support.js";

useMemoryWaitHarness();

describe("join expression memory classification", () => {
  it("reports overCap: true for impossible join key and join predicate on an idle 64 MiB owner", async () => {
    Governor.stallAfterMs = null;
    const opened = await productionOwner(64 * MiB);
    try {
      // 53 MiB is below capBytes (64 MiB) so raw `new MemoryAdmissionError(..., capBytes)`
      // misclassifies it as overCap: false, yet it cannot fit on an idle 64 MiB owner.
      const n = String(53 * MiB);
      const joinKey = await timed(
        "idle join key 53 MiB",
        opened.db.query(
          `SELECT count(*) FROM generate_series(1, 1) AS a JOIN generate_series(1, 1) AS b ON length(repeat('x', a * ${n}) || 'y') = length(repeat('x', b * ${n}) || 'y')`,
        ),
      );
      expect(joinKey.error).toMatchObject(DETERMINISTIC);
      expect(classifyError(joinKey.error)).toMatchObject({ retryable: false });

      const joinPred = await timed(
        "idle join predicate 53 MiB",
        opened.db.query(
          `SELECT count(*) FROM generate_series(1, 1) AS a JOIN generate_series(1, 1) AS b ON a = b AND length(repeat('x', a * ${n}) || 'y') > 0`,
        ),
      );
      expect(joinPred.error).toMatchObject(DETERMINISTIC);
      expect(classifyError(joinPred.error)).toMatchObject({ retryable: false });
    } finally {
      await opened.close();
    }
  });

  it("reports overCap: false for join key and join predicate under cursor contention, then succeeds", async () => {
    Governor.stallAfterMs = null;
    const opened = await productionOwner(64 * MiB);
    try {
      await opened.db.migrate(schema([t]));
      // 16 x 1 MiB rows so parked cursors hold ~40 MiB, leaving ~20 MiB free.
      for (let id = 1; id <= 16; id++)
        await opened.db.insert("t", [{ id, n: 0, body: "a".repeat(1 * MiB) }]);
      const flushDeadline = performance.now() + 2_000;
      while (
        opened.governor.otherWorkHeldBytes({ grants: [] }) > 0 &&
        performance.now() < flushDeadline
      )
        await new Promise((resolve) => setTimeout(resolve, 25));

      const size = String(16 * MiB);
      const keySql = `SELECT count(*) FROM generate_series(1, 1) AS a JOIN generate_series(1, 1) AS b ON length(repeat('x', a * ${size}) || 'y') = length(repeat('x', b * ${size}) || 'y')`;
      const predSql = `SELECT count(*) FROM generate_series(1, 1) AS a JOIN generate_series(1, 1) AS b ON a = b AND length(repeat('x', a * ${size}) || 'y') > 0`;

      // Hold ~42 MiB via parked cursors so 24 MiB join expressions fail under contention
      // (usedBytes + shortfall > capBytes), yet succeed once cursors close.
      const cursors: Array<ReturnType<Db["cursor"]>> = [];
      for (let i = 0; i < 6; i++) {
        const client = (await opened.connect()).db;
        const cur = client.cursor("SELECT id, body FROM t", [], { frameRows: 2 });
        await cur[Symbol.asyncIterator]().next();
        cursors.push(cur);
      }
      await new Promise((resolve) => setTimeout(resolve, 200));
      let closed = false;
      try {
        const keyBeside = await timed("contended join key", opened.db.query(keySql));
        expect(keyBeside.error).toMatchObject(TRANSIENT);
        expect(classifyError(keyBeside.error)).toMatchObject({ retryable: true });

        const predBeside = await timed("contended join predicate", opened.db.query(predSql));
        expect(predBeside.error).toMatchObject(TRANSIENT);
        expect(classifyError(predBeside.error)).toMatchObject({ retryable: true });

        for (const cur of cursors) await cur.close();
        closed = true;

        expect((await timed("idle join key after", opened.db.query(keySql))).error).toBeNull();
        expect(
          (await timed("idle join predicate after", opened.db.query(predSql))).error,
        ).toBeNull();
      } finally {
        if (!closed) for (const cur of cursors) await cur.close();
      }
    } finally {
      await opened.close();
    }
  });

  it("reports overCap: false when a join key expression is refused only due to full-storage passing holds", async () => {
    Governor.stallAfterMs = null;
    const opened = await productionOwner(64 * MiB);
    try {
      const size = String(16 * MiB);
      const keySql = `SELECT count(*) FROM generate_series(1, 1) AS a JOIN generate_series(1, 1) AS b ON length(repeat('x', a * ${size}) || 'y') = length(repeat('x', b * ${size}) || 'y')`;
      // Register a 42 MiB passing hold (as a frozen write path does when browser storage is full).
      const passing = await opened.governor.admit({
        label: "full-storage-rows",
        minimumBytes: 42 * MiB,
        spillable: false,
      });
      const unregister = opened.governor.registerPermanent(
        () => passing.held,
        "full-storage-rows",
        undefined,
        {
          grants: [passing],
          bytes: () => passing.held,
          passing: () => passing.held,
        },
      );
      try {
        const underFull = await timed("full-storage join key", opened.db.query(keySql));
        expect(underFull.error).toMatchObject(TRANSIENT);
        expect(classifyError(underFull.error)).toMatchObject({ retryable: true });
      } finally {
        unregister();
        passing.close();
      }
      expect((await timed("after storage clears", opened.db.query(keySql))).error).toBeNull();
    } finally {
      await opened.close();
    }
  });
});
