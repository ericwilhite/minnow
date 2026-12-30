/**
 * A row trigger's step that waits for memory beside a query that waits too.
 *
 * Law: memory/README.md, "Bounded fairness" (no request waits for good while others are served), and
 * memory/governor.ts, `NativeGrantGroupOptions.returns` (growth names what its work keeps while it
 * waits). A statement that goes row by row keeps its root's memory while a step waits. When the step
 * cannot be served beside a query that waits behind it, that query is refused (53200, worth a
 * retry), at once: a client that asks over and over cannot be refused in its place for ever.
 *
 * Limits: the queries are requests made here, at one step of one statement. The random histories of
 * the wait suites cover real ones.
 */
import { afterEach, expect, it, vi } from "vitest";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
import { type Grant, type NativeGrantGroupOptions } from "../memory/governor.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { rowHooksTuning } from "../owner/row-trigger-hooks.js";
import { triggerBatchTuning } from "../owner/trigger-batches.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: heavyTestTimeout(30_000) });

const MIB = 1024 * 1024;
const STEP = 64 * 1024;
const ROWS = 200;

afterEach(() => {
  vi.restoreAllMocks();
  triggerBatchTuning.enabled = true;
  rowHooksTuning.enabled = true;
});

const held = (grants: readonly Grant[]) => grants.reduce((sum, grant) => sum + grant.held, 0);

it("refuses the query that keeps what a trigger's step waits for, beside a client that asks again", async () => {
  triggerBatchTuning.enabled = false;
  rowHooksTuning.enabled = false;
  const owner = await publicOwner({ capBytes: 24 * MIB });
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  const { governor } = owner.core.harness;
  try {
    await db.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT)");
    await db.execute("CREATE TABLE l (id INT)");
    await db.execute(
      "CREATE TRIGGER tr AFTER UPDATE ON t FOR EACH ROW BEGIN INSERT INTO l VALUES (NEW.id); END",
    );
    await db.execute(`INSERT INTO t SELECT i, 0 FROM generate_series(1, ${String(ROWS)}) s(i)`);
    const admit = governor.admitGroup.bind(governor);
    const stop = new AbortController();
    let root: readonly Grant[] = [],
      kept: Grant | null = null,
      refused = 0;
    const waits: {
      opened: Promise<void> | null;
      query: Promise<unknown> | null;
      asking: Promise<void> | null;
    } = { opened: null, query: null, asking: null };

    /** A query's first request: it does not fit beside what the writer keeps idle, and takes it. */
    const openQuery = async () => {
      const free = governor.capBytes - governor.usedBytes;
      const [grant] = await admit({
        label: "a query's minimum",
        includesProgress: true,
        holdings: () => ({ grants: [] }),
        grants: [{ label: "a query's minimum", minimumBytes: free + 2 * MIB, spillable: false }],
      });
      kept = grant ?? null;
    };
    /** Its next step, asked for while it keeps `keeping`. Its error, or null when it was served. */
    const queryStep = async (keeping: Grant) => {
      try {
        const grants = await admit({
          label: "a query's step",
          includesProgress: true,
          holdings: () => ({ grants: [keeping] }),
          signal: stop.signal,
          grants: [{ label: "a query's step", minimumBytes: STEP, spillable: false }],
        });
        for (const grant of grants) grant.close();
        return null;
      } catch (error) {
        return error;
      } finally {
        keeping.close();
      }
    };
    /** Asks again after every refusal, and keeps nothing. */
    const askAgain = async () => {
      while (!stop.signal.aborted)
        try {
          const grants = await admit({
            label: "a second client's query",
            includesProgress: true,
            holdings: () => ({ grants: [] }),
            signal: stop.signal,
            grants: [{ label: "a second client's query", minimumBytes: STEP, spillable: false }],
          });
          for (const grant of grants) grant.close();
          return;
        } catch {
          if (++refused === 5) stop.abort();
        }
    };

    /** The step of the UPDATE that waits, with both queries behind it. */
    const waitingStep = (request: NativeGrantGroupOptions) => {
      if (kept === null) throw new Error("The test's query was not admitted");
      // It would fit if the root's memory came back, and does not fit beside it.
      const ask = request.grants.reduce((sum, part) => sum + part.minimumBytes, 0);
      const more = governor.capBytes - governor.usedBytes - ask + Math.ceil(held(root) / 2);
      expect(more, "the query has more than it needs").toBeLessThan(0);
      kept.release(-more);
      const step = admit(request);
      waits.query = queryStep(kept);
      waits.asking = askAgain();
      return step;
    };
    vi.spyOn(governor, "admitGroup").mockImplementation((request: NativeGrantGroupOptions) => {
      if (request.label === "native root open")
        return admit(request).then((grants) => (root = grants));
      if (held(root) > 0) waits.opened ??= openQuery();
      if (waits.opened === null || waits.query !== null || request.statementWaits !== true)
        return admit(request);
      return waits.opened.then(() => waitingStep(request));
    });
    await db.execute("UPDATE t SET v = v + 1");
    await waits.opened;
    expect(waits.query, "no step waited").not.toBeNull();
    expect(await waits.query).toMatchObject({ sqlState: "53200", overCap: false });
    await waits.asking;
    expect(refused).toBe(0);
    expect(
      (await db.query("SELECT sum(v)::int, (SELECT count(*)::int FROM l) FROM t")).tuples(),
    ).toEqual([[ROWS, ROWS]]);
  } finally {
    await db.close();
    await owner.close();
  }
  expect(governor.usedBytes).toBe(0);
});
