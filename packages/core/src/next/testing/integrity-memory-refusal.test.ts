/**
 * `checkIntegrity()` that is refused memory.
 *
 * Law: docs, Storage, "Checking integrity": "If it cannot get the memory, it fails with `53200` ...
 * That error does not mean the data is damaged"; docs, Errors: a refusal of memory is a
 * `MemoryAdmissionError`. So a check that may take no more memory from any point on ends in one of
 * two ways: with the report a check without limits gives, or with that error, the same class for a
 * client across the worker boundary. It never names damage that is not there, holds nothing
 * afterwards, and leaves the database working.
 *
 * Generated: tables of every column type, with values stored out of line, indexes, deletes, rows
 * still in memory and rows stored. One check is run to count its requests for memory; then checks
 * are refused one request, some in a row, or all from it on, at requests from the first to the last.
 *
 * Limits: an in-memory store and one client. A refusal is the governor's answer "no", at once; the
 * waits that a real one takes first are shortened (write/index-check.test.ts has them).
 */
import { afterAll, afterEach, expect, it, vi } from "vitest";
import { heavyTestTimeout } from "../../engine/storage-test-helpers.js";
import { createReach, INTEGRITY_REFUSAL_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MemoryAdmissionError, type Governor } from "../memory/governor.js";
import { classifyError } from "../owner/classify-error.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: heavyTestTimeout(120_000) });
const reach = createReach("next-integrity-refusal", INTEGRITY_REFUSAL_REACH);
afterEach(() => {
  vi.restoreAllMocks();
});

/** What asks the governor for more memory: a grant that grows, makes room, or is admitted. */
const REQUESTS = ["grow", "makeRoom", "reclaimRoom"] as const;

/** Refuses the requests that `refused` picks, by their number from 1. Returns how many came. */
async function refusing<T>(
  governor: Governor,
  refused: (request: number) => boolean,
  work: () => Promise<T>,
): Promise<{ readonly result: T; readonly requests: number; readonly refusals: number }> {
  let requests = 0,
    refusals = 0;
  const target = governor as unknown as Record<string, (...args: never[]) => unknown>;
  const spies = REQUESTS.map((name) => {
    const real = target[name]?.bind(governor);
    if (real === undefined) throw new Error(`The governor has no ${name}`);
    return vi.spyOn(target, name).mockImplementation((...args) => {
      if (!refused(++requests)) return real(...args);
      refusals++;
      return name === "grow" ? false : Promise.resolve(false);
    });
  });
  try {
    return { result: await work(), requests, refusals };
  } finally {
    for (const spy of spies) spy.mockRestore();
  }
}

for (const seed of seedsFor("next-integrity-refusal", [1, 2, 3, 4]))
  it(`seed ${String(seed)}`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed),
      int = (n: number) => Math.floor(random() * n);
    const owner = await publicOwner({ capBytes: 64 << 20 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const { governor, path } = owner.core.harness;
    await db.execute(
      "CREATE TABLE a(id INTEGER PRIMARY KEY, s TEXT, n NUMERIC(20, 4), d DOUBLE PRECISION, at TIMESTAMP, j JSONB, l INTEGER[])",
    );
    await db.execute("CREATE INDEX a_s ON a(s)");
    await db.execute("CREATE INDEX a_n ON a(n, id)");
    await db.execute("CREATE TABLE b(k TEXT PRIMARY KEY, big TEXT)");
    const rows = 500 + int(4_000);
    const wide = 1 + int(3);
    const fill = async (from: number, to: number) => {
      await db.execute(
        `INSERT INTO a SELECT x, md5(x::text), x::numeric / 7, x / 3.0, TIMESTAMP '2020-01-01' + x * INTERVAL '1 hour', ('{"x":' || x || '}')::jsonb, ARRAY[x, NULL] FROM generate_series(${String(from)}, ${String(to)}) g(x)`,
      );
    };
    await fill(1, rows);
    await db.execute(
      `INSERT INTO b SELECT 'k' || x, repeat(md5(x::text), 4000) FROM generate_series(1, ${String(wide)}) g(x)`,
    );
    await path.quiesce();
    if (random() < 0.7) {
      await db.execute("DELETE FROM a WHERE id % 5 = 0");
      if (random() < 0.5) await path.quiesce();
      reach.reach("deleted rows");
    }
    if (random() < 0.7) {
      await fill(rows + 1, rows + 200);
      reach.reach("rows still in memory");
    }
    const { setTimeout: later } = globalThis;
    const clean = await db.checkIntegrity();
    expect(clean).toMatchObject({ ok: true, issues: [] });
    const { requests } = await refusing(
      governor,
      () => false,
      () => db.checkIntegrity(),
    );
    expect(requests).toBeGreaterThan(20);
    const quiet = governor.usedBytes;
    // A check waits a while before it takes a refusal as final.
    vi.spyOn(globalThis, "setTimeout").mockImplementation(((work: () => void, ms?: number) =>
      later(work, Math.min(ms ?? 0, 1))) as typeof setTimeout);
    /** Every request at the start, and some of the others. */
    const at = new Set(Array.from({ length: 24 }, (_, k) => k + 1));
    while (at.size < Math.min(requests, 64)) at.add(1 + int(requests));
    at.add(requests);
    for (const from of at)
      for (const count of [1, 2 + int(150), Infinity]) {
        const label = `${String(count)} from request ${String(from)} of ${String(requests)}`;
        const { result, refusals } = await refusing(
          governor,
          (request) => request >= from && request < from + count,
          () =>
            db.checkIntegrity().then(
              (report) => ({ report }),
              (error: unknown) => ({ error }),
            ),
        );
        if ("report" in result) {
          expect(result.report, label).toEqual(clean);
          if (refusals > 0) reach.reach("went on without the memory");
        } else {
          expect(result.error, label).toBeInstanceOf(MemoryAdmissionError);
          expect(result.error, label).toMatchObject({ sqlState: "53200", overCap: false });
          expect(classifyError(result.error), label).toMatchObject({
            kind: "transient",
            retryable: true,
            mayHavePublished: false,
          });
          expect(refusals, label).toBeGreaterThan(0);
          reach.reach(count === Infinity ? "refused from a request on" : "refused some in a row");
        }
        // It holds nothing: the next one would be refused what it kept.
        expect(governor.usedBytes, label).toBeLessThanOrEqual(quiet);
      }
    vi.restoreAllMocks();
    await fill(rows + 1_000, rows + 1_100);
    expect(await db.checkIntegrity()).toEqual(clean);
    await db.close();
    await owner.close();
    expect(governor.usedBytes).toBe(0);
  });

afterAll(() => {
  reach.assertReached();
});
