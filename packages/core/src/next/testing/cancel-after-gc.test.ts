/**
 * A cancellation issued after a garbage collection still reaches the work (#84 round 9 review,
 * P3). A follower aborts only while its controller lives (signals.ts `controllers`): the
 * composite's listener reaches it through a `WeakRef`. Each case starts work under a caller's
 * signal the caller keeps, forces collections, then aborts. Without `controllers` an unsent
 * request stayed pending, and a running join was still running 20 s after its transaction's
 * signal aborted.
 */
// eslint-disable-next-line no-restricted-imports -- Test-only GC access.
import { setFlagsFromString } from "node:v8";
// eslint-disable-next-line no-restricted-imports -- Test-only GC access.
import { runInNewContext } from "node:vm";
import { expect, it } from "vitest";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

setFlagsFromString("--expose-gc");
const gc = runInNewContext("gc") as () => void;
async function collect(): Promise<void> {
  for (let i = 0; i < 6; i++) {
    await new Promise<void>((resolve) => setImmediate(resolve));
    gc();
  }
}
const within = <T>(promise: Promise<T>, ms: number): Promise<T | "not settled"> => {
  let timer: ReturnType<typeof setTimeout> | undefined;
  return Promise.race([
    promise,
    new Promise<"not settled">((resolve) => (timer = setTimeout(() => resolve("not settled"), ms))),
  ]).finally(() => clearTimeout(timer));
};

it("an unsent request cancelled after a collection settles with the caller's reason", async () => {
  const client = new ProtocolClient(); // Never connected: the request waits in the client.
  const stop = new AbortController();
  const outcome = client.query("SELECT 1", [], { signal: stop.signal }).then(
    () => "resolved",
    (error: unknown) => (error === "stop" ? "the caller's reason" : (error as Error).name),
  );
  await collect();
  stop.abort("stop");
  expect(await within(outcome, 500)).toBe("the caller's reason");
  expect(client.pendingCount).toBe(0);
  client.close();
});

it("a running query whose transaction is cancelled after a collection ends", async () => {
  const owner = await publicOwner();
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    await db.execute("CREATE TABLE t(id int PRIMARY KEY, v int)");
    await db.execute("INSERT INTO t SELECT i, i % 3 FROM generate_series(1, 60000) AS i");
    const scope = new AbortController(),
      call = new AbortController();
    let started!: () => void;
    const begun = new Promise<void>((resolve) => (started = resolve));
    const outcome = db
      .transaction(
        async (tx) => {
          started();
          // A long join, under the pair of the transaction's signal and the call's.
          await tx.query("SELECT count(*) FROM t a JOIN t b ON a.v = b.v", [], {
            signal: call.signal,
          });
          return "finished";
        },
        { signal: scope.signal, readOnly: true },
      )
      .catch((error: unknown) => (error === "stop" ? "the caller's reason" : String(error)));
    await begun;
    await collect();
    scope.abort("stop");
    expect(await within(outcome, 20_000)).toBe("the caller's reason");
  } finally {
    await owner.close();
  }
}, 120_000);
