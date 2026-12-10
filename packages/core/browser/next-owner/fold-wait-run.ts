/**
 * Page side of the gated fold-wait measurement (browser-tests/next-owner-fold-wait.spec.ts): how
 * long foreground reads and writes wait when they arrive while the idle fold (F8) runs.
 *
 * One round loads `tables` tables of `rows` rows through the shipped native owner, which folds
 * each one into stored groups once the writes go idle. Meanwhile three open-loop streams run:
 * point reads on a small table and a GROUP BY over a folding table, open loop, and a closed-loop
 * single-row writer (one write at a time) for as long as a fold window is open, publication
 * included. `settled` runs the same streams once the folds have finished, its writer for 300 ms
 * of every second: the no-fold control. Each stream has its own session, as another tab would:
 * point reads on the default one, each GROUP BY in a read-only transaction and each write in a
 * write transaction (a session runs its requests in order, so one shared session would make
 * every point read wait behind the GROUP BY ahead of it).
 */
import { connectNativeWorkerClient } from "../../src/next/owner/entries/client.js";
import type { FoldEvent } from "./fold-wait-worker.js";

export type FoldWaitStore = "opfs" | "indexeddb";
export type FoldWaitArm = "fold" | "settled";

export interface FoldWaitSample {
  readonly kind: "point" | "group" | "write";
  readonly start: number;
  readonly ms: number;
}

export interface FoldWaitRound {
  readonly store: FoldWaitStore;
  readonly arm: FoldWaitArm;
  readonly samples: readonly FoldWaitSample[];
  /** Each fold flush, freeze to durable root switch (absolute ms). */
  readonly folds: ReadonlyArray<readonly [number, number]>;
  readonly folded: number;
}

const now = () => performance.timeOrigin + performance.now();
const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

export async function runFoldWait(
  store: FoldWaitStore,
  arm: FoldWaitArm,
  tables = 6,
  rows = 16_000,
  windowMs = 4_000,
): Promise<FoldWaitRound> {
  const database = `${store}-fold-wait-${crypto.randomUUID()}`;
  const events: FoldEvent[] = [];
  const channel = new BroadcastChannel(`fold-wait:${database}`);
  // Open fold windows, as the analysis below pairs them: a closed-loop writer runs while one is.
  let frozen = 0;
  channel.onmessage = (message: MessageEvent<FoldEvent>) => {
    events.push(message.data);
    if (message.data.key === "idleFolds") {
      if (frozen++ === 0 && probing) void writeWhile(() => frozen > 0);
    } else if (frozen > 0) frozen--;
  };
  const db = connectNativeWorkerClient({
    database,
    locks: navigator.locks,
    openBroker: null,
    context: () => ({
      kind: "page",
      visible: true,
      platform: { mobile: false },
      superseded: false,
    }),
    platform: { mobile: false },
    createOwnerWorker: () =>
      new Worker(new URL("./fold-wait-worker.ts", import.meta.url), { type: "module" }),
    settings: { memoryLimitBytes: 256 << 20, durability: "strict" },
  });
  const samples: FoldWaitSample[] = [];
  const pending: Array<Promise<unknown>> = [];
  let probing = false,
    nextId = 1_000_000;
  const timed = (kind: FoldWaitSample["kind"], run: () => Promise<unknown>) => {
    const start = now();
    pending.push(
      run().then(() => {
        samples.push({ kind, start, ms: now() - start });
      }),
    );
  };
  // One write at a time, so a write's latency is its own wait and never its predecessor's.
  const writeWhile = async (active: () => boolean) => {
    while (active()) {
      const id = nextId++;
      const start = now();
      await db.transaction((tx) =>
        tx.execute("INSERT INTO probe (id, v) VALUES ($1, $2)", [id, id]),
      );
      samples.push({ kind: "write", start, ms: now() - start });
      await sleep(5);
    }
  };
  try {
    await db.ready();
    await db.execute("CREATE TABLE probe (id INTEGER PRIMARY KEY, v INTEGER)");
    await db.execute(
      `INSERT INTO probe (id, v) VALUES ${Array.from({ length: 500 }, (_, i) => `(${String(i)}, ${String(i)})`).join(", ")}`,
    );
    for (let t = 0; t < tables; t++) {
      await db.execute(
        `CREATE TABLE big_${String(t)} (id INTEGER PRIMARY KEY, a INTEGER, b DOUBLE PRECISION, c TEXT)`,
      );
      for (let start = 0; start < rows; start += 1_000) {
        const params: unknown[] = [];
        const tuples: string[] = [];
        for (let r = 0; r < 1_000; r++) {
          const id = start + r;
          tuples.push(
            `($${String(4 * r + 1)}, $${String(4 * r + 2)}, $${String(4 * r + 3)}, $${String(4 * r + 4)})`,
          );
          params.push(id, id % 97, id / 8, `k${String(id % 50)}`);
        }
        await db.execute(
          `INSERT INTO big_${String(t)} (id, a, b, c) VALUES ${tuples.join(", ")}`,
          params as never,
        );
      }
    }
    if (arm === "settled") {
      // Every table folded and nothing new for a second: the streams then meet no fold.
      const deadline = now() + 60_000;
      let seen = -1;
      for (;;) {
        const folds = events.filter((event) => event.key === "idleFolds").length;
        if (folds >= tables && folds === seen) break;
        if (now() > deadline) throw new Error(`Only ${String(folds)} of ${String(tables)} folded`);
        seen = folds;
        await sleep(1_000);
      }
    }
    probing = arm === "fold";
    const until = now() + windowMs;
    let point = 0;
    const streams = [
      (async () => {
        while (now() < until) {
          const id = point++ % 500;
          timed("point", () => db.query("SELECT v FROM probe WHERE id = $1", [id]));
          await sleep(5);
        }
      })(),
      (async () => {
        let t = 0;
        while (now() < until) {
          const table = `big_${String(t++ % tables)}`;
          timed("group", () =>
            db.transaction(
              (tx) => tx.query(`SELECT c, COUNT(*) AS n, SUM(a) AS s FROM ${table} GROUP BY c`),
              { readOnly: true },
            ),
          );
          await sleep(100);
        }
      })(),
    ];
    // The settled arm runs the same closed-loop writer for 300 ms of every second, from a timer.
    if (arm === "settled")
      streams.push(
        (async () => {
          while (now() < until) {
            const stop = now() + 300;
            await writeWhile(() => now() < stop);
            await sleep(700);
          }
        })(),
      );
    await Promise.all(streams);
    probing = false;
    await sleep(200);
    await Promise.all(pending);
    // One run may freeze several tables before their flushes: a window stays open from its first
    // freeze until every frozen table's flush has switched its root.
    const folds: Array<[number, number]> = [];
    let open = 0,
      unflushed = 0;
    for (const event of [...events].sort((a, b) => a.t - b.t)) {
      if (event.key === "idleFolds") {
        if (unflushed++ === 0) open = event.t;
      } else if (unflushed > 0 && --unflushed === 0) folds.push([open, event.t]);
    }
    return {
      store,
      arm,
      samples,
      folds,
      folded: events.filter((event) => event.key === "idleFolds").length,
    };
  } finally {
    channel.close();
    await db.close().catch(() => undefined);
  }
}
