/**
 * A page's own owner startup is bounded by its progress, not its total time (connector.ts
 * `ConnectorStatus`; OPFS_OWNER_OPEN_UNREACHABLE). Recovery of a large database reports progress
 * as it goes, so a slow recovery opens instead of being torn down as a startup that stopped.
 *
 * The store: 240 committed single-row transactions left in the log by a power loss, recovered
 * through the shipped worker path (`workerOwner` over `installOwnerWorker`, its throttled
 * `minnow:progress` posts included) over a session whose log reads each take
 * 4 ms. Recovery then runs past ten times the connector's 150 ms no-progress bound while each
 * frame takes a few milliseconds; the open must connect and see every row.
 */
import { expect, it } from "vitest";
import { onProgress, yieldTask } from "../task.js";
import { ProtocolClient } from "../owner/client.js";
import { OwnerConnector, workerOwner } from "../owner/connector.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import type { OwnerHostCommand, OwnerHostStatus } from "../owner/host.js";
import { installOwnerWorker, type OwnerWorkerScope } from "../owner/native-worker.js";
import type { StoreSession } from "../storage/contract.js";
import type { SimDisk } from "../storage/sim-disk.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  powerLossImage,
  tableInput,
  TEXT,
  texts,
} from "../write/test-support.js";
import { FakeLockRegistry } from "./fake-locks.js";

const COMMITS = 40;
const PAYLOAD_BYTES = 400_000;
const BOUND_MS = 150;
const READ_DELAY_MS = 100;

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

async function until(condition: () => boolean, ms: number): Promise<void> {
  const end = Date.now() + ms;
  while (!condition()) {
    if (Date.now() > end) throw new Error("condition not reached");
    await sleep(5);
  }
}

/** A crashed store whose log spans ~16 MiB across COMMITS committed transactions (multiple 1 MiB recovery windows). */
async function crashedStore() {
  const writer = new Harness("strict", "sim", undefined, undefined, { logRecycleBytes: 1 << 30 });
  const path = await writer.open();
  let table = -1;
  await autocommit(path, async (s) => {
    const created = await s.changeCatalog({
      kind: "createTable",
      table: tableInput("t", [column("id", INT), column("pad", TEXT)], { primaryKey: null }),
    });
    table = created.id ?? -1;
  });
  const pad = "p".repeat(PAYLOAD_BYTES);
  for (let id = 0; id < COMMITS; id++)
    await autocommit(path, (s) => s.table(table).insert(batch(ints([id]), texts([pad])), null));
  const image = powerLossImage(writer.disk);
  await writer.close();
  return image;
}

/**
 * Opens `image` through a connector and the real native boot. Every log read waits
 * READ_DELAY_MS; from read `hangAt` on, log reads never answer.
 */
async function openSlowly(image: SimDisk, hangAt = Infinity) {
  const reader = new Harness("strict", "sim", undefined, image);
  const backend = reader.backend;
  const open = backend.open.bind(backend);
  const counts = { logReads: 0, stepDowns: 0, terminated: 0 };
  backend.open = async (lease) => {
    const session: StoreSession = await open(lease);
    const readLog = session.readLog.bind(session);
    session.readLog = async (offset, length) => {
      if (++counts.logReads >= hangAt) await new Promise<never>(() => undefined);
      await sleep(READ_DELAY_MS);
      return readLog(offset, length);
    };
    return session;
  };

  const registry = new FakeLockRegistry();
  const phases: Array<{ at: number; phase: string }> = [];
  const services: Array<ReturnType<typeof installOwnerWorker>> = [];
  // The shipped path: `workerOwner` over a worker running `installOwnerWorker`, with
  // structured-clone delivery in later microtasks, as worker-bundles.test.ts does.
  const startOwner = workerOwner(
    () => {
      let listener: ((event: { data: OwnerHostStatus }) => void) | null = null;
      const scope: OwnerWorkerScope = {
        onmessage: null,
        postMessage: (data) => {
          if (data.t === "minnow:progress") phases.push({ at: Date.now(), phase: data.phase });
          queueMicrotask(() => listener?.({ data }));
        },
      };
      services.push(
        installOwnerWorker(
          scope,
          () => backend,
          { memoryLimitBytes: 64 << 20 },
          { locks: registry.context() },
        ),
      );
      return {
        get onmessage() {
          return listener;
        },
        set onmessage(value: typeof listener) {
          listener = value;
        },
        onerror: null,
        postMessage(data: OwnerHostCommand, transfer: Transferable[] = []) {
          if (data.t === "minnow:stepDown") counts.stepDowns++;
          const copy = structuredClone(data, { transfer });
          queueMicrotask(() => scope.onmessage?.({ data: copy }));
        },
        terminate() {
          counts.terminated++;
        },
      } as unknown as Worker;
    },
    { mobile: false },
  );

  const client = new ProtocolClient();
  const connector = new OwnerConnector({
    database: "slow-recovery",
    client,
    locks: registry.context(),
    openBroker: null,
    startOwner,
    announcements: false,
    brokerBoundMs: BOUND_MS,
    context: () => ({
      kind: "page",
      visible: true,
      platform: { mobile: false },
      superseded: false,
    }),
  });
  const began = Date.now();
  // Bounded here so an open that never ends fails by assertion, not by the test's timeout.
  const outcome = await Promise.race([
    connector.start().then(
      () => null,
      (error: unknown) => error as Error,
    ),
    sleep(30_000).then(() => new Error("still starting after 30 s")),
  ]);
  const close = async () => {
    connector.close();
    // A startup stuck on a read that never answers never settles (its worker would be
    // terminated): stop the owners that started, without waiting on a stuck one.
    await Promise.race([Promise.all(services.map((service) => service.close())), sleep(1_000)]);
  };
  return {
    outcome,
    elapsed: Date.now() - began,
    connector,
    client,
    phases,
    counts,
    registry,
    close,
  };
}

it("a recovery that runs far past the no-progress bound opens with every row", async () => {
  const { outcome, elapsed, connector, client, phases, counts, close } = await openSlowly(
    await crashedStore(),
  );
  try {
    expect(outcome).toBeNull();
    expect(connector.status).toBe("connected");
    expect(elapsed, "recovery ran far past the no-progress bound").toBeGreaterThan(10 * BOUND_MS);
    expect(counts.logReads, "recovery read the log in multiple windows").toBeGreaterThanOrEqual(12);
    const db = new MinnowDatabaseClient(client, { ready: Promise.resolve() });
    expect(
      (await db.query("SELECT count(*), sum(id) FROM t")).tuples().map((row) => row.map(Number)),
    ).toEqual([[COMMITS, (COMMITS * (COMMITS - 1)) / 2]]);
    // Progress came throughout the open, never a bound's silence.
    const gaps = phases.slice(1).map((entry, k) => entry.at - (phases[k]?.at ?? entry.at));
    expect(Math.max(...gaps), "the longest silence while starting").toBeLessThan(BOUND_MS);
  } finally {
    await close();
  }
}, 120_000);

it("a recovery that stops part way is still torn down after one silent bound", async () => {
  const hangAt = 8; // about half way through the 1 MiB recovery windows
  const { outcome, connector, phases, counts, close } = await openSlowly(
    await crashedStore(),
    hangAt,
  );
  try {
    expect(counts.logReads, "recovery reached the hanging read").toBe(hangAt);
    expect(outcome?.name).toBe("OwnerUnreachableError");
    expect(outcome?.message).toMatch(
      /this page's database owner made no startup progress within 150 ms \(last: opening the database\)/,
    );
    expect(connector.status).toBe("unreachable");
    // It ran past the bound while it progressed, and ended one bound after the last report.
    const last = phases.at(-1)?.at ?? 0;
    expect(last - (phases[0]?.at ?? 0)).toBeGreaterThan(BOUND_MS);
    // The stuck owner was told to step down; `workerOwner` terminates a worker that does not
    // settle within STEP_DOWN_BOUND_MS, which frees its locks.
    expect(counts.stepDowns).toBe(1);
    await until(() => counts.terminated === 1, 5_000);
  } finally {
    await close();
  }
}, 120_000);

it("progress is reported when long work resumes after a yield, never while work only waits", async () => {
  let reports = 0;
  const stop = onProgress(() => {
    reports++;
  });
  try {
    await new Promise<void>((resolve) => setTimeout(resolve, 20));
    expect(reports, "waiting reports nothing").toBe(0);
    await yieldTask();
    await yieldTask();
    expect(reports, "each resumed yield reports").toBe(2);
  } finally {
    stop();
  }
  await yieldTask();
  expect(reports, "nothing after the listener stops").toBe(2);
});
