/**
 * The owner's step-down (DECISIONS.md "Step-down"): before its worker is terminated, the owner
 * stops starting storage work, lets what is in flight finish, closes its session and awaits the
 * fence's release. WebKit leaves IndexedDB wedged for the rest of the browser session when a
 * worker dies with transactions in flight.
 */
import fc from "fast-check";
import { OWNER_RELEASE_STATES, createReach } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { describe, expect, it, vi } from "vitest";
import { deferred, sleep } from "../async.test-support.js";
import { SessionLostError } from "../errors.js";
import { ProtocolClient } from "../owner/client.js";
import { rootUnsettled } from "../storage-errors.js";
import { ReleaseUnsettledError, StoreQuotaError } from "../storage/contract.js";
import type { ChunkReads } from "../exec/scan.js";
import { createLowerer } from "../lower/create.js";
import { Governor } from "../memory/governor.js";
import { composeEngine } from "../owner/compose.js";
import { OwnerConnector, workerOwner } from "../owner/connector.js";
import { LEASE_RELEASE_FAILURE_CONTEXT } from "../owner/protocol.js";
import {
  STEP_DOWN_BOUND_MS,
  STEP_DOWN_CLOSE_MS,
  WORKER_STARTED,
  hostLockName,
  ownerAliveLockName,
  ownerLockName,
} from "../owner/election.js";
import { startOwnerHost, type OwnerHostStatus, type OwnerEngineFactory } from "../owner/host.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { flushUntil, harness, raw } from "./owner-harness.js";
import { FakeLockRegistry } from "./fake-locks.js";
import { StandinExecutor, StandinWritePath, withTestStatements } from "./owner-standins.js";

/** A fake Worker: records what the page posts and whether it was terminated. */
function fakeWorker(
  answer: "stops" | "silent",
  ready = true,
  durability: "strict" | "relaxed" = "strict",
) {
  const posted: Array<{ t: string }> = [];
  let terminated = 0;
  const worker = {
    onmessage: null as ((event: { data: unknown }) => void) | null,
    onerror: null as (() => void) | null,
    postMessage(message: { t: string }) {
      posted.push(message);
      if (message.t === "minnow:host" && ready)
        queueMicrotask(() =>
          worker.onmessage?.({ data: { t: "minnow:ready", ownerId: "o", durability } }),
        );
      if (message.t === "minnow:stepDown" && answer === "stops")
        setTimeout(() => {
          worker.onmessage?.({ data: { t: "minnow:stopped", reason: "pagehide", stepDownMs: 30 } });
        }, 30);
    },
    terminate() {
      terminated++;
    },
  };
  return {
    worker: worker as unknown as Worker,
    posted,
    terminated: () => terminated,
    status: (data: unknown) => worker.onmessage?.({ data }),
    crash: () => worker.onerror?.(),
  };
}

const init = () => {
  const { port2 } = new MessageChannel();
  return { database: "db", build: "", clientPort: port2, brokerPort: null, settings: {} };
};

describe("the page steps its owner worker down before terminating it", () => {
  it("asks the worker to step down and terminates it once it reports stopped", async () => {
    const fake = fakeWorker("stops");
    const handle = workerOwner(() => fake.worker, { mobile: false })(init());
    await handle.ready;
    const stepping = handle.stepDown?.("pagehide");
    // Not at once: the worker drains first.
    expect(fake.terminated()).toBe(0);
    expect(fake.posted.at(-1)).toMatchObject({ t: "minnow:stepDown", reason: "pagehide" });
    await stepping;
    expect(fake.terminated()).toBe(1);
  });

  it("close during startup still awaits the worker release acknowledgement", async () => {
    const fake = fakeWorker("silent", false);
    const spawned = deferred<undefined>();
    const registry = new FakeLockRegistry();
    const start = workerOwner(() => fake.worker, { mobile: false });
    const connector = new OwnerConnector({
      database: "startup-release",
      client: new ProtocolClient(),
      locks: registry.context(),
      openBroker: null,
      startOwner(init) {
        spawned.resolve(undefined);
        return start(init);
      },
      context: () => ({
        kind: "page",
        visible: true,
        superseded: false,
        platform: { mobile: false },
      }),
    });
    const starting = connector.start().catch((error: unknown) => (error as Error).name);
    await spawned.promise;
    connector.close();
    expect(fake.terminated()).toBe(0);
    expect(fake.posted.at(-1)).toMatchObject({ t: "minnow:stepDown", reason: "closing" });
    expect(await starting).toBe("ClientClosedError");
    fake.status({ t: "minnow:stopped", reason: "closing", stepDownMs: 1 });
    await vi.waitFor(() => expect(registry.held(hostLockName("startup-release"))).toBe(false));
    expect(fake.terminated()).toBe(1);
  });

  it.each(["strict", "relaxed"] as const)(
    "a worker that the browser ended keeps close() waiting for no longer than its last word may take (%s)",
    async (durability) => {
      const fake = fakeWorker("silent", true, durability);
      const registry = new FakeLockRegistry();
      const worker = registry.context();
      const start = workerOwner(() => fake.worker, { mobile: false });
      const { server } = harness();
      const held = () => new Promise<void>(() => undefined);
      worker.request(ownerAliveLockName("ended", "o"), {}, held).catch(() => undefined);
      const connector = new OwnerConnector({
        database: "ended",
        client: new ProtocolClient(),
        locks: registry.context(),
        openBroker: null,
        startOwner(init) {
          server.accept(init.clientPort);
          const { port2 } = new MessageChannel();
          return start({ ...init, clientPort: port2 });
        },
        context: () => ({
          kind: "page",
          visible: true,
          superseded: false,
          platform: { mobile: false },
        }),
      });
      await connector.start();
      worker.kill();
      const began = performance.now();
      connector.close();
      const lost = await connector.released;
      expect(performance.now() - began).toBeLessThan(1_000);
      // It cannot say any more whether it stored the last relaxed commits.
      expect(lost?.name).toBe(durability === "strict" ? undefined : "OutcomeUnknownError");
      expect(fake.terminated()).toBe(1);
    },
  );

  it.each(["pagehide", "freeze", "deadline"] as const)(
    "%s during startup requests release before terminating the worker",
    async (event) => {
      const fake = fakeWorker("silent", false);
      const spawned = deferred<undefined>();
      const registry = new FakeLockRegistry();
      const start = workerOwner(() => fake.worker, { mobile: false });
      const connector = new OwnerConnector({
        database: "starting-step-down",
        client: new ProtocolClient(),
        locks: registry.context(),
        openBroker: null,
        brokerBoundMs: 50,
        startOwner(init) {
          spawned.resolve(undefined);
          return start(init);
        },
        context: () => ({
          kind: "page",
          visible: true,
          superseded: false,
          platform: { mobile: false },
        }),
      });
      const starting = connector.start().catch((error: unknown) => (error as Error).name);
      try {
        await spawned.promise;
        // From its first word on it may hold the storage.
        fake.status({ t: "minnow:progress", phase: WORKER_STARTED });
        if (event !== "deadline") connector.lifecycle(event);
        expect(await starting).toBe("OwnerUnreachableError");
        expect(fake.terminated()).toBe(0);
        expect(fake.posted.at(-1)).toMatchObject({
          t: "minnow:stepDown",
          reason: event === "deadline" ? "closing" : event,
        });
        expect(registry.held(hostLockName("starting-step-down"))).toBe(true);
      } finally {
        fake.status({ t: "minnow:stopped", reason: "closing", stepDownMs: 1 });
        connector.close();
      }
      await vi.waitFor(() => expect(registry.held(hostLockName("starting-step-down"))).toBe(false));
      expect(fake.terminated()).toBe(1);
    },
  );

  it("keeps the worker alive through release's abort-settle window and steps down once", async () => {
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
    try {
      const fake = fakeWorker("silent");
      const handle = workerOwner(() => fake.worker, { mobile: false })(init());
      await handle.ready;
      const stopping = handle.stepDown?.("closing");
      expect(handle.stepDown?.("pagehide")).toBe(stopping);
      await vi.advanceTimersByTimeAsync(1_600);
      expect(fake.terminated()).toBe(0);
      fake.status({ t: "minnow:stopped", reason: "closing", stepDownMs: 1600 });
      await stopping;
      fake.status({ t: "minnow:stopped", reason: "closing", stepDownMs: 1600 });
      expect(fake.terminated()).toBe(1);
      expect(fake.posted.filter((message) => message.t === "minnow:stepDown")).toHaveLength(1);
    } finally {
      vi.useRealTimers();
    }
  });

  it("terminates a worker that does not answer, after the bound", async () => {
    const fake = fakeWorker("silent");
    const handle = workerOwner(() => fake.worker, { mobile: false })(init());
    await handle.ready;
    const started = performance.now();
    await handle.stepDown?.("pagehide");
    expect(performance.now() - started).toBeGreaterThanOrEqual(STEP_DOWN_BOUND_MS - 20);
    expect(fake.terminated()).toBe(1);
  });

  /**
   * Law (docs, engine/transactions, "Durability"): `close()` that succeeds lost no acknowledged
   * commit. It waits for a worker that owes some as long as the worker says that it goes on, and
   * ends about 30 s after its last sign of life.
   */
  const life = { t: "minnow:closing", owes: true };
  const paid = { t: "minnow:closing", owes: false };
  const stopped = { t: "minnow:stopped", reason: "closing", stepDownMs: 1 };
  const cases: ReadonlyArray<{
    readonly what: string;
    readonly durability?: "strict" | "relaxed";
    /** It is not `close()` that asks. */
    readonly short?: true;
    /** What the worker says, by ms after it was asked; "crash" ends it. */
    readonly says: ReadonlyArray<readonly [number, object | "crash"]>;
    readonly endsAt: readonly [number, number];
    readonly rejects?: true;
  }> = [
    {
      what: "goes on with a slow store until it has stopped",
      says: [
        ...Array.from({ length: 90 }, (_, k) => [k * 1_000, life] as const),
        [90_000, stopped],
      ],
      endsAt: [90_000, 90_000],
    },
    {
      what: "counts the bound from when nothing is owed any more",
      says: [...Array.from({ length: 10 }, (_, k) => [k * 1_000, life] as const), [10_000, paid]],
      endsAt: [20_000, 20_000],
    },
    { what: "gives a silent worker 30 s", says: [], endsAt: [30_000, 32_000], rejects: true },
    {
      what: "gives a worker that falls silent 30 s more",
      says: [
        [0, life],
        [20_000, life],
      ],
      endsAt: [50_000, 52_000],
      rejects: true,
    },
    {
      what: "ends with a worker that crashes",
      says: [
        [0, life],
        [5_000, "crash"],
      ],
      endsAt: [5_000, 5_000],
      rejects: true,
    },
    {
      what: "gives a worker that cannot speak 10 s with strict durability",
      durability: "strict",
      says: [],
      endsAt: [10_000, 10_000],
    },
    {
      what: "lets one finish that a flush blocked for 9 s",
      durability: "strict",
      says: [[9_000, stopped]],
      endsAt: [9_000, 9_000],
    },
    {
      what: "gives it 10 s as the page goes, or to replace the owner",
      short: true,
      says: [[0, life]],
      endsAt: [10_000, 10_000],
      rejects: true,
    },
  ];
  it.each(cases)("$what", async ({ durability = "relaxed", short, says, endsAt, rejects }) => {
    const log = vi.spyOn(console, "error").mockImplementation(() => undefined);
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "performance"] });
    try {
      const fake = fakeWorker("silent", true, durability);
      const handle = workerOwner(() => fake.worker, { mobile: false })(init());
      await handle.ready;
      const began = performance.now();
      let ended: { readonly at: number; readonly error: unknown } | null = null;
      const end = (error: unknown) => {
        ended = { at: performance.now() - began, error };
      };
      handle.stepDown?.("closing", short === undefined).then(() => end(null), end);
      for (const [at, message] of says)
        setTimeout(() => {
          if (message === "crash") fake.crash();
          else fake.status(message);
        }, at);
      await vi.advanceTimersByTimeAsync(120_000);
      expect(ended).toMatchObject({
        error: rejects === undefined ? null : { name: "OutcomeUnknownError" },
      });
      const { at } = ended as unknown as { at: number };
      expect(at).toBeGreaterThanOrEqual(endsAt[0]);
      expect(at).toBeLessThanOrEqual(endsAt[1]);
      expect(fake.terminated()).toBe(1);
    } finally {
      vi.useRealTimers();
      log.mockRestore();
    }
  });
});

/** An owner host over the stand-ins, its fence closing asynchronously in `closeMs`. */
async function host(closeMs: number) {
  const registry = new FakeLockRegistry();
  const locks = registry.context();
  const posted: OwnerHostStatus[] = [];
  const events: string[] = [];
  const channel = new MessageChannel();
  const started = await startOwnerHost(
    { t: "minnow:host", ...init(), database: "step", clientPort: channel.port2 },
    {
      openFence: () => ({ db: "step" }),
      closeFence: () =>
        new Promise<void>((resolve) => {
          events.push("close fence");
          setTimeout(() => {
            events.push("fence closed");
            resolve();
          }, closeMs);
        }),
      open: () =>
        composeEngine({
          planner: withTestStatements(createLowerer()),
          executor: new StandinExecutor(),
          writePath: new StandinWritePath(),
          governor: new Governor(64 * 1024 * 1024),
          spill: new MemorySpillService(),
          reads: {} as ChunkReads,
        }),
    },
    {
      locks,
      post: (status) => {
        posted.push(status);
        if (status.t === "minnow:stopped") events.push("stopped");
      },
    },
  );
  return { registry, posted, events, started, channel };
}

describe("the owner releases its fence before it reports stopped", () => {
  it("awaits release before reporting a startup failure that permits worker termination", async () => {
    const registry = new FakeLockRegistry();
    const release = deferred<undefined>();
    const entered = deferred<undefined>();
    const statuses: OwnerHostStatus[] = [];
    let ended = false;
    const opening = startOwnerHost(
      { t: "minnow:host", ...init(), database: "failed-startup-release" },
      {
        openFence: () => ({}),
        closeFence() {
          entered.resolve(undefined);
          return release.promise;
        },
        open() {
          throw new Error("startup failed");
        },
      },
      {
        locks: registry.context(),
        post: (status) => {
          statuses.push(status);
        },
      },
    )
      .catch((error: unknown) => error)
      .finally(() => {
        ended = true;
      });
    try {
      await entered.promise;
      await sleep(10);
      expect(ended).toBe(false);
      expect(statuses).toEqual([]);
      expect(registry.held(ownerLockName("failed-startup-release"))).toBe(true);
    } finally {
      release.resolve(undefined);
      await opening;
    }
    expect(await opening).toMatchObject({ message: "startup failed" });
    expect(registry.held(ownerLockName("failed-startup-release"))).toBe(false);
    expect(statuses.at(-1)).toMatchObject({ t: "minnow:failed" });
  });

  it("graceful: the fence's release is awaited before the locks go and before `stopped`", async () => {
    const { registry, posted, events, started, channel } = await host(80);
    const stopping = started.stop("pagehide", true);
    await sleep(40);
    // Mid-release: both locks still held, nothing reported.
    expect(registry.held(ownerLockName("step"))).toBe(true);
    expect(registry.held(hostLockName("step"))).toBe(true);
    expect(posted.some((status) => status.t === "minnow:stopped")).toBe(false);
    await stopping;
    await sleep(1);
    expect(events).toEqual(["close fence", "fence closed", "stopped"]);
    expect(registry.held(ownerLockName("step"))).toBe(false);
    const stopped = posted.find((status) => status.t === "minnow:stopped");
    expect(stopped).toMatchObject({ reason: "pagehide" });
    expect((stopped as { stepDownMs: number }).stepDownMs).toBeGreaterThanOrEqual(70);
    channel.port1.close();
  });

  it("forced (a stolen fence): nothing waits", async () => {
    const { registry, posted, started, channel } = await host(80);
    void started.stop("lockLost", false);
    await sleep(1);
    expect(registry.held(ownerLockName("step"))).toBe(false);
    expect(posted.some((status) => status.t === "minnow:stopped")).toBe(true);
    channel.port1.close();
  });
});

// The public lease release contract is the dependency; no IndexedDB internals are used here.

async function controlledHost(
  release: () => ReturnType<OwnerEngineFactory<unknown>["closeFence"]>,
  path = new StandinWritePath(),
  closeSession?: () => Promise<void>,
  health: { failure: Error | null; serveForMs?: number | undefined } = { failure: null },
) {
  const registry = new FakeLockRegistry();
  const channel = new MessageChannel();
  const events: string[] = [];
  const statuses: OwnerHostStatus[] = [];
  const engine = composeEngine({
    planner: withTestStatements(createLowerer()),
    executor: new StandinExecutor(),
    writePath: path,
    governor: new Governor(64 * 1024 * 1024),
    spill: new MemorySpillService(),
    reads: {} as ChunkReads,
  });
  const close = engine.close.bind(engine);
  vi.spyOn(engine, "close").mockImplementation(() => {
    events.push("engine close");
    return close();
  });
  const started = await startOwnerHost(
    {
      t: "minnow:host",
      database: "controlled",
      build: "test",
      clientPort: channel.port2,
      brokerPort: null,
      settings: { serveForMs: health.serveForMs },
    },
    {
      openFence: () => ({}),
      closeFence: () => {
        events.push("release");
        return release();
      },
      ...(closeSession === undefined ? {} : { closeSession }),
      open: () => engine,
      healthError: () => health.failure,
    },
    {
      locks: registry.context(),
      post: (status) => {
        statuses.push(status);
      },
    },
  );
  const client = new ProtocolClient();
  await client.connect(channel.port1);
  return { client, engine, started, events, statuses, registry, path };
}

describe("the complete step-down contract", () => {
  /**
   * Law: docs/storage "When storage is full" (the owner steps down cleanly and never wedges) and
   * errors.ts (a refusal for space is typed). On a full origin every successor failed at its first
   * background flush: owners replaced each other about once a second (62 in 60 s in Chromium), and
   * a read and a write waited through all of them without an answer. So the first is replaced at
   * once, and each one after it serves longer (full-storage-timing.ts `RestartPace`).
   */
  it.each([
    ["the refusal itself", () => new StoreQuotaError()],
    ["a failure it caused", () => new Error("flush failed", { cause: new StoreQuotaError() })],
    ["a root it left unsettled", () => rootUnsettled(new StoreQuotaError())],
  ])(
    "an owner that a full origin fails after others answers requests before it steps down (%s)",
    async (_, failure) => {
      const log = vi.spyOn(console, "error").mockImplementation(() => undefined);
      const health = { failure: null as Error | null, serveForMs: 1_000 };
      const readyAt = performance.now();
      const h = await controlledHost(() => undefined, new StandinWritePath(), undefined, health);
      const stopped = () => h.statuses.some((status) => status.t === "minnow:stopped");
      try {
        health.failure = failure();
        // The health check of each request finds the failure; the owner still answers it.
        for (let k = 0; k < 3; k++) {
          const settled = h.client.query("SELECT 1").then(
            () => "answered",
            () => "answered",
          );
          expect(await Promise.race([settled, sleep(200).then(() => "no answer")])).toBe(
            "answered",
          );
          expect(stopped(), "the owner still serves").toBe(false);
        }
        await vi.waitFor(() => {
          expect(stopped()).toBe(true);
        }, 5_000);
        expect(performance.now() - readyAt).toBeGreaterThanOrEqual(990);
        expect(h.events).toEqual(["engine close", "release"]);
      } finally {
        h.client.close();
        log.mockRestore();
      }
    },
  );

  it("steps down at once for the first full origin, and once it served long enough, and for any other failure", async () => {
    const log = vi.spyOn(console, "error").mockImplementation(() => undefined);
    try {
      for (const [failure, serveForMs] of [
        [new StoreQuotaError(), undefined],
        [new StoreQuotaError(), 0],
        [new Error("disk failed"), 60_000],
      ] as const) {
        const health = { failure: null as Error | null, serveForMs };
        const h = await controlledHost(() => undefined, new StandinWritePath(), undefined, health);
        health.failure = failure;
        // Nothing reconnects this client, so its request settles only when it closes.
        const request = h.client.query("SELECT 1").catch(() => undefined);
        await vi.waitFor(() => {
          expect(h.statuses.some((status) => status.t === "minnow:stopped")).toBe(true);
        }, 2_000);
        h.client.close();
        await request;
      }
    } finally {
      log.mockRestore();
    }
  });

  it("awaits the factory's storage session close before releasing the lease", async () => {
    const sessionClose = deferred<undefined>();
    const release = deferred<undefined>();
    const h = await controlledHost(
      () => release.promise,
      new StandinWritePath(),
      () => {
        h.events.push("store session close");
        return sessionClose.promise;
      },
    );
    const stopping = h.started.stop("closing", true);
    try {
      await sleep(10);
      expect([...h.events]).toEqual(["engine close", "store session close"]);
      sessionClose.resolve(undefined);
      await sleep(10);
      expect([...h.events]).toEqual(["engine close", "store session close", "release"]);
      expect(h.statuses.some((status) => status.t === "minnow:stopped")).toBe(false);
    } finally {
      sessionClose.resolve(undefined);
      release.resolve(undefined);
      await stopping;
      h.client.close();
    }
  });

  it("starts no late storage-session close after an engine-close timeout released the lease", async () => {
    const log = vi.spyOn(console, "error").mockImplementation(() => undefined);
    const engineClose = deferred<undefined>();
    const sessionClose = vi.fn(() => Promise.resolve());
    const h = await controlledHost(() => undefined, new StandinWritePath(), sessionClose);
    const close = vi.spyOn(h.engine, "close").mockImplementation(() => engineClose.promise);
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
    try {
      const stopping = h.started.stop("closing", true);
      await vi.advanceTimersByTimeAsync(STEP_DOWN_CLOSE_MS);
      expect([...h.events]).toEqual(["release"]);
      expect(h.statuses.at(-1)).toMatchObject({ unsettled: true });
      await stopping;
      engineClose.resolve(undefined);
      vi.useRealTimers();
      await sleep(10);
      expect(sessionClose).not.toHaveBeenCalled();
    } finally {
      vi.useRealTimers();
      engineClose.resolve(undefined);
      h.client.close();
      close.mockRestore();
      await h.engine.close();
      log.mockRestore();
    }
  });

  it("drains work from a client that disconnected before shutdown", async () => {
    const h = await controlledHost(() => undefined);
    const entered = deferred<undefined>();
    const work = deferred<unknown>();
    vi.spyOn(h.engine, "admin").mockImplementation(() => {
      entered.resolve(undefined);
      return work.promise;
    });
    h.client.send({ t: "admin", op: "storageStats", args: [] }).promise.catch(() => undefined);
    try {
      await entered.promise;
      h.client.close();
      await vi.waitFor(() => expect(h.started.server.stats.connections).toBe(0));
      const stopping = h.started.stop("closing", true);
      await sleep(10);
      expect([...h.events]).toEqual([]);
      work.resolve(null);
      await stopping;
      expect([...h.events]).toEqual(["engine close", "release"]);
    } finally {
      work.resolve(null);
      h.client.close();
      await h.started.stop("closing", true);
    }
  });

  it("bounds the owner drain at 500 ms and starts no late close after releasing the lease", async () => {
    const log = vi.spyOn(console, "error").mockImplementation(() => undefined);
    const h = await controlledHost(() => undefined);
    const entered = deferred<undefined>();
    const work = deferred<unknown>();
    vi.spyOn(h.engine, "admin").mockImplementation(() => {
      entered.resolve(undefined);
      return work.promise;
    });
    const pending = h.client
      .send({ t: "admin", op: "storageStats", args: [] })
      .promise.catch((error: unknown) => error);
    await entered.promise;
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
    try {
      const stopping = h.started.stop("closing", true);
      await vi.advanceTimersByTimeAsync(499);
      expect([...h.events]).toEqual([]);
      await vi.advanceTimersByTimeAsync(1);
      expect([...h.events]).toEqual(["release"]);
      expect(h.statuses.at(-1)).toMatchObject({ unsettled: true });
      await stopping;
      work.resolve(null);
      vi.useRealTimers();
      await sleep(10);
      expect([...h.events]).toEqual(["release"]);
      expect(await pending).toMatchObject({ name: "SessionLostError", effect: "unknown" });
      expect(log).toHaveBeenCalled();
    } finally {
      vi.useRealTimers();
      work.resolve(null);
      h.client.close();
      await h.engine.close();
      log.mockRestore();
    }
  });

  it("refuses lifecycle flushes while release is pending and after it finishes", async () => {
    const release = deferred<undefined>();
    const entered = deferred<undefined>();
    const h = await controlledHost(() => {
      entered.resolve(undefined);
      return release.promise;
    });
    const flush = vi.spyOn(h.engine, "flushPending");
    const stopping = h.started.stop("closing", true);
    try {
      await entered.promise;
      h.started.lifecycle("hidden", { mobile: false });
      expect(flush).not.toHaveBeenCalled();
      release.resolve(undefined);
      await stopping;
      h.started.lifecycle("hidden", { mobile: false });
      expect(flush).not.toHaveBeenCalled();
    } finally {
      release.resolve(undefined);
      await stopping;
      h.client.close();
    }
  });

  it("drains work before closing the engine, and admits no later storage work", async () => {
    const release = deferred<undefined>();
    const h = await controlledHost(() => release.promise);
    const work = deferred<unknown>();
    const entered = deferred<undefined>();
    const admin = vi.spyOn(h.engine, "admin").mockImplementation(() => {
      h.events.push("work");
      entered.resolve(undefined);
      return work.promise;
    });
    const waiting = h.client
      .send({ t: "admin", op: "storageStats", args: [] })
      .promise.catch(() => undefined);
    await entered.promise;
    const stopping = h.started.stop("closing", true);
    h.client.send({ t: "admin", op: "storageStats", args: [] }).promise.catch(() => undefined);
    const newcomer = raw(h.started.server);
    expect(newcomer.replies.at(-1)).toMatchObject({ t: "refused", reason: "steppingDown" });
    await sleep(10);
    expect(h.events).toEqual(["work"]);
    work.resolve(null);
    await sleep(10);
    expect(h.events).toEqual(["work", "engine close", "release"]);
    expect(admin).toHaveBeenCalledTimes(1);
    expect(h.statuses.some((s) => s.t === "minnow:stopped")).toBe(false);
    release.resolve(undefined);
    await stopping;
    h.client.close();
    await waiting;
  });

  it("closes a busy session before it closes the engine", async () => {
    const h = await controlledHost(() => undefined);
    const entered = deferred<undefined>();
    const work = deferred<undefined>();
    const open = h.engine.openSession.bind(h.engine);
    vi.spyOn(h.engine, "openSession").mockImplementation((...args) => {
      const session = open(...args);
      vi.spyOn(session, "begin").mockImplementation(() => {
        entered.resolve(undefined);
        return work.promise;
      });
      const close = session.close.bind(session);
      vi.spyOn(session, "close").mockImplementation(() => {
        h.events.push("session close");
        close();
      });
      return session;
    });
    const active = h.client.begin(7, true).catch(() => undefined);
    await entered.promise;
    const stopping = h.started.stop("closing", true);
    work.resolve(undefined);
    await stopping;
    expect(h.events).toEqual(["session close", "engine close", "release"]);
    h.client.close();
    await active;
  });

  it("reports an unsettled release to pending strict commits as unknown", async () => {
    const failure = new ReleaseUnsettledError({
      drained: 0,
      aborted: 1,
      unsettled: 1,
      transactions: [],
      waitedMs: 1500,
    });
    const log = vi.spyOn(console, "error").mockImplementation(() => undefined);
    const path = new StandinWritePath({ autoFlush: false });
    const h = await controlledHost(() => {
      throw failure;
    }, path);
    await flushUntil(path, h.client.query("CREATE TABLE pending (id INT PRIMARY KEY)"));
    await h.client.begin(1);
    await h.client.query("INSERT INTO pending VALUES (1)", [], { session: 1 });
    const diagnostic = deferred<undefined>();
    h.client.onOwnerError = () => diagnostic.resolve(undefined);
    const pending = h.client.commit(1).catch((error: unknown) => error);
    await vi.waitFor(() => expect(path.appliedLsn).toBeGreaterThan(path.durableLsn));
    await h.started.stop("closing", true);
    expect(h.statuses.at(-1)).toMatchObject({ t: "minnow:stopped", unsettled: true });
    await diagnostic.promise;
    expect(h.client.pendingCount).toBe(0);
    expect(h.client.lostSessions.has(1)).toBe(true);
    const error = await pending;
    expect(error).toBeInstanceOf(SessionLostError);
    expect(error).toMatchObject({ effect: "unknown" });
    expect(log.mock.calls.flat().map(String).join(" ")).toContain("Owner release failed");
    await vi.waitFor(() => expect(h.registry.held(ownerLockName("controlled"))).toBe(false));
    await path.flush();
    await h.engine.close();
    h.client.close();
    log.mockRestore();
  });

  it("leaves the default session usable when an autocommit write was pending at an unsettled release", async () => {
    // Law: errors.ts, "send ROLLBACK to use the session again" is for a lost transaction, and an
    // autocommit statement has none. Browser evidence: an IndexedDB UnknownError burst left a
    // page that never opened a transaction refused for good.
    const log = vi.spyOn(console, "error").mockImplementation(() => undefined);
    const path = new StandinWritePath({ autoFlush: false });
    const h = await controlledHost(() => {
      throw new ReleaseUnsettledError({
        drained: 0,
        aborted: 1,
        unsettled: 1,
        transactions: [],
        waitedMs: 1500,
      });
    }, path);
    await flushUntil(path, h.client.query("CREATE TABLE pending (id INT PRIMARY KEY)"));
    const diagnostic = deferred<undefined>();
    h.client.onOwnerError = () => diagnostic.resolve(undefined);
    const write = h.client
      .query("INSERT INTO pending VALUES (1)", [], { mutation: true })
      .catch((error: unknown) => error);
    await vi.waitFor(() => expect(path.appliedLsn).toBeGreaterThan(path.durableLsn));
    await h.started.stop("closing", true);
    await diagnostic.promise;
    // The write may have become durable: its own outcome stays unknown.
    expect(await write).toMatchObject({ name: "SessionLostError", effect: "unknown" });
    expect(h.client.lostSessions.size).toBe(0);
    await path.flush();
    await h.engine.close();
    h.client.close();
    log.mockRestore();
  });

  it("keeps client ports open until the release outcome can be reported", async () => {
    const entered = deferred<undefined>();
    const release = deferred<undefined>();
    const h = await controlledHost(() => {
      entered.resolve(undefined);
      return release.promise;
    });
    const peer = raw(h.started.server);
    const close = vi.fn();
    Object.assign(peer.port, { close });
    const stopping = h.started.stop("closing", true);
    await entered.promise;
    expect(close).not.toHaveBeenCalled();
    release.resolve(undefined);
    await stopping;
    expect(close).toHaveBeenCalledTimes(1);
    expect(peer.replies.at(-1)).toMatchObject({ t: "stepDown", reason: "closing" });
    h.client.close();
  });

  it("pagehide uses the same awaited release as an explicit close", async () => {
    const release = deferred<undefined>();
    const h = await controlledHost(() => release.promise);
    h.started.lifecycle("pagehide", { mobile: false });
    await sleep(10);
    expect(h.statuses.some((s) => s.t === "minnow:stopped")).toBe(false);
    expect(h.registry.held(ownerLockName("controlled"))).toBe(true);
    release.resolve(undefined);
    await h.started.stop("pagehide", true);
    expect(h.statuses.at(-1)).toMatchObject({ t: "minnow:stopped" });
    h.client.close();
  });
});

const RELEASE_SEEDS = seedsFor("next-owner-release", [0x57e9]);
it.each(RELEASE_SEEDS)(
  "generated release outcomes and shutdown reasons (seed %i)",
  async (seed) => {
    const reach = createReach("next-owner-release", OWNER_RELEASE_STATES, { minimum: 1 });
    const log = vi.spyOn(console, "error").mockImplementation(() => undefined);
    try {
      await fc.assert(
        fc.asyncProperty(
          fc.record({
            reason: fc.constantFrom(
              "freeze",
              "pagehide",
              "hidden",
              "superseded",
              "closing",
              "lockLost",
            ),
            outcome: fc.constantFrom("void", "report", "throw", "unsettled report"),
            asynchronous: fc.boolean(),
            storageSession: fc.boolean(),
            workState: fc.constantFrom("idle", "active", "disconnected"),
            drained: fc.integer({ min: 0, max: 9 }),
            aborted: fc.integer({ min: 0, max: 9 }),
          }),
          async ({
            reason,
            outcome,
            asynchronous,
            storageSession,
            workState,
            drained,
            aborted,
          }) => {
            const entered = new Set<string>();
            const releaseEntered = deferred<undefined>();
            const release = deferred<undefined>();
            const storageClose = deferred<undefined>();
            let storageClosing = false;
            let releasing = false;
            const failure = new ReleaseUnsettledError({
              drained,
              aborted,
              unsettled: 1,
              transactions: [],
              waitedMs: 1500,
            });
            const complete = () => {
              if (outcome === "throw") throw failure;
              if (outcome === "unsettled report") return { drained, aborted, unsettled: 1 };
              return outcome === "report" ? { drained, aborted } : undefined;
            };
            const h = await controlledHost(
              () => {
                releasing = true;
                releaseEntered.resolve(undefined);
                return asynchronous ? release.promise.then(complete) : complete();
              },
              new StandinWritePath(),
              storageSession
                ? () => {
                    storageClosing = true;
                    return storageClose.promise;
                  }
                : undefined,
            );
            const diagnostic = deferred<{ error: Error; context: string }>();
            h.client.onOwnerError = (event) => diagnostic.resolve(event);
            const work = deferred<unknown>();
            try {
              if (workState !== "idle") {
                const began = deferred<undefined>();
                vi.spyOn(h.engine, "admin").mockImplementation(() => {
                  began.resolve(undefined);
                  return work.promise;
                });
                h.client
                  .send({ t: "admin", op: "storageStats", args: [] })
                  .promise.catch(() => undefined);
                await began.promise;
                if (workState === "disconnected") {
                  h.client.close();
                  await vi.waitFor(() => expect(h.started.server.stats.connections).toBe(0));
                }
              }
              const logCount = log.mock.calls.length;
              const stopping = h.started.stop(reason, true);
              if (workState !== "idle") {
                await sleep(5);
                expect([...h.events]).toEqual([]);
                work.resolve(null);
                entered.add(
                  workState === "active" ? "active work drains" : "disconnected work drains",
                );
              }
              if (storageSession) {
                await sleep(5);
                expect(storageClosing).toBe(true);
                expect(releasing).toBe(false);
                storageClose.resolve(undefined);
                entered.add("storage session close awaited");
              }
              await releaseEntered.promise;
              if (asynchronous) {
                expect(h.statuses.some((s) => s.t === "minnow:stopped")).toBe(false);
                expect(h.registry.held(ownerLockName("controlled"))).toBe(true);
                entered.add("release pending");
              }
              release.resolve(undefined);
              await stopping;
              const status = h.statuses.at(-1);
              expect(status).toMatchObject({ t: "minnow:stopped", reason });
              await vi.waitFor(() =>
                expect(h.registry.held(ownerLockName("controlled"))).toBe(false),
              );
              if (outcome === "throw" || outcome === "unsettled report") {
                expect(status).toMatchObject({ unsettled: true });
                expect(log.mock.calls.length).toBeGreaterThan(logCount);
                if (workState !== "disconnected") {
                  const report = await diagnostic.promise;
                  expect(report.error).toBeInstanceOf(SessionLostError);
                  expect(report.error).toMatchObject({ effect: "unknown" });
                  expect(report.context).toBe(LEASE_RELEASE_FAILURE_CONTEXT);
                }
                entered.add(
                  outcome === "unsettled report"
                    ? "unsettled report"
                    : asynchronous
                      ? "async unsettled"
                      : "sync unsettled",
                );
              } else {
                expect(status).not.toHaveProperty("unsettled");
                entered.add(outcome === "report" ? "clean report" : "clean void");
              }
              entered.add(reason);
              reach.recordHistory(entered);
            } finally {
              work.resolve(null);
              storageClose.resolve(undefined);
              release.resolve(undefined);
              h.client.close();
            }
          },
        ),
        { seed, numRuns: 100 },
      );
      reach.assertReached();
    } finally {
      log.mockRestore();
    }
  },
  60_000,
);
