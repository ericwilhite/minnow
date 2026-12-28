/**
 * Multi-tab failover, hung-owner recovery, exactly-once DML retention, liveness ordering,
 * and reconnection-storm wakeup tests.
 */
import { afterEach, describe, expect, it, vi } from "vitest";
import { sleep } from "../async.test-support.js";
import { Broker } from "./broker.js";
import { ProtocolClient } from "./client.js";
import { callResult } from "./client-call.js";
import { OwnerConnector, type OwnerHandle } from "./connector.js";
import { MinnowDatabaseClient } from "./database-client.js";
import {
  BROKER_PROTOCOL,
  HANDSHAKE_TIMEOUT_MS,
  clientLockName,
  hostLockName,
  ownerAliveLockName,
  skewChannelName,
  type BrokerMessage,
  type HostContext,
} from "./election.js";
import { OutcomeUnknownError, OwnerUnreachableError } from "./errors.js";
import {
  DEFAULT_RESULT_WINDOW_BYTES,
  DEFAULT_UNRESPONSIVE_AFTER_MS,
  PROTOCOL_VERSION,
  type ClientMessage,
  type OwnerMessage,
  type StepDown,
} from "./protocol.js";
import { watchLock } from "./web-locks.js";
import type { WebLockManager } from "../web-locks.js";

const cleanups: Array<() => void> = [];
afterEach(() => {
  for (const cleanup of cleanups.splice(0).reverse()) cleanup();
});

const pageContext = (): HostContext => ({
  kind: "page",
  visible: true,
  platform: { mobile: false },
  superseded: false,
});

/** Minimal in-memory Web Locks manager (exclusive FIFO, steal, abort, query, optional delay). */
class TestLockRegistry {
  readonly #held = new Map<
    string,
    { readonly context: TestLockContext; readonly release: () => void; readonly steal: () => void }
  >();
  readonly #queues = new Map<
    string,
    Array<{
      readonly context: TestLockContext;
      readonly grant: () => void;
      readonly reject: (error: Error) => void;
    }>
  >();
  #nextId = 0;

  context(options: { readonly delayMs?: number } = {}): TestLockContext {
    return new TestLockContext(this, `ctx-${String(++this.#nextId)}`, options.delayMs ?? 0);
  }

  held(name: string): boolean {
    return this.#held.has(name);
  }

  query(): {
    held: Array<{ name: string; clientId: string }>;
    pending: Array<{ name: string }>;
  } {
    return {
      held: [...this.#held].map(([name, h]) => ({ name, clientId: h.context.id })),
      pending: [...this.#queues].flatMap(([name, q]) => q.map(() => ({ name }))),
    };
  }

  request(
    context: TestLockContext,
    name: string,
    options: {
      readonly steal?: boolean;
      readonly signal?: AbortSignal;
      readonly ifAvailable?: boolean;
    },
    callback: (lock: unknown) => Promise<void> | void,
    delayMs: number,
  ): Promise<unknown> {
    const abortError = (msg: string) => Object.assign(new Error(msg), { name: "AbortError" });
    if (context.dead) return Promise.reject(abortError("context dead"));
    if (options.signal?.aborted) return Promise.reject(abortError("aborted"));
    return new Promise((resolve, reject) => {
      const run = () => {
        let released = false;
        let onSteal: ((error: Error) => void) | null = null;
        const release = () => {
          if (released) return;
          released = true;
          if (this.#held.get(name)?.context === context) this.#held.delete(name);
          const next = this.#queues.get(name)?.shift();
          if (this.#queues.get(name)?.length === 0) this.#queues.delete(name);
          next?.grant();
        };
        const begin = () => {
          if (context.dead || options.signal?.aborted) {
            release();
            reject(abortError("aborted"));
            return;
          }
          this.#held.set(name, {
            context,
            release,
            steal: () => {
              released = true;
              onSteal?.(abortError("stolen"));
            },
          });
          onSteal = reject;
          Promise.resolve()
            .then(() => callback({ name }))
            .then(
              (value) => {
                if (!released) {
                  release();
                  resolve(value);
                }
              },
              (error: unknown) => {
                if (!released) {
                  release();
                  reject(error instanceof Error ? error : new Error(String(error)));
                }
              },
            );
        };
        if (delayMs > 0) setTimeout(begin, delayMs);
        else begin();
      };
      const existing = this.#held.get(name);
      if (existing === undefined) {
        run();
        return;
      }
      if (options.steal) {
        this.#held.delete(name);
        existing.steal();
        run();
        return;
      }
      if (options.ifAvailable) {
        void Promise.resolve(callback(null)).then(resolve, reject);
        return;
      }
      const q = this.#queues.get(name) ?? [];
      const entry = { context, grant: run, reject };
      q.push(entry);
      this.#queues.set(name, q);
      options.signal?.addEventListener(
        "abort",
        () => {
          const i = q.indexOf(entry);
          if (i >= 0) {
            q.splice(i, 1);
            reject(abortError("aborted"));
          }
        },
        { once: true },
      );
    });
  }

  kill(context: TestLockContext): void {
    for (const h of [...this.#held.values()]) if (h.context === context) h.release();
    for (const [name, q] of this.#queues) {
      const kept = q.filter((entry) => entry.context !== context);
      for (const entry of q) if (entry.context === context) entry.reject(new Error("killed"));
      if (kept.length === 0) this.#queues.delete(name);
      else this.#queues.set(name, kept);
    }
  }
}

class TestLockContext implements WebLockManager {
  dead = false;
  constructor(
    readonly registry: TestLockRegistry,
    readonly id: string,
    readonly delayMs: number,
  ) {}
  request(
    name: string,
    optionsOrCallback:
      | { readonly steal?: boolean; readonly signal?: AbortSignal; readonly ifAvailable?: boolean }
      | ((lock: unknown) => Promise<void> | void),
    callback?: (lock: unknown) => Promise<void> | void,
  ): Promise<unknown> {
    const opts = typeof optionsOrCallback === "function" ? {} : optionsOrCallback;
    const cb =
      typeof optionsOrCallback === "function" ? optionsOrCallback : (callback ?? (() => undefined));
    return this.registry.request(this, name, opts, cb, this.delayMs);
  }
  query() {
    return Promise.resolve(this.registry.query());
  }
  kill(): void {
    this.dead = true;
    this.registry.kill(this);
  }
}

/** Synchronous microtask MessageChannel so fake timers never stall on Node's port I/O loop. */
function syncChannel(): { port1: MessagePort; port2: MessagePort } {
  const endpoint = () => ({
    onmessage: null as ((event: MessageEvent) => void) | null,
    closed: false,
    close() {
      this.closed = true;
    },
    postMessage(message: unknown) {
      void message;
    },
  });
  const a = endpoint();
  const b = endpoint();
  const wire = (from: typeof a, to: typeof a) => {
    from.postMessage = (message: unknown) => {
      if (from.closed || to.closed) return;
      queueMicrotask(() => {
        if (!to.closed) to.onmessage?.({ data: message } as MessageEvent);
      });
    };
  };
  wire(a, b);
  wire(b, a);
  return { port1: a as unknown as MessagePort, port2: b as unknown as MessagePort };
}

const TEST_LIMITS = {
  maxOutstanding: 256,
  retryWindowMs: 300_000,
  frameBytes: 1 << 20,
  aliveIntervalMs: 1_000,
} as const;

const welcome = (
  databaseId: bigint,
  ownerId: string,
  epoch: number,
  lockHolder: string | null,
): OwnerMessage => ({
  t: "welcome",
  databaseId,
  ownerId,
  epoch,
  lockHolder,
  protocol: PROTOCOL_VERSION,
  build: "test",
  durability: "strict",
  limits: TEST_LIMITS,
});

/** Tiny mock owner worker that registers with the broker, answers hello/SELECT/ping, and can hang. */
function makeMockOwner(
  registry: TestLockRegistry,
  options: {
    readonly id: string;
    readonly epoch: number;
    readonly hung?: { value: boolean };
    readonly onRequest?: (msg: ClientMessage) => void;
    readonly onTerminate?: () => void;
    /** How long after `terminate()` the browser frees the worker's locks and ports. */
    readonly releaseDelayMs?: number;
  },
) {
  return (init: {
    database: string;
    clientPort: MessagePort;
    brokerPort: MessagePort | null;
    settings: Record<string, unknown>;
  }): OwnerHandle => {
    const workerLocks = registry.context();
    const ports: MessagePort[] = [];
    let releaseHost: () => void = () => undefined;
    let resolveStopped: (reason: StepDown["reason"]) => void = () => undefined;
    const stopped = new Promise<StepDown["reason"]>((resolve) => {
      resolveStopped = resolve;
    });
    let dead = false;

    const servePort = (port: MessagePort) => {
      ports.push(port);
      port.onmessage = (event: MessageEvent) => {
        if (dead || options.hung?.value) return;
        const msg = event.data as ClientMessage;
        options.onRequest?.(msg);
        if (msg.t === "hello") {
          port.postMessage(welcome(42n, options.id, options.epoch, workerLocks.id));
          return;
        }
        if (msg.t === "ping") {
          port.postMessage({ t: "alive" } satisfies OwnerMessage);
          return;
        }
        if (
          msg.t === "statement" ||
          msg.t === "begin" ||
          msg.t === "commit" ||
          msg.t === "rollback"
        ) {
          const tx =
            msg.t === "begin"
              ? "open"
              : msg.t === "commit" || msg.t === "rollback"
                ? "idle"
                : "idle";
          port.postMessage({
            t: "done",
            seq: msg.seq,
            columns: [],
            frames: [],
            summary: {
              command: msg.t === "statement" ? "SELECT" : msg.t.toUpperCase(),
              rowCount: 0,
              counts: null,
              lsn: null,
              replayed: false,
              closedEarly: false,
              transaction: tx,
              catalogVersion: 1,
            },
          } satisfies OwnerMessage);
        }
      };
    };

    const ready = new Promise<string>((resolve) => {
      // As a real owner: its own lock first, by which the page knows who takes the host lock.
      void workerLocks.request(
        ownerAliveLockName(init.database, init.settings.ownerId as string),
        () => new Promise<void>(() => undefined),
      );
      void workerLocks.request(hostLockName(init.database), { steal: true }, () => {
        servePort(init.clientPort);
        if (init.brokerPort !== null) {
          init.brokerPort.onmessage = (event: MessageEvent) => {
            const msg = event.data as BrokerMessage;
            if (msg.t === "instance") {
              init.brokerPort?.postMessage({
                t: "register",
                v: BROKER_PROTOCOL,
                instance: msg.instance,
                db: init.database,
                ownerId: options.id,
                protocol: PROTOCOL_VERSION,
                build: "test",
                lockHolder: workerLocks.id,
              } satisfies BrokerMessage);
            } else if (msg.t === "client") {
              servePort(msg.port);
            }
          };
        }
        resolve(options.id);
        return new Promise<void>((r) => {
          releaseHost = r;
        });
      });
    });

    const terminate = () => {
      if (dead) return;
      dead = true;
      options.onTerminate?.();
      const free = () => {
        for (const port of ports) port.close();
        init.brokerPort?.close();
        releaseHost();
        workerLocks.kill();
        resolveStopped("pagehide");
      };
      if (options.releaseDelayMs === undefined) free();
      else setTimeout(free, options.releaseDelayMs);
    };

    cleanups.push(terminate);
    return {
      ready,
      stopped,
      lifecycle: () => undefined,
      terminate,
      stepDown: async () => {
        // A hung worker never answers stepDown until STEP_DOWN_BOUND_MS.
        if (options.hung?.value) await new Promise(() => undefined);
        terminate();
      },
    };
  };
}

describe("self-hosted hung owner worker is terminated and replaced", () => {
  it("terminates its own hung hosted worker on SILENT_PROBES_LIMIT, frees hostLock, and recovers both tabs", async () => {
    const registry = new TestLockRegistry();
    const broker = new Broker(registry.context());
    const openBroker = () => {
      const ch = new MessageChannel();
      broker.accept(ch.port1);
      cleanups.push(() => {
        ch.port1.close();
        ch.port2.close();
      });
      return ch.port2;
    };

    const hung1 = { value: false };
    let terminated1 = 0;
    let spawned = 0;
    const startOwner = (init: {
      database: string;
      clientPort: MessagePort;
      brokerPort: MessagePort | null;
      settings: Record<string, unknown>;
    }) => {
      spawned++;
      const id = `owner-${String(spawned)}`;
      const isFirst = spawned === 1;
      return makeMockOwner(registry, {
        id,
        epoch: spawned,
        ...(isFirst
          ? {
              hung: hung1,
              onTerminate: () => {
                terminated1++;
              },
            }
          : {}),
      })(init);
    };

    const clientA = new ProtocolClient();
    const connA = new OwnerConnector({
      database: "self-hung",
      client: clientA,
      locks: registry.context(),
      openBroker,
      startOwner,
      context: pageContext,
      silenceDeadlineMs: 40,
      handshakeTimeoutMs: 200,
      announcements: false,
    });
    const clientB = new ProtocolClient();
    const connB = new OwnerConnector({
      database: "self-hung",
      client: clientB,
      locks: registry.context(),
      openBroker,
      startOwner: null,
      context: pageContext,
      silenceDeadlineMs: 40,
      handshakeTimeoutMs: 200,
      announcements: false,
    });
    cleanups.push(() => {
      connA.close();
      connB.close();
    });

    await connA.start();
    await connB.start();
    expect(connA.hosting).toBe(true);
    expect(clientA.ownerId).toBe("owner-1");
    expect(clientB.ownerId).toBe("owner-1");

    // Hang Tab A's own hosted worker while keeping hostLock held.
    hung1.value = true;

    const reqA = clientA.query("SELECT 1");
    const reqB = clientB.query("SELECT 2");

    // Both tabs must recover promptly via Tab A terminating owner-1 and spawning owner-2.
    const outcome = await Promise.race([
      Promise.all([reqA, reqB]).then(() => "recovered"),
      sleep(2_500).then(() => "wedged"),
    ]);
    expect(outcome).toBe("recovered");
    expect(terminated1).toBe(1);
    expect(spawned).toBe(2);
    expect(clientA.ownerId).toBe("owner-2");
    expect(clientB.ownerId).toBe("owner-2");
    expect(connA.hosting).toBe(true);
  });
});

describe("a terminated hung worker that the browser frees late", () => {
  // Silence is proven after about 1.5 s (pings of 150 ms, backing off), past the 1 s give-up.
  const timings = { silenceDeadlineMs: 150, handshakeTimeoutMs: 100, unresponsiveAfterMs: 1_000 };

  const twoTabs = async (database: string, releaseDelayMs: number) => {
    const registry = new TestLockRegistry();
    const broker = new Broker(registry.context());
    const openBroker = () => {
      const ch = new MessageChannel();
      broker.accept(ch.port1);
      cleanups.push(() => {
        ch.port1.close();
        ch.port2.close();
      });
      return ch.port2;
    };
    const hung = { value: false };
    const terminatedAt: number[] = [];
    let spawned = 0;
    const startOwner = (init: Parameters<ReturnType<typeof makeMockOwner>>[0]) => {
      spawned++;
      return makeMockOwner(registry, {
        id: `owner-${String(spawned)}`,
        epoch: spawned,
        ...(spawned === 1
          ? { hung, releaseDelayMs, onTerminate: () => terminatedAt.push(Date.now()) }
          : {}),
      })(init);
    };
    const tab = async (hosts: boolean) => {
      const client = new ProtocolClient();
      const connector = new OwnerConnector({
        database,
        client,
        locks: registry.context(),
        openBroker,
        startOwner: hosts ? startOwner : null,
        context: pageContext,
        ...timings,
      });
      cleanups.push(() => connector.close());
      await connector.start();
      return client;
    };
    const a = await tab(true);
    const b = await tab(false);
    expect([a.ownerId, b.ownerId]).toEqual(["owner-1", "owner-1"]);
    hung.value = true;
    const outcomes = Promise.all(
      [a, b].map((client) =>
        client.query("SELECT 1").then(
          () => client.ownerId,
          (error: unknown) => error,
        ),
      ),
    );
    return { outcomes, terminatedAt, spawned: () => spawned };
  };

  it("keeps every tab's requests waiting for the successor instead of failing them", async () => {
    // Freed after more than one whole give-up: WebKit took more than 10 s in some runs.
    const { outcomes, terminatedAt, spawned } = await twoTabs("freed-late", 1_400);
    const heard: unknown[] = [];
    const channel = new BroadcastChannel(skewChannelName("freed-late"));
    cleanups.push(() => {
      channel.close();
    });
    channel.onmessage = ({ data }: MessageEvent<unknown>) => heard.push(data);
    expect(await outcomes).toEqual(["owner-2", "owner-2"]);
    // The words of 1.0.0, which every later build still says.
    expect(heard).toContainEqual({ t: "terminated", ownerId: "owner-1" });
    expect(terminatedAt).toHaveLength(1);
    expect(spawned()).toBe(2);
  });

  it("still fails every tab's requests two give-ups after the termination when it is never freed", async () => {
    const { outcomes, terminatedAt } = await twoTabs("never-freed", 30_000);
    const errors = await outcomes;
    const waited = Date.now() - (terminatedAt[0] ?? 0);
    for (const error of errors) expect(error).toBeInstanceOf(OwnerUnreachableError);
    expect(waited).toBeGreaterThanOrEqual(2 * timings.unresponsiveAfterMs - 50);
    expect(waited).toBeLessThan(5_000);
  });
});

describe("hung remote owner is bounded to 10-15 s instead of ~45.5 s", () => {
  it.each([
    ["the wall clock runs on", 0],
    ["the wall clock is set back an hour", -3_600_000],
    ["the wall clock is set forward an hour", 3_600_000],
  ])("fails around 13.5 s after 1 dead-owner handshake while %s", async (_name, jumpMs) => {
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "Date", "performance"] });
    try {
      const registry = new TestLockRegistry();
      const ownerCtx = registry.context();
      // Remote hung owner holds hostLock indefinitely.
      let releaseRemoteHost: () => void = () => undefined;
      void ownerCtx.request(
        hostLockName("hung-remote"),
        {},
        () =>
          new Promise<void>((r) => {
            releaseRemoteHost = r;
          }),
      );
      cleanups.push(() => {
        releaseRemoteHost();
        ownerCtx.kill();
      });

      let hung = false;
      let brokerConnects = 0;
      let handshakesAfterHang = 0;
      const openBroker = () => {
        const ch = syncChannel();
        ch.port1.onmessage = (event: MessageEvent) => {
          const msg = event.data as BrokerMessage;
          if (msg.t !== "connect") return;
          brokerConnects++;
          const ownerCh = syncChannel();
          ownerCh.port1.onmessage = (ownerEvent: MessageEvent) => {
            const cmsg = ownerEvent.data as ClientMessage;
            if (hung) {
              if (cmsg.t === "hello") handshakesAfterHang++;
              return; // hung: never replies
            }
            if (cmsg.t === "hello") {
              ownerCh.port1.postMessage(welcome(7n, "remote-hung-1", 1, ownerCtx.id));
            }
          };
          ch.port1.postMessage({
            t: "port",
            nonce: msg.nonce,
            ownerId: "remote-hung-1",
            port: ownerCh.port2,
          });
        };
        return ch.port2;
      };

      const client = new ProtocolClient();
      const connector = new OwnerConnector({
        database: "hung-remote",
        client,
        locks: registry.context(),
        openBroker,
        startOwner: null,
        context: pageContext,
        announcements: false,
      });
      cleanups.push(() => connector.close());

      const starting = connector.start();
      await vi.advanceTimersByTimeAsync(10);
      await starting;
      expect(connector.status).toBe("connected");

      // Remote owner hangs now.
      hung = true;
      const startedAt = performance.now();
      const result = {
        settledAt: null as number | null,
        handshakesAtSettle: null as number | null,
        brokerConnectsAtSettle: null as number | null,
        caught: null as unknown,
      };
      const read = client
        .send({
          t: "statement",
          session: 0,
          text: "SELECT 1",
          prepared: null,
          queryOnly: true,
          knownColumnsVersion: -1,
          params: [],
          result: { windowBytes: DEFAULT_RESULT_WINDOW_BYTES, frameRows: null, wantRows: true },
        })
        .promise.catch((error: unknown) => {
          result.caught = error;
          result.settledAt = performance.now();
          result.handshakesAtSettle = handshakesAfterHang;
          result.brokerConnectsAtSettle = brokerConnects;
        });

      // Advance 15_000 ms (the upper bound of the 10-15 s F9 target).
      await vi.advanceTimersByTimeAsync(1_000);
      vi.setSystemTime(Date.now() + jumpMs);
      await vi.advanceTimersByTimeAsync(14_000);
      await Promise.race([read, Promise.resolve()]);

      expect(result.caught).toBeInstanceOf(OwnerUnreachableError);
      expect((result.caught as OwnerUnreachableError).effect).toBe("none");
      expect(result.settledAt).not.toBeNull();
      const elapsed = (result.settledAt ?? 0) - startedAt;
      // Cleanly bounded inside 10-15 s (down from 45.5 s!).
      expect(elapsed).toBeGreaterThanOrEqual(10_000);
      expect(elapsed).toBeLessThanOrEqual(15_000);
      // Exactly 1 short handshake probe to the dead ownerId before failing (not 3 x 5 s!).
      expect(result.handshakesAtSettle).toBe(1);
      expect(result.brokerConnectsAtSettle).toBe(2);
      expect(HANDSHAKE_TIMEOUT_MS).toBe(5_000);
      expect(DEFAULT_UNRESPONSIVE_AFTER_MS).toBe(10_000);

      // Once any background probe settles and the owner unhangs, the next request triggers a fresh
      // probe that succeeds and clears #deadOwnerId so normal requests work again.
      await vi.advanceTimersByTimeAsync(3_100);
      hung = false;
      void client.query("SELECT 1").catch(() => undefined);
      await vi.advanceTimersByTimeAsync(50);
      expect(connector.status).toBe("connected");
      expect(client.gaveUp).toBe(false);
    } finally {
      vi.useRealTimers();
    }
  });
});

describe("db.execute() passes mutation: true for exactly-once ledger retention on giveUp()", () => {
  it("emits OutcomeUnknownError and retains pending.seq on giveUp() for sent db.execute() DML", async () => {
    const ch = syncChannel();
    let mute = false;
    ch.port1.onmessage = (event: MessageEvent) => {
      const msg = event.data as ClientMessage;
      if (msg.t === "hello") {
        ch.port1.postMessage(welcome(99n, "o1", 1, null));
        return;
      }
      if (mute) return;
    };
    const client = new ProtocolClient();
    cleanups.push(() => {
      client.close();
      ch.port1.close();
      ch.port2.close();
    });
    await client.connect(ch.port2);

    const db = new MinnowDatabaseClient(client, { ready: Promise.resolve() });
    mute = true;

    const dml = db.execute("UPDATE t SET n = n + 1 WHERE id = 1").catch((e: unknown) => e);
    const read = db.query("SELECT n FROM t WHERE id = 1").catch((e: unknown) => e);
    const begin = db.execute("BEGIN").catch((e: unknown) => e);
    await sleep(5);

    const beforeResolved = client.resolvedThrough;
    client.giveUp("owner unresponsive");

    const [dmlErr, readErr, beginErr] = await Promise.all([dml, read, begin]);
    expect(dmlErr).toBeInstanceOf(OutcomeUnknownError);
    expect((dmlErr as OutcomeUnknownError).reason).toBe("unresponsive");
    // Pending DML seq MUST remain unsettled so resolvedThrough does not advance past it!
    expect(client.pendingCount).toBe(1);
    expect(client.resolvedThrough).toBe(beforeResolved);

    // Read outside transaction settles with OwnerUnreachableError effect: none.
    expect(readErr).toBeInstanceOf(OwnerUnreachableError);
    expect((readErr as OwnerUnreachableError).effect).toBe("none");

    // Control statement (BEGIN) is not classified as mutation.
    expect(beginErr).toBeInstanceOf(OwnerUnreachableError);

    // Also verify callResult directly sets mutation for queryOnly: false and not for queryOnly: true.
    const neverSent = callResult(client, {
      t: "statement",
      session: 0,
      text: "DELETE FROM t",
      prepared: null,
      queryOnly: false,
      knownColumnsVersion: -1,
      params: [],
      result: { windowBytes: DEFAULT_RESULT_WINDOW_BYTES, frameRows: null, wantRows: true },
    }).catch((e: unknown) => e);
    expect(await neverSent).toBeInstanceOf(OwnerUnreachableError);
    expect(((await neverSent) as OwnerUnreachableError).effect).toBe("none");
  });
});

describe("liveness lock is awaited before BEGIN/cursor and actual live flag is sent", () => {
  it("awaits liveness lock before posting BEGIN/cursor, sends live: true, and frees writer slot immediately on crash", async () => {
    const registry = new TestLockRegistry();
    const broker = new Broker(registry.context());
    const openBroker = () => {
      const ch = new MessageChannel();
      broker.accept(ch.port1);
      cleanups.push(() => {
        ch.port1.close();
        ch.port2.close();
      });
      return ch.port2;
    };

    const observed: Array<{ t: string; live?: boolean; held?: boolean; text?: string | null }> = [];
    const ownerFactory = makeMockOwner(registry, {
      id: "owner-live",
      epoch: 1,
      onRequest: (msg) => {
        if (msg.t === "liveness") observed.push({ t: "liveness", held: msg.held });
        else if (msg.t === "begin") observed.push({ t: "begin", live: msg.live });
        else if (msg.t === "commit") observed.push({ t: "commit", live: msg.live });
        else if (msg.t === "statement")
          observed.push({ t: "statement", live: msg.live, text: msg.text });
      },
    });

    const hostConn = new OwnerConnector({
      database: "live-db",
      client: new ProtocolClient(),
      locks: registry.context(),
      openBroker,
      startOwner: ownerFactory,
      context: pageContext,
    });
    await hostConn.start();

    // Tab B has a 30 ms async Web Lock grant delay to expose any race between BEGIN and liveness.
    const tabBLocks = registry.context({ delayMs: 30 });
    const clientB = new ProtocolClient();
    const connB = new OwnerConnector({
      database: "live-db",
      client: clientB,
      locks: tabBLocks,
      openBroker,
      startOwner: null,
      context: pageContext,
    });
    cleanups.push(() => {
      hostConn.close();
      connB.close();
    });
    await connB.start();
    observed.length = 0;

    // 1. Plain SELECT when idle must NOT wait for liveness lock (posts immediately with live: false).
    await clientB.query("SELECT 1");
    expect(observed[0]).toEqual({ t: "statement", live: false, text: "SELECT 1" });
    connB.close();

    // 2. Opening a transaction (BEGIN) when idle MUST wait for liveness lock first!
    const tabCLocks = registry.context({ delayMs: 30 });
    const clientC = new ProtocolClient();
    const connC = new OwnerConnector({
      database: "live-db",
      client: clientC,
      locks: tabCLocks,
      openBroker,
      startOwner: null,
      context: pageContext,
    });
    cleanups.push(() => connC.close());
    await connC.start();
    observed.length = 0;

    // Pipeline BEGIN -> UPDATE -> COMMIT and verify strict FIFO ordering after liveness { held: true }.
    const b = clientC.begin(1);
    const u = clientC.query("UPDATE t SET n = 1", [], { session: 1 });
    const c = clientC.commit(1);
    await Promise.all([b, u, c]);

    expect(observed).toEqual([
      { t: "liveness", held: true },
      { t: "begin", live: true },
      { t: "statement", live: true, text: "UPDATE t SET n = 1" },
      { t: "commit", live: true },
    ]);
    connC.close();

    // 3. Verify SQL BEGIN on session 0 and cursor() on a fresh idle client also await liveness.
    const tabDLocks = registry.context({ delayMs: 30 });
    const clientD = new ProtocolClient();
    const connD = new OwnerConnector({
      database: "live-db",
      client: clientD,
      locks: tabDLocks,
      openBroker,
      startOwner: null,
      context: pageContext,
    });
    cleanups.push(() => connD.close());
    await connD.start();
    observed.length = 0;

    // Watch Tab D's liveness lock as the owner server does.
    await clientD.query("BEGIN");
    expect(observed[0]).toEqual({ t: "liveness", held: true });
    expect(observed[1]).toEqual({ t: "statement", live: true, text: "BEGIN" });
    // Liveness lock MUST already be held by Tab D the instant BEGIN arrives!
    expect(registry.held(clientLockName("live-db", clientD.clientId))).toBe(true);

    // Simulate Tab D crashing right after BEGIN: owner's liveness watch fires immediately (<< 30 s).
    const watch = watchLock(registry.context(), clientLockName("live-db", clientD.clientId));
    cleanups.push(() => watch.stop());
    expect(watch.gone.aborted).toBe(false);
    tabDLocks.kill();
    await sleep(5);
    expect(watch.gone.aborted).toBe(true);

    // 4. Cursor open on a fresh idle client also awaits liveness and sends live: true.
    const tabELocks = registry.context({ delayMs: 30 });
    const clientE = new ProtocolClient();
    const connE = new OwnerConnector({
      database: "live-db",
      client: clientE,
      locks: tabELocks,
      openBroker,
      startOwner: null,
      context: pageContext,
    });
    cleanups.push(() => connE.close());
    await connE.start();
    observed.length = 0;

    const cur = clientE.cursor("SELECT 1");
    await cur.done;
    expect(observed[0]).toEqual({ t: "liveness", held: true });
    expect(observed[1]).toEqual({ t: "statement", live: true, text: "SELECT 1" });
  });
});

describe("3+ tab reconnection storm wakes immediately on registered during settleSkew", () => {
  it("wakes waiting tabs immediately when registered arrives during the 200 ms skew window instead of sleeping 1.2 s", async () => {
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "Date", "performance"] });
    try {
      const registry = new TestLockRegistry();
      let brokerPort: MessagePort | null = null;
      let ownerRegistered = false;
      let connects = 0;

      const openBroker = () => {
        const ch = syncChannel();
        brokerPort = ch.port1;
        ch.port1.onmessage = (event: MessageEvent) => {
          const msg = event.data as BrokerMessage;
          if (msg.t !== "connect") return;
          connects++;
          if (!ownerRegistered) {
            ch.port1.postMessage({ t: "unreachable", nonce: msg.nonce } satisfies BrokerMessage);
            return;
          }
          const ownerCh = syncChannel();
          ownerCh.port1.onmessage = (ownerEvent: MessageEvent) => {
            if ((ownerEvent.data as ClientMessage).t === "hello") {
              ownerCh.port1.postMessage(welcome(123n, "new-owner-B", 2, null));
            }
          };
          ch.port1.postMessage({
            t: "port",
            nonce: msg.nonce,
            ownerId: "new-owner-B",
            port: ownerCh.port2,
          });
        };
        return ch.port2;
      };

      // Tab B holds the host lock from before its registration.
      await new Promise<void>((resolve) => {
        void registry.context().request(hostLockName("storm-db"), {}, () => {
          resolve();
          return new Promise(() => undefined);
        });
      });
      const clientC = new ProtocolClient();
      const connC = new OwnerConnector({
        database: "storm-db",
        client: clientC,
        locks: registry.context(),
        openBroker,
        startOwner: null,
        context: pageContext,
        retryMs: 1_000,
        announcements: false,
      });
      cleanups.push(() => connC.close());

      const startedAt = Date.now();
      const state = { connectedAt: null as number | null };
      const connecting = connC.start().then(() => {
        state.connectedAt = Date.now();
      });

      // Let Tab C receive `unreachable` and enter #settleSkew() (200 ms).
      await vi.advanceTimersByTimeAsync(30);
      expect(connects).toBe(1);
      expect(state.connectedAt).toBeNull();

      // At t = 30 ms (mid-#settleSkew!), Tab B registers and broker sends `registered`!
      ownerRegistered = true;
      (brokerPort as MessagePort | null)?.postMessage({
        t: "registered",
        db: "storm-db",
        ownerId: "new-owner-B",
      } satisfies BrokerMessage);

      // Advance only 10 ms: Tab C MUST be connected immediately at ~30 ms, NOT at 1,200 ms!
      await vi.advanceTimersByTimeAsync(10);
      await Promise.race([connecting, Promise.resolve()]);
      expect(state.connectedAt).not.toBeNull();
      expect((state.connectedAt ?? Infinity) - startedAt).toBeLessThan(100);
      expect(clientC.ownerId).toBe("new-owner-B");
      expect(connects).toBe(2);
    } finally {
      vi.useRealTimers();
    }
  });
});
