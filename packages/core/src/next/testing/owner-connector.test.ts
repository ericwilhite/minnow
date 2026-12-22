/**
 * The connector against a broker of another format (connector.ts `#brokerIncompatible`): a
 * `versionMismatch` answer or an unreadable `instance` announcement fails discovery at once with
 * `OwnerUnreachableError`, never after `BROKER_REQUEST_BOUND_MS` (15 s) of silent retries. And
 * `workerOwner`: an owner worker that cannot be created or sent `minnow:host` leaves no worker
 * running and no port open.
 */
import { afterEach, describe, expect, it, vi } from "vitest";
import { ProtocolClient } from "../owner/client.js";
import { OwnerConnector, workerOwner } from "../owner/connector.js";
import { BROKER_PROTOCOL, hostLockName, type HostContext } from "../owner/election.js";
import { OwnerUnreachableError } from "../owner/errors.js";
import { OwnerServer } from "../owner/server.js";
import { FakeLockRegistry } from "./fake-locks.js";
import { cleanups as harnessCleanups, harness } from "./owner-harness.js";

const cleanups: Array<() => void> = [];
afterEach(() => {
  for (const cleanup of cleanups.splice(0)) cleanup();
});

const page = (): HostContext => ({
  kind: "page",
  visible: true,
  platform: { mobile: false },
  superseded: false,
});

/**
 * A connector whose broker is `serve`: called with the broker's end of each port the connector
 * opens, and with every message on it.
 */
function connector(
  serve: {
    readonly accept?: (port: MessagePort) => void;
    readonly message: (port: MessagePort, message: Record<string, unknown>) => void;
  },
  registry = new FakeLockRegistry(),
) {
  const opened: MessagePort[] = [];
  const client = new ProtocolClient();
  const instance = new OwnerConnector({
    database: "db",
    client,
    locks: registry.context(),
    openBroker: () => {
      const { port1, port2 } = new MessageChannel();
      opened.push(port1);
      port1.onmessage = (event: MessageEvent) => {
        serve.message(port1, event.data as Record<string, unknown>);
      };
      serve.accept?.(port1);
      cleanups.push(() => {
        port1.close();
        port2.close();
      });
      return port2;
    },
    startOwner: null,
    context: page,
    announcements: false,
    // Short, so a silent drop shows as a slow bound failure, not a test timeout.
    brokerTimeoutMs: 200,
    brokerBoundMs: 400,
  });
  cleanups.push(() => {
    instance.close();
    client.close();
  });
  return { client, connector: instance, opened };
}

/**
 * Runs `start` with the timers frozen: `setTimeout` is faked and never advanced, so no retry,
 * request timeout or discovery bound can fire. A failure that arrives was caused by a message, at
 * once; one that needed a deadline would never arrive (the test would time out, not pass).
 */
async function failureWithoutDeadline(start: () => Promise<void>) {
  vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
  try {
    const error = await start().then(
      () => null,
      (failure: unknown) => failure,
    );
    return { error, pendingDeadlines: vi.getTimerCount() };
  } finally {
    vi.clearAllTimers();
    vi.useRealTimers();
  }
}

/** Polls until `condition()` holds or fails after `timeoutMs` (avoids fixed-sleep flakes). */
async function until(condition: () => boolean, timeoutMs = 1_000): Promise<void> {
  const deadline = performance.now() + timeoutMs;
  while (!condition()) {
    if (performance.now() >= deadline) throw new Error("Condition did not settle in time");
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

/** The discovery bound's own message: a failure carrying it waited for the deadline. */
const BOUND_MESSAGE = /no database owner was found or reached within/u;

describe("connector against a broker of another format", () => {
  it("fails at once when the broker answers versionMismatch", async () => {
    let connects = 0;
    const { connector: c, opened } = connector({
      message: (port, message) => {
        if (message.t !== "connect") return;
        connects++;
        port.postMessage({
          t: "versionMismatch",
          v: BROKER_PROTOCOL + 1,
          supportedMin: BROKER_PROTOCOL + 1,
          supportedMax: BROKER_PROTOCOL + 1,
          nonce: message.nonce,
        });
      },
    });
    const { error } = await failureWithoutDeadline(() => c.start());
    expect(error).toBeInstanceOf(OwnerUnreachableError);
    expect((error as Error).message).toMatch(
      new RegExp(`broker protocol ${String(BROKER_PROTOCOL + 1)}`, "u"),
    );
    expect((error as Error).message).not.toMatch(BOUND_MESSAGE);
    expect(connects).toBe(1);
    expect(c.status).toBe("unreachable");
    // The port to that broker was retired: the next attempt opens a fresh one (a replaced
    // SharedWorker, once the other build's tabs are gone) and fails as fast while it is not.
    const again = await failureWithoutDeadline(() => c.start());
    expect(again.error).toBeInstanceOf(OwnerUnreachableError);
    expect((again.error as Error).message).not.toMatch(BOUND_MESSAGE);
    expect(opened).toHaveLength(2);
  });

  it("fails at once when the broker announces a format it cannot read", async () => {
    const { connector: c } = connector({
      accept: (port) => {
        port.postMessage({
          t: "instance",
          v: BROKER_PROTOCOL + 1,
          supportedMin: BROKER_PROTOCOL + 1,
          instance: "newer",
        });
      },
      // A broker of another format that never answers: only its announcement can say so.
      message: () => undefined,
    });
    const { error } = await failureWithoutDeadline(() => c.start());
    expect(error).toBeInstanceOf(OwnerUnreachableError);
    expect((error as Error).message).toMatch(/another build of this app/u);
    expect((error as Error).message).not.toMatch(BOUND_MESSAGE);
  });

  it("keeps a newer broker that still reads this format", async () => {
    const registry = new FakeLockRegistry();
    const { server } = harness();
    // The owner holds the host lock, as a live owner does.
    void registry
      .context()
      .request(hostLockName("db"), {}, () => new Promise<void>(() => undefined));
    const { connector: c, client } = connector(
      {
        accept: (port) => {
          port.postMessage({
            t: "instance",
            v: BROKER_PROTOCOL + 1,
            supportedMin: BROKER_PROTOCOL,
            instance: "newer",
          });
        },
        message: (port, message) => {
          if (message.t !== "connect") return;
          const channel = new MessageChannel();
          server.accept(channel.port1);
          harnessCleanups.push(() => {
            channel.port1.close();
            channel.port2.close();
          });
          port.postMessage(
            { t: "port", nonce: message.nonce, ownerId: "owner-1", port: channel.port2 },
            [channel.port2],
          );
        },
      },
      registry,
    );
    await c.start();
    expect(c.status).toBe("connected");
    expect(client.ownerId).toBe("owner-1");
  });

  it("reads an instance announcement without v (the older shape) as its own format", async () => {
    const registry = new FakeLockRegistry();
    const { server } = harness();
    void registry
      .context()
      .request(hostLockName("db"), {}, () => new Promise<void>(() => undefined));
    const { connector: c } = connector(
      {
        accept: (port) => {
          port.postMessage({ t: "instance", instance: "legacy" });
        },
        message: (port, message) => {
          if (message.t !== "connect") return;
          const channel = new MessageChannel();
          server.accept(channel.port1);
          harnessCleanups.push(() => {
            channel.port1.close();
            channel.port2.close();
          });
          port.postMessage(
            { t: "port", nonce: message.nonce, ownerId: "owner-1", port: channel.port2 },
            [channel.port2],
          );
        },
      },
      registry,
    );
    await c.start();
    expect(c.status).toBe("connected");
  });
});

/** A `Worker` stand-in that records what it was sent and whether it was terminated. */
class RecordingWorker {
  onmessage: ((event: MessageEvent) => void) | null = null;
  onerror: ((event: ErrorEvent) => void) | null = null;
  terminated = 0;
  constructor(readonly post: (message: unknown, transfer?: Transferable[]) => void) {}
  postMessage(message: unknown, transfer?: Transferable[]): void {
    this.post(message, transfer);
  }
  terminate(): void {
    this.terminated++;
  }
}

/** Whether `port` was closed: a closed port's peer never receives what is posted to it. */
async function closed(port: MessagePort, peer: MessagePort): Promise<boolean> {
  const received = new Promise<boolean>((resolve) => {
    port.onmessage = () => {
      resolve(false);
    };
    setTimeout(() => {
      resolve(true);
    }, 50);
  });
  peer.postMessage("probe");
  return received;
}

describe("workerOwner leaves nothing behind when the owner cannot be started", () => {
  const init = () => {
    const client = new MessageChannel();
    const broker = new MessageChannel();
    cleanups.push(() => {
      for (const port of [client.port1, client.port2, broker.port1, broker.port2]) port.close();
    });
    return {
      client,
      broker,
      init: {
        database: "db",
        build: "test",
        clientPort: client.port2,
        brokerPort: broker.port2,
        settings: {},
      },
    };
  };

  it("a worker that cannot be constructed: the error is thrown and both ports are closed", async () => {
    const { client, broker, init: hostInit } = init();
    const refusal = new Error("worker script blocked");
    const start = workerOwner(
      () => {
        throw refusal;
      },
      { mobile: false },
    );
    expect(() => start(hostInit)).toThrow(refusal);
    expect(await closed(client.port2, client.port1)).toBe(true);
    expect(await closed(broker.port2, broker.port1)).toBe(true);
  });

  it("a minnow:host post that throws: the worker is terminated, both ports closed, and the error thrown", async () => {
    const { client, broker, init: hostInit } = init();
    const refusal = new DOMException("could not clone the settings", "DataCloneError");
    let worker: RecordingWorker | null = null;
    const start = workerOwner(
      () => {
        worker = new RecordingWorker(() => {
          throw refusal;
        });
        return worker as unknown as Worker;
      },
      { mobile: false },
    );
    expect(() => start(hostInit)).toThrow(refusal);
    const made = worker as RecordingWorker | null;
    expect(made?.terminated).toBe(1);
    expect(made?.onmessage).toBeNull();
    expect(await closed(client.port2, client.port1)).toBe(true);
    expect(await closed(broker.port2, broker.port1)).toBe(true);
  });

  it("the connector releases the host lock and closes its ports when the owner cannot start", async () => {
    const registry = new FakeLockRegistry();
    const client = new ProtocolClient();
    let workers = 0;
    const c = new OwnerConnector({
      database: "db",
      client,
      locks: registry.context(),
      openBroker: null,
      startOwner: workerOwner(
        () => {
          workers++;
          return new RecordingWorker(() => {
            throw new DOMException("could not clone the settings", "DataCloneError");
          }) as unknown as Worker;
        },
        { mobile: false },
      ),
      context: page,
      announcements: false,
      brokerBoundMs: 400,
    });
    cleanups.push(() => {
      c.close();
      client.close();
    });
    const error = await c.start().then(
      () => null,
      (failure: unknown) => failure,
    );
    expect(error).toBeInstanceOf(OwnerUnreachableError);
    expect(workers).toBeGreaterThanOrEqual(1);
    await Promise.resolve();
    expect(registry.held(hostLockName("db"))).toBe(false);
  });

  it("rotates to a fresh broker port immediately on broker instance replacement without closing the retired port (WebKit 26.6)", async () => {
    const registry = new FakeLockRegistry();
    const { server } = harness();
    void registry
      .context()
      .request(hostLockName("db"), {}, () => new Promise<void>(() => undefined));
    const clientPorts: MessagePort[] = [];
    const brokerPorts: MessagePort[] = [];
    let closedRetired = 0;
    let connectIndex = 0;
    const client = new ProtocolClient();
    const c = new OwnerConnector({
      database: "db",
      client,
      locks: registry.context(),
      openBroker: () => {
        const { port1, port2 } = new MessageChannel();
        const index = brokerPorts.length;
        brokerPorts.push(port1);
        clientPorts.push(port2);
        const origClose = port2.close.bind(port2);
        port2.close = () => {
          if (index === 0) closedRetired++;
          origClose();
        };
        port1.onmessage = (event: MessageEvent) => {
          const message = event.data as Record<string, unknown>;
          if (message.t !== "connect") return;
          connectIndex++;
          if (index === 0 && connectIndex === 1) {
            // Simulate WebKit 26.6 replacing the SharedWorker under port 0: port 0 delivers the
            // new instance announcement, then silently drops outbound messages sent on port 0.
            port1.postMessage({
              t: "instance",
              v: BROKER_PROTOCOL,
              supportedMin: BROKER_PROTOCOL,
              instance: "inst-2",
            });
            return;
          }
          if (index === 0) return; // reattached port 0 drops subsequent outbound asks
          const channel = new MessageChannel();
          server.accept(channel.port1);
          harnessCleanups.push(() => {
            channel.port1.close();
            channel.port2.close();
          });
          port1.postMessage(
            { t: "port", nonce: message.nonce, ownerId: "owner-1", port: channel.port2 },
            [channel.port2],
          );
        };
        // First port initially sees inst-1; rotated port sees inst-2.
        port1.postMessage({
          t: "instance",
          v: BROKER_PROTOCOL,
          supportedMin: BROKER_PROTOCOL,
          instance: index === 0 ? "inst-1" : "inst-2",
        });
        cleanups.push(() => {
          port1.close();
          origClose();
        });
        return port2;
      },
      startOwner: null,
      context: page,
      announcements: false,
      // Long timeout: only immediate rotation on instance change can connect within 500 ms.
      brokerTimeoutMs: 5_000,
      brokerBoundMs: 10_000,
    });
    cleanups.push(() => {
      c.close();
      client.close();
    });
    // Wait a tick so port 0 receives inst-1 before #ask() runs? Even better: start() opens port 0,
    // receives inst-1, sends connect #1, gets inst-2 on port 0, rotates to port 1, connects immediately.
    const started = Date.now();
    await c.start();
    expect(Date.now() - started).toBeLessThan(1_000);
    expect(c.status).toBe("connected");
    expect(client.ownerId).toBe("owner-1");
    expect(brokerPorts).toHaveLength(2);
    // Retired port 0 was detached, not .close()'d (calling .close() on a retired SharedWorker
    // port freezes surviving tabs on the next SharedWorker replacement in WebKit 26.6).
    expect(clientPorts[0]?.onmessage).toBeNull();
    expect(closedRetired).toBe(0);
  });

  it("owner host requests a fresh broker port on broker instance replacement and registers without timing out (WebKit 26.6)", async () => {
    const { startOwnerHost } = await import("../owner/host.js");
    const registry = new FakeLockRegistry();
    const { engine } = harness();
    const clientChannel = new MessageChannel();
    const broker1 = new MessageChannel();
    const broker2 = new MessageChannel();
    const statuses: Array<{ t: string; instance?: string }> = [];
    const registrations: Array<{ port: number; instance?: string }> = [];
    let closedRetired = 0;
    const origClose1 = broker1.port2.close.bind(broker1.port2);
    broker1.port2.close = () => {
      closedRetired++;
      origClose1();
    };
    broker1.port1.onmessage = (event: MessageEvent) => {
      const msg = event.data as Record<string, unknown>;
      if (msg.t !== "register") return;
      registrations.push({ port: 1, instance: msg.instance as string });
      // Initial instance acknowledges normally; replacement instance drops outbound registers
      // on the reattached port (WebKit 26.6 quirk).
      if (msg.instance === "inst-1") {
        broker1.port1.postMessage({
          t: "registrationAck",
          db: "db",
          ownerId: msg.ownerId,
          instance: "inst-1",
        });
      }
    };
    broker2.port1.onmessage = (event: MessageEvent) => {
      const msg = event.data as Record<string, unknown>;
      if (msg.t !== "register") return;
      registrations.push({ port: 2, instance: msg.instance as string });
      broker2.port1.postMessage({
        t: "registrationAck",
        db: "db",
        ownerId: msg.ownerId,
        instance: msg.instance,
      });
    };
    const host = await startOwnerHost(
      {
        t: "minnow:host",
        database: "db",
        build: "test",
        clientPort: clientChannel.port1,
        brokerPort: broker1.port2,
        settings: {},
      },
      {
        openFence: () => ({}),
        closeFence: () => undefined,
        open: () => engine,
      },
      {
        locks: registry.context(),
        registrationTimeoutMs: 50,
        registrationBoundMs: 300,
        post: (status) => {
          statuses.push(status);
          if (status.t === "minnow:reattachBroker") {
            host.attachBroker?.(broker2.port2);
            broker2.port1.postMessage({
              t: "instance",
              v: BROKER_PROTOCOL,
              supportedMin: BROKER_PROTOCOL,
              instance: status.instance,
            });
          }
        },
      },
    );
    cleanups.push(() => {
      void host.stop("closing", false);
      clientChannel.port1.close();
      clientChannel.port2.close();
      broker1.port1.close();
      origClose1();
      broker2.port1.close();
      broker2.port2.close();
    });
    // First instance registers cleanly on port 1.
    broker1.port1.postMessage({
      t: "instance",
      v: BROKER_PROTOCOL,
      supportedMin: BROKER_PROTOCOL,
      instance: "inst-1",
    });
    await until(() => host.registration.confirmed && host.registration.instance === "inst-1");
    expect(host.registration.confirmed).toBe(true);
    expect(host.registration.instance).toBe("inst-1");
    // SharedWorker replaced under port 1: port 1 delivers inst-2 then drops registers; host asks
    // for a fresh broker port and confirms on port 2 without stepping down or closing port 1.
    broker1.port1.postMessage({
      t: "instance",
      v: BROKER_PROTOCOL,
      supportedMin: BROKER_PROTOCOL,
      instance: "inst-2",
    });
    await until(
      () =>
        host.registration.confirmed &&
        host.registration.instance === "inst-2" &&
        registrations.some((r) => r.port === 2 && r.instance === "inst-2"),
    );
    expect(statuses.some((s) => s.t === "minnow:reattachBroker" && s.instance === "inst-2")).toBe(
      true,
    );
    expect(host.registration.confirmed).toBe(true);
    expect(host.registration.instance).toBe("inst-2");
    expect(host.registration.error).toBeNull();
    expect(registrations.some((r) => r.port === 2 && r.instance === "inst-2")).toBe(true);
    expect(broker1.port2.onmessage).toBeNull();
    expect(closedRetired).toBe(0);
  });

  it("owner host attachBroker(port2) re-registers on port2 even after registrationAck already arrived on port1", async () => {
    const { startOwnerHost } = await import("../owner/host.js");
    const registry = new FakeLockRegistry();
    const { engine } = harness();
    const clientChannel = new MessageChannel();
    const broker1 = new MessageChannel();
    const broker2 = new MessageChannel();
    const registrations: Array<{ port: number; instance?: string }> = [];
    broker1.port1.onmessage = (event: MessageEvent) => {
      const msg = event.data as Record<string, unknown>;
      if (msg.t !== "register") return;
      registrations.push({ port: 1, instance: msg.instance as string });
      broker1.port1.postMessage({
        t: "registrationAck",
        db: "db",
        ownerId: msg.ownerId,
        instance: msg.instance,
      });
    };
    broker2.port1.onmessage = (event: MessageEvent) => {
      const msg = event.data as Record<string, unknown>;
      if (msg.t !== "register") return;
      registrations.push({ port: 2, instance: msg.instance as string });
      broker2.port1.postMessage({
        t: "registrationAck",
        db: "db",
        ownerId: msg.ownerId,
        instance: msg.instance,
      });
    };
    const host = await startOwnerHost(
      {
        t: "minnow:host",
        database: "db",
        build: "test",
        clientPort: clientChannel.port1,
        brokerPort: broker1.port2,
        settings: {},
      },
      {
        openFence: () => ({}),
        closeFence: () => undefined,
        open: () => engine,
      },
      {
        locks: registry.context(),
        registrationTimeoutMs: 50,
        registrationBoundMs: 500,
        post: () => undefined,
      },
    );
    cleanups.push(() => {
      void host.stop("closing", false);
      clientChannel.port1.close();
      clientChannel.port2.close();
      broker1.port1.close();
      broker1.port2.close();
      broker2.port1.close();
      broker2.port2.close();
    });
    broker1.port1.postMessage({
      t: "instance",
      v: BROKER_PROTOCOL,
      supportedMin: BROKER_PROTOCOL,
      instance: "inst-1",
    });
    await until(() => host.registration.confirmed && host.registration.instance === "inst-1");
    // Broker replacement announces inst-2 and registrationAck arrives on port 1 BEFORE attachBroker(port2).
    broker1.port1.postMessage({
      t: "instance",
      v: BROKER_PROTOCOL,
      supportedMin: BROKER_PROTOCOL,
      instance: "inst-2",
    });
    await until(() => host.registration.confirmed && host.registration.instance === "inst-2");
    expect(registrations.some((r) => r.port === 1 && r.instance === "inst-2")).toBe(true);
    // Attaching port2 must still reset confirmation and re-register on port2 so Broker.#owners updates.
    host.attachBroker?.(broker2.port2);
    expect(host.registration.confirmed).toBe(false);
    await until(
      () =>
        host.registration.confirmed &&
        host.registration.instance === "inst-2" &&
        registrations.some((r) => r.port === 2 && r.instance === "inst-2"),
    );
    expect(host.registration.error).toBeNull();
    expect(broker1.port2.onmessage).toBeNull();
  });

  it("owner host keeps accepting client ports on the previous broker port until registrationAck arrives on the new port", async () => {
    const { startOwnerHost } = await import("../owner/host.js");
    const registry = new FakeLockRegistry();
    const { engine } = harness();
    const clientChannel = new MessageChannel();
    const broker1 = new MessageChannel();
    const broker2 = new MessageChannel();
    const ack2: { send: (() => void) | null } = { send: null };
    broker1.port1.onmessage = (event: MessageEvent) => {
      const msg = event.data as Record<string, unknown>;
      if (msg.t !== "register") return;
      broker1.port1.postMessage({
        t: "registrationAck",
        db: "db",
        ownerId: msg.ownerId,
        instance: msg.instance,
      });
    };
    broker2.port1.onmessage = (event: MessageEvent) => {
      const msg = event.data as Record<string, unknown>;
      if (msg.t !== "register" || ack2.send !== null) return;
      ack2.send = () => {
        broker2.port1.postMessage({
          t: "registrationAck",
          db: "db",
          ownerId: msg.ownerId,
          instance: msg.instance,
        });
      };
    };
    const host = await startOwnerHost(
      {
        t: "minnow:host",
        database: "db",
        build: "test",
        clientPort: clientChannel.port1,
        brokerPort: broker1.port2,
        settings: {},
      },
      {
        openFence: () => ({}),
        closeFence: () => undefined,
        open: () => engine,
      },
      {
        locks: registry.context(),
        registrationTimeoutMs: 50,
        registrationBoundMs: 1_000,
        post: () => undefined,
      },
    );
    const forwarded = new MessageChannel();
    const peer = new ProtocolClient();
    cleanups.push(() => {
      peer.close();
      void host.stop("closing", false);
      clientChannel.port1.close();
      clientChannel.port2.close();
      broker1.port1.close();
      broker1.port2.close();
      broker2.port1.close();
      broker2.port2.close();
      forwarded.port1.close();
      forwarded.port2.close();
    });
    broker1.port1.postMessage({
      t: "instance",
      v: BROKER_PROTOCOL,
      supportedMin: BROKER_PROTOCOL,
      instance: "inst-1",
    });
    await until(() => host.registration.confirmed && host.registration.instance === "inst-1");
    host.attachBroker?.(broker2.port2);
    await until(() => ack2.send !== null);
    expect(host.registration.confirmed).toBe(false);
    // Forward a client port on the previous broker port before port2 is acknowledged.
    broker1.port1.postMessage({ t: "client", port: forwarded.port1 }, [forwarded.port1]);
    await peer.connect(forwarded.port2);
    const res = await peer.query("SELECT 1 AS n");
    expect(res.rows()).toEqual([[1]]);
    // Once port2 acknowledges registration, port1 is detached.
    ack2.send?.();
    await until(() => host.registration.confirmed && broker1.port2.onmessage === null);
    expect(broker1.port2.onmessage).toBeNull();
  });

  it("retries instead of throwing OwnerUnreachableError when a successor registers mid-probe against a hung owner", async () => {
    const registry = new FakeLockRegistry();
    // Hold the host lock continuously so watch.gone.aborted remains false; only `registered` wakes #attach.
    void registry
      .context()
      .request(hostLockName("db"), {}, () => new Promise<void>(() => undefined));
    const owner1 = harness();
    const owner2 = harness();
    const server2 = new OwnerServer(owner2.engine, {
      ownerId: "owner-2",
      epoch: 2,
      build: "test",
    });
    const owner1Ref: { port: MessagePort | null } = { port: null };
    let connectCount = 0;
    let unreachableCalls = 0;
    const client = new ProtocolClient();
    const c = new OwnerConnector({
      database: "db",
      client,
      locks: registry.context(),
      openBroker: () => {
        const { port1, port2 } = new MessageChannel();
        port1.onmessage = (event: MessageEvent) => {
          const message = event.data as Record<string, unknown>;
          if (message.t !== "connect") return;
          connectCount++;
          if (connectCount === 1) {
            const channel = new MessageChannel();
            owner1Ref.port = channel.port1;
            owner1.server.accept(channel.port1);
            cleanups.push(() => {
              channel.port1.close();
              channel.port2.close();
            });
            port1.postMessage(
              { t: "port", nonce: message.nonce, ownerId: "owner-1", port: channel.port2 },
              [channel.port2],
            );
            return;
          }
          if (connectCount === 2) {
            // Reconnect probe against the still-hung owner-1: ignore hello, then announce
            // successor owner-2 mid-probe so `abortOnRegistration` fires while host lock stays held.
            const hung = new MessageChannel();
            cleanups.push(() => {
              hung.port1.close();
              hung.port2.close();
            });
            hung.port1.onmessage = () => {
              port1.postMessage({ t: "registered", db: "db", ownerId: "owner-2" });
            };
            port1.postMessage(
              { t: "port", nonce: message.nonce, ownerId: "owner-1", port: hung.port2 },
              [hung.port2],
            );
            return;
          }
          // Retry after `registered` connects to successor owner-2.
          const channel = new MessageChannel();
          server2.accept(channel.port1);
          cleanups.push(() => {
            channel.port1.close();
            channel.port2.close();
          });
          port1.postMessage(
            { t: "port", nonce: message.nonce, ownerId: "owner-2", port: channel.port2 },
            [channel.port2],
          );
        };
        port1.postMessage({
          t: "instance",
          v: BROKER_PROTOCOL,
          supportedMin: BROKER_PROTOCOL,
          instance: "inst-1",
        });
        cleanups.push(() => {
          port1.close();
          port2.close();
        });
        return port2;
      },
      startOwner: null,
      context: page,
      announcements: false,
      silenceDeadlineMs: 15,
      unresponsiveAfterMs: 30,
      handshakeTimeoutMs: 500,
      brokerTimeoutMs: 200,
      brokerBoundMs: 2_000,
      onUnreachable: () => {
        unreachableCalls++;
      },
    });
    cleanups.push(() => {
      c.close();
      client.close();
    });
    await c.start();
    expect(client.ownerId).toBe("owner-1");
    // Make owner-1's connection completely silent so silence probing marks it dead and reconnects.
    expect(owner1Ref.port).not.toBeNull();
    if (owner1Ref.port !== null) owner1Ref.port.onmessage = null;
    const result = await client.query("SELECT 1");
    expect(result.summary.command).toBe("SELECT");
    expect(c.status).toBe("connected");
    expect(client.ownerId).toBe("owner-2");
    expect(connectCount).toBe(3);
    expect(unreachableCalls).toBe(0);
  });

  it("rotates idle tabs to a fresh broker port on broker instance replacement without closing the retired port", async () => {
    const registry = new FakeLockRegistry();
    const { server } = harness();
    void registry
      .context()
      .request(hostLockName("db"), {}, () => new Promise<void>(() => undefined));
    const brokerPorts: MessagePort[] = [];
    const clientPorts: MessagePort[] = [];
    let closedRetired = 0;
    const client = new ProtocolClient();
    const c = new OwnerConnector({
      database: "db",
      client,
      locks: registry.context(),
      openBroker: () => {
        const { port1, port2 } = new MessageChannel();
        const index = brokerPorts.length;
        brokerPorts.push(port1);
        clientPorts.push(port2);
        const origClose = port2.close.bind(port2);
        port2.close = () => {
          if (index === 0) closedRetired++;
          origClose();
        };
        port1.onmessage = (event: MessageEvent) => {
          const message = event.data as Record<string, unknown>;
          if (message.t !== "connect") return;
          if (index === 0 && brokerPorts.length > 1) return; // dead reattached port
          const channel = new MessageChannel();
          server.accept(channel.port1);
          harnessCleanups.push(() => {
            channel.port1.close();
            channel.port2.close();
          });
          port1.postMessage(
            { t: "port", nonce: message.nonce, ownerId: "owner-1", port: channel.port2 },
            [channel.port2],
          );
        };
        port1.postMessage({
          t: "instance",
          v: BROKER_PROTOCOL,
          supportedMin: BROKER_PROTOCOL,
          instance: index === 0 ? "inst-1" : "inst-2",
        });
        cleanups.push(() => {
          port1.close();
          origClose();
        });
        return port2;
      },
      startOwner: null,
      context: page,
      announcements: false,
      brokerTimeoutMs: 5_000,
      brokerBoundMs: 10_000,
    });
    cleanups.push(() => {
      c.close();
      client.close();
    });
    await c.start();
    expect(c.status).toBe("connected");
    expect(brokerPorts).toHaveLength(1);
    // While idle (no broker requests in flight), SharedWorker replaces under port 0.
    brokerPorts[0]?.postMessage({
      t: "instance",
      v: BROKER_PROTOCOL,
      supportedMin: BROKER_PROTOCOL,
      instance: "inst-2",
    });
    await until(() => brokerPorts.length === 2);
    expect(clientPorts[0]?.onmessage).toBeNull();
    expect(closedRetired).toBe(0);
  });
});
