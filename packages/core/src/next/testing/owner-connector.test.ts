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
});
