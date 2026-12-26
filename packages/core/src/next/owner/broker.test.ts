/**
 * The broker never drops a message silently for its version (broker.ts): a sender of another
 * broker format gets `versionMismatch` at once, so it fails fast instead of retrying until
 * `BROKER_REQUEST_BOUND_MS`.
 */
import { afterEach, describe, expect, it } from "vitest";
import { Broker } from "./broker.js";
import {
  BROKER_PROTOCOL,
  MIN_BROKER_PROTOCOL,
  brokerMismatchReason,
  brokerVersionSupported,
  hostLockName,
  type BrokerMessage,
} from "./election.js";

const cleanups: Array<() => void> = [];
afterEach(() => {
  for (const cleanup of cleanups.splice(0)) cleanup();
});

/** A broker with no held locks, and one context's port to it with every message recorded. */
function connected() {
  const broker = new Broker({ query: () => Promise.resolve({ held: [] }) });
  const { port1, port2 } = new MessageChannel();
  cleanups.push(() => {
    port1.close();
    port2.close();
  });
  const seen: BrokerMessage[] = [];
  const waiters: Array<() => void> = [];
  port2.onmessage = (event: MessageEvent) => {
    seen.push(event.data as BrokerMessage);
    for (const wake of waiters.splice(0)) wake();
  };
  broker.accept(port1);
  /** The next message matching `t`, with the time it took from `since`. */
  const next = async (t: BrokerMessage["t"], since: number) => {
    for (;;) {
      const found = seen.find((message) => message.t === t);
      if (found !== undefined) {
        seen.splice(seen.indexOf(found), 1);
        return { message: found, ms: performance.now() - since };
      }
      await new Promise<void>((resolve, reject) => {
        const timer = setTimeout(() => {
          reject(new Error(`no ${t} within 1 s`));
        }, 1_000);
        waiters.push(() => {
          clearTimeout(timer);
          resolve();
        });
      });
    }
  };
  return { broker, port: port2, seen, next };
}

describe("broker versions", () => {
  it("announces its instance with its format range", async () => {
    const { broker, next } = connected();
    const { message } = await next("instance", performance.now());
    expect(message).toEqual({
      t: "instance",
      v: BROKER_PROTOCOL,
      supportedMin: MIN_BROKER_PROTOCOL,
      instance: broker.instance,
    });
  });

  it.each([
    ["without v", {}],
    ["from a newer format", { v: BROKER_PROTOCOL + 1 }],
    ["from an older format", { v: MIN_BROKER_PROTOCOL - 1 }],
    ["with a non-numeric v", { v: "1" }],
  ])("answers a connect %s with versionMismatch at once, echoing its nonce", async (_n, v) => {
    const { broker, port, next } = connected();
    await next("instance", performance.now());
    const started = performance.now();
    port.postMessage({ t: "connect", db: "db", clientId: "c", nonce: 7, ...v });
    const { message, ms } = await next("versionMismatch", started);
    expect(message).toEqual({
      t: "versionMismatch",
      v: BROKER_PROTOCOL,
      supportedMin: MIN_BROKER_PROTOCOL,
      supportedMax: BROKER_PROTOCOL,
      nonce: 7,
    });
    expect(ms).toBeLessThan(100);
    // Nothing was registered or remembered for the refused request.
    expect(broker.duplicates).toBe(0);
    expect(broker.heldPorts).toBe(0);
  });

  it("answers a register of another format without a nonce, and installs nothing", async () => {
    const { broker, port, next } = connected();
    await next("instance", performance.now());
    const started = performance.now();
    port.postMessage({
      t: "register",
      v: BROKER_PROTOCOL + 1,
      db: "db",
      ownerId: "o",
      protocol: 12,
      build: "x",
      lockHolder: null,
    });
    const { message, ms } = await next("versionMismatch", started);
    expect(message).not.toHaveProperty("nonce");
    expect(ms).toBeLessThan(100);
    expect(broker.registrations.size).toBe(0);
  });

  it("still serves its own format", async () => {
    const { port, next } = connected();
    await next("instance", performance.now());
    port.postMessage({ t: "connect", v: BROKER_PROTOCOL, db: "db", clientId: "c", nonce: 1 });
    expect((await next("noOwner", performance.now())).message).toEqual({ t: "noOwner", nonce: 1 });
    port.postMessage({ t: "ping", v: BROKER_PROTOCOL, nonce: 2 });
    expect((await next("pong", performance.now())).message).toEqual({ t: "pong", nonce: 2 });
  });

  it("ignores a message that is not an object", async () => {
    const { port, seen, next } = connected();
    await next("instance", performance.now());
    port.postMessage(null);
    port.postMessage("connect");
    port.postMessage({ t: "ping", v: BROKER_PROTOCOL, nonce: 3 });
    await next("pong", performance.now());
    expect(seen).toEqual([]);
  });
});

describe("broker version rules", () => {
  it("reads only its supported version range", () => {
    expect(brokerVersionSupported(BROKER_PROTOCOL)).toBe(true);
    expect(brokerVersionSupported(undefined)).toBe(false);
    expect(brokerVersionSupported(BROKER_PROTOCOL + 1)).toBe(false);
    expect(brokerVersionSupported(0.5)).toBe(false);
  });

  it("names a mismatch only for disjoint or malformed ranges", () => {
    expect(brokerMismatchReason(MIN_BROKER_PROTOCOL, BROKER_PROTOCOL)).toBeNull();
    expect(brokerMismatchReason(MIN_BROKER_PROTOCOL, BROKER_PROTOCOL + 3)).toBeNull();
    expect(brokerMismatchReason(BROKER_PROTOCOL + 1, BROKER_PROTOCOL + 2)).toMatch(/broker/u);
    expect(brokerMismatchReason(3, 2)).not.toBeNull();
    expect(brokerMismatchReason(undefined, BROKER_PROTOCOL)).not.toBeNull();
  });
});

/**
 * A broker whose host lock for `db` is held, with one registered owner, and client ports to it.
 * Every `client` connection the owner is handed is recorded, with what arrives on it.
 */
async function withOwner(gate: () => Promise<void> = () => Promise.resolve()) {
  const broker = new Broker({
    query: async () => {
      await gate();
      return { held: [{ name: hostLockName("db"), clientId: "holder" }] };
    },
  });
  const owner = new MessageChannel();
  const clients: Array<{ readonly clientId: string; readonly seen: unknown[] }> = [];
  let registered!: () => void;
  const acknowledged = new Promise<void>((resolve) => {
    registered = resolve;
  });
  owner.port2.onmessage = (event: MessageEvent) => {
    const message = event.data as BrokerMessage;
    if (message.t === "registrationAck") registered();
    if (message.t !== "client") return;
    const connection = { clientId: message.clientId, seen: [] as unknown[] };
    clients.push(connection);
    message.port.onmessage = (inner: MessageEvent) => {
      connection.seen.push(inner.data);
    };
    cleanups.push(() => {
      message.port.close();
    });
  };
  cleanups.push(() => {
    owner.port1.close();
    owner.port2.close();
  });
  broker.accept(owner.port1);
  owner.port2.postMessage({
    t: "register",
    v: BROKER_PROTOCOL,
    instance: broker.instance,
    db: "db",
    ownerId: "owner-1",
    protocol: 1,
    build: "test",
    lockHolder: "holder",
  } satisfies BrokerMessage);
  await acknowledged;

  /** A real client port to the broker, recording what it is sent. */
  const client = () => {
    const { port1, port2 } = new MessageChannel();
    const seen: BrokerMessage[] = [];
    port2.onmessage = (event: MessageEvent) => {
      seen.push(event.data as BrokerMessage);
    };
    cleanups.push(() => {
      for (const message of seen) if (message.t === "port") message.port.close();
      port1.close();
      port2.close();
    });
    broker.accept(port1);
    return { port: port2, seen };
  };

  /**
   * A client port the broker cannot answer on: posting a `port` throws (`throws`, a closed tab),
   * or the answer is lost (`drops`). The test delivers its messages to the broker directly.
   */
  const brokenClient = (mode: "throws" | "drops") => {
    const answers: BrokerMessage[] = [];
    const port = {
      onmessage: null as ((event: MessageEvent) => void) | null,
      postMessage(message: BrokerMessage, transfer?: Transferable[]) {
        if (message.t !== "port") return;
        if (mode === "throws") throw new DOMException("detached", "DataCloneError");
        answers.push(message);
        // Lost in transit: the transferred end is never delivered.
        for (const end of transfer ?? []) (end as MessagePort).close();
      },
    };
    broker.accept(port as unknown as MessagePort);
    const send = (message: BrokerMessage) => {
      port.onmessage?.({ data: message } as MessageEvent);
    };
    return { send, answers };
  };

  return { broker, clients, client, brokenClient };
}

const connect = (nonce: number) =>
  ({ t: "connect", v: BROKER_PROTOCOL, db: "db", clientId: "c", nonce }) satisfies BrokerMessage;

/** Polls until `condition()` holds or throws after `timeoutMs` (avoids fixed-sleep flakes). */
const waitFor = async (condition: () => boolean, timeoutMs = 1_000) => {
  const deadline = performance.now() + timeoutMs;
  while (!condition()) {
    if (performance.now() >= deadline) throw new Error("Condition did not settle in time");
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
};

/** Lets any unexpected duplicate message arrive before asserting absence. */
const settle = async (ms = 30) => {
  await new Promise((resolve) => setTimeout(resolve, ms));
};

describe("broker connect retries (TLA-ts broker counterexample)", () => {
  it("does not remember a port it failed to send, and serves the retry on a fresh port", async () => {
    const { broker, clients, client, brokenClient } = await withOwner();
    const dead = brokenClient("throws");
    dead.send(connect(1));
    await waitFor(() => clients[0]?.seen.length === 1);
    // The owner was handed one end; the other could not reach the client and was closed with a
    // `bye`, so the owner ends that connection instead of waiting for a hello forever.
    expect(clients).toHaveLength(1);
    expect(clients[0]?.seen).toEqual([{ t: "bye" }]);
    // The client's retry of the same request, on a fresh port, gets a port.
    const fresh = client();
    fresh.port.postMessage(connect(1));
    // The two ends travel on two ports, in no order.
    await waitFor(() => fresh.seen.some((message) => message.t === "port") && clients.length === 2);
    expect(fresh.seen.filter((message) => message.t === "port")).toHaveLength(1);
    expect(clients).toHaveLength(2);
    expect(clients[1]?.seen).toEqual([]);
    expect(broker.duplicates).toBe(0);
  });

  it("serves a fresh-port retry whose first port answer was lost", async () => {
    const { broker, clients, client, brokenClient } = await withOwner();
    const first = brokenClient("drops");
    first.send(connect(1));
    await waitFor(() => first.answers.length === 1);
    expect(first.answers.map((message) => message.t)).toEqual(["port"]);
    expect(clients).toHaveLength(1);
    // Attempt 3+: the connector asks again on a fresh port with the same nonce.
    const fresh = client();
    fresh.port.postMessage(connect(1));
    // The two ends travel on two ports, in no order.
    await waitFor(() => fresh.seen.some((message) => message.t === "port") && clients.length === 2);
    expect(fresh.seen.filter((message) => message.t === "port")).toHaveLength(1);
    expect(clients).toHaveLength(2);
    expect(broker.duplicates).toBe(1);
    // A duplicate on the port that got the answer is still dropped: no third connection.
    fresh.port.postMessage(connect(1));
    first.send(connect(1));
    await waitFor(() => broker.duplicates === 3);
    await settle();
    expect(fresh.seen.filter((message) => message.t === "port")).toHaveLength(1);
    expect(first.answers).toHaveLength(1);
    expect(clients).toHaveLength(2);
    expect(broker.duplicates).toBe(3);
  });

  it("drops a same-port duplicate without a second connection", async () => {
    const { broker, clients, client } = await withOwner();
    const c = client();
    c.port.postMessage(connect(1));
    c.port.postMessage(connect(1)); // while the first is pending
    await waitFor(() => c.seen.some((message) => message.t === "port") && broker.duplicates === 1);
    c.port.postMessage(connect(1)); // after it got a port
    await waitFor(() => broker.duplicates === 2);
    await settle();
    expect(c.seen.filter((message) => message.t === "port")).toHaveLength(1);
    expect(clients).toHaveLength(1);
    expect(broker.duplicates).toBe(2);
  });

  it("drops a fresh-port duplicate while the first is still being answered", async () => {
    let held = false;
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    // Hold the lock query, so the first request is pending when the retry arrives.
    const { broker, clients, client } = await withOwner(() => (held ? gate : Promise.resolve()));
    held = true;
    const first = client();
    const fresh = client();
    first.port.postMessage(connect(1));
    await waitFor(() => broker.heldPorts === 1);
    fresh.port.postMessage(connect(1));
    await waitFor(() => broker.duplicates === 1);
    expect(broker.duplicates).toBe(1);
    release();
    await waitFor(() => [...first.seen, ...fresh.seen].some((message) => message.t === "port"));
    await settle();
    expect([...first.seen, ...fresh.seen].filter((message) => message.t === "port")).toHaveLength(
      1,
    );
    expect(clients).toHaveLength(1);
    expect(broker.duplicates).toBe(1);
  });

  it("releases client ports once a port is delivered", async () => {
    const { broker, clients, client } = await withOwner();
    const ports = Array.from({ length: 300 }, () => client());
    for (const [i, c] of ports.entries()) c.port.postMessage(connect(100 + i));
    await waitFor(() => clients.length === ports.length);
    await settle();
    for (const c of ports) expect(c.seen.filter((message) => message.t === "port")).toHaveLength(1);
    expect(broker.heldPorts).toBe(0);
  });

  it("bounds held waiter ports per database when no owner is available", async () => {
    const broker = new Broker({ query: () => Promise.resolve({ held: [] }) });
    const ports = Array.from({ length: 300 }, () => {
      const { port1, port2 } = new MessageChannel();
      const seen: BrokerMessage[] = [];
      port2.onmessage = (event: MessageEvent) => {
        seen.push(event.data as BrokerMessage);
      };
      cleanups.push(() => {
        port1.close();
        port2.close();
      });
      broker.accept(port1);
      return { port: port2, seen };
    });
    for (const [i, c] of ports.entries()) {
      c.port.postMessage({
        t: "connect",
        v: BROKER_PROTOCOL,
        db: "db",
        clientId: `waiter-${String(i)}`,
        nonce: 1,
      } satisfies BrokerMessage);
    }
    await waitFor(() => ports.every((c) => c.seen.some((message) => message.t === "noOwner")));
    expect(broker.heldPorts).toBe(256);
  });
});
