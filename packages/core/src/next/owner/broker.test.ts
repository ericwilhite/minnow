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
  it("reads only its range; legacy messages without v only where allowed", () => {
    expect(brokerVersionSupported(BROKER_PROTOCOL)).toBe(true);
    expect(brokerVersionSupported(undefined)).toBe(false);
    expect(brokerVersionSupported(undefined, true)).toBe(true);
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
