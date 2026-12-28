/**
 * Connection attempts that end without this page hosting: discovery that times out, a host lock
 * granted too late, and a phone page hidden before it could host. None may leave a worker or a
 * lock behind, or start an owner in a page that may not have one.
 */
import { afterEach, expect, it, vi } from "vitest";
import { FakeLockRegistry } from "./fake-locks.js";
import { connectNativeWorkerClient } from "../owner/client-worker-connect.js";
import { hostLockName } from "../owner/election.js";
import { webLocks, type WebLockManager } from "../owner/web-locks.js";

const cleanups: Array<() => void> = [];
afterEach(() => {
  for (const cleanup of cleanups.splice(0).reverse()) cleanup();
});
/** Longer than stepping down an owner that had started may take (election.ts `STEP_DOWN_BOUND_MS`). */
const settled = { timeout: 4_500, interval: 50 };
const pause = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

/** Locks that take `ms` to answer a request. */
function slowLocks(registry: FakeLockRegistry, ms: number): WebLockManager {
  const own = registry.context();
  return {
    query: () => own.query(),
    request: async (name, options, callback) => {
      await pause(ms);
      return own.request(name, options, callback);
    },
  };
}

function page(options: {
  readonly locks: WebLockManager;
  readonly lifecycleTarget?: Window & typeof globalThis;
  readonly visible?: () => boolean;
  readonly mobile?: boolean;
  readonly brokerBoundMs?: number;
  /** The broker says that no owner exists, this long after it was asked. Absent: it says nothing. */
  readonly noOwnerAfterMs?: number;
}) {
  const live = new Set<object>();
  const hosted: unknown[] = [];
  const platform = { mobile: options.mobile ?? false };
  const client = connectNativeWorkerClient({
    database: "discovery",
    locks: options.locks,
    context: () => ({
      kind: "page",
      visible: options.visible?.() ?? true,
      platform,
      superseded: false,
    }),
    platform,
    lifecycleTarget: options.lifecycleTarget ?? null,
    announcements: false,
    ...(options.brokerBoundMs === undefined ? {} : { brokerBoundMs: options.brokerBoundMs }),
    openBroker: () => {
      const { port1, port2 } = new MessageChannel();
      port1.onmessage = (event: MessageEvent) => {
        const message = event.data as { readonly t: string; readonly nonce: number };
        if (message.t === "connect" && options.noOwnerAfterMs !== undefined)
          setTimeout(() => {
            port1.postMessage({ t: "noOwner", nonce: message.nonce });
          }, options.noOwnerAfterMs);
      };
      cleanups.push(() => {
        port1.close();
        port2.close();
      });
      return port2;
    },
    createOwnerWorker: () => {
      const worker = {
        onmessage: null,
        onerror: null,
        postMessage: (message: unknown) => {
          hosted.push(message);
        },
        terminate: () => {
          live.delete(worker);
        },
      };
      live.add(worker);
      return worker as unknown as Worker;
    },
  });
  cleanups.push(() => {
    void client.close().catch(() => undefined);
  });
  return { client, live, hosted };
}

it("keeps no worker once discovery has failed", async () => {
  const registry = new FakeLockRegistry();
  await webLocks(registry.context()).request(hostLockName("discovery"), {});
  const { client, live } = page({ locks: registry.context(), brokerBoundMs: 50 });
  await expect(client.ready()).rejects.toThrow();
  await pause(150);
  await vi.waitFor(() => {
    expect(live.size).toBe(0);
  }, settled);
});

it("lets go of a host lock granted after the attempt ended", async () => {
  const registry = new FakeLockRegistry();
  const { client } = page({ locks: slowLocks(registry, 90), brokerBoundMs: 50 });
  await expect(client.ready()).rejects.toThrow();
  await pause(150);
  await client.close().catch(() => undefined);
  await vi.waitFor(() => {
    expect(registry.held(hostLockName("discovery"))).toBe(false);
  }, settled);
});

it.each(["freeze", "pagehide"])(
  "starts no owner in a page that gets %s meanwhile",
  async (type) => {
    const registry = new FakeLockRegistry();
    const lifecycleTarget = Object.assign(new EventTarget(), {
      document: Object.assign(new EventTarget(), { visibilityState: "visible" }),
    }) as unknown as Window & typeof globalThis;
    const { client, hosted } = page({
      locks: slowLocks(registry, 40),
      lifecycleTarget,
      noOwnerAfterMs: 0,
    });
    void client.ready().catch(() => undefined);
    await pause(10);
    (type === "freeze" ? lifecycleTarget.document : lifecycleTarget).dispatchEvent(new Event(type));
    await pause(200);
    expect(hosted).toEqual([]);
    expect(registry.held(hostLockName("discovery"))).toBe(false);
  },
);

it("starts no owner in a phone page hidden while it looked for one", async () => {
  let visible = true;
  const { client, hosted } = page({
    locks: new FakeLockRegistry().context(),
    mobile: true,
    visible: () => visible,
    noOwnerAfterMs: 20,
    brokerBoundMs: 300,
  });
  void client.ready().catch(() => undefined);
  visible = false;
  await pause(150);
  expect(hosted.filter((m) => (m as { t?: string }).t === "minnow:host")).toEqual([]);
});

it("lets go of the host lock when the app cannot say whether the page may host", async () => {
  const registry = new FakeLockRegistry();
  let asked = 0;
  const { client, hosted } = page({
    locks: registry.context(),
    visible: () => {
      if (asked++ > 0) throw new Error("no context");
      return true;
    },
  });
  await expect(client.ready()).rejects.toThrow();
  expect(hosted).toEqual([]);
  expect(registry.held(hostLockName("discovery"))).toBe(false);
});
