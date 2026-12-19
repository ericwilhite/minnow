/**
 * The real worker boot path (`startNativeOwnerHost`, what native-worker.ts runs) speaks its own
 * build's whole protocol range, `[MIN_PROTOCOL_VERSION, PROTOCOL_VERSION]`, whatever the page sent
 * in its settings. 1.0 speaks one version, so this file gives the build a two-version range
 * (`MIN_PROTOCOL_VERSION` one below `PROTOCOL_VERSION`) to make a collapse to one version visible:
 * an older tab inside the range must still negotiate, and the owner must announce the range.
 */
import { afterEach, describe, expect, it, vi } from "vitest";
import { MemoryBackend } from "../storage/memory-store.js";
import { FakeLockRegistry } from "./fake-locks.js";
import { ProtocolClient } from "../owner/client.js";
import { skewChannelName, type SkewSignal } from "../owner/election.js";
import type { OwnerHost, OwnerHostInit } from "../owner/host.js";
import { startNativeOwnerHost } from "../owner/native-boot.js";
import { MIN_PROTOCOL_VERSION, PROTOCOL_VERSION } from "../owner/protocol.js";
import { webLocks } from "../owner/web-locks.js";

vi.mock("../owner/protocol.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../owner/protocol.js")>();
  return { ...actual, MIN_PROTOCOL_VERSION: actual.PROTOCOL_VERSION - 1 };
});

const V = PROTOCOL_VERSION;
const cleanups: Array<() => void | Promise<void>> = [];
afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});

/** Boots the native owner for `database` with the page's `settings`; collects its announcements. */
async function boot(
  database: string,
  settings: Readonly<Record<string, unknown>>,
): Promise<{ readonly host: OwnerHost; readonly announced: Promise<SkewSignal> }> {
  const registry = new FakeLockRegistry();
  const locks = registry.context();
  const channel = new BroadcastChannel(skewChannelName(database));
  const announced = new Promise<SkewSignal>((resolve) => {
    channel.onmessage = (event: MessageEvent) => {
      if ((event.data as SkewSignal).t === "owner") resolve(event.data as SkewSignal);
    };
  });
  const page = new MessageChannel();
  const init: OwnerHostInit = {
    t: "minnow:host",
    database,
    build: "test",
    clientPort: page.port2,
    brokerPort: null,
    settings,
  };
  const host = await startNativeOwnerHost(
    init,
    (name) => new MemoryBackend({ locks: webLocks(locks), name: `mem:${name}` }),
    {},
    { locks, post: () => undefined },
  );
  cleanups.push(async () => {
    channel.close();
    page.port1.close();
    page.port2.close();
    await host.stop("closing", true);
  });
  return { host, announced };
}

/** Connects a client speaking `[minProtocol, protocol]` to `host`; resolves the version agreed. */
async function negotiate(host: OwnerHost, minProtocol: number, protocol: number) {
  const client = new ProtocolClient({ protocol, minProtocol });
  const { port1, port2 } = new MessageChannel();
  host.server.accept(port1);
  cleanups.push(() => {
    client.close();
    port1.close();
    port2.close();
  });
  await client.connect(port2);
  expect(await client.query("SELECT 1")).toBeDefined();
  return client.negotiatedProtocol;
}

describe("the native worker boot path speaks its build's whole range", () => {
  it("this file's build has a two-version range", () => {
    expect(MIN_PROTOCOL_VERSION).toBe(V - 1);
  });

  it.each([
    ["no protocol settings (an older page)", {}],
    ["only the page's protocol (a page that sent no range)", { protocol: V }],
    [
      "another build's range (a page of a different deploy)",
      { protocol: V + 3, minProtocol: V + 2 },
    ],
    ["this build's range, as the connector sends it", { protocol: V, minProtocol: V - 1 }],
  ] as ReadonlyArray<readonly [string, Readonly<Record<string, number>>]>)(
    "with %s, it negotiates with older and newer tabs in its range",
    async (label, settings) => {
      const { host, announced } = await boot(`native-range-${label.length.toString()}`, settings);
      // Its startup announcement carries the range, so an overlapping tab is not superseded.
      expect(await announced).toMatchObject({ t: "owner", protocol: V, minProtocol: V - 1 });
      // An older tab that speaks only the oldest version, a tab of this build, and a newer tab
      // whose range reaches back to this build's newest.
      expect(await negotiate(host, V - 1, V - 1)).toBe(V - 1);
      expect(await negotiate(host, V - 1, V)).toBe(V);
      expect(await negotiate(host, V, V + 1)).toBe(V);
    },
  );

  it("answers whoOwns with its whole range", async () => {
    const { announced } = await boot("native-range-who", {});
    await announced;
    const asking = new BroadcastChannel(skewChannelName("native-range-who"));
    cleanups.push(() => {
      asking.close();
    });
    const answer = new Promise<SkewSignal>((resolve) => {
      asking.onmessage = (event: MessageEvent) => {
        if ((event.data as SkewSignal).t === "owner") resolve(event.data as SkewSignal);
      };
    });
    asking.postMessage({ t: "whoOwns", protocol: V - 1 } satisfies SkewSignal);
    expect(await answer).toMatchObject({ t: "owner", protocol: V, minProtocol: V - 1 });
  });
});
