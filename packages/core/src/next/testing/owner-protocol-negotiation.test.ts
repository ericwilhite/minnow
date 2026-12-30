/**
 * Protocol range and capability negotiation (protocol.ts "Version skew"): the owner serves the
 * highest version both ranges hold, intersects capabilities, and refuses only disjoint ranges.
 */
import { describe, expect, it } from "vitest";
import { ProtocolClient } from "../owner/client.js";
import { compareProtocolRanges } from "../owner/election.js";
import { ConnectionRefusedError } from "../owner/errors.js";
import {
  MIN_PROTOCOL_VERSION,
  PROTOCOL_CAPABILITIES,
  PROTOCOL_VERSION,
  ProtocolError,
  helloProtocolRange,
  negotiateCapabilities,
  negotiateProtocol,
  type Hello,
  type OwnerMessage,
} from "../owner/protocol.js";
import type { ServerPort } from "../owner/server.js";
import { cleanups, harness, raw } from "./owner-harness.js";

const V = PROTOCOL_VERSION;

const hello = (extra: Partial<Hello> = {}): Hello => ({
  t: "hello",
  databaseId: null,
  protocol: V,
  build: "x",
  clientId: "a".repeat(32),
  livenessLock: "",
  previousOwnerId: null,
  generation: 1,
  ...extra,
});

/** Delivers one hello on a hand-driven port and returns every reply. */
function handshake(server: ReturnType<typeof harness>["server"], message: unknown): OwnerMessage[] {
  const seen: OwnerMessage[] = [];
  const port: ServerPort = {
    onmessage: null,
    postMessage: (reply) => seen.push(reply as OwnerMessage),
  };
  server.accept(port);
  port.onmessage?.({ data: message } as MessageEvent);
  return seen;
}

async function connectClient(
  server: ReturnType<typeof harness>["server"],
  client: ProtocolClient,
): Promise<void> {
  const { port1, port2 } = new MessageChannel();
  server.accept(port1);
  cleanups.push(() => {
    client.close();
    port1.close();
    port2.close();
  });
  await client.connect(port2);
}

describe("negotiation rules", () => {
  it("this build speaks one version and no capabilities at 1.0", () => {
    expect(MIN_PROTOCOL_VERSION).toBe(PROTOCOL_VERSION);
    expect(PROTOCOL_CAPABILITIES).toEqual([]);
    expect(Object.isFrozen(PROTOCOL_CAPABILITIES)).toBe(true);
  });

  it("picks the highest common version, or null for disjoint ranges", () => {
    expect(negotiateProtocol({ min: 12, max: 12 }, { min: 12, max: 12 })).toBe(12);
    expect(negotiateProtocol({ min: 12, max: 14 }, { min: 11, max: 13 })).toBe(13);
    expect(negotiateProtocol({ min: 10, max: 12 }, { min: 12, max: 15 })).toBe(12);
    expect(negotiateProtocol({ min: 13, max: 14 }, { min: 11, max: 12 })).toBeNull();
    expect(negotiateProtocol({ min: 9, max: 11 }, { min: 12, max: 12 })).toBeNull();
  });

  it("reads a legacy hello as the single version it names", () => {
    expect(helloProtocolRange(hello())).toEqual({ min: V, max: V });
    expect(helloProtocolRange(hello({ minProtocol: V - 2, maxProtocol: V }))).toEqual({
      min: V - 2,
      max: V,
    });
  });

  it.each([
    ["min above max", { minProtocol: V + 1, maxProtocol: V }],
    ["protocol outside the range", { protocol: V + 3, minProtocol: V, maxProtocol: V + 1 }],
    ["a fractional bound", { minProtocol: 1.5 }],
    ["a zero bound", { minProtocol: 0 }],
    ["a string protocol", { protocol: "12" as unknown as number }],
  ])("refuses a malformed range: %s", (_name, extra) => {
    expect(() => helloProtocolRange(hello(extra))).toThrow(ProtocolError);
  });

  it("intersects capabilities in the owner's order, once each", () => {
    expect(negotiateCapabilities(["a", "b", "c"], ["c", "x", "a", "a"])).toEqual(["a", "c"]);
    expect(negotiateCapabilities(["a"], undefined)).toEqual([]);
    expect(negotiateCapabilities([], ["a"])).toEqual([]);
    expect(() => negotiateCapabilities(["a"], "a")).toThrow(ProtocolError);
    expect(() => negotiateCapabilities(["a"], [1])).toThrow(ProtocolError);
  });

  it("relates ranges: overlap is compatible, otherwise the newer side is named", () => {
    expect(compareProtocolRanges({ min: 12, max: 13 }, { min: 12, max: 12 })).toBe("compatible");
    expect(compareProtocolRanges({ min: 13, max: 14 }, { min: 11, max: 12 })).toBe("clientNewer");
    expect(compareProtocolRanges({ min: 9, max: 11 }, { min: 12, max: 12 })).toBe("clientOlder");
  });
});

describe("handshake negotiation", () => {
  it("welcomes identical versions at that version (the default build)", async () => {
    const { server } = harness();
    const port = raw(server);
    expect(port.replies[0]).toMatchObject({ t: "welcome", protocol: V, capabilities: [] });
    const client = new ProtocolClient();
    expect(client.negotiatedProtocol).toBeNull();
    await connectClient(server, client);
    expect(client.negotiatedProtocol).toBe(V);
    expect(client.negotiatedCapabilities).toEqual([]);
    expect(await client.query("SELECT 1")).toBeDefined();
  });

  it("sends its range and capabilities in hello", async () => {
    const client = new ProtocolClient({
      protocol: V + 1,
      minProtocol: V,
      capabilities: ["a"],
    });
    const { port1, port2 } = new MessageChannel();
    const sent = new Promise<unknown>((resolve) => {
      port1.onmessage = (event: MessageEvent) => {
        resolve(event.data);
      };
    });
    const connecting = client.connect(port2);
    connecting.catch(() => undefined);
    expect(await sent).toMatchObject({
      t: "hello",
      protocol: V + 1,
      minProtocol: V,
      maxProtocol: V + 1,
      capabilities: ["a"],
    });
    client.close();
    port1.close();
    port2.close();
  });

  it("negotiates the highest common version and the capability intersection", async () => {
    const { server } = harness({ protocol: V + 2, minProtocol: V, capabilities: ["a", "b", "c"] });
    const client = new ProtocolClient({
      protocol: V + 1,
      minProtocol: V - 1,
      capabilities: ["c", "x", "a"],
    });
    await connectClient(server, client);
    expect(client.negotiatedProtocol).toBe(V + 1);
    expect(client.negotiatedCapabilities).toEqual(["c", "a"]);
    expect(await client.query("SELECT 1")).toBeDefined();
    // The owner's side, on a hand-driven hello with the same offer.
    const seen = handshake(
      server,
      hello({
        clientId: "b".repeat(32),
        protocol: V + 1,
        minProtocol: V - 1,
        maxProtocol: V + 1,
        capabilities: ["c", "x", "a"],
      }),
    );
    expect(seen[0]).toMatchObject({ t: "welcome", protocol: V + 1, capabilities: ["a", "c"] });
  });

  it("a newer client range overlapping an older owner settles on the owner's newest", async () => {
    const { server } = harness();
    const client = new ProtocolClient({ protocol: V + 3, minProtocol: V });
    await connectClient(server, client);
    expect(client.negotiatedProtocol).toBe(V);
    expect(client.connected).toBe(true);
  });

  it("serves a legacy hello without a range or capabilities", () => {
    const { server } = harness({ protocol: V + 1, minProtocol: V, capabilities: ["a"] });
    const seen = handshake(server, hello());
    expect(seen).toHaveLength(1);
    expect(seen[0]).toMatchObject({ t: "welcome", protocol: V, capabilities: [] });
  });

  it.each([
    ["client newer", { protocol: V, minProtocol: V }, { protocol: V + 2, minProtocol: V + 1 }],
    ["client older", { protocol: V + 2, minProtocol: V + 1 }, { protocol: V, minProtocol: V }],
  ])("refuses disjoint ranges (%s) with the owner's range", async (_name, owner, offer) => {
    const { server } = harness(owner);
    const seen = handshake(
      server,
      hello({
        protocol: offer.protocol,
        minProtocol: offer.minProtocol,
        maxProtocol: offer.protocol,
      }),
    );
    expect(seen).toEqual([
      {
        t: "refused",
        reason: "version",
        ownerProtocol: owner.protocol,
        ownerMinProtocol: owner.minProtocol,
        ownerBuild: "test",
      },
    ]);
    const client = new ProtocolClient(offer);
    const { port1, port2 } = new MessageChannel();
    server.accept(port1);
    cleanups.push(() => {
      client.close();
      port1.close();
      port2.close();
    });
    const refused = await client.connect(port2).catch((error: unknown) => error);
    expect(refused).toBeInstanceOf(ConnectionRefusedError);
    expect(refused).toMatchObject({ reason: "version", ownerProtocol: owner.protocol });
    expect(client.connected).toBe(false);
    expect(client.negotiatedProtocol).toBeNull();
  });

  it.each([
    ["this build's client at that owner", { protocol: 12 }, {}],
    ["that client at this build's owner", {}, { protocol: 12 }],
  ])("never pairs with a build that does not count live results: %s", async (_, owner, page) => {
    const { server } = harness(owner);
    const client = new ProtocolClient(page);
    // Paired, a live query would wait for a size that never comes.
    await expect(connectClient(server, client)).rejects.toMatchObject({ reason: "version" });
    expect(client.connected).toBe(false);
  });

  it("answers a malformed range with a protocol diagnostic, never a welcome", () => {
    const { server } = harness();
    const seen = handshake(server, hello({ minProtocol: V + 1, maxProtocol: V }));
    expect(seen).toHaveLength(1);
    expect(seen[0]).toMatchObject({ t: "diagnostic", context: "protocol" });
    expect(JSON.stringify(seen[0])).toContain("minProtocol");
    const caps = handshake(server, hello({ capabilities: "a" as unknown as string[] }));
    expect(caps).toHaveLength(1);
    expect(caps[0]).toMatchObject({ t: "diagnostic", context: "protocol" });
  });

  it("the client rejects a welcome outside the range it offered", async () => {
    const client = new ProtocolClient({ protocol: V + 1, minProtocol: V });
    const { port1, port2 } = new MessageChannel();
    port1.onmessage = (event: MessageEvent) => {
      if ((event.data as { t: string }).t !== "hello") return;
      port1.postMessage({
        t: "welcome",
        databaseId: 1n,
        protocol: V + 2,
        build: "x",
        ownerId: "o",
        epoch: 1,
        durability: "strict",
        limits: { maxOutstanding: 1, retryWindowMs: 1, frameBytes: 1, aliveIntervalMs: 1 },
        lockHolder: null,
      });
    };
    cleanups.push(() => {
      client.close();
      port1.close();
      port2.close();
    });
    await expect(client.connect(port2)).rejects.toThrow(`outside [${String(V)}, ${String(V + 1)}]`);
    expect(client.negotiatedProtocol).toBeNull();
  });

  it("the client keeps only capabilities it offered", async () => {
    const client = new ProtocolClient({ capabilities: ["a"] });
    const { port1, port2 } = new MessageChannel();
    port1.onmessage = (event: MessageEvent) => {
      if ((event.data as { t: string }).t !== "hello") return;
      port1.postMessage({
        t: "welcome",
        databaseId: 1n,
        protocol: V,
        capabilities: ["a", "unoffered"],
        build: "x",
        ownerId: "o",
        epoch: 1,
        durability: "strict",
        limits: { maxOutstanding: 1, retryWindowMs: 1, frameBytes: 1, aliveIntervalMs: 1 },
        lockHolder: null,
      });
    };
    cleanups.push(() => {
      client.close();
      port1.close();
      port2.close();
    });
    await client.connect(port2);
    expect(client.negotiatedCapabilities).toEqual(["a"]);
  });

  it("refuses an inverted range at construction", () => {
    expect(() => new ProtocolClient({ protocol: V, minProtocol: V + 1 })).toThrow(RangeError);
  });
});
