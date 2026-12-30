/**
 * What a shipped owner reports, and keeps room for, around the reopen of a snapshot import. While
 * the import replaces the store its health check is silent, because the import's own answer decides;
 * afterwards the reopened store is watched like any other.
 */
import { afterEach, expect, it, vi } from "vitest";
import type { AdmitOptions, Grant } from "../memory/governor.js";
import { ProtocolClient } from "../owner/client.js";
import { openOwner } from "../owner/native-boot.js";
import { ROOT_BANK_BYTES } from "../storage/root-memory.js";
import { METADATA_WORKSPACE_BYTES } from "../storage/metadata-journal.js";
import { FIXED_CACHE_BYTES } from "../storage/page-cache.js";
import type { WritePathImpl } from "../write/engine.js";
import { archive, backendFor, freshRows, MIB, seedOld } from "./import-outcome-support.js";

afterEach(() => {
  vi.restoreAllMocks();
});

async function target() {
  const backend = backendFor("OPFS");
  await seedOld(backend);
  const bytes = await archive(1);
  const owner = await openOwner({ backend, memoryLimitBytes: 64 * MIB });
  const pair = new MessageChannel();
  const client = new ProtocolClient();
  owner.accept(pair.port1);
  await client.connect(pair.port2);
  const close = async () => {
    client.close();
    try {
      await owner.close();
    } finally {
      pair.port1.close();
      pair.port2.close();
    }
  };
  return { backend, bytes, owner, client, close };
}

it("reports a reopened store that failed before its import ended, with no request to ask", async () => {
  const { bytes, owner, client, close } = await target();
  const reported = vi.spyOn(console, "error").mockImplementation(() => undefined);
  const failure = new Error("background flush failed");
  const engine = owner.engine as unknown as { installWritePath(path: WritePathImpl): void };
  const install = engine.installWritePath.bind(engine);
  engine.installWritePath = (path) => {
    install(path);
    // What a rejected background log write leaves behind.
    Object.defineProperty(path, "failure", { configurable: true, get: () => failure });
  };
  try {
    await client.importSnapshot(bytes);
    // The check runs on a timer, which many turns of the event loop can come before.
    await vi.waitFor(() => {
      expect(reported).toHaveBeenCalled();
    }, 5_000);
    expect(reported.mock.calls[0]).toEqual([
      "Native owner fatal storage/write-path failure; closing",
      failure,
    ]);
  } finally {
    await close().catch(() => undefined);
  }
});

it("reopens in exactly the room its startup asked for, the caches included", async () => {
  const { backend, bytes, owner, client, close } = await target();
  const g = owner.governor;
  const admit = g.admit.bind(g);
  let filler: Grant | undefined;
  g.admit = async (options: AdmitOptions): Promise<Grant> => {
    if (options.label !== "owner startup" || filler !== undefined) return admit(options);
    // Everything but the startup minimum is taken, and comes back once the store is open.
    const room = FIXED_CACHE_BYTES + ROOT_BANK_BYTES + METADATA_WORKSPACE_BYTES;
    filler = await admit({
      label: "filler",
      minimumBytes: g.usableCapacity(false) - g.usedBytes - room,
      spillable: false,
    });
    const startup = await admit(options);
    setTimeout(() => filler?.close(), 20);
    return startup;
  };
  try {
    await client.importSnapshot(bytes);
    expect(filler?.held, "the filler was there and went").toBe(0);
  } finally {
    await close();
  }
  expect(g.usedBytes).toBe(0);
  expect(await freshRows(backend, 64)).toEqual([[1]]);
});
