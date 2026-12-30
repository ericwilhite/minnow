import { describe, expect, it, vi } from "vitest";
import { MemoryOpfs } from "../../testing/opfs-shim.js";
import { createIndexedDbBackend } from "./indexeddb.js";
import { createOpfsBackend } from "./opfs.js";
import {
  ensureOriginPersistence,
  estimatedRoom,
  OriginPersistenceRequiredError,
} from "./persistence.js";
import { simIndexedDb } from "./sim-idb.js";
import { SimDisk, SimLocks } from "./sim-disk.js";

describe("ensureOriginPersistence (1.0)", () => {
  it("validates policies and reports an unavailable host without prompting", async () => {
    await expect(ensureOriginPersistence("invalid" as never, undefined)).rejects.toThrow(TypeError);
    await expect(ensureOriginPersistence("invalid" as never, undefined)).rejects.toThrow(
      "Unknown origin persistence policy",
    );
    await expect(ensureOriginPersistence("best-effort", undefined)).resolves.toEqual({
      policy: "best-effort",
      persisted: false,
      requested: false,
      reason: "unsupported",
    });
    await expect(ensureOriginPersistence("request", {})).resolves.toEqual({
      policy: "request",
      persisted: false,
      requested: false,
      reason: "unsupported",
    });
  });

  it("distinguishes optional status, request, and capability failures", async () => {
    const statusFailure = new Error("status blocked");
    await expect(
      ensureOriginPersistence("request", {
        persisted: async () => {
          throw statusFailure;
        },
      }),
    ).resolves.toEqual({
      policy: "request",
      persisted: false,
      requested: false,
      reason: "unavailable",
    });
    await expect(
      ensureOriginPersistence("required", {
        persisted: async () => {
          throw statusFailure;
        },
      }),
    ).rejects.toMatchObject({
      name: "OriginPersistenceRequiredError",
      code: "MINNOW_ORIGIN_PERSISTENCE_REQUIRED",
      cause: statusFailure,
    });

    await expect(
      ensureOriginPersistence("request", { persisted: async () => false }),
    ).resolves.toEqual({
      policy: "request",
      persisted: false,
      requested: false,
      reason: "unsupported",
    });
    await expect(
      ensureOriginPersistence("required", { persisted: async () => false }),
    ).rejects.toThrow("cannot request");

    await expect(
      ensureOriginPersistence("request", {
        persisted: async () => false,
        persist: async () => {
          throw new Error("prompt blocked");
        },
      }),
    ).resolves.toEqual({
      policy: "request",
      persisted: false,
      requested: true,
      reason: "unavailable",
    });
  });

  it("does not prompt under best-effort policy", async () => {
    const persist = vi.fn(async () => true);
    await expect(
      ensureOriginPersistence("best-effort", {
        persisted: async () => false,
        persist,
      }),
    ).resolves.toEqual({
      policy: "best-effort",
      persisted: false,
      requested: false,
      reason: "denied",
    });
    expect(persist).not.toHaveBeenCalled();
  });

  it("does not prompt when protection already exists", async () => {
    const persist = vi.fn(async () => true);
    await expect(
      ensureOriginPersistence("required", {
        persisted: async () => true,
        persist,
      }),
    ).resolves.toEqual({
      policy: "required",
      persisted: true,
      requested: false,
      reason: "already-persisted",
    });
    expect(persist).not.toHaveBeenCalled();
  });

  it("reports a granted request (and defaults policy to request)", async () => {
    await expect(
      ensureOriginPersistence(undefined, {
        persisted: async () => false,
        persist: async () => true,
      }),
    ).resolves.toEqual({
      policy: "request",
      persisted: true,
      requested: true,
      reason: "granted",
    });
  });

  it("reports a denied optional request without claiming protection", async () => {
    await expect(
      ensureOriginPersistence("request", {
        persisted: async () => false,
        persist: async () => false,
      }),
    ).resolves.toEqual({
      policy: "request",
      persisted: false,
      requested: true,
      reason: "denied",
    });
  });

  it("fails closed when required protection is unsupported or denied", async () => {
    await expect(ensureOriginPersistence("required", undefined)).rejects.toBeInstanceOf(
      OriginPersistenceRequiredError,
    );
    await expect(
      ensureOriginPersistence("required", {
        persisted: async () => false,
        persist: async () => false,
      }),
    ).rejects.toThrow("denied");
  });

  it("keeps API failures observable to required callers", async () => {
    const cause = new DOMException("blocked", "SecurityError");
    await expect(
      ensureOriginPersistence("required", {
        persisted: async () => false,
        persist: async () => {
          throw cause;
        },
      }),
    ).rejects.toMatchObject({ cause });
  });
});

describe("estimatedRoom", () => {
  it("is what the quota leaves, or null where the platform does not say", async () => {
    const says = (estimate: { readonly quota?: number; readonly usage?: number }) =>
      estimatedRoom({ estimate: () => Promise.resolve(estimate) });
    expect(await says({ quota: 100, usage: 30 })).toBe(70);
    expect(await says({ quota: 100, usage: 130 })).toBe(0);
    expect(await says({ quota: 100 })).toBe(null);
    expect(await says({ usage: 30 })).toBe(null);
    expect(await estimatedRoom({})).toBe(null);
    expect(await estimatedRoom({ estimate: () => Promise.reject(new Error("blocked")) })).toBe(
      null,
    );
  });

  it("is what the browser's stores pass on", async () => {
    const locks = new SimLocks();
    const backends = [
      createIndexedDbBackend({ name: "room", locks, database: () => simIndexedDb(new SimDisk()) }),
      createOpfsBackend({ name: "room", locks, directory: new MemoryOpfs().root }),
    ];
    for (const backend of backends) {
      const lease = await backend.acquire();
      const session = await backend.open(lease);
      vi.stubGlobal("navigator", {
        storage: { estimate: () => Promise.resolve({ quota: 100, usage: 30 }) },
      });
      try {
        expect(await session.estimateRoom?.()).toBe(70);
      } finally {
        vi.unstubAllGlobals();
        await session.close();
        await lease.release();
      }
    }
  });
});
