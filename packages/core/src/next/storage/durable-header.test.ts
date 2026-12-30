/**
 * Refusal precedence across every two-slot header family (durable-format.ts "PC2": a format from
 * another Minnow version is a format statement, never damage). When one slot holds a newer format
 * and the other is damaged, the store is refused as `DurableFormatError` in BOTH slot orders:
 * - root slots (`chooseRoot`), log header slots (`checkLogHeaderSlots`);
 * - the IndexedDB backend's root and log-header records, including a malformed record
 *   representation beside a newer one;
 * - the OPFS backend's root files, log header slots and epoch slots, and a sync handle that fails
 *   to open beside a file holding a newer format.
 * Each refusal leaves the stored bytes unchanged.
 */
import { IDBFactory, IDBKeyRange } from "fake-indexeddb";
import { describe, expect, it } from "vitest";
import { MemoryOpfs } from "../../testing/opfs-shim.js";
import {
  DURABLE_FORMATS,
  DURABLE_READER_VERSION,
  DURABLE_WRITER_VERSION,
  DurableFormatError,
} from "../durable-format.js";
import { xxHash32 } from "../hash/xxhash32.js";
import { LOG_HEADER_SLOT_BYTES, StoreCorruptionError } from "./contract.js";
import { checkLogHeaderSlots } from "./durable-header.js";
import { openIndexedDb } from "./idb-like.js";
import { createIndexedDbBackend } from "./indexeddb.js";
import { createOpfsBackend, EPOCH_SLOT_BYTES, type OpfsDirectoryLike } from "./opfs.js";
import { encodeOwnerIdentity } from "./owner-identity.js";
import { chooseRoot, encodeRootSlot } from "./root-slot.js";
import { SimLocks } from "./sim-disk.js";

(globalThis as { IDBKeyRange?: unknown }).IDBKeyRange ??= IDBKeyRange;

type Kind = "valid" | "future" | "corrupt";

/** A root slot: intact, from a newer reader, or intact-but-damaged (sequence zero). */
function rootSlot(kind: Kind, sequence = 1): Uint8Array {
  const bytes = encodeRootSlot(sequence, new Uint8Array([1, 2, 3]));
  const view = new DataView(bytes.buffer);
  if (kind === "future") view.setUint32(16, DURABLE_READER_VERSION + 1, true);
  if (kind === "corrupt") view.setUint32(4, 0, true);
  view.setUint32(bytes.length - 4, xxHash32(bytes, 0, 0, bytes.length - 4), true);
  return bytes;
}

/** A log header slot: intact, a newer header version, or reserved u53 bits set (damage). */
function logHeader(kind: Kind): Uint8Array {
  const bytes = new Uint8Array(LOG_HEADER_SLOT_BYTES);
  const view = new DataView(bytes.buffer);
  view.setUint32(0, DURABLE_FORMATS.logHeader.magic, true);
  view.setUint32(4, DURABLE_FORMATS.logHeader.version + (kind === "future" ? 1 : 0), true);
  view.setUint32(8, 7, true);
  view.setUint32(12, 1, true);
  if (kind === "corrupt") view.setUint32(16, 0x8000_0000, true);
  view.setUint32(48, xxHash32(bytes, 0, 0, 48), true);
  return bytes;
}

/** An epoch identity slot: intact, a newer reader capability, or a malformed counter pair. */
function epochSlot(kind: Kind): Uint8Array {
  return encodeOwnerIdentity({
    epoch: kind === "corrupt" ? 2 : 1,
    generation: 1,
    reader: DURABLE_READER_VERSION + (kind === "future" ? 1 : 0),
    writer: DURABLE_WRITER_VERSION,
  });
}

const ORDERS = [
  ["corrupt", "future"],
  ["future", "corrupt"],
] as const;

async function rejection(promise: Promise<unknown>): Promise<unknown> {
  try {
    await promise;
  } catch (error) {
    return error;
  }
  throw new Error("Expected a rejection");
}

describe("two-slot readers", () => {
  it("prefer a newer root format over a damaged sibling in both slot orders", () => {
    for (const [first, second] of ORDERS) {
      for (const borrow of [false, true])
        expect(() => chooseRoot(rootSlot(first, 1), rootSlot(second, 2), borrow)).toThrow(
          DurableFormatError,
        );
    }
    // Damage alone is still damage, and a valid sibling still wins over a torn slot.
    expect(() => chooseRoot(rootSlot("corrupt"), rootSlot("valid"))).toThrow(StoreCorruptionError);
    expect(() => chooseRoot(rootSlot("valid"), rootSlot("corrupt"))).toThrow(StoreCorruptionError);
    expect(chooseRoot(rootSlot("valid", 2), new Uint8Array([1])).current?.sequence).toBe(2);
  });

  it("prefer a newer log header over a damaged sibling in both slot orders", () => {
    class CustomDamage extends Error {
      readonly code = "CUSTOM_DAMAGE";
    }
    for (const [first, second] of ORDERS) {
      expect(() => checkLogHeaderSlots([logHeader(first), logHeader(second)])).toThrow(
        DurableFormatError,
      );
      expect(() =>
        checkLogHeaderSlots([logHeader(first), logHeader(second)], CustomDamage),
      ).toThrow(DurableFormatError);
    }
    expect(() => checkLogHeaderSlots([logHeader("corrupt"), logHeader("valid")])).toThrow(
      StoreCorruptionError,
    );
    expect(() => checkLogHeaderSlots([logHeader("valid"), null])).not.toThrow();
  });
});

// ---------------------------------------------------------------------------------------------
// IndexedDB records.
// ---------------------------------------------------------------------------------------------
async function idbStore(
  records: Partial<Record<"slot-0" | "slot-1" | "header-0" | "header-1", unknown>>,
) {
  const factory = new IDBFactory();
  const name = "minnow-core:db";
  const db = await openIndexedDb(factory, name);
  await db.transaction(["meta", "roots"], "readwrite", "strict", (tx) => {
    tx.store("meta").put(
      "epoch",
      encodeOwnerIdentity({
        epoch: 1,
        generation: 1,
        reader: DURABLE_READER_VERSION,
        writer: DURABLE_WRITER_VERSION,
      }).buffer,
    );
    for (const [key, value] of Object.entries(records))
      tx.store(key.startsWith("slot") ? "roots" : "meta").put(key, value);
  });
  db.close();
  const image = async () => {
    const reader = await openIndexedDb(factory, name);
    const parts: string[] = [];
    try {
      await reader.transaction(["meta", "roots"], "readonly", "relaxed", (tx) => {
        for (const store of ["meta", "roots"])
          tx.store(store).getAll({}, (values) => {
            parts.push(
              JSON.stringify(values, (_key, value: unknown) =>
                value instanceof ArrayBuffer ? Buffer.from(value).toString("hex") : value,
              ),
            );
          });
      });
    } finally {
      reader.close();
    }
    return parts.join("|");
  };
  const backend = createIndexedDbBackend({
    database: () => openIndexedDb(factory, name),
    name: "db",
    locks: new SimLocks(),
  });
  return { backend, image };
}

describe("the IndexedDB backend's header records", () => {
  type Value = Kind | "malformed";
  /** Each family's two records; a malformed record is a value that is not an ArrayBuffer. */
  const families: ReadonlyArray<{
    readonly family: string;
    readonly records: (first: Value, second: Value) => Record<string, unknown>;
  }> = [
    {
      family: "root slots",
      records: (first, second) => ({
        "slot-0": first === "malformed" ? "not bytes" : rootSlot(first, 1).buffer,
        "slot-1": second === "malformed" ? "not bytes" : rootSlot(second, 2).buffer,
      }),
    },
    {
      family: "log header slots",
      records: (first, second) => ({
        "slot-0": rootSlot("valid").buffer,
        "header-0": first === "malformed" ? { bytes: "not bytes" } : logHeader(first).buffer,
        "header-1": second === "malformed" ? { bytes: "not bytes" } : logHeader(second).buffer,
      }),
    },
  ];
  const orders: ReadonlyArray<readonly [Value, Value]> = [
    ...ORDERS,
    ["malformed", "future"],
    ["future", "malformed"],
  ];
  for (const { family, records } of families) {
    it(`refuse a newer ${family} record beside a damaged or malformed one, in both orders`, async () => {
      for (const [first, second] of orders) {
        const { backend, image } = await idbStore(records(first, second));
        const before = await image();
        const error = await rejection(backend.acquire({ timeoutMs: 2_000 }));
        expect(error, `${family} ${first}/${second}`).toBeInstanceOf(DurableFormatError);
        expect(await image()).toBe(before);
      }
    });

    it(`still refuse damaged or malformed ${family} records without a newer one as damage`, async () => {
      for (const [first, second] of [
        ["malformed", "valid"],
        ["valid", "malformed"],
        ["corrupt", "valid"],
      ] as const) {
        const { backend } = await idbStore(records(first, second));
        expect(
          await rejection(backend.acquire({ timeoutMs: 2_000 })),
          `${family} ${first}/${second}`,
        ).toBeInstanceOf(StoreCorruptionError);
      }
    });
  }
});

// ---------------------------------------------------------------------------------------------
// OPFS files and handles.
// ---------------------------------------------------------------------------------------------
const DIRECTORY = "minnow-core/db";

async function opfsStore(
  files: Record<string, Uint8Array>,
  wrap: (
    name: string,
    handle: Awaited<ReturnType<OpfsDirectoryLike["getFileHandle"]>>,
  ) => void = () => undefined,
) {
  const shim = new MemoryOpfs();
  for (const [file, bytes] of Object.entries(files))
    shim.writeFileBytes(`${DIRECTORY}/${file}`, bytes);
  const real = (await (
    await shim.root.getDirectoryHandle("minnow-core", { create: true })
  ).getDirectoryHandle("db", { create: true })) as unknown as OpfsDirectoryLike;
  const directory: OpfsDirectoryLike = {
    keys: () => {
      if (real.keys === undefined) throw new Error("The shim enumerates entries");
      return real.keys();
    },
    getFileHandle: async (name, options) => {
      const handle = await real.getFileHandle(name, options);
      wrap(name, handle);
      return handle;
    },
  };
  const image = () =>
    [...Object.keys(files), "log", "data", "root-0", "root-1", "epoch"]
      .map((file) => {
        const bytes = shim.readFileBytes(`${DIRECTORY}/${file}`);
        return `${file}:${bytes === undefined ? "-" : Buffer.from(bytes).toString("hex")}`;
      })
      .join(" ");
  return {
    backend: createOpfsBackend({ directory, name: "db", locks: new SimLocks() }),
    image,
  };
}

function twoSlots(step: number, first: Uint8Array, second: Uint8Array): Uint8Array {
  const bytes = new Uint8Array(step + second.length);
  bytes.set(first, 0);
  bytes.set(second, step);
  return bytes;
}

describe("the OPFS backend's header files", () => {
  const families: ReadonlyArray<{
    readonly family: string;
    readonly files: (first: Kind, second: Kind) => Record<string, Uint8Array>;
  }> = [
    {
      family: "root files",
      files: (first, second) => ({ "root-0": rootSlot(first, 1), "root-1": rootSlot(second, 2) }),
    },
    {
      family: "log header slots",
      files: (first, second) => ({
        log: twoSlots(LOG_HEADER_SLOT_BYTES, logHeader(first), logHeader(second)),
      }),
    },
    {
      family: "epoch slots",
      files: (first, second) => ({
        epoch: twoSlots(EPOCH_SLOT_BYTES, epochSlot(first), epochSlot(second)),
      }),
    },
  ];
  for (const { family, files } of families)
    it(`refuse a newer format in ${family} beside damage in both orders`, async () => {
      for (const [first, second] of ORDERS) {
        const { backend, image } = await opfsStore(files(first, second));
        const before = image();
        const error = await rejection(backend.acquire({ timeoutMs: 2_000 }));
        expect(error, `${family} ${first}/${second}`).toBeInstanceOf(DurableFormatError);
        expect(image()).toBe(before);
      }
    });

  it("refuse a newer root beside a sync handle that fails to open, in both orders", async () => {
    for (const failing of ["root-0", "root-1"] as const) {
      const future = failing === "root-0" ? "root-1" : "root-0";
      for (const failure of ["NotReadableError", "NoModificationAllowedError"]) {
        const { backend, image } = await opfsStore(
          {
            [future]: rootSlot("future", 2),
            [failing]: rootSlot("valid", 1),
            log: new Uint8Array(2 * LOG_HEADER_SLOT_BYTES),
          },
          (name, handle) => {
            // The pre-fence snapshot saw an older store (a newer build raced in afterwards):
            // only the in-lock checks, over the handles that opened, can see the newer root.
            if (name === future) handle.getFile = async () => new Blob([]);
            if (name === failing)
              handle.createSyncAccessHandle = async () => {
                throw new DOMException("cannot open", failure);
              };
          },
        );
        const before = image();
        const error = await rejection(backend.acquire({ timeoutMs: 200 }));
        expect(error, `${failing} ${failure}`).toBeInstanceOf(DurableFormatError);
        expect(image()).toBe(before);
      }
    }
  });

  it("still report a failed handle when every handle that opened is current", async () => {
    const files = {
      "root-0": rootSlot("valid", 1),
      log: new Uint8Array(2 * LOG_HEADER_SLOT_BYTES),
    };
    const { backend } = await opfsStore(files, (name, handle) => {
      if (name === "root-0")
        handle.createSyncAccessHandle = async () => {
          throw new DOMException("cannot open", "NotReadableError");
        };
    });
    expect(await rejection(backend.acquire({ timeoutMs: 200 }))).toMatchObject({
      name: "NotReadableError",
    });
  });
});
