/**
 * The automatic upgrade runner (upgrade.ts) over a physical model of the native layout: dual root
 * slots, a dual epoch-barrier slot, and an extent-space data file on `SimDisk`, whose power loss
 * keeps, loses, or tears every unflushed write. Three formats with different row encodings form a
 * two-step chain (15 → 16 → 17), so every law runs against real conversions:
 *
 * - the planner refuses gaps, forks, cycles, downgrades, future, and pre-baseline versions;
 * - acquisition stamps the target barrier first (as `acquireNative` does), immediately blocking
 *   older writers before any root flip;
 * - a power loss at every physical step of acquire + upgrade (during barrier stamp, inside
 *   convert's writes, before and inside each root flip, and between steps) leaves a store whose
 *   published root still reads every row, and a retry finishes to the target;
 * - corrupt sources and impossible version pairs (`barrier < root`, `barrier < target`) refuse
 *   typed without changing a byte;
 * - a second opener waits and finds the upgrade done; a stolen opener publishes nothing more;
 * - once the barrier is raised (or upgraded), an older writer refuses without changing a byte;
 * - a current store costs one state read.
 *
 * The native stores register no step yet (1.0 is the baseline); the last block checks that their
 * chain starts at `OLDEST_SUPPORTED_WRITER_VERSION` and reaches `DURABLE_WRITER_VERSION`, so a
 * format bump without a step fails here.
 */
import { IDBFactory, IDBKeyRange } from "fake-indexeddb";
import { describe, expect, it } from "vitest";
import { MemoryOpfs } from "../../testing/opfs-shim.js";
import { seedsFor } from "../../testing/seeds.js";
import { DURABLE_WRITER_VERSION, DurableFormatError } from "../durable-format.js";
import { xxHash32 } from "../hash/xxhash32.js";
import { StoreCorruptionError } from "../storage-errors.js";
import { OwnershipLostError } from "./contract.js";
import type { HeldLock } from "./fence.js";
import { OLDEST_SUPPORTED_WRITER_VERSION } from "./owner-identity.js";
import { SimDisk, SimLocks, SimulatedCrash, type SimFile } from "./sim-disk.js";
import { openIndexedDb } from "./idb-like.js";
import { createIndexedDbBackend, INDEXEDDB_PREFIX } from "./indexeddb.js";
import { createOpfsBackend, type OpfsDirectoryLike } from "./opfs.js";
import type { StorageBackend } from "./contract.js";
import { encodeRootSlot } from "./root-slot.js";
import {
  CURRENT_FORMAT_VERSION,
  FIRST_SUPPORTED_FORMAT_VERSION,
  FormatUpgradeRegistry,
  NATIVE_FORMAT_UPGRADES,
  nativeOpenUpgradeReport,
  planFormatUpgradePath,
  runFormatUpgrade,
  upgradeNativeStoreOnOpen,
  type DurableFormatState,
  type FormatUpgradeEvent,
  type FormatUpgradeHost,
  type FormatUpgradeStep,
} from "./upgrade.js";

(globalThis as { IDBKeyRange?: unknown }).IDBKeyRange ??= IDBKeyRange;

// ---------------------------------------------------------------------------------------------
// The model store.
// ---------------------------------------------------------------------------------------------
const SLOT_MAGIC = 0x4c534d55; // "UMSL"
const SLOT_HEADER = 16;
const FILES = ["data", "root-0", "root-1", "barrier-0", "barrier-1"] as const;
const LOCK = "minnow:model";

interface Extent {
  readonly offset: number;
  readonly length: number;
  readonly checksum: number;
}
interface Slot {
  readonly sequence: number;
  readonly version: number;
  readonly payload: Uint8Array;
}

/** Slot: magic | sequence | version | payload length | payload | xxHash32 of all before. */
function encodeSlot(sequence: number, version: number, payload: Uint8Array): Uint8Array {
  const bytes = new Uint8Array(SLOT_HEADER + payload.length + 4);
  const view = new DataView(bytes.buffer);
  view.setUint32(0, SLOT_MAGIC, true);
  view.setUint32(4, sequence, true);
  view.setUint32(8, version, true);
  view.setUint32(12, payload.length, true);
  bytes.set(payload, SLOT_HEADER);
  view.setUint32(bytes.length - 4, xxHash32(bytes, 0, 0, bytes.length - 4), true);
  return bytes;
}
/** Empty or torn (bad checksum) is null: the other slot then decides, as root-slot.ts does. */
function decodeSlot(bytes: Uint8Array): Slot | null {
  if (bytes.length < SLOT_HEADER + 4) return null;
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const length = view.getUint32(12, true);
  if (SLOT_HEADER + length + 4 > bytes.length) return null;
  if (view.getUint32(SLOT_HEADER + length, true) !== xxHash32(bytes, 0, 0, SLOT_HEADER + length))
    return null;
  if (view.getUint32(0, true) !== SLOT_MAGIC) throw new StoreCorruptionError("Bad slot magic");
  return {
    sequence: view.getUint32(4, true),
    version: view.getUint32(8, true),
    payload: bytes.slice(SLOT_HEADER, SLOT_HEADER + length),
  };
}
function chooseSlot(first: Uint8Array, second: Uint8Array, what: string) {
  const a = decodeSlot(first);
  const b = decodeSlot(second);
  if (a === null && b === null) {
    if (first.length > 0 && second.length > 0)
      throw new StoreCorruptionError(`Both ${what} slots are corrupt`);
    return { current: null, next: 0 as const };
  }
  if (a !== null && (b === null || a.sequence > b.sequence))
    return { current: a, next: 1 as const };
  return { current: b, next: 0 as const };
}

const utf8 = new TextEncoder();
const text = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

/**
 * Three real row encodings. 15: a JSON array. 16: u32 count, then u32 length + UTF-8 per row.
 * 17: 16 plus each row's xxHash32, verified on read.
 */
const ENCODE: Readonly<Record<number, (rows: readonly string[]) => Uint8Array>> = {
  15: (rows) => utf8.encode(JSON.stringify(rows)),
  16: (rows) => framed(rows, false),
  17: (rows) => framed(rows, true),
};
function encodeAs(version: number, rows: readonly string[]): Uint8Array {
  const encode = ENCODE[version];
  if (encode === undefined) throw new Error(`No encoding for format ${String(version)}`);
  return encode(rows);
}
function framed(rows: readonly string[], checked: boolean): Uint8Array {
  const parts = rows.map((row) => utf8.encode(row));
  const size = 4 + parts.reduce((sum, part) => sum + 4 + part.length + (checked ? 4 : 0), 0);
  const bytes = new Uint8Array(size);
  const view = new DataView(bytes.buffer);
  view.setUint32(0, parts.length, true);
  let at = 4;
  for (const part of parts) {
    view.setUint32(at, part.length, true);
    bytes.set(part, at + 4);
    at += 4 + part.length;
    if (checked) {
      view.setUint32(at, xxHash32(part, 0, 0, part.length), true);
      at += 4;
    }
  }
  return bytes;
}
function unframed(bytes: Uint8Array, checked: boolean): string[] {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const rows: string[] = [];
  let at = 4;
  for (let index = view.getUint32(0, true); index > 0; index--) {
    const length = view.getUint32(at, true);
    const part = bytes.subarray(at + 4, at + 4 + length);
    at += 4 + length;
    if (checked) {
      if (view.getUint32(at, true) !== xxHash32(part, 0, 0, part.length))
        throw new StoreCorruptionError("A v17 row failed its checksum");
      at += 4;
    }
    rows.push(text.decode(part));
  }
  return rows;
}
const DECODE: Readonly<Record<number, (bytes: Uint8Array) => string[]>> = {
  15: (bytes) => JSON.parse(text.decode(bytes)) as string[],
  16: (bytes) => unframed(bytes, false),
  17: (bytes) => unframed(bytes, true),
};

/**
 * One opener of the model store, as an acquisition would hold it: its lock (the fence), and its
 * own handles. `build` is the newest format this build understands. Every write checks the fence
 * first, as the native fence does, so a stale opener never changes a byte.
 */
class ModelStore implements FormatUpgradeHost<Extent> {
  readonly #files = new Map<string, SimFile>();
  rootWrites = 0;
  dataWrites = 0;
  barrierWrites = 0;
  private constructor(
    readonly disk: SimDisk,
    readonly lock: HeldLock | null,
    readonly build: number,
  ) {
    for (const name of FILES) this.#files.set(name, disk.open(name, false));
  }

  /** Opens raw handles without touching the barrier (for inspection and negative-state tests). */
  static open(disk: SimDisk, lock: HeldLock | null = null, build = 17): ModelStore {
    return new ModelStore(disk, lock, build);
  }

  /**
   * Mirrors `acquireNative`: refuses a store whose barrier or root is newer than `build`, then
   * stamps the epoch barrier to `build` when it is behind `build` (so older writers refuse before
   * conversion starts).
   */
  static async acquire(
    disk: SimDisk,
    lock: HeldLock | null = null,
    build = 17,
  ): Promise<ModelStore> {
    const store = new ModelStore(disk, lock, build);
    try {
      const state = await store.readState();
      if (state.barrier > build || state.root > build)
        throw new DurableFormatError(
          `Stored format ${String(Math.max(state.root, state.barrier))} is newer than this build's ${String(build)}; a newer Minnow wrote it`,
        );
      if (state.root < FIRST_SUPPORTED_FORMAT_VERSION)
        throw new DurableFormatError(
          `Stored format ${String(state.root)} predates the first supported 1.0 format ${String(FIRST_SUPPORTED_FORMAT_VERSION)}`,
        );
      if (state.barrier < build) store.stampBarrier(build);
      return store;
    } catch (error) {
      store.close();
      throw error;
    }
  }

  /** A fresh store at `version` holding `rows` (off-chain versions borrow the 15 encoding). */
  static async create(disk: SimDisk, version: number, rows: readonly string[]): Promise<void> {
    const store = ModelStore.open(disk, null, version);
    const extent = store.writeExtent(encodeAs(version in ENCODE ? version : 15, rows));
    store.stampBarrier(version);
    await store.publishRoot(version, extent);
    store.close();
  }

  #file(name: (typeof FILES)[number]): SimFile {
    const file = this.#files.get(name);
    if (file === undefined) throw new Error(`No ${name}`);
    return file;
  }
  #read(name: (typeof FILES)[number]): Uint8Array {
    const file = this.#file(name);
    const bytes = new Uint8Array(file.getSize());
    file.read(bytes, { at: 0 });
    return bytes;
  }
  #slots(prefix: "root" | "barrier") {
    return chooseSlot(this.#read(`${prefix}-0`), this.#read(`${prefix}-1`), prefix);
  }
  #writeSlot(
    prefix: "root" | "barrier",
    version: number,
    payload: Uint8Array,
    fence?: () => void,
  ): void {
    this.guard();
    // The runner's publication fence runs inside the flip, immediately before its first write.
    fence?.();
    const { current, next } = this.#slots(prefix);
    const file = this.#file(next === 0 ? `${prefix}-0` : `${prefix}-1`);
    const bytes = encodeSlot((current?.sequence ?? 0) + 1, version, payload);
    file.truncate(0);
    file.write(bytes, { at: 0 });
    file.flush();
  }

  guard(): void {
    if (this.lock?.lost.aborted === true) throw new OwnershipLostError(0);
  }

  async readState(): Promise<DurableFormatState> {
    const root = this.#slots("root").current;
    const barrier = this.#slots("barrier").current;
    if (root === null || barrier === null) throw new StoreCorruptionError("The store is empty");
    return { root: root.version, barrier: barrier.version };
  }

  async publishRoot(version: number, extent: Extent, fence?: () => void): Promise<void> {
    const payload = new Uint8Array(12);
    const view = new DataView(payload.buffer);
    view.setUint32(0, extent.offset, true);
    view.setUint32(4, extent.length, true);
    view.setUint32(8, extent.checksum, true);
    this.#writeSlot("root", version, payload, fence);
    this.rootWrites++;
  }

  stampBarrier(version: number): void {
    this.#writeSlot("barrier", version, new Uint8Array(0));
    this.barrierWrites++;
  }

  /** Appends an extent at the end of the data file (never over a live one) and flushes it. */
  writeExtent(bytes: Uint8Array): Extent {
    this.guard();
    const file = this.#file("data");
    const offset = Math.ceil(file.getSize() / 64) * 64;
    file.write(bytes, { at: offset });
    file.flush();
    this.dataWrites++;
    return { offset, length: bytes.length, checksum: xxHash32(bytes, 0, 0, bytes.length) };
  }

  /** The rows the published root names, decoded with its version's codec. */
  readRows(): { readonly version: number; readonly rows: string[] } {
    const root = this.#slots("root").current;
    if (root === null) throw new StoreCorruptionError("No root");
    if (root.version > this.build)
      throw new DurableFormatError(
        `Format ${String(root.version)} is newer than build ${String(this.build)}`,
      );
    const view = new DataView(root.payload.buffer);
    const offset = view.getUint32(0, true);
    const length = view.getUint32(4, true);
    const bytes = this.#read("data").subarray(offset, offset + length);
    if (bytes.length !== length || xxHash32(bytes, 0, 0, length) !== view.getUint32(8, true))
      throw new StoreCorruptionError("The root's data extent failed its checksum");
    const decode = DECODE[root.version];
    if (decode === undefined)
      throw new DurableFormatError(`Unknown format ${String(root.version)}`);
    return { version: root.version, rows: decode(bytes) };
  }

  /** An ordinary write at the store's current version (requires an upgraded, current store). */
  async append(rows: readonly string[]): Promise<void> {
    const state = await this.readState();
    if (state.root > this.build || state.barrier > this.build)
      throw new DurableFormatError(
        `Stored format ${String(Math.max(state.root, state.barrier))} is newer than this writer's ${String(this.build)}`,
      );
    const { version, rows: existing } = this.readRows();
    if (version !== this.build) throw new Error("Write before upgrade");
    await this.publishRoot(version, this.writeExtent(encodeAs(version, [...existing, ...rows])));
  }

  close(): void {
    for (const file of this.#files.values()) file.close();
    this.lock?.release();
  }
}

/** The error a promise rejects with (a test then checks its type and message). */
async function rejection(promise: Promise<unknown>): Promise<Error> {
  try {
    await promise;
  } catch (error) {
    if (error instanceof Error) return error;
    throw error;
  }
  throw new Error("Expected a rejection");
}

/** Every file's current bytes (a refusal must leave all of them unchanged). */
function image(disk: SimDisk): Map<string, string> {
  return new Map(
    [...disk.files].map(([name, state]) => [name, Buffer.from(state.current).toString("hex")]),
  );
}

const ROWS = Array.from({ length: 24 }, (_, index) =>
  index % 5 === 0 ? `row ${String(index)} é 😀 中文` : `row ${String(index)}`,
);

type Gate = () => Promise<void>;
function modelStep(from: number, to: number, gate?: Gate): FormatUpgradeStep<ModelStore, Extent> {
  return {
    from,
    to,
    name: `v${String(from)}→v${String(to)}`,
    async convert(store) {
      const { version, rows } = store.readRows();
      if (version !== from) throw new Error(`Convert ${String(from)} saw ${String(version)}`);
      await gate?.();
      return store.writeExtent(encodeAs(to, rows));
    },
  };
}
const chain = (gate?: Gate) =>
  new FormatUpgradeRegistry<ModelStore, Extent>(15, [modelStep(15, 16, gate), modelStep(16, 17)]);

// ---------------------------------------------------------------------------------------------
// Planner.
// ---------------------------------------------------------------------------------------------
describe("the upgrade registry and planner", () => {
  const step = (from: number, to: number): FormatUpgradeStep<null, null> => ({
    from,
    to,
    name: `${String(from)}-${String(to)}`,
    convert: async () => null,
  });

  it("accepts only a contiguous chain from the baseline", () => {
    const ordered = new FormatUpgradeRegistry(15, [step(16, 17), step(15, 16)]);
    expect(ordered.baseline).toBe(15);
    expect(ordered.latest).toBe(17);
    expect(ordered.step(15)?.to).toBe(16);
    expect(ordered.step(16)?.to).toBe(17);
    expect(ordered.step(17)).toBeUndefined();
    expect(new FormatUpgradeRegistry(15, [step(15, 18)]).latest).toBe(18);
    expect(new FormatUpgradeRegistry(15).latest).toBe(15);
    expect(() => new FormatUpgradeRegistry(15, [step(15, 16), step(17, 18)])).toThrow(/gap/);
    expect(() => new FormatUpgradeRegistry(15, [step(16, 17)])).toThrow(/gap at version 15/);
    expect(() => new FormatUpgradeRegistry(15, [step(15, 16), step(15, 17)])).toThrow(
      /Two upgrade steps start at version 15/,
    );
    expect(() => new FormatUpgradeRegistry(15, [step(15, 16), step(16, 16)])).toThrow(
      /must move forward/,
    );
    expect(() => new FormatUpgradeRegistry(15, [step(15, 16), step(16, 15)])).toThrow(
      /must move forward/,
    );
    expect(() => new FormatUpgradeRegistry(15, [step(14, 15)])).toThrow(/before the baseline/);
    expect(() => new FormatUpgradeRegistry(0)).toThrow(TypeError);
    expect(() => new FormatUpgradeRegistry(15, [step(15, 1.5)])).toThrow(TypeError);
  });

  it("plans the exact steps and refuses everything off the chain typed", () => {
    const registry = new FormatUpgradeRegistry(15, [step(15, 16), step(16, 18), step(18, 19)]);
    const names = (from: number, to: number) =>
      planFormatUpgradePath(registry, from, to).map((s) => s.name);
    expect(names(15, 19)).toEqual(["15-16", "16-18", "18-19"]);
    expect(names(16, 18)).toEqual(["16-18"]);
    expect(names(19, 19)).toEqual([]);
    const refusal = { name: "DurableFormatError", code: "MINNOW_FORMAT_UNSUPPORTED" };
    expect(() => names(14, 19)).toThrow(expect.objectContaining(refusal));
    expect(() => names(14, 19)).toThrow(/predates the first supported 1.0 format 15/);
    expect(() => names(19, 16)).toThrow(/newer than this build's 16/);
    expect(() => names(15, 20)).toThrow(/No upgrade is registered to stored format 20/);
    expect(() => names(17, 19)).toThrow(/Stored format 17 is not on the upgrade chain/);
    expect(() => names(15, 17)).toThrow(/skips stored format 17/);
    for (const [from, to] of [
      [14, 19],
      [19, 16],
      [15, 20],
      [17, 19],
      [15, 17],
    ] as const)
      expect(() => names(from, to)).toThrow(DurableFormatError);
  });
});

// ---------------------------------------------------------------------------------------------
// The runner over the model store (barrier-first, matching acquireNative).
// ---------------------------------------------------------------------------------------------
describe("runFormatUpgrade", () => {
  it("upgrades through every step under the raised barrier, preserves rows, and keeps writing", async () => {
    const disk = new SimDisk();
    await ModelStore.create(disk, 15, ROWS);
    const store = await ModelStore.acquire(disk, null, 17);
    expect(await store.readState()).toEqual({ root: 15, barrier: 17 });
    const events: FormatUpgradeEvent[] = [];
    const report = await runFormatUpgrade({
      registry: chain(),
      host: store,
      onPhase: (event) => events.push(event),
    });
    expect(report).toEqual({
      from: 15,
      to: 17,
      steps: ["v15→v16", "v16→v17"],
    });
    expect(events.map((event) => `${event.phase}:${String(event.to)}`)).toEqual([
      "convert:16",
      "publish-root:16",
      "step-done:16",
      "convert:17",
      "publish-root:17",
      "step-done:17",
    ]);
    expect(store.readRows()).toEqual({ version: 17, rows: ROWS });
    await store.append(["after upgrade"]);
    store.close();
    const reopened = await ModelStore.acquire(disk, null, 17);
    expect(reopened.barrierWrites).toBe(0);
    expect(await reopened.readState()).toEqual({ root: 17, barrier: 17 });
    expect(reopened.readRows()).toEqual({ version: 17, rows: [...ROWS, "after upgrade"] });
    reopened.close();
    // From an intermediate version, only the remaining step runs.
    const middle = new SimDisk();
    await ModelStore.create(middle, 16, ROWS);
    const resumed = await ModelStore.acquire(middle, null, 17);
    expect((await runFormatUpgrade({ registry: chain(), host: resumed })).steps).toEqual([
      "v16→v17",
    ]);
    expect(resumed.readRows()).toEqual({ version: 17, rows: ROWS });
    resumed.close();
  });

  it("costs one state read on a current store and writes nothing", async () => {
    const calls: string[] = [];
    const host: FormatUpgradeHost<Extent> = {
      readState: async () => (calls.push("readState"), { root: 17, barrier: 17 }),
      guard: () => void calls.push("guard"),
      publishRoot: async () => void calls.push("publishRoot"),
    };
    const registry = new FormatUpgradeRegistry<FormatUpgradeHost<Extent>, Extent>(17);
    expect(await runFormatUpgrade({ registry, host })).toEqual({
      from: 17,
      to: 17,
      steps: [],
    });
    expect(calls).toEqual(["readState"]);
  });

  for (const seed of seedsFor("next-format-upgrade-crash", [0x7e01, 0x7e02, 0x7e03]))
    it(`survives power loss at every physical step and retries to completion (seed ${String(seed)})`, async () => {
      // A clean acquire + upgrade's physical steps, counted from the end of setup.
      const clean = new SimDisk({ seed });
      await ModelStore.create(clean, 15, ROWS);
      const setupSteps = clean.steps;
      const cleanStore = await ModelStore.acquire(clean, null, 17);
      await runFormatUpgrade({ registry: chain(), host: cleanStore });
      cleanStore.close();
      const upgradeSteps = clean.steps - setupSteps;
      expect(upgradeSteps).toBeGreaterThan(8);

      const interrupted = new Set<string>();
      const durableStates = new Set<string>();
      for (let crashAt = 0; crashAt <= upgradeSteps; crashAt++) {
        // The last round plans no crash: the uninterrupted run, then the same checks.
        const disk = new SimDisk(
          crashAt < upgradeSteps
            ? { seed: seed + crashAt, crashAtStep: setupSteps + crashAt }
            : { seed: seed + crashAt },
        );
        await ModelStore.create(disk, 15, ROWS);
        expect(disk.steps).toBe(setupSteps);
        let phase = "acquire-barrier";
        let crashed = false;
        try {
          const store = await ModelStore.acquire(disk, null, 17);
          try {
            await runFormatUpgrade({
              registry: chain(),
              host: store,
              onPhase: (event) => {
                phase = `${event.phase}:${String(event.to)}`;
              },
            });
          } finally {
            store.close();
          }
        } catch (error) {
          expect(error).toBeInstanceOf(SimulatedCrash);
          crashed = true;
          interrupted.add(phase);
        }
        expect(crashed, `crash at ${String(crashAt)}`).toBe(crashAt < upgradeSteps);
        // After the power loss the durable store is one valid barrier-first state, and its
        // published root still reads every row intact.
        const inspect = ModelStore.open(disk, null, 17);
        const state = await inspect.readState();
        expect(["15/15", "15/17", "16/17", "17/17"]).toContain(
          `${String(state.root)}/${String(state.barrier)}`,
        );
        durableStates.add(`${String(state.root)}/${String(state.barrier)} after ${phase}`);
        expect(inspect.readRows()).toEqual({ version: state.root, rows: ROWS });
        inspect.close();
        // Once the barrier hit 17, older writers (15 and 16) refuse before mutating a byte.
        if (state.barrier === 17) {
          const beforeOlder = image(disk);
          await expect(ModelStore.acquire(disk, null, 15)).rejects.toThrow(DurableFormatError);
          await expect(ModelStore.acquire(disk, null, 16)).rejects.toThrow(DurableFormatError);
          expect(image(disk)).toEqual(beforeOlder);
        }
        // The retry finishes from whatever was durable.
        const after = await ModelStore.acquire(disk, null, 17);
        const report = await runFormatUpgrade({ registry: chain(), host: after });
        expect(report.to).toBe(17);
        expect(await after.readState()).toEqual({ root: 17, barrier: 17 });
        expect(after.readRows()).toEqual({ version: 17, rows: ROWS });
        await after.append(["retried"]);
        after.close();
        expect(ModelStore.open(disk).readRows().rows).toEqual([...ROWS, "retried"]);
      }
      // Power was lost inside barrier stamping and every publication phase of both steps.
      expect([...interrupted].sort()).toEqual(
        [
          "acquire-barrier",
          "convert:16",
          "publish-root:16",
          "convert:17",
          "publish-root:17",
        ].sort(),
      );
      // Crashes left every durable barrier-first state at least once.
      for (const state of ["15/15", "15/17", "16/17", "17/17"])
        expect(
          [...durableStates].some((entry) => entry.startsWith(state)),
          state,
        ).toBe(true);
    }, 60_000);

  it("refuses corrupt sources and impossible states typed, without changing a byte", async () => {
    const refuse = async (
      setup: (disk: SimDisk) => Promise<void>,
      expected: { name: string; message: RegExp },
    ) => {
      const disk = new SimDisk();
      await setup(disk);
      const before = image(disk);
      const store = ModelStore.open(disk);
      const error = await rejection(runFormatUpgrade({ registry: chain(), host: store }));
      expect(error.name).toBe(expected.name);
      expect(error.message).toMatch(expected.message);
      expect(store.dataWrites + store.rootWrites + store.barrierWrites).toBe(0);
      expect(image(disk)).toEqual(before);
      store.close();
    };
    // A source extent that fails its checksum refuses inside convert, before any publication.
    await refuse(
      async (disk) => {
        await ModelStore.create(disk, 15, ROWS);
        const prep = await ModelStore.acquire(disk, null, 17);
        prep.close();
        const data = disk.open("data", false);
        data.write(new Uint8Array([0xff]), { at: 0 });
        data.flush();
        data.close();
      },
      { name: "StoreCorruptionError", message: /data extent failed its checksum/ },
    );
    // Both root slots torn: no root to upgrade, never an empty store.
    await refuse(
      async (disk) => {
        await ModelStore.create(disk, 15, ROWS);
        const store = ModelStore.open(disk);
        await store.publishRoot(15, store.writeExtent(encodeAs(15, ROWS)));
        store.close();
        for (const name of ["root-0", "root-1"]) {
          const file = disk.open(name, false);
          file.write(new Uint8Array([0xee]), { at: 6 });
          file.flush();
          file.close();
        }
      },
      { name: "StoreCorruptionError", message: /Both root slots are corrupt/ },
    );
    // Barrier behind root is impossible under barrier-first acquisition.
    await refuse(
      async (disk) => {
        await ModelStore.create(disk, 15, ROWS);
        const store = ModelStore.open(disk);
        await store.publishRoot(16, store.writeExtent(encodeAs(16, ROWS)));
        store.close();
      },
      {
        name: "StoreCorruptionError",
        message: /barrier \(format 15\) is behind the root \(format 16\)/,
      },
    );
    // Barrier below target means acquisition did not stamp the target barrier first.
    await refuse(
      async (disk) => {
        await ModelStore.create(disk, 15, ROWS);
        const store = ModelStore.open(disk);
        store.stampBarrier(16);
        store.close();
      },
      {
        name: "StoreCorruptionError",
        message: /barrier \(format 16\) is below the upgrade target \(17\)/,
      },
    );
    // Before the baseline, and newer than this build: unsupported, not corrupt.
    await refuse(async (disk) => ModelStore.create(disk, 14, ROWS), {
      name: "DurableFormatError",
      message: /predates the first supported 1.0 format 15/,
    });
    await refuse(async (disk) => ModelStore.create(disk, 18, ROWS), {
      name: "DurableFormatError",
      message: /newer than this build's 17/,
    });
  });

  it("refuses older writers once the barrier is raised, mid-upgrade, and after upgrade", async () => {
    for (const stage of ["barrier-only", "mid-upgrade", "complete"] as const) {
      const disk = new SimDisk();
      await ModelStore.create(disk, 15, ROWS);
      const upgrader = await ModelStore.acquire(disk, null, 17);
      if (stage === "mid-upgrade") {
        await upgrader.publishRoot(16, upgrader.writeExtent(encodeAs(16, ROWS)));
      } else if (stage === "complete") {
        await runFormatUpgrade({ registry: chain(), host: upgrader });
      }
      upgrader.close();
      const before = image(disk);
      // Both the 1.0 (15) and 1.1 (16) builds see barrier 17 > build and refuse without writing.
      for (const olderBuild of [15, 16] as const) {
        await expect(
          ModelStore.acquire(disk, null, olderBuild),
          `${stage}/${String(olderBuild)}`,
        ).rejects.toThrow(DurableFormatError);
        const older = ModelStore.open(disk, null, olderBuild);
        const olderChain =
          olderBuild === 15
            ? new FormatUpgradeRegistry<ModelStore, Extent>(15)
            : new FormatUpgradeRegistry<ModelStore, Extent>(15, [modelStep(15, 16)]);
        await expect(runFormatUpgrade({ registry: olderChain, host: older })).rejects.toThrow(
          DurableFormatError,
        );
        await expect(older.append(["stale"])).rejects.toThrow(
          expect.objectContaining({ code: "MINNOW_FORMAT_UNSUPPORTED" }),
        );
        expect(older.dataWrites + older.rootWrites + older.barrierWrites).toBe(0);
        older.close();
      }
      expect(image(disk)).toEqual(before);
    }
  });

  it("a second opener waits for the first and finds the upgrade done", async () => {
    const disk = new SimDisk();
    const locks = new SimLocks();
    await ModelStore.create(disk, 15, ROWS);
    let release!: () => void;
    const converting = new Promise<void>((resolve) => (release = resolve));
    let entered!: () => void;
    const inConvert = new Promise<void>((resolve) => (entered = resolve));
    const gate = async () => {
      entered();
      await converting;
    };
    const first = (async () => {
      const store = await ModelStore.acquire(disk, await locks.request(LOCK, {}), 17);
      try {
        return await runFormatUpgrade({ registry: chain(gate), host: store });
      } finally {
        store.close();
      }
    })();
    await inConvert;
    let secondReport: unknown = null;
    const second = (async () => {
      const store = await ModelStore.acquire(disk, await locks.request(LOCK, {}), 17);
      try {
        secondReport = await runFormatUpgrade({ registry: chain(), host: store });
        return store.readRows();
      } finally {
        store.close();
      }
    })();
    // The second opener is still queued behind the lock while the first converts.
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(secondReport).toBeNull();
    release();
    expect((await first).steps).toEqual(["v15→v16", "v16→v17"]);
    expect(await second).toEqual({ version: 17, rows: ROWS });
    expect(secondReport).toEqual({ from: 17, to: 17, steps: [] });
  });

  it("an opener whose lock is stolen publishes nothing more; the thief finishes", async () => {
    const disk = new SimDisk();
    const locks = new SimLocks();
    await ModelStore.create(disk, 15, ROWS);
    let release!: () => void;
    const held = new Promise<void>((resolve) => (release = resolve));
    let entered!: () => void;
    const inConvert = new Promise<void>((resolve) => (entered = resolve));
    const stale = await ModelStore.acquire(disk, await locks.request(LOCK, {}), 17);
    const staleRun = runFormatUpgrade({
      registry: chain(async () => {
        entered();
        await held;
      }),
      host: stale,
    });
    await inConvert;
    const thief = await ModelStore.acquire(disk, await locks.request(LOCK, { steal: true }), 17);
    expect(stale.lock?.lost.aborted).toBe(true);
    expect((await runFormatUpgrade({ registry: chain(), host: thief })).steps).toHaveLength(2);
    thief.close();
    const done = image(disk);
    release();
    await expect(staleRun).rejects.toBeInstanceOf(OwnershipLostError);
    expect(stale.dataWrites + stale.rootWrites).toBe(0);
    expect(image(disk)).toEqual(done);
    stale.close();
    expect(ModelStore.open(disk).readRows()).toEqual({ version: 17, rows: ROWS });
  });

  it("checks ownership itself before each publication, whatever the host's writes do", async () => {
    // A host whose writes are not fenced: only the runner's own guard stops a stale opener.
    let state: DurableFormatState = { root: 15, barrier: 16 };
    let owned = true;
    const published: string[] = [];
    const host: FormatUpgradeHost<number> = {
      readState: async () => state,
      guard: () => {
        if (!owned) throw new OwnershipLostError(1);
      },
      publishRoot: async (version, _staged, fence) => {
        fence();
        published.push(`root ${String(version)}`);
        state = { ...state, root: version };
      },
    };
    const registry = new FormatUpgradeRegistry<FormatUpgradeHost<number>, number>(15, [
      {
        from: 15,
        to: 16,
        name: "loses ownership while converting",
        convert: async () => {
          owned = false;
          return 0;
        },
      },
    ]);
    await expect(runFormatUpgrade({ registry, host })).rejects.toBeInstanceOf(OwnershipLostError);
    expect(published).toEqual([]);
    expect(state).toEqual({ root: 15, barrier: 16 });
  });

  it("reads each publication back and refuses a host that did not make it durable", async () => {
    const state: DurableFormatState = { root: 15, barrier: 16 };
    const host: FormatUpgradeHost<number> = {
      readState: async () => state,
      guard: () => undefined,
      publishRoot: async (_version, _staged, fence) => {
        fence();
      },
    };
    const registry = new FormatUpgradeRegistry<FormatUpgradeHost<number>, number>(15, [
      { from: 15, to: 16, name: "15-16", convert: async () => 0 },
    ]);
    const error = await rejection(runFormatUpgrade({ registry, host }));
    expect(error).toBeInstanceOf(StoreCorruptionError);
    expect(error.message).toMatch(/reads root 15 \/ barrier 16, expected root 16 \/ barrier 16/);
  });

  it("an abort between steps leaves a valid store the next open finishes", async () => {
    const disk = new SimDisk();
    await ModelStore.create(disk, 15, ROWS);
    const controller = new AbortController();
    const store = await ModelStore.acquire(disk, null, 17);
    await expect(
      runFormatUpgrade({
        registry: chain(),
        host: store,
        signal: controller.signal,
        onPhase: (event) => {
          if (event.phase === "step-done" && event.to === 16) controller.abort();
        },
      }),
    ).rejects.toThrow(/aborted/i);
    expect(await store.readState()).toEqual({ root: 16, barrier: 17 });
    expect((await runFormatUpgrade({ registry: chain(), host: store })).steps).toEqual(["v16→v17"]);
    expect(store.readRows()).toEqual({ version: 17, rows: ROWS });
    store.close();
  });
});

describe("the native chain", () => {
  it("starts at the oldest supported writer and reaches the current writer version", () => {
    expect(FIRST_SUPPORTED_FORMAT_VERSION).toBe(OLDEST_SUPPORTED_WRITER_VERSION);
    // A writer-version bump without a registered step fails here: every supported store must
    // keep opening through the ordinary API (AGENTS.md "Changes").
    expect(NATIVE_FORMAT_UPGRADES.latest).toBe(DURABLE_WRITER_VERSION);
    expect(() =>
      planFormatUpgradePath(
        NATIVE_FORMAT_UPGRADES,
        OLDEST_SUPPORTED_WRITER_VERSION,
        CURRENT_FORMAT_VERSION,
      ),
    ).not.toThrow();
  });
});

// ---------------------------------------------------------------------------------------------
// Fast-path, fencing and read-back laws (storage/upgrade.ts contract comment).
// ---------------------------------------------------------------------------------------------
describe("runFormatUpgrade guards", () => {
  /** A host over in-memory state that records every call; `fence` must run in its flip. */
  function recordingHost(
    initial: DurableFormatState,
    onPublish: (version: number, fence: () => void) => DurableFormatState | undefined = (
      _,
      fence,
    ) => {
      fence();
      return undefined;
    },
  ) {
    let state = initial;
    let owned = true;
    const calls: string[] = [];
    const host: FormatUpgradeHost<number> = {
      readState: async () => (calls.push("readState"), state),
      guard: () => {
        if (!owned) throw new OwnershipLostError(1);
      },
      publishRoot: async (version, _staged, fence) => {
        calls.push(`publish ${String(version)}`);
        const next = onPublish(version, fence);
        state = next ?? { ...state, root: version };
      },
    };
    return {
      host,
      calls,
      state: () => state,
      lose: () => {
        owned = false;
      },
    };
  }
  const skipping = () =>
    new FormatUpgradeRegistry<FormatUpgradeHost<number>, number>(15, [
      { from: 15, to: 17, name: "15-17", convert: async () => 0 },
    ]);

  it("refuses a target off the chain before the no-op return, even when root and barrier equal it", async () => {
    // Chain 15 → 17: 14 predates it, 16 is skipped, 18 is past its end. None is "current".
    for (const version of [14, 16, 18]) {
      const { host, calls } = recordingHost({ root: version, barrier: version });
      const error = await rejection(
        runFormatUpgrade({ registry: skipping(), host, target: version }),
      );
      expect(error, String(version)).toBeInstanceOf(DurableFormatError);
      expect(error.message).toMatch(
        version === 14
          ? /predates the first supported 1.0 format 15/
          : version === 16
            ? /16 is not a version on the upgrade chain/
            : /No upgrade is registered to stored format 18/,
      );
      // Refused before reading or writing anything.
      expect(calls).toEqual([]);
    }
    // Chain members are still current and cost one read.
    for (const version of [15, 17]) {
      const { host, calls } = recordingHost({ root: version, barrier: version });
      expect(await runFormatUpgrade({ registry: skipping(), host, target: version })).toEqual({
        from: version,
        to: version,
        steps: [],
      });
      expect(calls).toEqual(["readState"]);
    }
    // A non-integer target is a caller error, not a format statement.
    const { host } = recordingHost({ root: 15, barrier: 15 });
    await expect(runFormatUpgrade({ registry: skipping(), host, target: 15.5 })).rejects.toThrow(
      TypeError,
    );
  });

  it("rechecks ownership and cancellation after every onPhase callback", async () => {
    for (const phase of ["convert", "publish-root", "step-done"] as const)
      for (const how of ["ownership", "abort"] as const) {
        const recorder = recordingHost({ root: 15, barrier: 17 });
        const controller = new AbortController();
        const error = await rejection(
          runFormatUpgrade({
            registry: skipping(),
            host: recorder.host,
            signal: controller.signal,
            onPhase: (event) => {
              if (event.phase !== phase) return;
              if (how === "ownership") recorder.lose();
              else controller.abort(new Error("cancelled in callback"));
            },
          }),
        );
        if (how === "ownership") expect(error, phase).toBeInstanceOf(OwnershipLostError);
        else expect(error.message, phase).toBe("cancelled in callback");
        // Nothing is published after a callback that took ownership or cancelled.
        expect(recorder.calls.includes("publish 17"), `${phase}/${how}`).toBe(
          phase === "step-done",
        );
      }
  });

  it("requires the publication fence inside the flip and stops a flip that lost ownership", async () => {
    // A host that flips without running the fence is refused, never reported done.
    const unfenced = recordingHost({ root: 15, barrier: 17 }, () => undefined);
    const error = await rejection(runFormatUpgrade({ registry: skipping(), host: unfenced.host }));
    expect(error).toBeInstanceOf(TypeError);
    expect(error.message).toMatch(/published without running the publication fence/);
    // Ownership lost after the runner's own check but inside the publication (a late steal
    // while the host awaited its gate): the fence throws and the host writes nothing.
    const late = recordingHost({ root: 15, barrier: 17 }, (_, fence) => {
      late.lose();
      fence();
      throw new Error("unreachable: the fence must throw first");
    });
    await expect(runFormatUpgrade({ registry: skipping(), host: late.host })).rejects.toThrow(
      OwnershipLostError,
    );
    expect(late.state()).toEqual({ root: 15, barrier: 17 });
    // Cancellation inside the publication is fenced the same way.
    const controller = new AbortController();
    const cancelled = recordingHost({ root: 15, barrier: 17 }, (_, fence) => {
      controller.abort(new Error("cancelled in flip"));
      fence();
      return undefined;
    });
    await expect(
      runFormatUpgrade({ registry: skipping(), host: cancelled.host, signal: controller.signal }),
    ).rejects.toThrow("cancelled in flip");
    expect(cancelled.state()).toEqual({ root: 15, barrier: 17 });
  });

  it("refuses a read-back barrier above the target as well as below it", async () => {
    for (const barrier of [16, 18]) {
      const { host } = recordingHost({ root: 15, barrier: 17 }, (version, fence) => {
        fence();
        return { root: version, barrier };
      });
      const error = await rejection(runFormatUpgrade({ registry: skipping(), host }));
      expect(error).toBeInstanceOf(StoreCorruptionError);
      expect(error.message).toContain(
        `reads root 17 / barrier ${String(barrier)}, expected root 17 / barrier 17`,
      );
    }
  });

  it("revalidates ownership before reporting a finished upgrade", async () => {
    const recorder = recordingHost({ root: 15, barrier: 17 }, (_, fence) => {
      fence();
      return undefined;
    });
    const run = runFormatUpgrade({
      registry: skipping(),
      host: {
        ...recorder.host,
        readState: async () => {
          const state = await recorder.host.readState();
          // The read-back of the flip is where a stealing opener is noticed last.
          if (state.root === 17) recorder.lose();
          return state;
        },
      },
    });
    await expect(run).rejects.toBeInstanceOf(OwnershipLostError);
  });
});

// ---------------------------------------------------------------------------------------------
// The native open path: every real backend open runs the runner over the native chain.
// ---------------------------------------------------------------------------------------------
describe("the native open path", () => {
  const backends: ReadonlyArray<{
    readonly kind: string;
    readonly make: () => Promise<{
      backend: () => StorageBackend;
      image: () => Promise<string>;
    }>;
  }> = [
    {
      kind: "opfs",
      make: async () => {
        const shim = new MemoryOpfs();
        const locks = new SimLocks();
        const directory = (await (
          await shim.root.getDirectoryHandle("minnow-core", { create: true })
        ).getDirectoryHandle("db", { create: true })) as unknown as OpfsDirectoryLike;
        return {
          backend: () => createOpfsBackend({ directory, name: "db", locks }),
          image: async () =>
            ["log", "data", "root-0", "root-1"]
              .map((file) => {
                const bytes = shim.readFileBytes(`minnow-core/db/${file}`);
                return `${file}:${bytes === undefined ? "-" : Buffer.from(bytes).toString("hex")}`;
              })
              .join(" "),
        };
      },
    },
    {
      kind: "indexeddb",
      make: async () => {
        const factory = new IDBFactory();
        const locks = new SimLocks();
        const name = `${INDEXEDDB_PREFIX}db`;
        return {
          backend: () =>
            createIndexedDbBackend({
              database: () => openIndexedDb(factory, name),
              name: "db",
              locks,
            }),
          image: async () => {
            const db = await openIndexedDb(factory, name);
            const parts: string[] = [];
            try {
              await db.transaction(["roots", "data", "log"], "readonly", "relaxed", (tx) => {
                for (const store of ["roots", "data", "log"])
                  tx.store(store).getAll({}, (values) => {
                    parts.push(
                      `${store}:${JSON.stringify(values, (_key, value: unknown) =>
                        value instanceof ArrayBuffer ? Buffer.from(value).toString("hex") : value,
                      )}`,
                    );
                  });
              });
            } finally {
              db.close();
            }
            return parts.join(" ");
          },
        };
      },
    },
  ];

  for (const { kind, make } of backends)
    it(`runs on every ${kind} open: fresh, populated, and reopened stores are current and unchanged`, async () => {
      const store = await make();
      // Fresh store: no root yet, at the stamped barrier.
      const backend = store.backend();
      const lease = await backend.acquire({ timeoutMs: 2_000 });
      const session = await backend.open(lease);
      expect(nativeOpenUpgradeReport(session)).toEqual({
        from: CURRENT_FORMAT_VERSION,
        to: CURRENT_FORMAT_VERSION,
        steps: [],
      });
      await session.resetLog();
      await session.writeData(0, new Uint8Array([1, 2, 3]));
      await session.publish(new Uint8Array([9, 9, 9]));
      await session.close();
      await lease.release();
      // Populated store: the root's own writer selector is read under the fence.
      const before = await store.image();
      for (let round = 0; round < 2; round++) {
        const again = store.backend();
        const reopened = await again.acquire({ timeoutMs: 2_000 });
        const reopenedSession = await again.open(reopened);
        expect(nativeOpenUpgradeReport(reopenedSession)).toEqual({
          from: CURRENT_FORMAT_VERSION,
          to: CURRENT_FORMAT_VERSION,
          steps: [],
        });
        expect(await reopenedSession.readRoot()).toEqual(new Uint8Array([9, 9, 9]));
        await reopenedSession.close();
        await reopened.release();
      }
      // The no-op upgrade wrote nothing to the root, log or data.
      expect(await store.image()).toBe(before);
    });

  it("refuses a store the native chain cannot bring to this build's format, before any write", async () => {
    const writes: string[] = [];
    const session = {
      readRootSlot: async () => null,
      publish: async () => void writes.push("publish"),
    };
    for (const [state, message] of [
      [{ root: CURRENT_FORMAT_VERSION - 1, barrier: CURRENT_FORMAT_VERSION }, /predates/],
      [{ root: CURRENT_FORMAT_VERSION + 1, barrier: CURRENT_FORMAT_VERSION + 1 }, /newer/],
      [{ root: CURRENT_FORMAT_VERSION, barrier: CURRENT_FORMAT_VERSION + 1 }, /newer/],
    ] as const) {
      const error = await rejection(
        upgradeNativeStoreOnOpen({ state, session, guard: () => undefined }),
      );
      expect(error).toBeInstanceOf(DurableFormatError);
      expect(error.message).toMatch(message);
      expect(nativeOpenUpgradeReport(session)).toBeUndefined();
    }
    // An impossible pair is corruption.
    await expect(
      upgradeNativeStoreOnOpen({
        state: { root: CURRENT_FORMAT_VERSION, barrier: CURRENT_FORMAT_VERSION - 1 },
        session,
        guard: () => undefined,
      }),
    ).rejects.toBeInstanceOf(StoreCorruptionError);
    expect(writes).toEqual([]);
  });

  it("publishes a registered native step through its publication, fenced, and reads its root back", async () => {
    // A hypothetical predecessor (CURRENT - 1) and its step: the native host's mechanics over a
    // session double holding genuine root slots (root-slot.ts encodes the current selectors).
    const slots: [Uint8Array | null, Uint8Array | null] = [
      encodeRootSlot(1, new Uint8Array([1])),
      null,
    ];
    let sequence = 1;
    let owned = true;
    const events: string[] = [];
    const session = {
      readRootSlot: async (slot: 0 | 1) => slots[slot],
      publish: async (root: Uint8Array) => {
        events.push("publish");
        sequence++;
        slots[sequence % 2 === 0 ? 1 : 0] = encodeRootSlot(sequence, root);
      },
    };
    // A registered step brings its publication (upgrade.ts wires none for the native chain).
    const publishRoot: FormatUpgradeHost<Uint8Array>["publishRoot"] = async (
      _version,
      staged,
      fence,
    ) => {
      fence();
      await session.publish(staged);
    };
    const previous = CURRENT_FORMAT_VERSION - 1;
    const registry = new FormatUpgradeRegistry<FormatUpgradeHost<Uint8Array>, Uint8Array>(
      previous,
      [
        {
          from: previous,
          to: CURRENT_FORMAT_VERSION,
          name: "previous→current",
          convert: async () => (events.push("convert"), new Uint8Array([2])),
        },
      ],
    );
    const report = await upgradeNativeStoreOnOpen(
      {
        state: { root: previous, barrier: CURRENT_FORMAT_VERSION },
        session,
        publishRoot,
        guard: () => {
          events.push("guard");
          if (!owned) throw new OwnershipLostError(1);
        },
      },
      registry,
    );
    expect(report).toEqual({
      from: previous,
      to: CURRENT_FORMAT_VERSION,
      steps: ["previous→current"],
    });
    expect(nativeOpenUpgradeReport(session)).toBe(report);
    // The flip ran after an ownership check inside the publication (the fence), then was read
    // back from both slots; ownership was checked again before the report.
    expect(events.indexOf("publish")).toBeGreaterThan(events.indexOf("convert"));
    expect(events[events.indexOf("publish") - 1]).toBe("guard");
    expect(events.at(-1)).toBe("guard");
    expect(slots[1]).not.toBeNull();
    // A stale opener publishes nothing: the same step under lost ownership.
    owned = false;
    const before = [...slots];
    await expect(
      upgradeNativeStoreOnOpen(
        {
          state: { root: previous, barrier: CURRENT_FORMAT_VERSION },
          session,
          publishRoot,
          guard: () => {
            if (!owned) throw new OwnershipLostError(1);
          },
        },
        registry,
      ),
    ).rejects.toBeInstanceOf(OwnershipLostError);
    expect(slots).toEqual(before);
    // Without a wired publication, a step converts but refuses at the flip and writes nothing.
    owned = true;
    await expect(
      upgradeNativeStoreOnOpen(
        {
          state: { root: previous, barrier: CURRENT_FORMAT_VERSION },
          session,
          guard: () => undefined,
        },
        registry,
      ),
    ).rejects.toThrow(/No publication is wired/);
    expect(slots).toEqual(before);
  });
});
