/**
 * A native step that is short of memory waits for the readers that may give some back, and only
 * for those.
 *
 * Law (next/memory/README.md, "The backstop"): a statement finishes or is refused with 53200. A
 * reader that opened after the step's relief sees the state relief published, so it holds none of
 * the rows that relief replaced, and its end returns none. When readers come without a break, a
 * step that waits for them too never ends, and they are refused for the memory it holds.
 */
import { expect, it, vi } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import { Governor } from "../memory/governor.js";
import { yieldTask } from "../task.js";
import { NativeWriteSteps } from "../write/native-step.js";
import { batch, ints, rules, texts } from "../write/test-support.js";
import { StorageCore } from "./storage-core.js";

const MiB = 1 << 20;
const CAP = 32 * MiB;
/** More rounds than readers it has to wait for. */
const ROUNDS = 8;

for (const seed of seedsFor("next-native-step-later-readers", [0xb721]))
  it(`waits for the readers before it, not for those that come later (${String(seed)})`, async () => {
    let publishing: () => void = () => undefined,
      publish: () => void = () => undefined;
    const flushed = new Promise<void>((resolve) => {
        publishing = resolve;
      }),
      go = new Promise<void>((resolve) => {
        publish = resolve;
      });
    const governor = new Governor(CAP),
      core = new StorageCore(128);
    Object.defineProperty(core.harness, "governor", { value: governor });
    Object.defineProperty(core.harness, "tuning", {
      value: {
        merges: { mode: "off" },
        beforeFlushPublish: async () => {
          publishing();
          await go;
        },
      },
    });
    const { path } = await core.open().then(() => core.harness);
    const stop = new AbortController();
    const pins: Array<ReturnType<typeof path.pin>> = [];
    let step: Promise<unknown> = Promise.resolve();
    const wait = vi.spyOn(NativeWriteSteps.prototype, "wait");
    const begin = async () => {
      await core.execute("CREATE TABLE t(id INT PRIMARY KEY, v TEXT)");
      const id = path.catalog.tables[0]?.id ?? 0;
      const text = "x".repeat(40_000 + (seed % 1000));
      const insert = (from: number, count: number) => {
        const ids = Array.from({ length: count }, (_, i) => from + i);
        return core.write((write) =>
          write.table(id).insert(batch(ints(ids), texts(ids.map(() => text))), null),
        );
      };
      await insert(0, 128);
      await insert(128, 1);
      await flushed;
      const writer = await path.begin();
      const owner = writer.statement({ rules });
      // The statement's own read keeps the rows that the flush replaces, as long as it waits.
      const own = owner.readOwn();
      const rows = await governor.admit({
        label: "own read",
        minimumBytes: 16384,
        spillable: false,
      });
      const recipe = own.internalTable(id).prepareRead({ budget: rows });
      return { writer, owner, rows, recipe };
    };
    const { writer, owner, rows, recipe } = await begin();
    try {
      pins.push(path.pin());
      publish();
      await path.quiesce();
      expect(path.stats().borrowedChunkBytes, "rows the own read keeps").toBeGreaterThan(MiB);
      const free = await owner.prepareNativeStep(0, stop.signal, { includesProgress: true });
      const bytes = free.capacityBytes - free.protectedWriteBytes + MiB;
      free.release();
      let outcome: unknown = "waits";
      step = owner.prepareNativeStep(bytes, stop.signal, { includesProgress: true }).then(
        (boundary) => {
          boundary.release();
          outcome = "served";
        },
        (error: unknown) => {
          outcome = error;
        },
      );
      const turns = async (until: () => boolean) => {
        for (let turn = 0; turn < 200 && !until(); turn++) await yieldTask();
      };
      await turns(() => wait.mock.calls.length > 0);
      expect(wait.mock.calls.length, "the step waits").toBe(1);
      // One that came later leaves: the first one is still there.
      const later = path.pin();
      later.release();
      await turns(() => wait.mock.calls.length > 1);
      expect(outcome).toBe("waits");
      // From here on there is always a reader, each newer than the wait.
      for (let round = 0; round < ROUNDS && outcome === "waits"; round++) {
        const calls = wait.mock.calls.length;
        pins.push(path.pin());
        pins.shift()?.release();
        await turns(() => outcome !== "waits" || wait.mock.calls.length > calls);
      }
      expect(path.shared.readers.count, "a later reader is open").toBeGreaterThan(
        owner.nativeReaderCount,
      );
      expect(outcome).toMatchObject({ code: "MINNOW_MEMORY_ADMISSION", sqlState: "53200" });
    } finally {
      stop.abort(new Error("the case ended"));
      publish();
      await step;
      wait.mockRestore();
      for (const pin of pins) pin.release();
      recipe?.close();
      rows.close();
      await owner.closeNativeCommands();
      writer.rollback();
      await core.close();
    }
    expect(governor.usedBytes).toBe(0);
  });
