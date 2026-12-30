/**
 * A row group whose write fails reports the failure that ended it.
 *
 * Law (page/writer.ts `GroupWriter.finish`): it throws the error that stopped it, after it has
 * returned every buffer; an extent whose seal failed is the extent writer's to clean up
 * (storage/space.ts `Builder.seal`). The write path keeps that error as the database's failure,
 * so it is what an app is told about its storage.
 *
 * Found by injecting one storage failure at a time (2026-12-23): the abort sealed the builder a
 * second time, and "The builder is sealed" replaced the storage's own error.
 */
import { expect, it } from "vitest";
import type { ExtentWriter } from "../storage/extents.js";
import { MemoryExtentSpace } from "./memory-extents.js";
import { vectorOf } from "./test-support.js";
import { GroupWriter } from "./writer.js";

const ROWS = 2_000;
const INTS = 24;

/** Writes one group whose `k`th append or seal fails (0: none); how many it made, and its error. */
async function write(k: number) {
  let calls = 0,
    held = 0;
  const failed: string[] = [];
  const reason = new Error("The disk is full");
  const fails = <T>(name: string, work: () => Promise<T>) => {
    if (++calls !== k) return work();
    failed.push(name);
    // The work is done first, as in storage that fails after it began: a seal is not open again.
    return work().then(() => Promise.reject(reason));
  };
  const extents = new MemoryExtentSpace().beginWrite("failed seal");
  const open = extents.open.bind(extents);
  extents.open = (capacity) => {
    const builder = open(capacity);
    const append = builder.append.bind(builder),
      seal = builder.seal.bind(builder);
    builder.append = (parts) => fails("append", () => append(parts));
    builder.seal = () => fails("seal", seal);
    return builder;
  };
  const text = { kind: "text" as const },
    int = { kind: "int32" as const, bits: 32 as const };
  const writer = new GroupWriter({
    // One column streams into its own extent; the others share one, and their summaries another.
    columns: [text, ...Array.from({ length: INTS }, () => int)].map((type, k) => ({
      columnId: k + 1,
      type,
    })),
    writer: extents satisfies ExtentWriter,
    charge: {
      allocate: (bytes) => {
        held += bytes;
        return true;
      },
      free: (bytes) => {
        held -= bytes;
      },
    },
    maxRows: ROWS,
  });
  const encoder = new TextEncoder();
  let error: unknown = null;
  try {
    await writer.append(
      [
        vectorOf(
          text,
          Array.from({ length: ROWS }, (_, row) =>
            encoder.encode(`${String(row)}:`.padEnd(200, String(row * 7919))),
          ),
        ),
        ...Array.from({ length: INTS }, (_, k) =>
          vectorOf(
            int,
            Array.from({ length: ROWS }, (_, row) => (row * (k + 1)) % 1009),
          ),
        ),
      ],
      ROWS,
    );
    await writer.finish();
  } catch (caught) {
    error = caught;
    await writer.abort().catch(() => undefined);
  }
  return { calls, held, error, reason, failed: failed[0] };
}

it("throws the storage's own error, whichever append or seal of a group fails", async () => {
  const whole = await write(0);
  expect(whole.error).toBeNull();
  const failed = { append: 0, seal: 0 };
  for (let k = 1; k <= whole.calls; k++) {
    const { error, reason, held, failed: name } = await write(k);
    expect(error, `call ${String(k)}, ${String(name)}`).toBe(reason);
    expect(held, `call ${String(k)}: every buffer returned`).toBe(0);
    if (name === "append" || name === "seal") failed[name]++;
  }
  // The streamed column's, the shared pack's and the summaries' own.
  expect(failed.seal).toBeGreaterThanOrEqual(3);
  expect(failed.append).toBeGreaterThanOrEqual(3);
});
