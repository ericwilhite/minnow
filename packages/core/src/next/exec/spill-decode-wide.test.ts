/**
 * A spill page whose view is not 8-byte aligned is decoded from an aligned copy, and its wide
 * NUMERIC coefficients become BigInts only once that copy exists, so decoding can ask for room
 * twice. A caller that names a refusal gets the exact values or 53200, never the bare "A spill
 * page could not be decoded". Real `SpillIo`, `Pool` and `PageWriter`; the grant holds nothing
 * past the pool and lends what a step asks for.
 */
import { expect, it } from "vitest";
import type { Grant, Loan } from "../memory/governor.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { ANYNUM, valueAt, vectorOf } from "./join-fixtures.js";
import { PageWriter, SpillFiles } from "./spill-pages.js";
import { Charge, Pool, SpillIo } from "./spill-pool.js";
import type { FlatVector } from "../vector/vector.js";

function grant(limit: number): Grant {
  const ledger = {
    label: "spill-decode-wide",
    held: 0,
    limit,
    allocate(bytes: number) {
      if (ledger.held + bytes > ledger.limit) return false;
      ledger.held += bytes;
      return true;
    },
    free(bytes: number) {
      ledger.held -= bytes;
    },
    borrow(bytes: number): Promise<Loan> {
      ledger.limit += bytes;
      return Promise.resolve({
        bytes,
        repay: () => {
          ledger.limit -= bytes;
        },
      });
    },
  };
  return ledger as unknown as Grant;
}

it("decodes a misaligned page of wide coefficients exactly, or refuses it 53200", async () => {
  const value = 2n ** 1024n;
  const roomy = new Charge(grant(64 << 20));
  const writer = new PageWriter(new Pool(roomy, 1 << 20), 16 * 1024);
  const encoded = writer.encode(
    { queryId: 1, run: 0, partition: 0, sequence: 0 },
    [vectorOf(ANYNUM, [value]) as FlatVector],
    1,
  );
  if (encoded === null) throw new Error("the page could not be encoded");
  // The same valid page behind a view at byte offset 1.
  const buffer = new Uint8Array(encoded.length + 1);
  buffer.set(encoded, 1);
  const bytes = buffer.subarray(1);
  // The pool has room for the held page and nothing else.
  const g = grant(bytes.length);
  const charge = new Charge(g);
  const pool = new Pool(charge, bytes.length);
  const io = new SpillIo(
    pool,
    new SpillFiles(new MemorySpillService(), 1, roomy),
    writer,
    { grant: g, queryId: 1 },
    () => undefined,
  );
  expect(pool.allocate(bytes.length)).toBe(true);
  const page = { bytes, charged: bytes.length };
  const decoded = await io.decode(page, [ANYNUM], "test page").then(
    (d) => d,
    (error: unknown) => error,
  );
  if ("columns" in (decoded as object)) {
    const column = (decoded as { columns: FlatVector[] }).columns[0];
    expect(column === undefined ? undefined : valueAt(column, 0)).toBe(value);
  } else expect(decoded).toMatchObject({ sqlState: "53200", code: "MINNOW_MEMORY_ADMISSION" });
});
