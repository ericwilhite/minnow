/** A guarded upsert's comparison value is validated and copied in one bounded, cycle-safe walk. */
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { column, schema, table } from "../../engine/schema.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { MinnowDatabase } from "./database.js";

describe("upsert(..., { conflictWhere }) value capture", () => {
  let db: MinnowDatabase;
  beforeAll(async () => {
    db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    await db.migrate(
      schema([
        table(
          "t",
          {
            id: column.integer(),
            v: column.integer(),
            b: column.bytea(),
            at: column.timestamptz(),
          },
          { primaryKey: ["id"] },
        ),
      ]),
    );
    await db.insert("t", [{ id: 1, v: 1, b: new Uint8Array([1]), at: new Date(0) }]);
  });
  afterAll(async () => {
    await db.close();
  });

  const row = (v: number) => ({ id: 1, v, b: new Uint8Array([1]), at: new Date(0) });
  const upsertWith = (value: unknown, column = "v") =>
    db.upsert("t", [row(2)], {
      conflictWhere: { column, operator: "=", value: value as never },
    });

  it("refuses a cyclic array with TypeError instead of overflowing the stack", async () => {
    const cyclic: unknown[] = [1];
    cyclic.push(cyclic);
    await expect(upsertWith(cyclic)).rejects.toThrow(TypeError);
    await expect(upsertWith(cyclic)).rejects.toThrow(/cycle/u);
  });

  it("refuses arrays nested past the bound with TypeError, and accepts a shared non-cyclic reference", async () => {
    let deep: unknown = 1;
    for (let i = 0; i < 100_000; i++) deep = [deep];
    await expect(upsertWith(deep)).rejects.toThrow(TypeError);
    await expect(upsertWith(deep)).rejects.toThrow(/nests deeper/u);
    // The same array twice is not a cycle: the walk only refuses an array inside itself.
    const shared = [1];
    await expect(upsertWith([shared, shared])).rejects.not.toThrow(/cycle|nests deeper/u);
  });

  it("refuses SharedArrayBuffer and views of one, however they are disguised", async () => {
    const sab = new SharedArrayBuffer(4);
    await expect(upsertWith(sab, "b")).rejects.toThrow(/SharedArrayBuffer/u);
    await expect(upsertWith(new Uint8Array(sab), "b")).rejects.toThrow(/SharedArrayBuffer/u);
    const disguised = new Uint8Array(sab);
    Object.defineProperty(disguised, "buffer", { value: new ArrayBuffer(4) });
    await expect(upsertWith(disguised, "b")).rejects.toThrow(/SharedArrayBuffer/u);
    await expect(upsertWith([new Uint8Array(sab)], "b")).rejects.toThrow(/SharedArrayBuffer/u);
  });

  it("copies dates through the intrinsic getTime and refuses a fake date", async () => {
    const date = new Date(0);
    date.getTime = () => 123_456_789;
    const result = await db.upsert("t", [row(5)], {
      conflictWhere: { column: "at", operator: "=", value: date },
      returning: ["v"],
    });
    // The stored row's `at` is epoch 0: the overridden getTime was not consulted.
    expect(result.rows()).toEqual([{ v: 5 }]);
    const fake = Object.create(Date.prototype) as Date;
    await expect(upsertWith(fake, "at")).rejects.toThrow(/valid parameter value/u);
  });

  it("copies bytes before the call returns, so a later write to the input changes nothing", async () => {
    const bytes = new Uint8Array([1]);
    const pending = db.upsert("t", [row(9)], {
      conflictWhere: { column: "b", operator: "=", value: bytes },
      returning: ["v"],
    });
    bytes[0] = 7;
    expect((await pending).rows()).toEqual([{ v: 9 }]);
  });
});
