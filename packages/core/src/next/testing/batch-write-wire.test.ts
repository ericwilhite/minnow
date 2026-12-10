/**
 * How a batch write's rows cross from the client to the owner.
 *
 * - The client reads the caller's arrays once, by the request's structured clone, as it reads a
 *   statement's parameters, and packs the clone into buffers (owner/client-input.ts
 *   `packColumns`). So holes, non-enumerable indexes, proxies, getters and shared arrays behave
 *   as they do for the SQL INSERT of the same values.
 * - A raw protocol client may send its own `utf8` columns. A slot carries the string its bytes
 *   decode to, and one that is not UTF-8 is refused. Offsets out of order or past the bytes are
 *   a protocol error refused before anything runs (exec/input-relation.ts `checkText`).
 */
import { expect, it } from "vitest";
import type { Result } from "../owner/api.js";
import { DEFAULT_RESULT_WINDOW_BYTES } from "../owner/protocol.js";
import type { WireInputColumn } from "../owner/frame.js";
import { packColumns } from "../owner/client-input.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

class RawClient extends MinnowDatabaseClient {
  raw(
    table: string,
    names: string[],
    columns: WireInputColumn[],
    rowCount: number,
  ): Promise<Result> {
    return this.request({
      t: "write",
      session: this.session,
      table,
      op: "insert",
      names,
      columns,
      rowCount,
      returning: null,
      ignoreConflicts: false,
      result: { windowBytes: DEFAULT_RESULT_WINDOW_BYTES, frameRows: null, wantRows: true },
    });
  }
}

type Utf8Column = Extract<WireInputColumn, { kind: "utf8" }>;
const utf8 = (parts: readonly number[][], validity: Uint32Array | null = null): Utf8Column => {
  const offsets = new Int32Array(parts.length + 1);
  parts.forEach((part, i) => (offsets[i + 1] = (offsets[i] ?? 0) + part.length));
  return { kind: "utf8", bytes: Uint8Array.from(parts.flat()), offsets, validity };
};
const bytes = (text: string) => [...new TextEncoder().encode(text)];

async function outcome(work: Promise<Result>): Promise<unknown> {
  try {
    return { ok: (await work).affectedRows };
  } catch (error) {
    const e = error as { name?: string; code?: string; sqlState?: unknown; message?: string };
    return { error: e.code ?? e.name, state: e.sqlState, message: e.message };
  }
}

it("utf8 slots write the strings they decode to, and are refused when they do not decode", async () => {
  const owner = await publicOwner();
  const db = new RawClient(owner.client, { ready: Promise.resolve() });
  try {
    await db.execute("CREATE TABLE t (id INT, s TEXT, n NUMERIC(6,2))");
    const ids = (count: number, from: number): WireInputColumn => ({
      kind: "i32",
      values: Int32Array.from({ length: count }, (_, i) => from + i),
      validity: null,
    });
    // Decodes: ASCII, 2-, 3- and 4-byte characters, an empty value, and a null slot whose bytes
    // (ignored) are not UTF-8.
    const clean = [bytes("a"), bytes("é"), bytes("€"), bytes("😀"), [], [0xff]];
    const written = await outcome(
      db.raw("t", ["id", "s"], [ids(6, 1), utf8(clean, Uint32Array.of(0b011111))], 6),
    );
    expect(written).toEqual({ ok: 6 });
    expect((await db.query("SELECT id, s FROM t ORDER BY id")).tuples()).toEqual([
      [1, "a"],
      [2, "é"],
      [3, "€"],
      [4, "😀"],
      [5, ""],
      [6, null],
    ]);
    // Offsets out of order or past the bytes are a protocol error, like a short column.
    const misplaced: Record<string, Utf8Column> = {
      "offsets past the bytes": {
        ...utf8([bytes("A"), bytes("B")]),
        offsets: Int32Array.of(0, 1, 1 << 20),
      },
      "descending offsets": { ...utf8([bytes("AB"), []]), offsets: Int32Array.of(0, 2, 1) },
    };
    for (const [name, column] of Object.entries(misplaced))
      expect(await outcome(db.raw("t", ["id", "s"], [ids(2, 10), column], 2)), name).toMatchObject({
        error: "TypeError",
      });
    // Text that is not UTF-8 is refused, into TEXT and into NUMERIC, and writes nothing.
    const malformed: Record<string, Utf8Column> = {
      "invalid byte": utf8([bytes("ok"), [0x61, 0xff]]),
      // "é" split across two values: each half alone is not UTF-8.
      "split character": utf8([bytes("aé").slice(0, 2), bytes("é").slice(1)]),
      overlong: utf8([[0xc0, 0x80], bytes("ok")]),
      surrogate: utf8([[0xed, 0xa0, 0x80]]),
    };
    for (const [name, column] of Object.entries(malformed)) {
      const count = column.offsets.length - 1;
      for (const target of ["s", "n"])
        expect(
          await outcome(db.raw("t", ["id", target], [ids(count, 10), column], count)),
          `${name} into ${target}`,
        ).not.toHaveProperty("ok");
    }
    // A zero byte is refused as SQL refuses it, naming the value.
    const zero = await outcome(
      db.raw("t", ["id", "s"], [ids(2, 10), utf8([bytes("ok"), [0x61, 0x00, 0x62]])], 2),
    );
    const sql = (await outcome(
      db.execute("INSERT INTO t (id, s) VALUES (10, 'ok'), (11, $1)", ["a\0b"]),
    )) as { message: string };
    expect(zero).toEqual({
      error: "MINNOW_PARAMETER_BIND",
      state: "22021",
      message: `column "s", row 2: ${sql.message}`,
    });
    // Nothing a refused batch carried was written.
    expect((await db.query("SELECT count(*) FROM t")).tuples()).toEqual([[6]]);
  } finally {
    await owner.close();
  }
});

it("the caller's arrays are read once, by the clone, as a statement's parameters are", async () => {
  const owner = await publicOwner();
  const db = new RawClient(owner.client, { ready: Promise.resolve() });
  try {
    await db.execute("CREATE TABLE t (id INT, v INT)");
    const both = async (values: unknown[]) => ({
      sql: await outcome(db.execute("INSERT INTO t (id) VALUES ($1), ($2)", values as never)),
      batch: await outcome(db.insert("t", { columns: { id: values as never } })),
    });
    // A non-enumerable index is not cloned: a missing value (22023), as a parameter.
    const hidden = [1, 2];
    Object.defineProperty(hidden, 1, { value: 42, enumerable: false });
    const refusedHidden = await both(hidden);
    expect(refusedHidden.batch).toMatchObject({ state: "22023" });
    expect(refusedHidden.sql).toMatchObject({ state: "22023" });
    expect(refusedHidden.batch).not.toHaveProperty("ok");
    // A proxy is not cloneable, for a statement and a batch alike.
    const proxied = await both(new Proxy([1, 2], {}));
    // (A DataCloneError is a DOMException, whose legacy code is 25.)
    expect(proxied.batch).toMatchObject({ error: 25 });
    expect(proxied.batch).toEqual(proxied.sql);
    expect((await db.query("SELECT count(*) FROM t")).tuples()).toEqual([[0]]);
    // One array named by two columns is cloned once, so its getter runs once and both columns
    // get the value it returned.
    let reads = 0;
    const shared: number[] = [];
    Object.defineProperty(shared, 0, { get: () => ++reads, enumerable: true });
    expect(await outcome(db.insert("t", { columns: { id: shared, v: shared } }))).toEqual({
      ok: 1,
    });
    expect(reads).toBe(1);
    expect((await db.query("SELECT id, v FROM t")).tuples()).toEqual([[1, 1]]);
  } finally {
    await owner.close();
  }
});

it("a NaN is stored as the canonical NaN a number parameter binds to", async () => {
  const owner = await publicOwner();
  const db = new RawClient(owner.client, { ready: Promise.resolve() });
  try {
    await db.execute("CREATE TABLE t (id INT, f DOUBLE PRECISION)");
    const payload = new Float64Array(new BigUint64Array([0x7ff8000000001234n]).buffer)[0] ?? 0;
    await db.execute("INSERT INTO t VALUES (1, $1)", [payload]);
    await db.insert("t", [{ id: 2, f: payload }]);
    const view = (await db.query("SELECT f FROM t ORDER BY id")).column(0);
    if (view.kind !== "float64") throw new TypeError(`float64 column expected, got ${view.kind}`);
    const values = view.values;
    const bits = [...new BigUint64Array(values.buffer, values.byteOffset, values.length)];
    expect(bits).toEqual([0x7ff8000000000000n, 0x7ff8000000000000n]);
  } finally {
    await owner.close();
  }
});

it("packing stores a NaN as the canonical NaN whatever bits it arrived with", () => {
  // V8's structured clone already canonicalizes NaN; other engines need not.
  const payload = new Float64Array(new BigUint64Array([0x7ff8000000001234n]).buffer)[0] ?? 0;
  const [packed] = packColumns([{ kind: "values", values: [payload, 1] }]);
  if (packed?.kind !== "f64") throw new TypeError("f64 column expected");
  expect([...new BigUint64Array(packed.values.buffer)][0]).toBe(0x7ff8000000000000n);
});
