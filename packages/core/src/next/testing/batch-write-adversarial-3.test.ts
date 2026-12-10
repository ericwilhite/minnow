/**
 * Adversarial review of 4dff827b and df56b9bd (branch f1-batch-insert):
 * - one-row `#bound` holds unreleased per-column scratch in `this.workspace` (`#held`),
 * - one-row `#bound` throws 53200 instead of returning REFUSED when an earlier column's `#charge`
 *   fallback consumed workspace room,
 * - `checkShape` uses `column.kind in ARRAYS`, letting `kind: "constructor"` bypass validation.
 */
import { expect, it } from "vitest";
import type { Result } from "../owner/api.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import type { WireInputColumn } from "../owner/frame.js";
import { DEFAULT_RESULT_WINDOW_BYTES } from "../owner/protocol.js";
import { publicOwner } from "./public-owner.test.fixture.js";

class RawClient extends MinnowDatabaseClient {
  raw(
    table: string,
    names: string[],
    columns: WireInputColumn[],
    rowCount: number,
    op: "insert" | "upsert" = "insert",
  ): Promise<Result> {
    return this.request({
      t: "write",
      session: this.session,
      table,
      op,
      names,
      columns,
      rowCount,
      returning: null,
      ignoreConflicts: false,
      result: { windowBytes: DEFAULT_RESULT_WINDOW_BYTES, frameRows: null, wantRows: true },
    });
  }
}

type Outcome =
  | { readonly ok: number | null }
  | { readonly error: string; readonly state: unknown; readonly message: string };

async function outcome(work: Promise<unknown>): Promise<Outcome> {
  try {
    const result = (await work) as { affectedRows?: number | null } | undefined;
    return { ok: result?.affectedRows ?? null };
  } catch (error) {
    const e = error as { name?: string; code?: string; sqlState?: unknown; message?: string };
    return { error: e.code ?? e.name ?? "", state: e.sqlState, message: e.message ?? "" };
  }
}

it("one-row batch with two ENUM columns or ENUM + wide NUMERIC bigint fails 53200 at default cap (df56b9bd regression)", async () => {
  const owner = await publicOwner();
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    await db.execute("CREATE TYPE mood AS ENUM ('a', 'b')");
    await db.execute("CREATE TABLE e_sql (e1 mood, e2 mood)");
    await db.execute("CREATE TABLE e_batch (e1 mood, e2 mood)");
    const sqlEnum = await outcome(
      db.execute("INSERT INTO e_sql (e1, e2) VALUES ($1, $2)", ["a", "b"]),
    );
    const batchEnum = await outcome(db.insert("e_batch", [{ e1: "a", e2: "b" }]));
    expect(sqlEnum).toEqual({ ok: 1 });
    expect(batchEnum).toEqual(sqlEnum);

    await db.execute("CREATE TABLE en_sql (e1 mood, n NUMERIC)");
    await db.execute("CREATE TABLE en_batch (e1 mood, n NUMERIC)");
    const sqlNum = await outcome(
      db.execute("INSERT INTO en_sql (e1, n) VALUES ($1, $2)", ["a", 10n ** 30n]),
    );
    const batchNum = await outcome(db.insert("en_batch", [{ e1: "a", n: 10n ** 30n }]));
    expect(sqlNum).toEqual({ ok: 1 });
    expect(batchNum).toEqual(sqlNum);
  } finally {
    await owner.close();
  }
});

it("one-row batch with bigint-in-TEXT before NUMERIC fails 53200 instead of taking progress loan", async () => {
  const owner = await publicOwner({ capBytes: 24 << 20 });
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    await db.execute("CREATE TABLE tn_sql (s TEXT, n NUMERIC)");
    await db.execute("CREATE TABLE tn_batch (s TEXT, n NUMERIC)");
    const big = 10n ** 1_000_000n;
    const zeros = "0".repeat(100_000);
    const sqlOut = await outcome(
      db.execute("INSERT INTO tn_sql (s, n) VALUES ($1, $2)", [big, zeros]),
    );
    const batchOut = await outcome(db.insert("tn_batch", [{ s: big, n: zeros }]));
    expect(sqlOut).toEqual({ ok: 1 });
    expect(batchOut).toEqual(sqlOut);
  } finally {
    await owner.close();
  }
});

it("checkShape prototype-key lookup lets raw kind 'constructor' bypass TypeError and insert NULL (4dff827b)", async () => {
  const owner = await publicOwner();
  const db = new RawClient(owner.client, { ready: Promise.resolve() });
  try {
    await db.execute("CREATE TABLE proto_t (n INT)");
    const nullCol = {
      kind: "constructor",
      values: { buffer: new ArrayBuffer(0), length: 1 },
      validity: Uint32Array.of(0),
    } as unknown as WireInputColumn;
    const nonNullCol = {
      kind: "constructor",
      values: { buffer: new ArrayBuffer(0), length: 1 },
      validity: null,
    } as unknown as WireInputColumn;
    expect(await outcome(db.raw("proto_t", ["n"], [nullCol], 1))).toMatchObject({
      error: "TypeError",
    });
    expect(await outcome(db.raw("proto_t", ["n"], [nonNullCol], 1))).toMatchObject({
      error: "TypeError",
    });
    expect((await db.query("SELECT count(*) FROM proto_t")).tuples()).toEqual([[0]]);
  } finally {
    await owner.close();
  }
});
