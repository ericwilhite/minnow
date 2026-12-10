/**
 * Adversarial review tests for PR #170 (869cb3e1, stacked on #175 at a356e043).
 *
 * Each test below reproduces a behavioral divergence:
 * - Divergences 1–3 pass on a356e043 and fail on 869cb3e1.
 * - Divergences 4–5 fail on both a356e043 and 869cb3e1 against parameterized SQL INSERT.
 */
import { expect, it } from "vitest";
import type { Result } from "../owner/api.js";
import { DEFAULT_RESULT_WINDOW_BYTES } from "../owner/protocol.js";
import type { WireInputColumn } from "../owner/frame.js";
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

type Outcome =
  | { readonly ok: number | null }
  | { readonly error: unknown; readonly state: unknown; readonly message: string };

async function outcome(work: Promise<unknown>): Promise<Outcome> {
  try {
    const result = (await work) as { affectedRows?: number | null } | undefined;
    return { ok: result?.affectedRows ?? null };
  } catch (error) {
    const e = error as { name?: string; code?: string; sqlState?: unknown; message?: string };
    return { error: e.code ?? e.name ?? "", state: e.sqlState, message: e.message ?? "" };
  }
}

const enc = (text: string) => new TextEncoder().encode(text);

it("raw utf8 fractional offsets silently inject NUL bytes into TEXT on 869cb3e1 (passes on a356e043)", async () => {
  const owner = await publicOwner();
  const db = new RawClient(owner.client, { ready: Promise.resolve() });
  try {
    await db.execute("CREATE TABLE frac_nul (id INT, s TEXT)");
    // Valid slots (rows 1, 3, 5) each slice zero bytes via subarray(0,0.6), subarray(1,1.6),
    // subarray(2,2.8). checkText allows non-Int32Array fractional offsets; textBytesOf sums
    // 0.6 + 0.6 + 0.8 = 2 (integer, passes governor), and #fill advances `used` fractionally
    // without writing bytes, leaving zero-initialized 0x00 bytes stored as "\0".
    const offsets = Float64Array.of(0, 0.6, 1.0, 1.6, 2.0, 2.8) as unknown as Int32Array;
    const written = await outcome(
      db.raw(
        "frac_nul",
        ["id", "s"],
        [
          { kind: "i32", values: Int32Array.of(1, 2, 3, 4, 5), validity: null },
          { kind: "utf8", bytes: enc("abc"), offsets, validity: Uint32Array.of(0b10101) },
        ],
        5,
      ),
    );
    expect(written).toEqual({ ok: 5 });
    expect((await db.query("SELECT id, s FROM frac_nul ORDER BY id")).tuples()).toEqual([
      [1, ""],
      [2, null],
      [3, ""],
      [4, null],
      [5, ""],
    ]);
  } finally {
    await owner.close();
  }
});

it("raw utf8 NaN and fractional offsets bypass checkText and fail with internal RangeError on 869cb3e1 (passes on a356e043)", async () => {
  const owner = await publicOwner();
  const db = new RawClient(owner.client, { ready: Promise.resolve() });
  try {
    await db.execute("CREATE TABLE bad_off (id INT, s TEXT)");
    // NaN comparisons in checkText are all false; textBytesOf returns NaN and governor.allocate
    // throws internal RangeError("nonnegative byte count required").
    const nanOut = await outcome(
      db.raw(
        "bad_off",
        ["id", "s"],
        [
          { kind: "i32", values: Int32Array.of(1, 2), validity: null },
          {
            kind: "utf8",
            bytes: enc("ab"),
            offsets: Float64Array.of(0, NaN, 2) as unknown as Int32Array,
            validity: null,
          },
        ],
        2,
      ),
    );
    expect(nanOut).toEqual({ ok: 2 });
    expect((await db.query("SELECT id, s FROM bad_off ORDER BY id")).tuples()).toEqual([
      [1, ""],
      [2, "ab"],
    ]);

    await db.execute("DELETE FROM bad_off");
    // Fractional total (0.4 + 0.5 = 0.9) bypasses checkText and fails in governor.allocate with
    // internal RangeError("nonnegative byte count required").
    const fracOut = await outcome(
      db.raw(
        "bad_off",
        ["id", "s"],
        [
          { kind: "i32", values: Int32Array.of(1, 2, 3), validity: null },
          {
            kind: "utf8",
            bytes: enc("ab"),
            offsets: Float64Array.of(0, 0.4, 0.9, 1.4) as unknown as Int32Array,
            validity: Uint32Array.of(0b101),
          },
        ],
        3,
      ),
    );
    expect(fracOut).toEqual({ ok: 3 });
    expect((await db.query("SELECT id, s FROM bad_off ORDER BY id")).tuples()).toEqual([
      [1, ""],
      [2, null],
      [3, "a"],
    ]);
  } finally {
    await owner.close();
  }
});

it("raw utf8 SharedArrayBuffer TOCTOU commits NUL and invalid UTF-8 into TEXT storage on 869cb3e1 (passes on a356e043)", async () => {
  const owner = await publicOwner({ capBytes: 64 << 20 });
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    await db.execute("CREATE TABLE sab_toctou (id INT, s TEXT)");
    const gov = owner.core.harness.governor;

    const runCase = async (
      initialBytes: number[],
      initialValidity: number,
      mutate: (row2Bytes: Uint8Array, validity: Uint32Array) => void,
    ) => {
      await db.execute("DELETE FROM sab_toctou");
      const pad = new Uint8Array(8_000_000).fill(0x61);
      const bytes = new Uint8Array(new SharedArrayBuffer(pad.length + initialBytes.length));
      bytes.set(pad, 0);
      bytes.set(initialBytes, pad.length);
      const validity = new Uint32Array(new SharedArrayBuffer(4));
      validity[0] = 1 | (initialValidity << 1);

      await db.execute("BEGIN");
      // Hold 40 MiB of the 64 MiB cap so sizeInput completes on the 8 MiB row (~16 MiB needed)
      // and the write then deterministically queues in the governor before InputSource.#fill runs.
      const blocker = await gov.admit({
        label: "blocker",
        minimumBytes: 40 << 20,
        spillable: false,
      });
      const writePromise = owner.client.send({
        t: "write",
        session: 0,
        table: "sab_toctou",
        op: "insert",
        names: ["id", "s"],
        columns: [
          { kind: "i32", values: Int32Array.of(1, 2), validity: null },
          {
            kind: "utf8",
            bytes,
            offsets: Int32Array.of(0, pad.length, pad.length + initialBytes.length),
            validity,
          },
        ],
        rowCount: 2,
        returning: null,
        ignoreConflicts: false,
        result: { windowBytes: DEFAULT_RESULT_WINDOW_BYTES, frameRows: null, wantRows: false },
      }).promise;
      writePromise.catch(() => undefined);

      let queued = false;
      try {
        for (let i = 0; i < 400; i++) {
          const q = gov.queueLengths;
          if (q.admissions + q.session + q.loans > 0) {
            queued = true;
            break;
          }
          await new Promise((resolve) => setTimeout(resolve, 5));
        }
        expect(queued).toBe(true);
        mutate(bytes.subarray(pad.length), validity);
      } finally {
        blocker.close();
      }
      const res = await outcome(writePromise);
      await outcome(db.execute("COMMIT"));
      await outcome(db.execute("ROLLBACK"));
      const rows = (await db.query("SELECT id, s FROM sab_toctou WHERE id = 2")).tuples();
      return { res, rows };
    };

    // 1. Valid "aa" mutated to "a\0" after sizeInput: a356e043 refuses 22021; 869cb3e1 writes "a\0".
    const nul = await runCase([0x61, 0x61], 1, (b) => {
      b[1] = 0x00;
    });
    expect(nul.res).toMatchObject({ error: "MINNOW_PARAMETER_BIND", state: "22021" });
    expect(nul.rows).toEqual([]);

    // 2. Valid "aa" mutated to [0x61, 0xff] after sizeInput: a356e043 refuses; 869cb3e1 writes raw invalid UTF-8.
    const invalid = await runCase([0x61, 0x61], 1, (b) => {
      b[1] = 0xff;
    });
    expect(invalid.res).not.toHaveProperty("ok");
    expect(invalid.rows).toEqual([]);

    // 3. Initially NULL slot holding "a\0" (ignored by sizeInput), flipped valid before #fill:
    //    a356e043 refuses 22021; 869cb3e1 writes "a\0".
    const flipped = await runCase([0x61, 0x00], 0, (_b, v) => {
      v[0] = 0b11;
    });
    expect(flipped.res).toMatchObject({ error: "MINNOW_PARAMETER_BIND", state: "22021" });
    expect(flipped.rows).toEqual([]);
  } finally {
    await owner.close();
  }
});

it("raw utf8 null slot with large valid ascending byte span fails 53200 against SQL (fails on both a356e043 and 869cb3e1)", async () => {
  const owner = await publicOwner({ capBytes: 24 << 20 });
  const db = new RawClient(owner.client, { ready: Promise.resolve() });
  try {
    await db.execute("CREATE TABLE null_span_sql (id INT, s TEXT)");
    await db.execute("CREATE TABLE null_span_batch (id INT, s TEXT)");
    const sqlOut = await outcome(
      db.execute("INSERT INTO null_span_sql (id, s) VALUES ($1, $2)", [1, null]),
    );
    // Row 0 is NULL (validity = 0) with valid ascending offsets within bytes.length.
    // sizeInput adds (offsets[r+1] - offsets[r]) to buildBytes without checking validity,
    // inflating the progress reservation by 20 MiB and failing with 53200.
    const batchOut = await outcome(
      db.raw(
        "null_span_batch",
        ["id", "s"],
        [
          { kind: "i32", values: Int32Array.of(1), validity: null },
          {
            kind: "utf8",
            bytes: new Uint8Array(20_000_000),
            offsets: Int32Array.of(0, 20_000_000),
            validity: Uint32Array.of(0),
          },
        ],
        1,
      ),
    );
    expect(sqlOut).toEqual({ ok: 1 });
    expect(batchOut).toEqual(sqlOut);
  } finally {
    await owner.close();
  }
});

it("VARCHAR(5) and CHAR(5) batch inserts bypass 0A000 and length checks against SQL (fails on both a356e043 and 869cb3e1)", async () => {
  const owner = await publicOwner();
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    for (const prefix of ["sql", "batch"]) {
      await db.execute(`CREATE TABLE ${prefix}_vc (id INT, v VARCHAR(5), c CHAR(5))`);
      await db.execute(`CREATE TABLE ${prefix}_aud (id INT)`);
      await db.execute(`CREATE TABLE ${prefix}_vtr (id INT, v VARCHAR(5))`);
      await db.execute(
        `CREATE TRIGGER ${prefix}_vtr_bi BEFORE INSERT ON ${prefix}_vtr FOR EACH ROW BEGIN INSERT INTO ${prefix}_aud VALUES (NEW.id); END`,
      );
    }
    // Non-trigger route: SQL refuses VARCHAR(5)/CHAR(5) parameters with 0A000; batch accepts and
    // writes "hi", "toolong" (exceeds VARCHAR(5)), null, 123, and unpadded "hi" into CHAR(5).
    const cases: ReadonlyArray<readonly [string, string, number, string | number | null]> = [
      ["ok string", "v", 1, "hi"],
      ["overlong string", "v", 2, "toolong"],
      ["null", "v", 3, null],
      ["number", "v", 4, 123],
      ["char", "c", 5, "hi"],
    ];
    for (const [label, col, id, val] of cases) {
      const sqlOut = await outcome(
        db.execute(`INSERT INTO sql_vc (id, ${col}) VALUES ($1, $2)`, [id, val]),
      );
      const batchOut = await outcome(db.insert("batch_vc", [{ id, [col]: val }]));
      expect(sqlOut, label).toMatchObject({ error: "MINNOW_UNSUPPORTED_PLAN", state: "0A000" });
      expect(batchOut, label).toEqual(sqlOut);
    }

    // Trigger route: SQL still refuses null and number in VARCHAR(5) with 0A000; batch accepts them.
    for (const [label, id, val] of [
      ["trigger null", 1, null],
      ["trigger number", 2, 123],
    ] as const) {
      const sqlOut = await outcome(
        db.execute("INSERT INTO sql_vtr (id, v) VALUES ($1, $2)", [id, val]),
      );
      const batchOut = await outcome(db.insert("batch_vtr", [{ id, v: val }]));
      expect(sqlOut, label).toMatchObject({ error: "MINNOW_UNSUPPORTED_PLAN", state: "0A000" });
      expect(batchOut, label).toEqual(sqlOut);
    }
  } finally {
    await owner.close();
  }
});
