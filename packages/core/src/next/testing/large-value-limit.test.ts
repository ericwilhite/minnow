/**
 * The stored value limit, end to end through the owner protocol.
 *
 * Law: an acknowledged write never fails its flush. A text, bytea, json or array value is stored in
 * at most `MAX_VALUE_BYTES` (64 MiB, page/large-value.ts); page/writer.ts refuses a longer one. A
 * write that would store one is refused before its row exists with PostgreSQL's
 * program_limit_exceeded (`54000`, `ExecutionError` `MINNOW_VALUE_TOO_LARGE`, the class `repeat()`
 * raises at its own 64 MiB limit), and the connection stays usable (owner/classify-error.ts: a
 * `sql` error). Before the fix the row was acknowledged, its flush failed with
 * `UnsupportedPageLayoutError`, and every reopen replayed it into the same failure.
 *
 * Generated: histories of writes, each a value kind (text, bytea, jsonb, text[]), a write form
 * (`db.insert`, SQL `INSERT … VALUES ($1)`, SQL `UPDATE … SET … = $1`) and a size class around
 * the out-of-line threshold (`LARGE_VALUE_BYTES` ± 1) and the limit (`MAX_VALUE_BYTES` − 1, exact,
 * + 1), then a flush, a small write, a reopen and a read of every row. Text and bytea store exactly
 * their bytes, so their outcome is predicted to the byte; a jsonb string and a one-element text[]
 * add a few header bytes, so they are generated well inside (`MAX_VALUE_BYTES` − 4 KiB) or past
 * (payload `MAX_VALUE_BYTES` + 1) the limit. Accepted values read back whole after the reopen;
 * refused ones leave the row as it was.
 *
 * Limits: binding a JSON text SQL parameter of tens of MiB is refused for memory (53200, its
 * `parameters` part asks about 17 times the text) before the value check, at any cap tried here;
 * that refusal is accepted for jsonb through SQL only, and jsonb reaches the limit through
 * `db.insert`. The cap is 1 GiB here so that every form reaches the value check rather than a memory
 * refusal (the default-cap reads are large-value-read-cap.test.ts). Values a write path computes
 * itself (generated columns) meet the same check in the memtable column
 * (write/value-limit.test.ts); SQL text kernels already bound their output at 64 MiB.
 */
import fc from "fast-check";
import { expect, it, vi } from "vitest";
import { createReach, LARGE_VALUE_LIMIT_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { column, schema, table } from "../../engine/schema.js";
import { classifyError } from "../owner/classify-error.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import type { WireValue } from "../owner/protocol.js";
import { LARGE_VALUE_BYTES, MAX_VALUE_BYTES } from "../page/large-value.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: 900_000 });

const CAP = 1 << 30;
const KINDS = ["text", "bytea", "jsonb", "array"] as const;
const FORMS = ["db.insert", "sql insert", "sql update"] as const;
type Kind = (typeof KINDS)[number];
const COLUMN: Record<Kind, string> = { text: "body", bytea: "bin", jsonb: "doc", array: "arr" };

const values = table(
  "v",
  {
    id: column.integer(),
    body: column.text().nullable(),
    bin: column.bytea().nullable(),
    doc: column.jsonb().nullable(),
    arr: column.array("text").nullable(),
  },
  { primaryKey: ["id"] },
);

/** Payload sizes (bytes of text or bytea, characters of the json string or array element). */
function sizes(kind: Kind): readonly number[] {
  return kind === "text" || kind === "bytea"
    ? [
        LARGE_VALUE_BYTES,
        LARGE_VALUE_BYTES + 1,
        MAX_VALUE_BYTES - 1,
        MAX_VALUE_BYTES,
        MAX_VALUE_BYTES + 1,
      ]
    : [LARGE_VALUE_BYTES + 1, MAX_VALUE_BYTES - 4096, MAX_VALUE_BYTES + 1];
}

const writeArb = fc
  .record({
    kind: fc.constantFrom(...KINDS),
    form: fc.constantFrom(...FORMS),
    pick: fc.nat(),
  })
  .map(({ kind, form, pick }) => {
    const options = sizes(kind);
    return { kind, form, size: options[pick % options.length] ?? 0 };
  });

function valueOf(kind: Kind, size: number): WireValue {
  switch (kind) {
    case "text":
      return "t".repeat(size);
    case "bytea":
      return new Uint8Array(size).fill(0x62);
    case "jsonb":
      return JSON.stringify("j".repeat(size));
    case "array":
      return ["a".repeat(size)];
  }
}

/** The payload size a read-back value carries (null for SQL NULL). */
function sizeOf(kind: Kind, value: unknown): number | null {
  if (value === null || value === undefined) return null;
  switch (kind) {
    case "text":
      return (value as string).length;
    case "bytea":
      return (value as Uint8Array).byteLength;
    case "jsonb": {
      const parsed: unknown = typeof value === "string" ? JSON.parse(value) : value;
      return (parsed as string).length;
    }
    case "array":
      return ((value as string[])[0] ?? "").length;
  }
}

it.each(seedsFor("large-value-limit", [0x64_0001, 0x64_0002]))(
  "refuses every value past the stored limit before its row exists, keeps every one within (seed %i)",
  async (seed) => {
    const reach = createReach("large value limit", LARGE_VALUE_LIMIT_REACH);
    await fc.assert(
      fc.asyncProperty(fc.array(writeArb, { minLength: 2, maxLength: 4 }), async (writes) => {
        reach.beginHistory();
        let owner = await publicOwner({ capBytes: CAP });
        let db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
        try {
          await db.migrate(schema([values]));
          // The model: each row's payload size per kind (null: SQL NULL).
          const model = new Map<number, Record<Kind, number | null>>();
          const empty = (): Record<Kind, number | null> => ({
            text: null,
            bytea: null,
            jsonb: null,
            array: null,
          });
          await db.insert("v", [{ id: 0 }]);
          model.set(0, empty());
          let id = 1;
          for (const { kind, form, size } of writes) {
            const name = COLUMN[kind];
            const value = valueOf(kind, size);
            const target = form === "sql update" ? 0 : id++;
            const refused = size > MAX_VALUE_BYTES;
            const outcome = await (async () => {
              switch (form) {
                case "db.insert":
                  return db.insert("v", [{ id: target, [name]: value }]);
                case "sql insert":
                  return db.execute(`INSERT INTO v (id, ${name}) VALUES ($1, $2)`, [target, value]);
                case "sql update":
                  return db.execute(`UPDATE v SET ${name} = $1 WHERE id = $2`, [value, target]);
              }
            })().then(
              () => null,
              (error: unknown) => error,
            );
            if (
              kind === "jsonb" &&
              form !== "db.insert" &&
              (outcome as { code?: string } | null)?.code === "MINNOW_MEMORY_ADMISSION"
            ) {
              // Limits: binding a JSON text parameter of tens of MiB asks more than the cap for
              // its parse (`parameters`), so the statement is refused (53200) before any value
              // check. Nothing was written; the history goes on.
              expect(outcome).toMatchObject({ sqlState: "53200", label: "parameters" });
              reach.reach("jsonb parameter refused for memory");
              continue;
            }
            if (refused) {
              expect(outcome, `${form} of a ${kind} past the limit`).toMatchObject({
                name: "ExecutionError",
                code: "MINNOW_VALUE_TOO_LARGE",
                sqlState: "54000",
              });
              expect(classifyError(outcome)).toMatchObject({
                kind: "sql",
                connectionUsable: true,
                mayHavePublished: false,
              });
              reach.reach(`${kind} refused past the limit`);
              reach.reach(`${form} refused`);
            } else {
              expect(outcome, `${form} of a ${kind} of ${String(size)}`).toBeNull();
              const row = model.get(target) ?? empty();
              row[kind] = size;
              model.set(target, row);
              reach.reach(
                size >= MAX_VALUE_BYTES - 4096
                  ? `${kind} accepted near the limit`
                  : "accepted out of line",
              );
              if (size === MAX_VALUE_BYTES) reach.reach("accepted at exactly the limit");
            }
          }
          // The acknowledged rows flush, the session writes on, and a reopen replays and reads
          // them back.
          await owner.core.harness.path.flush();
          await owner.core.harness.path.quiesce();
          await db.insert("v", [{ id: 1000, body: "after" }]);
          model.set(1000, { ...empty(), text: 5 });
          await owner.close();
          owner = await publicOwner({ core: owner.core, capBytes: CAP });
          db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
          const ids = (await db.query<{ id: number }>("SELECT id FROM v ORDER BY id"))
            .rows()
            .map((row) => row.id);
          expect(ids).toEqual([...model.keys()].sort((a, b) => a - b));
          for (const [rowId, expected] of model)
            for (const kind of KINDS) {
              const read = await db.query<Record<string, unknown>>(
                `SELECT ${COLUMN[kind]} AS value FROM v WHERE id = $1`,
                [rowId],
              );
              expect(sizeOf(kind, read.rows()[0]?.value), `row ${String(rowId)} ${kind}`).toBe(
                expected[kind],
              );
            }
          reach.reach("reopened and read back");
        } finally {
          await owner.close();
        }
      }),
      { seed, numRuns: 24, endOnFailure: true },
    );
    reach.assertReached();
  },
);
