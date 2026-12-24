/**
 * Correctness and edge-case tests for the synchronous JSON/JSONB extraction fast path
 * (`validateJsonSync`, `extractJsonFieldSync`, `decodeJsonStringSync`, and `JsonNode.evaluate`).
 */
import { describe, expect, it, vi } from "vitest";
import type { PhysicalType } from "../../types.js";
import type { Batch } from "../../vector/vector.js";
import { ExecutionError } from "../errors.js";
import { JsonExpressions } from "../json-expressions.js";
import type { Operator } from "../pipeline.js";
import { Slice } from "../slices.js";
import { DECLINED, jsonRowWriter, READ_BYTES } from "./json-parts.js";
import { compileJson, installJsonHost, type JsonNode } from "./json.js";
import { OutputArena } from "./vectors.js";
import { decodeJsonStringSync, extractJsonFieldSync, validateJsonSync } from "./json-scan.js";
import { I32, TEXT, batchOf, call, col, lit, numbers, texts, valueAt } from "./test-support.js";

const JSON_TYPE: PhysicalType = { kind: "json", binary: false };
const JSONB_TYPE: PhysicalType = { kind: "json", binary: true };
const encoder = new TextEncoder();
const decoder = new TextDecoder();

async function evalJsonExpr(
  inputType: PhysicalType,
  fn: "json_get" | "json_get_text",
  docs: ReadonlyArray<string | null>,
  selector: string | number | null,
  width = 8192,
): Promise<unknown[]> {
  const outType: PhysicalType = fn === "json_get_text" ? TEXT : inputType;
  const keyExpr =
    typeof selector === "number" ? lit(numbers(I32, [selector])) : lit(texts([selector]));
  const expr = call(fn, outType, col(0, inputType), keyExpr);
  const rows: unknown[] = [];
  const sink: Operator = {
    push(batch: Batch) {
      const row = batch.selection?.rows[0] ?? 0;
      const value = batch.columns[0];
      if (value === undefined) throw new Error("Missing JSON output");
      rows.push(valueAt(value, row));
      return "ready";
    },
    ready: () => Promise.resolve(),
    finish: () => undefined,
    abort: () => undefined,
  };
  let held = 0;
  const arena = new OutputArena(
    {
      allocate(bytes) {
        held += bytes;
        return true;
      },
      free(bytes) {
        held -= bytes;
      },
    },
    Math.max(32, docs.length),
  );
  const operator = new JsonExpressions(
    [expr],
    { arena, input: [inputType], params: { slots: [] } },
    { bytes: width },
    sink,
  );
  try {
    const batch = batchOf([texts(docs, inputType)]);
    operator.push(batch);
    await operator.ready();
    await operator.finish();
    await operator.closed;
  } finally {
    operator.abort(undefined);
    await operator.closed;
    arena.close();
  }
  expect(held).toBe(0);
  return rows;
}

describe("synchronous JSON/JSONB extraction fast path", () => {
  it("extracts JSONB object fields, nested values, arrays, negative indices, and scalars", async () => {
    const docs = [
      '{"active": true, "amount": 42.5, "nested": {"x": 1}, "nil": null, "tier": "pro"}',
      '{"active": false, "tier": "free"}',
      '{"other": 1}',
      null,
    ];
    expect(await evalJsonExpr(JSONB_TYPE, "json_get_text", docs, "tier")).toEqual([
      "pro",
      "free",
      null,
      null,
    ]);
    expect(await evalJsonExpr(JSONB_TYPE, "json_get", docs, "tier")).toEqual([
      '"pro"',
      '"free"',
      null,
      null,
    ]);
    expect(await evalJsonExpr(JSONB_TYPE, "json_get_text", docs, "nil")).toEqual([
      null,
      null,
      null,
      null,
    ]);
    expect(await evalJsonExpr(JSONB_TYPE, "json_get", docs, "nil")).toEqual([
      "null",
      null,
      null,
      null,
    ]);
    expect(await evalJsonExpr(JSONB_TYPE, "json_get_text", docs, "nested")).toEqual([
      '{"x": 1}',
      null,
      null,
      null,
    ]);
    expect(await evalJsonExpr(JSONB_TYPE, "json_get_text", docs, "amount")).toEqual([
      "42.5",
      null,
      null,
      null,
    ]);
    expect(await evalJsonExpr(JSONB_TYPE, "json_get_text", docs, "active")).toEqual([
      "true",
      "false",
      null,
      null,
    ]);
    expect(await evalJsonExpr(JSONB_TYPE, "json_get_text", docs, null)).toEqual([
      null,
      null,
      null,
      null,
    ]);

    // Array indexing including negative indices and out-of-range
    const arrays = ['["a", "b", "c"]', '["only"]', "[]", '"scalar"'];
    expect(await evalJsonExpr(JSONB_TYPE, "json_get_text", arrays, 0)).toEqual([
      "a",
      "only",
      null,
      "scalar",
    ]);
    expect(await evalJsonExpr(JSONB_TYPE, "json_get_text", arrays, -1)).toEqual([
      "c",
      "only",
      null,
      "scalar",
    ]);
    expect(await evalJsonExpr(JSONB_TYPE, "json_get_text", arrays, -3)).toEqual([
      "a",
      null,
      null,
      null,
    ]);
    expect(await evalJsonExpr(JSONB_TYPE, "json_get_text", arrays, 5)).toEqual([
      null,
      null,
      null,
      null,
    ]);
    // Raw JSON does NOT treat scalar as 1-element array
    expect(await evalJsonExpr(JSON_TYPE, "json_get_text", ['"scalar"'], 0)).toEqual([null]);
    expect(await evalJsonExpr(JSON_TYPE, "json_get_text", ['"scalar"'], -1)).toEqual([null]);
  });

  it("handles escaped keys, escaped strings, Unicode escapes, and surrogate pairs", async () => {
    const doc =
      '{"a\\nb": "line1\\nline2\\t\\"q\\"\\\\s\\/", "emoji": "\\uD83D\\uDE03", "escaped\\u006bey": "\\u0041\\b\\f\\r"}';
    expect(await evalJsonExpr(JSONB_TYPE, "json_get_text", [doc], "a\nb")).toEqual([
      'line1\nline2\t"q"\\s/',
    ]);
    expect(await evalJsonExpr(JSONB_TYPE, "json_get_text", [doc], "emoji")).toEqual(["😃"]);
    expect(await evalJsonExpr(JSONB_TYPE, "json_get_text", [doc], "escapedkey")).toEqual([
      "A\b\f\r",
    ]);
    expect(await evalJsonExpr(JSON_TYPE, "json_get_text", [doc], "escapedkey")).toEqual([
      "A\b\f\r",
    ]);
  });

  it("preserves last-key-wins duplicate key semantics for raw json", async () => {
    const dup = '{"tier":"first","other":1,"tier":"second"}';
    expect(await evalJsonExpr(JSON_TYPE, "json_get_text", [dup], "tier")).toEqual(["second"]);
  });

  it("still validates raw json inputs and rejects malformed syntax or invalid unicode escapes", async () => {
    const badDocs = [
      "{bad}",
      "[1,]",
      '{"tier": "ok"} trailing',
      '{"tier": 01}',
      '{"tier": 123abc}',
      '{"tier": "\x01"}',
      '{"tier": "\\q"}',
      '{"tier": "\\uD800"}',
      '{"tier": "\\uDC00"}',
    ];
    for (const badDoc of badDocs) {
      await expect(evalJsonExpr(JSON_TYPE, "json_get_text", [badDoc], "tier")).rejects.toThrow(
        ExecutionError,
      );
    }
    await expect(
      evalJsonExpr(JSON_TYPE, "json_get_text", ['{"tier": "\\u0000"}'], "tier"),
    ).rejects.toMatchObject({ sqlState: "22P05" });
  });

  it("falls back cleanly for deep nesting (> 64 levels) and large documents (> 4 KiB)", async () => {
    const deep = '{"k":' + "[".repeat(80) + "1" + "]".repeat(80) + "}";
    expect(await evalJsonExpr(JSON_TYPE, "json_get_text", [deep], "k")).toEqual([
      "[".repeat(80) + "1" + "]".repeat(80),
    ]);
    const bigPad = "x".repeat(5000);
    const bigDoc = `{"pad": "${bigPad}", "tier": "pro"}`;
    expect(await evalJsonExpr(JSONB_TYPE, "json_get_text", [bigDoc], "tier", 8192)).toEqual([
      "pro",
    ]);
    expect(await evalJsonExpr(JSON_TYPE, "json_get_text", [bigDoc], "tier", 8192)).toEqual(["pro"]);
  });

  it("handles direct helper edge cases cleanly", () => {
    const stack = new Uint8Array(64);
    const span = new Int32Array(2);
    const out = new Uint8Array(128);

    const bytes = encoder.encode('{"k": "v\\u0021"}');
    expect(validateJsonSync(bytes, 0, bytes.length, true, stack)).toBe(true);
    const key = encoder.encode("k");
    expect(extractJsonFieldSync(bytes, 0, bytes.length, key, 0, key.length, 0, true, span)).toBe(1);
    const len = decodeJsonStringSync(bytes, span[0] ?? 0, span[1] ?? 0, out);
    expect(decoder.decode(out.subarray(0, len))).toBe("v!");

    // Deep nesting > 64 returns false so caller falls back to resumable validator
    const deepBytes = encoder.encode("[".repeat(70) + "0" + "]".repeat(70));
    expect(validateJsonSync(deepBytes, 0, deepBytes.length, true, stack)).toBe(false);

    // Chained -> and ->> expression
    const chained = call(
      "json_get_text",
      TEXT,
      call("json_get", JSONB_TYPE, col(0, JSONB_TYPE), lit(texts(["a"]))),
      lit(texts(["b"])),
    );
    const rows: unknown[] = [];
    const sink: Operator = {
      push(batch: Batch) {
        const row = batch.selection?.rows[0] ?? 0;
        const column = batch.columns[0];
        if (column === undefined) throw new Error("Missing JSON output");
        rows.push(valueAt(column, row));
        return "ready";
      },
      ready: () => Promise.resolve(),
      finish: () => undefined,
      abort: () => undefined,
    };
    const arena = new OutputArena({ allocate: () => true, free: () => undefined }, 32);
    const op = new JsonExpressions(
      [chained],
      { arena, input: [JSONB_TYPE], params: { slots: [] } },
      { bytes: 4096 },
      sink,
    );
    op.push(batchOf([texts(['{"a": {"b": "ok"}}', '{"a": null}', null], JSONB_TYPE)]));
    return op
      .ready()
      .then(() => op.finish())
      .then(() => {
        expect(rows).toEqual(["ok", null, null]);
        arena.close();
      });
  });

  it("reads 5 KiB to 64 KiB documents in one step and checks slice deadlines on input bytes", async () => {
    // 5 KiB document with 300 fields, 64 KiB document at the limit, and 64 KiB + 1 past it.
    const fields300 = `{${Array.from({ length: 300 }, (_, i) => `"f${String(i)}": "v${String(i)}"`).join(", ")}}`;
    expect(fields300.length).toBeGreaterThan(4096);
    expect(fields300.length).toBeLessThan(READ_BYTES);
    const padAtLimit = "a".repeat(READ_BYTES - '{"pad": "", "k": "z"}'.length);
    const docAtLimit = `{"pad": "${padAtLimit}", "k": "z"}`;
    expect(docAtLimit.length).toBe(READ_BYTES);
    const docPastLimit = `{"pad": "${padAtLimit}x", "k": "z"}`;
    expect(docPastLimit.length).toBe(READ_BYTES + 1);

    const docsVec = texts([fields300, docAtLimit, docPastLimit], JSONB_TYPE);
    const keyVec = texts(["f299", "k", "k"]);
    const writer = jsonRowWriter(
      "json_get_text",
      TEXT,
      [docsVec, keyVec],
      Uint16Array.of(0, 1, 2),
      3,
    );
    expect(writer).not.toBeNull();
    const out = new Uint8Array(64);
    expect(writer?.write(0, out, 0)).toBe(4);
    expect(decoder.decode(out.subarray(0, 4))).toBe("v299");
    expect(writer?.write(1, out, 0)).toBe(1);
    expect(decoder.decode(out.subarray(0, 1))).toBe("z");
    expect(writer?.write(2, out, 0)).toBe(DECLINED);

    // Wide document with a > 4 KiB extracted value still succeeds on single-row fast path fallback.
    const longVal = "q".repeat(5000);
    const docLongField = `{"k": "${longVal}", "s": "ok"}`;
    expect(await evalJsonExpr(JSONB_TYPE, "json_get_text", [docLongField], "s")).toEqual(["ok"]);
    expect(await evalJsonExpr(JSONB_TYPE, "json_get_text", [docLongField], "k")).toEqual([longVal]);
    expect(await evalJsonExpr(JSONB_TYPE, "json_get", [docLongField], "k")).toEqual([
      `"${longVal}"`,
    ]);

    // 20 rows (< 64 CHECK_ROWS) of 16 KiB documents with 1-byte output (20 bytes total output,
    // 320 KiB total input): #writeRows must check slice.due() based on input bytes read.
    const wideDoc = `{"pad": "${"p".repeat(16384)}", "k": "x"}`;
    const manyDocs = Array.from({ length: 20 }, () => wideDoc);
    const manyBatch = batchOf([texts(manyDocs, JSONB_TYPE)]);
    const slice = new Slice(Infinity);
    const dueSpy = vi.spyOn(slice, "due").mockReturnValue(true);
    let held = 0;
    const arena = new OutputArena(
      {
        allocate(bytes) {
          held += bytes;
          return true;
        },
        free(bytes) {
          held -= bytes;
        },
      },
      32,
    );
    installJsonHost(arena, {
      slice,
      memory: () => ({
        // eslint-disable-next-line require-yield -- test host
        *take(bytes: number) {
          held += bytes;
        },
        tryTake(bytes: number) {
          held += bytes;
          return true;
        },
        free(bytes: number) {
          held -= bytes;
        },
      }),
      evaluate: () => {
        throw new Error("Unexpected sync evaluate");
      },
    });
    const node = compileJson(
      TEXT,
      "json_get_text",
      [
        {
          type: JSONB_TYPE,
          evaluate: (b) => {
            const col = b.columns[0];
            if (col === undefined) throw new Error("Missing JSONB input column");
            return col;
          },
        },
        { type: TEXT, evaluate: () => texts(Array.from({ length: 20 }, () => "k")) },
      ],
      arena,
    ) as JsonNode;
    const job = node.run(manyBatch, null);
    let yields = 0;
    for (let step = job.next(); !step.done; step = job.next()) yields++;
    node.reset();
    arena.close();
    dueSpy.mockRestore();
    expect(held).toBe(0);
    // ~320 KiB input / 32 KiB CHECK_BYTES => ~10 deadline checks and yields.
    expect(yields).toBeGreaterThanOrEqual(8);
  });
});
