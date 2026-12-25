/**
 * The workspace a certified grouped hash aggregate is admitted with, against what it then uses.
 *
 * Law (exec/agg/hash-bound.ts): `dictionaryHashMinimum` is the complete workspace of the plan. The
 * operator holds nothing else and cannot spill, so a request past it would refuse a query that was
 * already admitted. Each call's own part must also cover what that call adds, so that no call
 * leans on the room of the key tables.
 *
 * Generated: one to four byte keys (dictionary and flat, with and without NULL, short and long,
 * dictionaries that change between batches), 1 to 1024 groups that appear at once or a few per
 * batch, and one to six calls over every state the certificate admits, with values at the ends of
 * their types and longer and longer MIN/MAX text.
 *
 * Limits: the operator alone, over synthetic batches. Admission of the figure and the plan chosen
 * under a small cap are held by the executor suites.
 */
import fc from "fast-check";
import { afterAll, expect, it } from "vitest";
import { AGG_HASH_BOUND_REACH, createReach } from "../../../testing/reach.js";
import { mulberry32, seedsFor } from "../../../testing/seeds.js";
import type { AggregateCall, Rel } from "../../ir/ir.js";
import type { PhysicalType } from "../../types.js";
import {
  batchOf,
  bigints,
  col,
  dictionary,
  F64,
  I32,
  I64,
  numbers,
  TEXT,
  texts,
} from "../kernels/test-support.js";
import { OutputArena } from "../kernels/vectors.js";
import type { Operator } from "../pipeline.js";
import { AggregateOperator } from "./aggregate.js";
import { dictionaryHashMinimum } from "./hash-bound.js";
import { GroupPartitionProbe } from "./partition-probe.js";

const reach = createReach("grouped hash bound", AGG_HASH_BOUND_REACH);
afterAll(() => {
  reach.assertReached();
});

const NUMERIC: PhysicalType = { kind: "decimal", precision: null, scale: null };
/** The value columns follow the keys: int4, int8, float8, text. */
const VALUES = [I32, I64, F64, TEXT] as const;
/** Every admitted state: function, value column (null for COUNT(*)), result type. */
const CALLS = [
  ["count_star", null, I64],
  ["count", 3, I64],
  ["sum", 0, I64],
  ["avg", 0, NUMERIC],
  ["sum", 1, NUMERIC],
  ["avg", 1, NUMERIC],
  ["sum", 2, F64],
  ["avg", 2, F64],
  ["stddev_samp", 2, F64],
  ["max", 0, I32],
  ["min", 1, I64],
  ["min", 2, F64],
  ["min", 3, TEXT],
  ["max", 3, TEXT],
] as const;

const DISCARD: Operator = {
  push: () => "ready",
  ready: () => Promise.resolve(),
  finish: () => undefined,
  abort: () => undefined,
};

class Ledger {
  held = 0;
  peak = 0;
  allocate(bytes: number): boolean {
    this.held += bytes;
    this.peak = Math.max(this.peak, this.held);
    return true;
  }
  free(bytes: number): void {
    this.held -= bytes;
  }
}

const word = (code: number, width: number) => String(code).padStart(4, "0") + "x".repeat(width);

it.each(seedsFor("next-agg-hash-bound", [0x4a5b, 0x4a5c, 0x4a5d]))(
  "a grouped hash never needs more than its certified workspace (seed %i)",
  async (seed) => {
    await fc.assert(
      fc.asyncProperty(
        fc.constantFrom(
          [1],
          [16],
          [64],
          [65],
          [257],
          [513],
          [1023],
          [1024],
          [32, 32],
          [2, 511],
          [4, 16, 15],
          [2, 2, 2, 120],
        ),
        fc.array(fc.nat(CALLS.length - 1), { minLength: 1, maxLength: 6 }),
        fc.boolean(),
        fc.boolean(),
        fc.constantFrom(0, 65, 300),
        fc.constantFrom(0, 300),
        fc.integer(),
        async (domains, chosen, flat, nulls, perBatch, width, history) => {
          reach.beginHistory();
          const random = mulberry32(history);
          const under = (n: number) => Math.floor(random() * n);
          const input: PhysicalType[] = [...domains.map(() => TEXT), ...VALUES];
          const rel = (aggregates: AggregateCall[]): Extract<Rel, { op: "aggregate" }> => ({
            id: 1,
            op: "aggregate",
            input: { id: 0, op: "values", rows: [], output: [] },
            output: [],
            groupBy: domains.map((_, key) => key),
            groupingSets: null,
            aggregates,
          });
          const calls = chosen.map((index): AggregateCall => {
            const [fn, value, type] = CALLS[index] ?? CALLS[0];
            return {
              fn,
              args: value === null ? [] : [col(domains.length + value, VALUES[value])],
              type,
              filter: null,
              distinct: false,
              orderBy: [],
            };
          });
          // A nullable key's last class is NULL.
          const isNull = (key: number, code: number) =>
            nulls && key === 0 && code > 0 && code === (domains[key] ?? 0) - 1;
          const entries = domains.map((size, key) =>
            texts(
              Array.from({ length: size }, (_, code) => word(code, width)).filter(
                (_, code) => !isNull(key, code),
              ),
            ),
          );
          const long = texts(Array.from({ length: 512 }, (_, code) => word(code, 2 * code)));
          const probe = new GroupPartitionProbe(
            domains.map(() => TEXT),
            1,
            { allocate: () => true, free: () => undefined },
            1024,
            1,
            64 << 20,
          );
          entries.forEach((words, key) => {
            expect(probe.offerDomain(key, words, nulls && key === 0)).toBe(true);
          });
          expect(probe.offerPayload(0, long)).toBe(true);
          probe.sourceRows(1 << 20);
          const bounds = probe.seal();
          probe.close();
          if (bounds === null) throw new Error("The domains are past the certificate");

          const groups = domains.reduce((a, b) => a * b, 1);
          const batches = perBatch === 0 ? 4 : Math.ceil(groups / perBatch) + 1;
          const source = Array.from({ length: batches }, (_, batch) => {
            const seen = perBatch === 0 ? groups : Math.min(groups, (batch + 1) * perBatch);
            const rows = Array.from({ length: 2048 }, (_, row) =>
              row < seen ? seen - 1 - row : under(seen),
            );
            let stride = 1;
            const keys = domains.map((size, key) => {
              const codes = rows.map((group) => Math.floor(group / stride) % size);
              stride *= size;
              const some = codes.map((code) => (isNull(key, code) ? null : code));
              return flat
                ? texts(some.map((code) => (code === null ? null : word(code, width))))
                : dictionary(entries[key] ?? long, some);
            });
            // Longer text with each batch, and values at the ends of their types.
            const text = rows.map(() => Math.min(511, 60 * batch + under(60)));
            return batchOf([
              ...keys,
              numbers(
                I32,
                rows.map(() => (under(2) ? 2147483647 : -2147483648)),
              ),
              bigints(
                I64,
                rows.map(() => (under(9) ? 2n ** 63n - 1n : -(2n ** 63n))),
              ),
              numbers(
                F64,
                rows.map(() => random() * 1e9),
              ),
              flat ? texts(text.map((code) => word(code, 2 * code))) : dictionary(long, text),
            ]);
          });
          const measure = async (aggregates: AggregateCall[]) => {
            const ledger = new Ledger();
            const arena = new OutputArena(ledger, 2048);
            const operator = new AggregateOperator(
              rel(aggregates),
              { arena, input, params: { slots: [] } },
              ledger,
              DISCARD,
            );
            const compiled = ledger.held;
            for (const batch of source)
              if (operator.push(batch) === "blocked") await operator.ready();
            await operator.finish();
            operator.abort(undefined);
            arena.close();
            expect(ledger.held).toBe(0);
            const shape = {
              scanId: 0,
              source: { tableId: 0, keys: [], types: [], payloads: [] },
              payloadInputs: [domains.length + 3],
            };
            const bound = dictionaryHashMinimum(
              rel(aggregates),
              input,
              shape,
              bounds,
              compiled,
              {},
            );
            if (bound === null) throw new Error("No certificate");
            return { peak: ledger.peak - compiled, bound: bound - compiled };
          };
          const keysOnly = await measure([]);
          const all = await measure(calls);
          expect(keysOnly.peak).toBeLessThanOrEqual(keysOnly.bound);
          expect(all.peak).toBeLessThanOrEqual(all.bound);
          expect(all.peak - keysOnly.peak).toBeLessThanOrEqual(all.bound - keysOnly.bound);

          reach.reach(flat ? "flat keys" : "dictionary keys");
          if (domains.length > 1) reach.reach("composite key");
          if (nulls) reach.reach("NULL key");
          if (groups >= 1023) reach.reach("most groups");
          if (perBatch > 0 && batches > 3) reach.reach("groups arrive over batches");
          if (calls.some((call) => call.type === TEXT)) reach.reach("text MIN/MAX");
          if (calls.some((call) => call.type === NUMERIC)) reach.reach("exact sums");
        },
      ),
      { seed, numRuns: 40, endOnFailure: false },
    );
  },
);
