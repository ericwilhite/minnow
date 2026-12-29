/**
 * The rows a page keeps of a live query, delivery after delivery.
 *
 * Law: extensions/live-queries.mdx. The rows are those of the newest result; a keyed store keeps
 * the object of a row that did not change, wherever it moved, a store without a key that of a row
 * at the same place, and a reset of a keyed store keeps none; rows of an earlier snapshot never
 * change. The oracle decodes each result whole (`Result.rows()`), which the store avoids.
 *
 * And the contract comment of owner/live-bytes.ts: what a store counts is at least what its rows
 * hold. Here that is a sum over their distinct values; live-memory.test.ts measures the heap.
 */
import fc from "fast-check";
import { afterAll, expect, it, vi } from "vitest";
import { createReach } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { sameLiveValue } from "../live/rows.js";
import { ProtocolClient, type ClientLiveOptions } from "../owner/client.js";
import { liveResultBytes } from "../owner/live-bytes.js";
import { LiveStore } from "../owner/live-store.js";
import { decodeResult } from "../owner/result.js";
import { NO_KEYS } from "./live-runtime.test-support.js";
import {
  SUMMARY,
  encodeRows,
  encodedColumn,
  type Cell,
  type Draw,
} from "./live-encoded-rows.test.fixture.js";

vi.setConfig({ testTimeout: 120_000 });

const CHANGES = [
  "nothing",
  "one value",
  "a few rows",
  "every row",
  "every row, one column as it was",
  "every row from some place on",
  "rows inserted",
  "rows deleted",
  "rows moved",
  "other rows",
] as const;
const SIZES = { "up to 3 rows": 4, "up to 40 rows": 41, "up to 240 rows": 241 } as const;
type Size = keyof typeof SIZES;
/** Names that JavaScript objects treat apart, and few enough for two columns to share one. */
const NAMES = ["a", "b", "c", "d", "2020", "7", "__proto__", "constructor"];
const reach = createReach("live deliveries", [
  ...CHANGES,
  ...(Object.keys(SIZES) as Size[]),
  "keyed",
  "unkeyed",
  "reset",
  "column details changed",
  "two columns of one name",
  "more than 16 columns",
]);
afterAll(() => reach.assertReached());

class ReplayClient extends ProtocolClient {
  options: ClientLiveOptions | null = null;
  override subscribeLive(...args: Parameters<ProtocolClient["subscribeLive"]>) {
    this.options = args[2];
    return { refresh: () => undefined, close: () => undefined };
  }
}
type Row = Readonly<Record<string, unknown>>;
interface ModelRow {
  readonly id: number;
  readonly cells: readonly Cell[];
}

/** Characters and bytes of the distinct values of some rows, and a word for each field. */
function leastBytes(rows: readonly Row[]): number {
  const texts = new Set<string>();
  let bytes = 0;
  for (const row of rows)
    for (const value of Object.values(row)) {
      bytes += 8;
      if (typeof value === "string") texts.add(value);
      else if (value instanceof Uint8Array) bytes += value.byteLength;
    }
  for (const text of texts) bytes += text.length;
  return bytes;
}

for (const seed of seedsFor("next-live-delivery", [0x1de101, 0x1de102]))
  it(`rows, identity and count after every delivery (seed ${String(seed)})`, async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.constantFrom(...(Object.keys(SIZES) as Size[])),
        fc.boolean(),
        fc.array(fc.constantFrom(...CHANGES), { minLength: 1, maxLength: 6 }),
        fc.infiniteStream(fc.nat()),
        async (size, keyed, changes, stream) => {
          reach.beginHistory();
          reach.reach(size);
          reach.reach(keyed ? "keyed" : "unkeyed");
          const draw: Draw = (n) => {
            const next = stream.next();
            return next.done === true ? 0 : next.value % n;
          };
          const kinds = ["text", "text", "bytes", "int32", "float64", "int64", "timestamp"];
          kinds.push("decimal", "wide decimal", "interval", "uuid", "date", "bool");
          const width = draw(6) === 0 ? 17 + draw(4) : 1 + draw(5);
          let columns = [
            encodedColumn("id", ["int32", "int64", "uuid", "text"][draw(4)] ?? "int32"),
            ...Array.from({ length: width }, (_, at) =>
              encodedColumn(
                width > 16 ? `c${String(at)}` : (NAMES[draw(NAMES.length)] ?? "a"),
                kinds[draw(kinds.length)] ?? "text",
              ),
            ),
          ];
          if (width > 16) reach.reach("more than 16 columns");
          if (new Set(columns.map(({ name }) => name)).size < columns.length)
            reach.reach("two columns of one name");
          let nextId = 4;
          const cell = (): Cell => (draw(6) === 0 ? null : draw(9));
          const fresh = (): ModelRow => ({ id: nextId++, cells: columns.slice(1).map(cell) });
          let rows = Array.from({ length: draw(SIZES[size]) }, fresh);
          const change = (kind: (typeof CHANGES)[number]): ModelRow[] => {
            const place = draw(rows.length + 1);
            const other = (row: ModelRow, but = -1): ModelRow => ({
              id: row.id,
              cells: row.cells.map((old, at) => (at === but ? old : ((old ?? 0) + 1) % 9)),
            });
            switch (kind) {
              case "nothing":
                return rows;
              case "one value": {
                const column = draw(width);
                return rows.map((row, at) =>
                  at === place
                    ? { id: row.id, cells: row.cells.map((c, i) => (i === column ? cell() : c)) }
                    : row,
                );
              }
              case "a few rows":
                return rows.map((row, at) => (at % 13 === place % 13 ? other(row) : row));
              case "every row":
                return rows.map((row) => other(row));
              case "every row, one column as it was":
                return rows.map((row) => other(row, place % width));
              case "every row from some place on":
                return rows.map((row, at) => (at < place ? row : other(row)));
              case "rows inserted":
                return [...rows.slice(0, place), fresh(), fresh(), ...rows.slice(place)];
              case "rows deleted":
                return rows.filter((_, at) => at % 3 !== place % 3);
              case "rows moved":
                return [...rows.slice(place).reverse(), ...rows.slice(0, place)];
              case "other rows":
                return rows.map(fresh);
            }
          };

          const client = new ReplayClient();
          const store = new LiveStore<Row>(client, "q", [], keyed ? { key: "id" as never } : {});
          store.subscribe(() => undefined);
          let version = 1;
          const deliver = async (reset: boolean) => {
            const input = {
              ...encodeRows(
                columns,
                rows.map(({ id, cells }) => [id, ...cells]),
                draw,
              ),
              summary: { ...SUMMARY, rowCount: rows.length, lsn: ++version },
            };
            const size = liveResultBytes(input.columns, input.frames);
            for (const bytes of Object.values(size) as number[])
              expect(Number.isSafeInteger(bytes) && bytes >= 0, JSON.stringify(size)).toBe(true);
            const expected = decodeResult<Row>(structuredClone(input)).rows();
            const before = store.getSnapshot().rows;
            const copies = before.map((row) => structuredClone({ ...row }));
            await client.options?.onResult(input as never, version, 1, {
              reset,
              rekeys: [],
              keysThrough: 0,
              size,
              ...NO_KEYS,
            });
            const now = store.getSnapshot();
            if (now.status === "error") throw now.error;
            expect(now.rows.length).toBe(expected.length);
            const places = new Map(before.map((row, at) => [keyed ? String(row.id) : at, row]));
            const renamed = now.rows !== before;
            for (const [at, row] of now.rows.entries()) {
              const whole = expected[at];
              expect(Object.keys(row)).toEqual(Object.keys(whole ?? {}));
              if (!sameLiveValue(row, whole)) expect(row).toEqual(whole);
              const old = places.get(keyed ? String(row.id) : at);
              if (renamed)
                expect(row === old, "the object of a row is kept when nothing in it changed").toBe(
                  old !== undefined && sameLiveValue(old, whole),
                );
              for (const value of Object.values(row))
                if (value instanceof Uint8Array)
                  expect(value.byteLength).toBe(value.buffer.byteLength);
            }
            if (keyed && reset && now.status === "ready" && renamed)
              expect(now).toMatchObject({ changes: [], patch: { type: "reset" }, reset: true });
            before.forEach((row, at) => {
              if (!sameLiveValue(row, copies[at])) expect(row).toEqual(copies[at]);
            });
            expect(store.usedBytes).toBeGreaterThan(leastBytes(now.rows));
          };
          await deliver(true);
          for (const kind of changes) {
            reach.reach(kind);
            rows = change(kind);
            if (draw(8) === 0) {
              // As after ALTER COLUMN ... DROP NOT NULL: the same rows, described in another way.
              reach.reach("column details changed");
              columns = columns.map((column) => ({ ...column, nullable: !column.nullable }));
            }
            const reset = draw(6) === 0;
            if (reset) reach.reach("reset");
            await deliver(reset);
          }
          await store.close();
          expect(LiveStore.clientUsedBytes(client)).toBe(0);
        },
      ),
      { seed, numRuns: 150 },
    );
  });
