/** The generated tables the browser lane loads column by column, by dataset kind. The wide table
 * has its own generator (`page/wide-data.ts`). */
import {
  commerceEntities,
  type ColumnDefinition,
  type EntityDefinition,
} from "../../apps/site/bench/benchmark.ts";
import { STAR_TABLES } from "./catalogue.ts";

/** A well-spread 32-bit value for `row`, different for each `salt`. */
function mix(row: number, salt: number): number {
  let value = Math.imul(row + 1, 2_654_435_761) ^ Math.imul(salt, 1_597_334_677);
  value = Math.imul(value ^ (value >>> 15), 2_246_822_519);
  return (value ^ (value >>> 13)) >>> 0;
}

const text = (name: string, valueAt: (row: number) => string): ColumnDefinition => ({
  name,
  type: "string",
  estimatedBytesPerRow: 16,
  valueAt,
});

const FIRST_NAMES = ["Ada", "Ben", "Chloe", "Dan", "Eve", "Femi", "Grace", "Hugo", "Iris", "Jun"];
const CITIES = ["Austin", "Berlin", "Cairo", "Dakar", "Kyoto", "Lima", "Oslo", "Perth"];

/**
 * People with names to join, a JSON document to read a key from, and about 1 KiB of text that no
 * two rows share: sorting or grouping by it twice over does not fit the text cells' 22 MiB cap.
 */
export const documents: EntityDefinition = {
  name: "documents",
  rows: (scale) => scale,
  primaryKey: "id",
  columns: [
    { name: "id", type: "number", estimatedBytesPerRow: 8, valueAt: (row) => row + 1 },
    text("first_name", (row) => FIRST_NAMES[mix(row, 1) % FIRST_NAMES.length] ?? ""),
    text("last_name", (row) => `Family${String(mix(row, 2) % 300)}`),
    text("data", (row) =>
      JSON.stringify({
        city: CITIES[mix(row, 3) % CITIES.length],
        score: mix(row, 4) % 100,
        tags: [`t${String(mix(row, 5) % 20)}`],
      }),
    ),
    text("body", (row) =>
      Array.from({ length: 140 }, (_, word) => mix(row, 6 + word).toString(36)).join(" "),
    ),
  ],
};

export function datasetEntities(kind: "S" | "T"): readonly EntityDefinition[] {
  return kind === "T"
    ? [documents]
    : commerceEntities.filter(({ name }) => STAR_TABLES.includes(name));
}
